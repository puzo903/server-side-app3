"""
Background worker process for Variant 18 asynchronous task execution.

Implements the UML sequence diagram (Figure 36): periodically polls
pending/working instructions, executes the CLI tool, logs every stage
to journal.log, and stores Response records.
"""

import logging
import os
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Callable
from src.constants import (
    DEFAULT_CACHE_HIT,
    DEFAULT_LOG_FILE,
    DEFAULT_POLL_INTERVAL,
    DEFAULT_TIMEOUT,
    MS_IN_SECOND,
    STATE_EXCEPTION,
    STATE_OK,
    STATE_WORKING,
    ZERO_VAL,
)
from src.storage import SqliteStorage


def create_journal_logger(log_path: str = DEFAULT_LOG_FILE) -> logging.Logger:
    """Configure logger writing asynchronous execution stages to file."""
    logger = logging.getLogger(f"variant18.worker.{id(log_path)}")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    if not logger.handlers:
        handler = logging.FileHandler(log_path, encoding="utf-8")
        formatter = logging.Formatter(
            "%(asctime)s [%(levelname)s] %(message)s"
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    return logger


def run_cli_with_file(argument: str) -> tuple[str, str, int, bool]:
    """Write argument to a parameter file and execute src.cli."""
    with tempfile.NamedTemporaryFile(
        mode="w", delete=False, encoding="utf-8", suffix=".txt"
    ) as tmp_file:
        tmp_file.write(argument)
        target_path = tmp_file.name

    start_time = time.time()
    try:
        proc = subprocess.run(
            [sys.executable, "-m", "src.cli", target_path],
            capture_output=True,
            text=True,
            timeout=DEFAULT_TIMEOUT,
        )
        duration_ms = int((time.time() - start_time) * MS_IN_SECOND)
        is_ok = proc.returncode == ZERO_VAL
        err_out = proc.stderr.strip() or proc.stdout.strip()
        return (
            proc.stdout.strip(),
            "" if is_ok else err_out,
            duration_ms,
            is_ok,
        )
    except Exception as exc:
        duration_ms = int((time.time() - start_time) * MS_IN_SECOND)
        return ("", str(exc), duration_ms, False)
    finally:
        if os.path.exists(target_path):
            os.remove(target_path)


class BackgroundWorker:
    """Asynchronous background worker polling SQLite for instructions."""

    def __init__(
        self,
        storage: SqliteStorage,
        poll_interval: float = DEFAULT_POLL_INTERVAL,
        log_path: str = DEFAULT_LOG_FILE,
        on_update: Callable[[int, dict[str, Any]], None] | None = None,
    ):
        """Initialize worker with storage, poll interval N, and logger."""
        self.storage = storage
        self.poll_interval = poll_interval
        self.logger = create_journal_logger(log_path)
        self.on_update = on_update
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    def _notify(self, iid: int, payload: dict[str, Any]) -> None:
        """Invoke optional status update callback."""
        if self.on_update is not None:
            self.on_update(iid, payload)

    def _process_single(self, task: dict[str, Any]) -> None:
        """Execute a single instruction and persist its response."""
        iid = task["id"]
        self.logger.info("Instruction %s: setting state to working", iid)
        updated = self.storage.update_instruction_state(iid, STATE_WORKING)
        self._notify(iid, {"instruction": updated, "response": None})

        self.logger.info("Instruction %s: invoking CLI utility", iid)
        out_txt, err_txt, dur, ok = run_cli_with_file(task["argument"])
        final_state = STATE_OK if ok else STATE_EXCEPTION
        resp_id = self.storage.get_next_response_id()
        resp_data = {
            "response": out_txt if ok else "",
            "state": final_state,
            "error": "" if ok else err_txt,
            "instruction": iid,
            "cache_hit": DEFAULT_CACHE_HIT,
            "duration": dur,
        }
        saved_resp = self.storage.store_response(resp_id, resp_data)
        final_inst = self.storage.update_instruction_state(iid, final_state)
        self.logger.info(
            "Instruction %s: finished with state %s (duration=%sms)",
            iid,
            final_state,
            dur,
        )
        self._notify(iid, {"instruction": final_inst, "response": saved_resp})

    def process_once(self) -> int:
        """Run one polling cycle and return count of processed tasks."""
        self.logger.info("Polling database for pending/working tasks")
        tasks = self.storage.get_unprocessed_instructions()
        if not tasks:
            self.logger.info("No pending tasks found")
            return ZERO_VAL
        self.logger.info("Found %s task(s) to process", len(tasks))
        for task in tasks:
            if self._stop_event.is_set():
                break
            self._process_single(task)
        return len(tasks)

    def _run_loop(self) -> None:
        """Main worker loop following Variant 18 sequence diagram."""
        self.logger.info(
            "Background worker started (N=%ss)", self.poll_interval
        )
        while not self._stop_event.is_set():
            processed = self.process_once()
            if processed == ZERO_VAL:
                self.logger.info("Sleeping for %s seconds", self.poll_interval)
                self._stop_event.wait(self.poll_interval)
        self.logger.info("Background worker stopped")

    def start(self) -> None:
        """Start background worker thread."""
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        """Signal worker to stop and close log handlers."""
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=DEFAULT_TIMEOUT)
            self._thread = None
        for handler in list(self.logger.handlers):
            handler.close()
            self.logger.removeHandler(handler)
