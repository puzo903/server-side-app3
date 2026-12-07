"""
Integration tests for Variant 18 asynchronous HTTP + WebSocket API.

Covers all 11 REST endpoints, asynchronous BackgroundWorker execution,
journal.log recording, RFC 6455 WebSocket status updates via ApiClient,
and 3+ input data examples.
"""

from contextlib import contextmanager
import json
import os
import tempfile
import threading
from typing import Iterator
from src.cli import run_cli
from src.client import ApiClient
from src.constants import (
    DEFAULT_PASSWORD,
    DEFAULT_USERNAME,
    EXIT_FAILURE,
    EXIT_SUCCESS,
    HTTP_UNAUTHORIZED,
    ONE_VAL,
    STATE_EXCEPTION,
    STATE_OK,
    THREE_VAL,
    TWO_VAL,
    ZERO_VAL,
)
from src.server import build_runtime_config, create_runtime_server
from src.server import parse_cli_args
from src.ws import (
    compute_accept_key,
    encode_close_frame,
    encode_frame,
    ws_connect_and_wait,
)

TEST_PORT_AUTO = 0
CUSTOM_TEST_PORT = 9000
TEST_POLL_SEC = 0.05
MEMBER_ID = 1
INST_JSON_ID = 101
INST_KV_ID = 102
INST_SPACE_ID = 103
INST_ERR_ID = 104
INST_DIRECT_ID = 105
NONEXISTENT_ID = 9999


@contextmanager
def running_test_env() -> Iterator[tuple[ApiClient, str, int, str]]:
    """Start temporary DB, BackgroundWorker, and HTTP+WS server."""
    with tempfile.TemporaryDirectory() as tmp_dir:
        db_path = os.path.join(tmp_dir, "test.db")
        log_path = os.path.join(tmp_dir, "journal.log")
        cfg = {
            "host": "127.0.0.1",
            "port": TEST_PORT_AUTO,
            "username": DEFAULT_USERNAME,
            "password": DEFAULT_PASSWORD,
            "db_path": db_path,
            "poll_interval_seconds": TEST_POLL_SEC,
            "log_file": log_path,
        }
        server, worker, storage = create_runtime_server(cfg)
        port = server.server_address[ONE_VAL]
        base_url = f"http://127.0.0.1:{port}"
        srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
        srv_thread.start()
        worker.start()
        client = ApiClient(
            base_url=base_url,
            username=DEFAULT_USERNAME,
            password=DEFAULT_PASSWORD,
        )
        client.store_member(
            MEMBER_ID, {"ip": "127.0.0.1", "user_agent": "pytest-agent"}
        )
        try:
            yield client, log_path, port, storage
        finally:
            worker.stop()
            server.shutdown()
            server.server_close()
            storage.close()
            srv_thread.join(timeout=TWO_VAL)


def test_async_three_valid_examples() -> None:
    """Verify 3 valid input examples executed asynchronously via WS."""
    json_arg = '{"sample_rate": 44100, "channels": 2, "bitrate_kbps": 128}'
    with running_test_env() as (client, log_path, _, _):
        res1 = client.execute_instruction_async(
            INST_JSON_ID,
            {"argument": json_arg, "member": MEMBER_ID, "description": "ex1"},
        )
        assert res1["instruction"]["state"] == STATE_OK
        parsed1 = json.loads(res1["response"]["response"])
        assert parsed1["channel_mode"] == "STEREO"
        res2 = client.execute_instruction_async(
            INST_KV_ID,
            {
                "argument": "sample_rate: 48000\nchannels: 1",
                "member": MEMBER_ID,
                "description": "ex2",
            },
        )
        assert res2["instruction"]["state"] == STATE_OK
        res3 = client.execute_instruction_async(
            INST_SPACE_ID,
            {
                "argument": "22050 2 96 3.0",
                "member": MEMBER_ID,
                "description": "ex3",
            },
        )
        assert res3["instruction"]["state"] == STATE_OK
        with open(log_path, "r", encoding="utf-8") as log_f:
            assert "finished with state ok" in log_f.read()


def test_async_error_and_journal() -> None:
    """Verify exception handling and journal logging for invalid input."""
    with running_test_env() as (client, log_path, _, _):
        res_err = client.execute_instruction_async(
            INST_ERR_ID,
            {
                "argument": '{"sample_rate": 100}',
                "member": MEMBER_ID,
                "description": "invalid-rate",
            },
        )
        assert res_err["instruction"]["state"] == STATE_EXCEPTION
        assert len(res_err["response"]["error"]) > ZERO_VAL
        with open(log_path, "r", encoding="utf-8") as log_f:
            log_text = log_f.read()
        assert "setting state to working" in log_text
        assert "finished with state exception" in log_text


def test_rest_endpoints_and_report() -> None:
    """Verify all 11 REST endpoints over live HTTP."""
    with running_test_env() as (client, _, _, _):
        assert len(client.show_member()) == ONE_VAL
        assert client.find_member({"id": MEMBER_ID})[ZERO_VAL]["ip"] == (
            "127.0.0.1"
        )
        patched_m = client.correct_member(MEMBER_ID, {"ip": "10.0.0.2"})
        assert patched_m["ip"] == "10.0.0.2"
        client.execute_instruction_async(
            INST_DIRECT_ID,
            {
                "argument": '{"sample_rate": 44100}',
                "member": MEMBER_ID,
                "description": "report-task",
            },
        )
        assert len(client.show_instruction(MEMBER_ID)) == ONE_VAL
        assert len(client.find_instruction({"id": INST_DIRECT_ID})) == ONE_VAL
        patched_i = client.correct_instruction(
            INST_DIRECT_ID, {"description": "updated-desc"}
        )
        assert patched_i["description"] == "updated-desc"
        assert len(client.show_response(INST_DIRECT_ID)) == ONE_VAL
        assert len(client.find_response({"instruction": INST_DIRECT_ID})) == (
            ONE_VAL
        )
        report = client.show_report()
        assert report[ZERO_VAL]["description"] == "updated-desc"


def test_auth_and_error_paths() -> None:
    """Verify HTTP 401 and WebSocket error handling."""
    with running_test_env() as (client, _, port, _):
        bad_client = ApiClient(
            base_url=client.base_url, username="wrong", password="bad"
        )
        res = bad_client.show_member()
        assert bad_client.last_status == HTTP_UNAUTHORIZED
        assert "error" in res
        try:
            ws_connect_and_wait(
                "127.0.0.1",
                port,
                "/public/api/v2/ws/instruction/1",
                "Basic invalid",
            )
            raised = False
        except ConnectionError:
            raised = True
        assert raised


def test_cli_ws_helpers_and_config() -> None:
    """Verify CLI formats, frame helpers, and config parsing."""
    assert run_cli([]) == EXIT_FAILURE
    assert run_cli(["src.cli", '{"sample_rate": 44100}']) == EXIT_SUCCESS
    assert run_cli(["src.cli", '{"sample_rate": 100}']) == EXIT_FAILURE
    accept = compute_accept_key("dGhlIHNhbXBsZSBub25jZQ==")
    assert accept == "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
    assert len(encode_frame("hi", mask=True)) > TWO_VAL
    assert len(encode_frame("a" * 200)) > THREE_VAL
    assert len(encode_close_frame()) == TWO_VAL
    args = parse_cli_args(["--port", "9000", "--poll-interval", "3"])
    cfg = build_runtime_config(args)
    assert cfg["port"] == CUSTOM_TEST_PORT
    with running_test_env() as (_, _, _, storage):
        assert storage.correct_member(NONEXISTENT_ID, {}) == {}
        assert storage.correct_instruction(NONEXISTENT_ID, {}) == {}
