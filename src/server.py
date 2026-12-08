"""
Server launcher for Variant 18 Bottle web application, worker, and WebSocket.

Loads configuration from JSON config file, starts the background worker
with poll interval N, and launches the combined HTTP + WebSocket server.
"""

import argparse
import json
import os
import sys
from typing import Any
from src.app import create_app
from src.constants import (
    DEFAULT_CONFIG_PATH,
    DEFAULT_DB_PATH,
    DEFAULT_LOG_FILE,
    DEFAULT_PASSWORD,
    DEFAULT_POLL_INTERVAL,
    DEFAULT_SERVER_HOST,
    DEFAULT_SERVER_PORT,
    DEFAULT_USERNAME,
    ONE_VAL,
)
from src.storage import SqliteStorage
from src.worker import BackgroundWorker
from src.ws import WsBroadcaster, WsgiWebSocketServer


def load_config(config_path: str) -> dict[str, Any]:
    """Load application configuration from JSON file with defaults."""
    defaults: dict[str, Any] = {
        "host": DEFAULT_SERVER_HOST,
        "port": DEFAULT_SERVER_PORT,
        "username": DEFAULT_USERNAME,
        "password": DEFAULT_PASSWORD,
        "db_path": DEFAULT_DB_PATH,
        "poll_interval_seconds": DEFAULT_POLL_INTERVAL,
        "log_file": DEFAULT_LOG_FILE,
    }
    if os.path.isfile(config_path):
        with open(config_path, "r", encoding="utf-8") as cfg_file:
            loaded = json.load(cfg_file)
            defaults.update(loaded)
    return defaults


def parse_cli_args(args: list[str]) -> argparse.Namespace:
    """Parse configuration parameters from command line arguments."""
    parser = argparse.ArgumentParser(
        description="Launch Variant 18 HTTP + WebSocket API Server"
    )
    parser.add_argument(
        "-c",
        "--config",
        default=DEFAULT_CONFIG_PATH,
        help="Path to JSON configuration file",
    )
    parser.add_argument("-u", "--username", default=None, help="Username")
    parser.add_argument("-p", "--password", default=None, help="Password")
    parser.add_argument("--host", default=None, help="Host address")
    parser.add_argument("--port", type=int, default=None, help="Port number")
    parser.add_argument("--db-path", default=None, help="SQLite DB path")
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=None,
        help="Worker poll interval N in seconds",
    )
    return parser.parse_args(args)


def build_runtime_config(cli_args: argparse.Namespace) -> dict[str, Any]:
    """Merge config file values with CLI overrides."""
    cfg = load_config(cli_args.config)
    overrides = {
        "username": cli_args.username,
        "password": cli_args.password,
        "host": cli_args.host,
        "port": cli_args.port,
        "db_path": cli_args.db_path,
        "poll_interval_seconds": cli_args.poll_interval,
    }
    for key, val in overrides.items():
        if val is not None:
            cfg[key] = val
    return cfg


def create_runtime_server(
    cfg: dict[str, Any],
) -> tuple[WsgiWebSocketServer, BackgroundWorker, SqliteStorage]:
    """Construct storage, broadcaster, worker, and HTTP+WS server."""
    storage = SqliteStorage(cfg["db_path"])
    broadcaster = WsBroadcaster()
    worker = BackgroundWorker(
        storage=storage,
        poll_interval=float(cfg["poll_interval_seconds"]),
        log_path=cfg["log_file"],
        on_update=broadcaster.publish,
    )
    app = create_app(
        storage=storage,
        username=cfg["username"],
        password=cfg["password"],
    )
    server = WsgiWebSocketServer(
        (cfg["host"], int(cfg["port"])),
        app,
        storage,
        broadcaster,
    )
    server.set_credentials(cfg["username"], cfg["password"])
    return server, worker, storage


def run_server(args: list[str] | None = None) -> None:
    """Initialize components and run server until interrupted."""
    cli_args = parse_cli_args(args if args is not None else sys.argv[ONE_VAL:])
    cfg = build_runtime_config(cli_args)
    server, worker, storage = create_runtime_server(cfg)
    host, port = server.server_address
    print(f"Listening on http://{host}:{port}/", flush=True)
    print(f"SQLite storage: {cfg['db_path']}", flush=True)
    print("Hit Ctrl-C to quit.", flush=True)
    worker.start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down server...", flush=True)
    finally:
        worker.stop()
        server.server_close()
        storage.close()


if __name__ == "__main__":
    run_server()
