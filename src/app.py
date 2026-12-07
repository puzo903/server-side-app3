"""
Bottle HTTP API application for Variant 18.

Implements all 11 endpoints with RFC 7617 Basic Authentication and
asynchronous instruction persistence (execution deferred to worker).
"""

import base64
from functools import wraps
import json
from typing import Any, Callable
from bottle import Bottle, request, response
from src.constants import (
    AUTH_HEADER_PREFIX,
    BASIC_REALM,
    DEFAULT_PASSWORD,
    DEFAULT_USERNAME,
    HTTP_OK,
    HTTP_UNAUTHORIZED,
    ONE_VAL,
    STATE_PENDING,
    ZERO_VAL,
)
from src.storage import SqliteStorage


def verify_auth_header(
    auth_header: str, expected_user: str, expected_pwd: str
) -> bool:
    """Validate RFC 7617 HTTP Basic authentication header string."""
    if not auth_header.startswith(AUTH_HEADER_PREFIX):
        return False
    encoded_token = auth_header[len(AUTH_HEADER_PREFIX) :]
    try:
        decoded = base64.b64decode(encoded_token).decode("utf-8")
        user, pwd = decoded.split(":", ONE_VAL)
        return user == expected_user and pwd == expected_pwd
    except Exception:
        return False


def verify_auth(expected_user: str, expected_pwd: str) -> bool:
    """Validate RFC 7617 credentials from Bottle request."""
    auth_header = request.get_header("Authorization", "")
    return verify_auth_header(auth_header, expected_user, expected_pwd)


def make_json_response(data: Any, status_code: int = HTTP_OK) -> str:
    """Format JSON payload and set response headers."""
    response.status = status_code
    response.content_type = "application/json"
    return json.dumps(data, ensure_ascii=False)


def build_auth_decorator(user: str, pwd: str) -> Callable:
    """Build authorization decorator for routes."""

    def decorator(handler: Callable) -> Callable:
        @wraps(handler)
        def wrapper(*args, **kwargs):
            if not verify_auth(user, pwd):
                response.status = HTTP_UNAUTHORIZED
                realm_hdr = f'Basic realm="{BASIC_REALM}"'
                response.set_header("WWW-Authenticate", realm_hdr)
                return make_json_response(
                    {"error": "Unauthorized"}, HTTP_UNAUTHORIZED
                )
            return handler(*args, **kwargs)

        return wrapper

    return decorator


def register_member_routes(
    app: Bottle, db: SqliteStorage, auth_dec: Callable
) -> None:
    """Register Member endpoints (routes 1.1 - 1.4)."""

    @app.route("/public/api/v2/member/store/<uid:int>", method="PUT")
    @auth_dec
    def handle_store_member(uid: int) -> str:
        payload = request.json or {}
        ip_val = payload.get("ip", "")
        ua_val = payload.get("user_agent", "")
        res = db.store_member(uid, ip_val, ua_val)
        return make_json_response(res)

    @app.route("/public/api/v2/member/show", method="GET")
    @auth_dec
    def handle_show_member() -> str:
        params = dict(request.query.decode())
        res = db.find_members(params) if params else db.show_members()
        return make_json_response(res)

    @app.route("/public/api/v2/member/find", method="GET")
    @auth_dec
    def handle_find_member() -> str:
        params = dict(request.query.decode())
        res = db.find_members(params)
        return make_json_response(res)

    @app.route("/public/api/v2/member/correct/<uid:int>", method="PATCH")
    @auth_dec
    def handle_correct_member(uid: int) -> str:
        payload = request.json or {}
        res = db.correct_member(uid, payload)
        return make_json_response(res)


def register_instruction_routes(
    app: Bottle, db: SqliteStorage, auth_dec: Callable
) -> None:
    """Register Instruction endpoints (routes 2.1 - 2.4)."""

    @app.route("/public/api/v2/instruction/store/<uid:int>", method="PUT")
    @auth_dec
    def handle_store_instruction(uid: int) -> str:
        payload = request.json or {}
        arg_val = payload.get("argument", "")
        mem_val = int(payload.get("member", ZERO_VAL))
        desc_val = payload.get("description", "")
        state_val = payload.get("state", STATE_PENDING)
        inst = db.store_instruction(uid, arg_val, mem_val, desc_val, state_val)
        return make_json_response(inst)

    @app.route("/public/api/v2/instruction/show/<member:int>", method="GET")
    @auth_dec
    def handle_show_instruction(member: int) -> str:
        res = db.show_instructions_by_member(member)
        return make_json_response(res)

    @app.route("/public/api/v2/instruction/find", method="GET")
    @auth_dec
    def handle_find_instruction() -> str:
        params = dict(request.query.decode())
        res = db.find_instructions(params)
        return make_json_response(res)

    @app.route("/public/api/v2/instruction/correct/<uid:int>", method="PATCH")
    @auth_dec
    def handle_correct_instruction(uid: int) -> str:
        payload = request.json or {}
        res = db.correct_instruction(uid, payload)
        return make_json_response(res)


def register_response_and_report_routes(
    app: Bottle, db: SqliteStorage, auth_dec: Callable
) -> None:
    """Register Response and Report endpoints (routes 3.1 - 4.1)."""

    @app.route("/public/api/v2/response/show/<instruction:int>", method="GET")
    @auth_dec
    def handle_show_response(instruction: int) -> str:
        res = db.show_responses_by_instruction(instruction)
        return make_json_response(res)

    @app.route("/public/api/v2/response/find", method="GET")
    @auth_dec
    def handle_find_response() -> str:
        params = dict(request.query.decode())
        res = db.find_responses(params)
        return make_json_response(res)

    @app.route("/public/api/v2/report/show", method="GET")
    @auth_dec
    def handle_show_report() -> str:
        report_data = db.get_report()
        return make_json_response(report_data)


def create_app(
    storage: SqliteStorage | None = None,
    username: str = DEFAULT_USERNAME,
    password: str = DEFAULT_PASSWORD,
) -> Bottle:
    """Construct and configure Bottle web application instance."""
    app = Bottle()
    db = storage if storage is not None else SqliteStorage()
    auth_decorator = build_auth_decorator(username, password)
    register_member_routes(app, db, auth_decorator)
    register_instruction_routes(app, db, auth_decorator)
    register_response_and_report_routes(app, db, auth_decorator)
    return app
