"""
Procedural Model-Based Testing (MBT) for Variant 18 HTTP + WebSocket API.

Verifies all 11 REST endpoints, asynchronous BackgroundWorker execution,
WebSocket updates, Response invariants, and Formula 18 Report consistency
using Hypothesis RuleBasedStateMachine.
"""

import io
import os
import runpy
import tempfile
import threading
import urllib.error
import warnings
from unittest.mock import patch
import pytest
from hypothesis import settings
from hypothesis.stateful import (
    Bundle,
    RuleBasedStateMachine,
    invariant,
    rule,
    run_state_machine_as_test,
)
from hypothesis.strategies import integers, sampled_from, text
from src.cli import run_cli
from src.client import ApiClient
from src.constants import (
    AUDIO_MAX_CHANNELS,
    AUDIO_MAX_SAMPLE_RATE,
    AUDIO_MIN_CHANNELS,
    AUDIO_MIN_SAMPLE_RATE,
    DEFAULT_PASSWORD,
    DEFAULT_USERNAME,
    EXIT_FAILURE,
    EXIT_SUCCESS,
    HTTP_OK,
    HTTP_UNAUTHORIZED,
    MP3_MAX_BITRATE_KBPS,
    MP3_MIN_BITRATE_KBPS,
    ONE_VAL,
    STATE_EXCEPTION,
    STATE_OK,
    STATE_PENDING,
    TWO_VAL,
    ZERO_VAL,
)
from src.server import build_runtime_config, create_runtime_server
from src.server import parse_cli_args

MAX_TEST_EXAMPLES = 15
STATEFUL_STEP_COUNT = 20
TEST_PORT_AUTO = 0
TEST_POLL_SEC = 0.02
SAMPLE_RATES = [8000, 11025, 16000, 22050, 32000, 44100, 48000]
CUSTOM_TEST_PORT = 8080

settings.register_profile(
    "ci",
    max_examples=MAX_TEST_EXAMPLES,
    stateful_step_count=STATEFUL_STEP_COUNT,
    deadline=None,
)
settings.load_profile("ci")


class StateModel(RuleBasedStateMachine):
    """
    State machine verifying Variant 18 HTTP+WS API against in-memory model.

    Tracks members, instructions, asynchronous responses, and Formula 18
    report state without hardcoded literals.
    """

    members = Bundle("members")
    instructions = Bundle("instructions")

    def __init__(self) -> None:
        """Initialize temporary DB, worker, HTTP+WS server, and model."""
        super().__init__()
        self._tmp_dir = tempfile.TemporaryDirectory()
        cfg = {
            "host": "127.0.0.1",
            "port": TEST_PORT_AUTO,
            "username": DEFAULT_USERNAME,
            "password": DEFAULT_PASSWORD,
            "db_path": os.path.join(self._tmp_dir.name, "mbt.db"),
            "poll_interval_seconds": TEST_POLL_SEC,
            "log_file": os.path.join(self._tmp_dir.name, "journal.log"),
        }
        self.server, self.worker, self.storage = create_runtime_server(cfg)
        port = self.server.server_address[ONE_VAL]
        self._srv_thread = threading.Thread(
            target=self.server.serve_forever, daemon=True
        )
        self._srv_thread.start()
        self.worker.start()
        self.client = ApiClient(
            base_url=f"http://127.0.0.1:{port}",
            username=DEFAULT_USERNAME,
            password=DEFAULT_PASSWORD,
        )
        self.model_members: dict[int, dict] = {}
        self.model_instructions: dict[int, dict] = {}
        self.model_responses: dict[int, list[dict]] = {}

    @rule(
        target=members,
        uid=integers(min_value=1, max_value=1000),
        ip=text(min_size=1, max_size=15),
        user_agent=text(min_size=1, max_size=20),
    )
    def store_member(self, uid: int, ip: str, user_agent: str) -> int:
        """Procedurally store member entity (PUT 1.1)."""
        payload = {"ip": ip, "user_agent": user_agent}
        self.client.store_member(uid, payload)
        self.model_members[uid] = {
            "id": uid,
            "ip": ip,
            "user_agent": user_agent,
        }
        return uid

    @rule(uid=members, new_ip=text(min_size=1, max_size=15))
    def correct_member(self, uid: int, new_ip: str) -> None:
        """Procedurally update member details (PATCH 1.4)."""
        self.client.correct_member(uid, {"ip": new_ip})
        if uid in self.model_members:
            self.model_members[uid]["ip"] = new_ip

    @rule(uid=members)
    def find_member(self, uid: int) -> None:
        """Procedurally find member by query (GET 1.3)."""
        found = self.client.find_member({"id": uid})
        assert isinstance(found, list)
        if uid in self.model_members:
            assert len(found) >= ONE_VAL

    @rule(
        target=instructions,
        iid=integers(min_value=1, max_value=1000),
        member_id=members,
        s_rate=sampled_from(SAMPLE_RATES),
        chan=sampled_from([AUDIO_MIN_CHANNELS, AUDIO_MAX_CHANNELS]),
        description=text(min_size=1, max_size=20),
    )
    def store_instruction_async(
        self,
        iid: int,
        member_id: int,
        s_rate: int,
        chan: int,
        description: str,
    ) -> int:
        """Procedurally queue instruction and await WS completion."""
        arg = f'{{"sample_rate": {s_rate}, "channels": {chan}}}'
        payload = {
            "argument": arg,
            "member": member_id,
            "description": description,
            "state": STATE_PENDING,
        }
        res = self.client.execute_instruction_async(iid, payload)
        inst_data = res["instruction"]
        resp_data = res["response"]
        assert inst_data["state"] in (STATE_OK, STATE_EXCEPTION)
        assert resp_data is not None
        self.model_instructions[iid] = {
            "id": iid,
            "argument": arg,
            "member": member_id,
            "description": description,
            "state": inst_data["state"],
        }
        self.model_responses.setdefault(iid, []).append(resp_data)
        return iid

    @rule(iid=instructions, new_desc=text(min_size=1, max_size=20))
    def correct_instruction(self, iid: int, new_desc: str) -> None:
        """Procedurally update instruction description (PATCH 2.4)."""
        self.client.correct_instruction(iid, {"description": new_desc})
        if iid in self.model_instructions:
            self.model_instructions[iid]["description"] = new_desc

    @rule(member_id=members)
    def show_instruction(self, member_id: int) -> None:
        """Procedurally fetch instructions belonging to member (GET 2.2)."""
        res = self.client.show_instruction(member_id)
        assert isinstance(res, list)

    @rule(member_id=members)
    def find_instruction(self, member_id: int) -> None:
        """Procedurally search instructions by query (GET 2.3)."""
        res = self.client.find_instruction({"member": member_id})
        assert isinstance(res, list)

    @rule(iid=instructions)
    def show_response(self, iid: int) -> None:
        """Procedurally retrieve response linked to instruction (GET 3.1)."""
        res = self.client.show_response(iid)
        assert isinstance(res, list)
        assert len(res) >= ONE_VAL

    @rule(iid=instructions)
    def find_response(self, iid: int) -> None:
        """Procedurally search response by instruction query (GET 3.2)."""
        res = self.client.find_response({"instruction": iid})
        assert isinstance(res, list)

    @rule()
    def show_report(self) -> None:
        """Procedurally verify Formula 18 report against model state."""
        rep = self.client.show_report()
        assert isinstance(rep, list)
        expected_rows = []
        for iid, responses in self.model_responses.items():
            inst = self.model_instructions.get(iid)
            desc = inst["description"] if inst is not None else None
            for resp in responses:
                expected_rows.append(
                    (desc, resp["cache_hit"], resp["response"])
                )
        actual_rows = [
            (r["description"], r["cache_hit"], r["response"]) for r in rep
        ]
        assert sorted(actual_rows, key=str) == sorted(expected_rows, key=str)

    @rule(
        bad_user=text(min_size=1, max_size=10),
        bad_pwd=text(min_size=1, max_size=10),
    )
    def verify_auth_failure(self, bad_user: str, bad_pwd: str) -> None:
        """Procedurally test RFC 7617 401 Unauthorized handling."""
        if bad_user == DEFAULT_USERNAME and bad_pwd == DEFAULT_PASSWORD:
            return
        unauth_client = ApiClient(
            base_url=self.client.base_url,
            username=bad_user,
            password=bad_pwd,
        )
        res = unauth_client.show_member()
        assert unauth_client.last_status == HTTP_UNAUTHORIZED
        assert "error" in res

    @rule(
        non_id=integers(min_value=50000, max_value=99999),
        val=text(min_size=1, max_size=10),
    )
    def verify_correct_nonexistent(self, non_id: int, val: str) -> None:
        """Procedurally test empty response on non-existent entities."""
        res_m = self.client.correct_member(non_id, {"ip": val})
        assert self.client.last_status == HTTP_OK
        assert res_m == {}
        res_i = self.client.correct_instruction(non_id, {"argument": val})
        assert self.client.last_status == HTTP_OK
        assert res_i == {}

    @rule(
        s_rate=integers(
            min_value=AUDIO_MIN_SAMPLE_RATE,
            max_value=AUDIO_MAX_SAMPLE_RATE,
        ),
        chan=integers(
            min_value=AUDIO_MIN_CHANNELS,
            max_value=AUDIO_MAX_CHANNELS,
        ),
        b_rate=integers(
            min_value=MP3_MIN_BITRATE_KBPS,
            max_value=MP3_MAX_BITRATE_KBPS,
        ),
        dur=integers(min_value=1, max_value=10),
    )
    def verify_cli_computation(
        self, s_rate: int, chan: int, b_rate: int, dur: int
    ) -> None:
        """Procedurally test CLI tool with valid generated audio params."""
        arg = (
            f'{{"sample_rate": {s_rate}, "channels": {chan}, '
            f'"bitrate_kbps": {b_rate}, "duration_sec": {dur}}}'
        )
        assert run_cli(["src.cli", arg]) == EXIT_SUCCESS

    @rule(bad_rate=integers(min_value=1, max_value=7999))
    def verify_cli_boundary_failure(self, bad_rate: int) -> None:
        """Procedurally test CLI parameter boundary failure."""
        arg = f'{{"sample_rate": {bad_rate}}}'
        assert run_cli(["src.cli", arg]) == EXIT_FAILURE

    @invariant()
    def check_members(self) -> None:
        """Invariant: API members reflect in-memory model."""
        actual = self.client.show_member()
        actual_dict = {
            m["id"]: {k: m[k] for k in ["id", "ip", "user_agent"]}
            for m in actual
        }
        expected_dict = {
            uid: {k: m[k] for k in ["id", "ip", "user_agent"]}
            for uid, m in self.model_members.items()
        }
        assert actual_dict == expected_dict

    @invariant()
    def check_instructions(self) -> None:
        """Invariant: API instructions per member reflect in-memory model."""
        fields = ["id", "argument", "member", "description", "state"]
        for member_id in self.model_members:
            actual = self.client.show_instruction(member_id)
            actual_dict = {i["id"]: {k: i[k] for k in fields} for i in actual}
            expected_dict = {
                iid: {k: i[k] for k in fields}
                for iid, i in self.model_instructions.items()
                if i["member"] == member_id
            }
            assert actual_dict == expected_dict

    @invariant()
    def check_responses(self) -> None:
        """Invariant: API responses per instruction reflect in-memory model."""
        for iid, expected_list in self.model_responses.items():
            actual = self.client.show_response(iid)
            assert len(actual) == len(expected_list)
            for act, exp in zip(actual, expected_list):
                assert act["response"] == exp["response"]
                assert act["state"] == exp["state"]

    def teardown(self) -> None:
        """Stop worker and server, then clean up temporary storage."""
        self.worker.stop()
        self.server.shutdown()
        self.server.server_close()
        self.storage.close()
        self._srv_thread.join(timeout=TWO_VAL)
        self._tmp_dir.cleanup()
        self.model_members.clear()
        self.model_instructions.clear()
        self.model_responses.clear()


def test_model() -> None:
    """Execute Hypothesis state machine test suite."""
    run_state_machine_as_test(StateModel)


def test_cli_main_entry() -> None:
    """Verify CLI __main__ entrypoint behavior."""
    with warnings.catch_warnings(), patch("sys.argv", ["src.cli"]):
        warnings.simplefilter("ignore", RuntimeWarning)
        with pytest.raises(SystemExit):
            runpy.run_module("src.cli", run_name="__main__")


def test_server_options() -> None:
    """Verify server CLI argument parsing and config builder."""
    args = [
        "--username",
        "tester",
        "--password",
        "pass123",
        "--port",
        str(CUSTOM_TEST_PORT),
    ]
    parsed = parse_cli_args(args)
    cfg = build_runtime_config(parsed)
    assert cfg["username"] == "tester"
    assert cfg["password"] == "pass123"
    assert cfg["port"] == CUSTOM_TEST_PORT


def test_http_client_transport_mock() -> None:
    """Verify HTTP transport path and error handling in ApiClient."""
    client = ApiClient(base_url="http://127.0.0.1:8000")
    mock_resp = io.BytesIO(b'{"status": "ok"}')
    mock_resp.status = HTTP_OK
    with patch("urllib.request.urlopen", return_value=mock_resp):
        data = client.request("GET", "/test", query={"q": "val"})
        assert data == {"status": "ok"}

    err = urllib.error.HTTPError(
        "http://127.0.0.1:8000",
        HTTP_UNAUTHORIZED,
        "Error",
        {},
        io.BytesIO(b'{"error": "fail"}'),
    )
    with patch("urllib.request.urlopen", side_effect=err):
        res = client.request("GET", "/error")
        assert res == {"error": "fail"}
        assert client.last_status == HTTP_UNAUTHORIZED


if __name__ == "__main__":
    run_state_machine_as_test(StateModel)
