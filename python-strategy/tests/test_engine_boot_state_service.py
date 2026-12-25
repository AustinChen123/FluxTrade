from __future__ import annotations

import json
import socketserver
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from threading import Event, Thread
from time import monotonic
from unittest.mock import MagicMock, call, patch

import pytest
from redis.backoff import NoBackoff
from redis.retry import Retry
from sqlalchemy.orm import Session

from src.core.engine_boot_state_service import EngineBootStateService
from src.core.ops_safety import OpsSafetyService
from src.core.redis_factory import create_redis_client


SYSTEM_KEY = "fluxtrade:live:system:state"
BOOT_KEY = "fluxtrade:live:system:engine_boot_state"
BOOT_ID = "boot-current"


def _service(
    *,
    db_state: object = "OK",
    redis_state: object = "OK",
    db_boot: object = None,
    redis_boot: object = None,
) -> tuple[EngineBootStateService, MagicMock, MagicMock, MagicMock]:
    ops_safety = MagicMock()
    ops_safety._latest_state_payload.return_value = {"state": db_state}
    ops_safety.latest_engine_boot_state.return_value = db_boot
    redis = MagicMock()
    values = {SYSTEM_KEY: redis_state, BOOT_KEY: redis_boot}
    redis.get.side_effect = lambda key: values[key]
    logger = MagicMock()
    service = EngineBootStateService(
        ops_safety=ops_safety,
        redis_client=redis,
        startup_redis_factory=MagicMock(return_value=redis),
        system_state_key=SYSTEM_KEY,
        system_boot_state_key=BOOT_KEY,
        boot_id=BOOT_ID,
        logger=logger,
    )
    return service, ops_safety, redis, logger


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, None),
        (b"not-json", None),
        (json.dumps([]), None),
        (json.dumps({"state": "OTHER", "boot_id": "old"}), None),
        (json.dumps({"state": "CLEAN", "boot_id": 7}), None),
        (
            json.dumps({"state": "CLEAN", "boot_id": "old"}),
            {"state": "CLEAN", "boot_id": "old"},
        ),
        (
            json.dumps({"state": "UNCLEAN", "boot_id": "old"}).encode(),
            {"state": "UNCLEAN", "boot_id": "old"},
        ),
    ],
)
def test_decode_boot_state_accepts_only_exact_supported_payloads(
    value: object,
    expected: dict[str, str] | None,
) -> None:
    assert EngineBootStateService.decode_boot_state(value) == expected


@pytest.mark.parametrize(
    (
        "db_state",
        "redis_state",
        "db_boot",
        "redis_boot",
        "locked",
        "lock_cause",
        "auto_recovery_allowed",
    ),
    [
        (
            "OK",
            "OK",
            {"state": "CLEAN", "boot_id": "old"},
            {"state": "CLEAN", "boot_id": "old"},
            False,
            None,
            False,
        ),
        (
            "OK",
            "OK",
            {"state": "UNCLEAN", "boot_id": "old"},
            {"state": "UNCLEAN", "boot_id": "old"},
            True,
            "unclean_boot",
            True,
        ),
        (
            "LOCKDOWN",
            "OK",
            {"state": "CLEAN", "boot_id": "old"},
            {"state": "CLEAN", "boot_id": "old"},
            True,
            "unsourced_lockdown",
            False,
        ),
        (
            "OK",
            "LOCKDOWN",
            {"state": "CLEAN", "boot_id": "old"},
            {"state": "CLEAN", "boot_id": "old"},
            True,
            "unsourced_lockdown",
            False,
        ),
        (
            None,
            "OK",
            {"state": "CLEAN", "boot_id": "old"},
            {"state": "CLEAN", "boot_id": "old"},
            True,
            "state_verification_failed",
            False,
        ),
        (
            "OK",
            "OK",
            None,
            None,
            True,
            "state_verification_failed",
            False,
        ),
        (
            "OK",
            "OK",
            {"state": "CLEAN", "boot_id": "old-a"},
            {"state": "CLEAN", "boot_id": "old-b"},
            True,
            "state_verification_failed",
            False,
        ),
    ],
)
def test_assessment_preserves_fail_closed_state_matrix(
    db_state: str | None,
    redis_state: str | None,
    db_boot: dict[str, str] | None,
    redis_boot: dict[str, str] | None,
    locked: bool,
    lock_cause: str | None,
    auto_recovery_allowed: bool,
) -> None:
    service, ops_safety, redis, _logger = _service(
        db_state=db_state,
        redis_state=redis_state,
        db_boot=db_boot,
        redis_boot=None if redis_boot is None else json.dumps(redis_boot),
    )

    assessment = service.assess_startup()

    assert assessment.locked is locked
    assert assessment.lock_cause == lock_cause
    assert assessment.auto_recovery_allowed is auto_recovery_allowed
    assert assessment.db_state == db_state
    assert assessment.redis_state == redis_state
    assert assessment.db_boot == db_boot
    assert assessment.redis_boot == redis_boot
    ops_safety.persist_engine_boot_state.assert_called_once_with(
        "UNCLEAN",
        boot_id=BOOT_ID,
    )
    redis.set.assert_called_once_with(
        BOOT_KEY,
        '{"state":"UNCLEAN","boot_id":"boot-current"}',
    )


def test_read_failure_still_marks_unclean_and_returns_locked_assessment() -> None:
    service, ops_safety, redis, logger = _service()
    failure = ConnectionError("state stores unavailable")
    ops_safety._latest_state_payload.side_effect = failure

    assessment = service.assess_startup()

    assert assessment.locked is True
    assert assessment.lock_cause == "state_verification_failed"
    assert assessment.auto_recovery_allowed is False
    assert assessment.read_failed is True
    assert assessment.db_state is None
    assert assessment.redis_state == "OK"
    ops_safety.persist_engine_boot_state.assert_called_once_with(
        "UNCLEAN",
        boot_id=BOOT_ID,
    )
    redis.set.assert_called_once()
    logger.critical.assert_called_once()
    assert logger.critical.call_args.args[-1] is failure


@pytest.mark.parametrize(
    ("db_succeeds", "redis_succeeds", "expected"),
    [
        (True, True, True),
        (True, False, True),
        (False, True, True),
        (False, False, False),
    ],
)
def test_boot_marker_persistence_keeps_existing_best_effort_contract(
    db_succeeds: bool,
    redis_succeeds: bool,
    expected: bool,
) -> None:
    service, ops_safety, redis, logger = _service()
    db_failure = RuntimeError("database unavailable")
    redis_failure = RuntimeError("redis unavailable")
    if not db_succeeds:
        ops_safety.persist_engine_boot_state.side_effect = db_failure
    if not redis_succeeds:
        redis.set.side_effect = redis_failure

    assert service.persist("CLEAN") is expected

    ops_safety.persist_engine_boot_state.assert_called_once_with(
        "CLEAN",
        boot_id=BOOT_ID,
    )
    redis.set.assert_called_once_with(
        BOOT_KEY,
        '{"state":"CLEAN","boot_id":"boot-current"}',
    )
    if db_succeeds:
        assert not any(
            call.args == ("Failed to persist engine boot state to database",)
            for call in logger.exception.call_args_list
        )
    if redis_succeeds:
        assert not any(
            call.args == ("Failed to persist engine boot state to Redis",)
            for call in logger.exception.call_args_list
        )


@pytest.mark.parametrize(
    "phase,expected",
    [
        ("db_state", ["db_state", "write", "redis_state", "redis_record"]),
        ("redis_state", ["db_state", "redis_state", "write"]),
        ("db_marker", ["db_state", "redis_state", "db_marker", "write"]),
        ("redis_marker", ["db_state", "redis_state", "db_marker", "redis_marker", "write"]),
    ],
)
def test_timeout_alert_before_write(phase, expected):
    service, ops, shared, logger = _service()
    reader = MagicMock()
    factory = MagicMock(return_value=reader)
    service._startup_redis_factory = factory
    events = []
    waiting, release = Event(), Event()
    marker = {"state": "UNCLEAN", "boot_id": "previous"}

    def read(name, result):
        events.append(name)
        if name == phase:
            raise TimeoutError(phase)
        return result

    def write(*args, **kwargs):
        events.append("write")
        waiting.set()
        release.wait(5)

    ops._latest_state_payload.side_effect = lambda *a, **kw: read("db_state", {"state": "OK"})
    ops.latest_engine_boot_state.side_effect = lambda **kw: read("db_marker", marker)
    replies = {
        SYSTEM_KEY: ("redis_state", "OK"),
        f"{SYSTEM_KEY}:record": ("redis_record", None),
    }
    reader.get.side_effect = lambda key: read(
        *replies.get(key, ("redis_marker", json.dumps(marker)))
    )
    ops.persist_engine_boot_state.side_effect = write
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(service.assess_startup)
        try:
            assert waiting.wait(2)
            assert not future.done()
            logger.critical.assert_called_once()
            fmt, *args = logger.critical.call_args.args
            message = fmt % tuple(args)
            assert "P0 startup LOCKDOWN" in message
            assert "provenance=state_verification_failed" in message
            assert f"phase={phase} error={phase}" in message
        finally:
            release.set()
        result = future.result(5)
    assert events == expected
    assert result.read_failed and result.locked and not result.auto_recovery_allowed
    assert result.lock_cause == "state_verification_failed"
    ops._latest_state_payload.assert_called_once_with("kill_switch_state", startup=True)
    if "db_marker" in expected:
        ops.latest_engine_boot_state.assert_called_once_with(startup=True)
    ops.persist_engine_boot_state.assert_called_once_with("UNCLEAN", boot_id=BOOT_ID)
    logger.critical.assert_called_once()
    shared.get.assert_not_called()
    shared.set.assert_called_once_with(BOOT_KEY, '{"state":"UNCLEAN","boot_id":"boot-current"}')
    reader.set.assert_not_called()
    reader.close.assert_called_once_with()
    factory.assert_called_once()
    opts = factory.call_args.kwargs
    assert opts["socket_timeout"] == opts["socket_connect_timeout"] == 3
    assert opts["retry"] == Retry(NoBackoff(), 0)


@pytest.mark.parametrize("dialect", ["postgresql", "sqlite"])
def test_startup_statement_scope(dialect):
    outer = MagicMock(spec=Session)
    bind = outer.get_bind.return_value
    bind.dialect.name = dialect
    ops = OpsSafetyService(None, None, lambda: nullcontext(outer))
    readers = [MagicMock(spec=Session), MagicMock(spec=Session)]
    for reader in readers:
        reader.__enter__.return_value = reader
    with patch("src.core.ops_safety.Session", side_effect=readers) as sessions:
        ops._latest_state_payload("kill_switch_state", startup=True)
        ops.latest_engine_boot_state(startup=True)
        if dialect == "postgresql":
            outer.execute.assert_not_called()
            assert sessions.call_args_list == [call(bind.engine), call(bind.engine)]
            for reader in readers:
                setup, query = reader.execute.call_args_list
                assert str(setup.args[0]) == "SET LOCAL statement_timeout = '3000ms'"
                assert query.args[0].is_select
                reader.__exit__.assert_called_once_with(None, None, None)
                reader.commit.assert_not_called()
                reader.flush.assert_not_called()
        else:
            sessions.assert_not_called()
            assert outer.execute.call_count == 2
        ops.latest_kill_switch_state()
        ops.latest_engine_boot_state()
        assert outer.execute.call_count == (2 if dialect == "postgresql" else 4)
        assert all(c.args[0].is_select for c in outer.execute.call_args_list)
        outer.commit.assert_not_called()
        outer.flush.assert_not_called()


@pytest.mark.parametrize("stall", ["state", "marker", "evidence", "none"])
def test_startup_resp(monkeypatch, stall):
    commands = []
    release = Event()
    marker = {"state": "CLEAN", "boot_id": "previous"}

    class Handler(socketserver.StreamRequestHandler):
        def handle(self):
            while line := self.rfile.readline():
                args = []
                for _ in range(int(line[1:])):
                    size = int(self.rfile.readline()[1:])
                    args.append(self.rfile.read(size).decode())
                    self.rfile.read(2)
                verb, key = args[:2]
                if verb in ("GET", "SET"):
                    commands.append((verb, key))
                if verb == "GET":
                    if (key == SYSTEM_KEY and stall in ("state", "evidence")) or (
                        key == BOOT_KEY and stall == "marker"
                    ):
                        release.wait(6)
                        return
                    value = b"OK" if key == SYSTEM_KEY else json.dumps(marker).encode()
                    self.wfile.write(b"$%d\r\n%s\r\n" % (len(value), value))
                else:
                    self.wfile.write(b"+OK\r\n")

    with socketserver.ThreadingTCPServer(("127.0.0.1", 0), Handler) as server:
        monkeypatch.setenv("REDIS_HOST", "127.0.0.1")
        monkeypatch.setenv("REDIS_PORT", str(server.server_address[1]))
        monkeypatch.setenv("REDIS_PASSWORD", "test-only")
        thread = Thread(target=server.serve_forever, args=(0.02,))
        thread.start()
        shared = create_redis_client()
        service, ops, _, logger = _service(db_boot=marker)
        service._redis_client = shared
        service._startup_redis_factory = create_redis_client
        if stall == "evidence":
            ops._latest_state_payload.side_effect = TimeoutError("db")
        try:
            start = monotonic()
            result = service.assess_startup()
            elapsed = monotonic() - start
            opts = shared.connection_pool.connection_kwargs
            assert opts.get("socket_timeout") is opts.get("socket_connect_timeout") is None
        finally:
            release.set()
            shared.close()
            server.shutdown()
            thread.join()
    state, boot, write = ("GET", SYSTEM_KEY), ("GET", BOOT_KEY), ("SET", BOOT_KEY)
    assert commands == {
        "state": [state, write],
        "marker": [state, boot, write],
        "evidence": [write, state],
        "none": [state, boot, ("GET", f"{SYSTEM_KEY}:record"), write],
    }[stall]
    assert result.locked is result.read_failed is (stall != "none")
    if stall != "none":
        assert 2.9 <= elapsed < 6
        logger.critical.assert_called_once()
    else:
        logger.critical.assert_not_called()
