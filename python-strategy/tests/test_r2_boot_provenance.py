from __future__ import annotations

import json
import logging
import socket
from concurrent.futures import ThreadPoolExecutor, wait
from threading import Event, Thread, current_thread
from time import monotonic
from unittest.mock import ANY, MagicMock, call, patch

import pytest
from conftest import prepare_boot_engine
from test_engine import (
    _authoritative_rithmic_summary,
    _install_rithmic_order_reconnect_service,
    _install_venue_runtime_recovery_service,
    _rithmic_adapter_for_reconnect_test,
    _run_selected_venue_runtime_recovery,
)

from src.core.models import SignalType
from src.core.redis_factory import create_redis_client

LOCK = "LOCKDOWN"
STOP = dict(state=LOCK, actor="operator", reason="stop", operation_id="op")
DRIFT = dict(
    state=LOCK,
    actor="rithmic_order_stream",
    reason="rithmic_external_order_detected: diagnostic_details_redacted",
)
UNKNOWN = "unsourced_lockdown"
FAILED = "state_verification_failed"


_EXIT = {"signal": MagicMock(), "resend": MagicMock()}


@pytest.fixture
def boot(engine_factory):
    def create(event, redis, marker="CLEAN", safe=True):
        engine = prepare_boot_engine(engine_factory())
        engine._venue_runtime.is_rithmic_runtime = True
        engine._reconcile_recoverable_orders_on_startup.return_value = {
            "auto_resume_safe": safe
        }
        previous = {"state": marker, "boot_id": "previous"}
        ops = engine.ops_safety
        ops._latest_state_payload = MagicMock(
            side_effect=lambda kind, **kw: event if kind == "kill_switch_state" else previous
        )
        ops.persist_engine_boot_state = MagicMock()
        ops.persist_kill_switch_state = MagicMock()
        engine.redis_client.get.side_effect = lambda key: (
            redis if key == engine._system_state_key else json.dumps(previous)
        )
        return engine

    return create


@pytest.mark.parametrize(
    "event,redis,verdict,reason",
    [
        pytest.param(
            dict(STOP, actor="other"), LOCK, UNKNOWN, "unknown_writer", id="other-actor"
        ),
        pytest.param(
            dict(STOP, operation_id=""), LOCK, UNKNOWN, "unknown_writer", id="empty-id"
        ),
        pytest.param(None, LOCK, UNKNOWN, "redis_only", id="redis-only"),
        pytest.param({"state": "OK"}, LOCK, UNKNOWN, "redis_only", id="rust"),
        pytest.param(
            STOP, LOCK, "explicit_lockdown", "operator_command", id="operator"
        ),
        pytest.param(
            STOP, "OK", "explicit_lockdown", "operator_command", id="residual-then-kill"
        ),
        pytest.param(
            STOP,
            None,
            "explicit_lockdown",
            "operator_command",
            id="kill-then-disconnect",
        ),
        pytest.param({"state": LOCK}, None, UNKNOWN, "unknown_writer", id="db-only"),
        pytest.param(
            {"state": LOCK, "actor": "operator"},
            "OK",
            UNKNOWN,
            "unknown_writer",
            id="actor-only",
        ),
        pytest.param(
            dict(STOP, operation_id=1), LOCK, UNKNOWN, "unknown_writer", id="invalid-id"
        ),
        pytest.param(
            dict(STOP, state="OK"), LOCK, UNKNOWN, "redis_only", id="clear-then-set"
        ),
        pytest.param(
            dict(DRIFT, state="OK"), LOCK, UNKNOWN, "redis_only", id="stale-drift"
        ),
        pytest.param(
            dict(DRIFT, actor="operator"),
            LOCK,
            UNKNOWN,
            "unknown_writer",
            id="reason-only",
        ),
        pytest.param(
            dict(DRIFT, reason="stop"),
            LOCK,
            UNKNOWN,
            "unknown_writer",
            id="ambiguous-stream",
        ),
    ],
)
def test_persisted_lock_never_dispatches_or_resumes(
    boot, caplog, event, redis, verdict, reason
):
    engine = boot(event, redis)
    engine.startup()
    engine._run_ops_kill_switch.assert_not_called()
    assert engine._kill_switch_halted and engine.execution_engine._submissions_halted
    engine.ops_safety.persist_kill_switch_state.assert_not_called()
    assert [c.args[0] for c in engine.redis_client.set.call_args_list] == [
        engine._system_boot_state_key
    ]
    db = event["state"] if event else None
    assert [r.message for r in caplog.records if r.levelname == "CRITICAL"] == [
        f"P0 startup LOCKDOWN db={db} redis={redis} provenance={verdict} reason={reason}"
    ]
    assert engine._startup_provenance == verdict


@pytest.mark.parametrize("redis", [LOCK, "OK", None])
def test_drift_restart_no_kill(boot, caplog, redis):
    engine = boot(DRIFT, redis)
    engine.startup()
    engine._run_ops_kill_switch.assert_not_called()
    assert engine.execution_engine._submissions_halted
    assert engine._startup_provenance == UNKNOWN
    assert "provenance=unsourced_lockdown reason=unknown_writer" in caplog.text


def test_reconciliation_does_not_replace_provenance(boot):
    engine = boot(STOP, LOCK, safe=False)
    engine.startup()
    assert engine._startup_lock_cause == "rithmic_reconciliation_blocked"
    assert engine._startup_provenance == "explicit_lockdown"
    engine._run_ops_kill_switch.assert_not_called()


@pytest.mark.parametrize("failed", ["db", "redis", "marker"])
def test_partial_read_preserves_lock(boot, caplog, failed):
    engine = boot(STOP, LOCK)
    if failed == "db":
        engine.ops_safety._latest_state_payload.side_effect = ConnectionError()
    elif failed == "redis":
        engine.redis_client.get.side_effect = ConnectionError()
    else:
        engine.redis_client.get.side_effect = [LOCK, ConnectionError()]
    engine.startup()
    engine._run_ops_kill_switch.assert_not_called()
    assert engine.execution_engine._submissions_halted
    db = None if failed == "db" else LOCK
    redis = None if failed == "redis" else LOCK
    prefix = "Startup evidence" if failed == "db" else "P0 startup LOCKDOWN"
    assert f"{prefix} db={db} redis={redis}" in caplog.text
    assert engine._startup_provenance == (
        UNKNOWN if failed == "db" else "explicit_lockdown"
    )


@pytest.mark.parametrize(
    "marker,safe,cause,halted",
    [
        ("CLEAN", True, None, False),
        ("UNCLEAN", True, "unclean_boot", False),
        ("UNCLEAN", False, "rithmic_reconciliation_blocked", True),
        ("INVALID", True, FAILED, True),
    ],
)
def test_boot_without_lock(boot, marker, safe, cause, halted):
    engine = boot({"state": "OK"}, "OK", marker, safe)
    engine.startup()
    assert engine.execution_engine._submissions_halted is halted
    assert engine._startup_lock_cause == cause
    assert engine._startup_provenance == (FAILED if cause == FAILED else None)
    engine._run_ops_kill_switch.assert_not_called()


def test_close_order_under_startup_lock(engine_factory):
    engine, _, _ = _runtime(engine_factory, LOCK)
    gate = engine.execution_engine._submission_gate_owner
    generation = gate.begin_authoritative_exit(**_EXIT)
    assert generation is not None
    gate.queue_authoritative_exit(generation)
    paused, release = Event(), Event()

    def pause(*args, **kwargs):
        paused.set()
        assert release.wait(5)

    engine.ops_safety.persist_engine_boot_state.side_effect = pause
    emergency = engine._venue_runtime.emergency_flatten
    emergency.stop_current_worker = MagicMock(wraps=emergency.stop_current_worker)
    emergency.restart_generic_worker = MagicMock()
    engine.ops_safety.record_kill_switch_result = MagicMock()
    trace = MagicMock()

    def intercept(**kw):
        trace(kw["actor"], kw["reason"])
        return {"drain_timeout": True, "flatten_failures": []}

    engine.ops_safety.kill_switch_with_authoritative_positions = intercept
    with ThreadPoolExecutor(2) as pool:
        startup = pool.submit(engine.startup)
        try:
            assert paused.wait(5)
            assert gate.submissions_halted and gate.in_flight == 1
            emergency.schedule_portfolio_exit_compensation("failed")
            trace.assert_not_called()
            drain = pool.submit(
                gate.finish_authoritative_exit,
                resume_after_reconcile=True,
                reconcile_generation=generation,
            )
            drain.result(0.2)
            assert gate.in_flight == 0
            trace.assert_called_once_with(
                "engine", "portfolio_exit_compensation:failed"
            )
            assert not startup.done()
        finally:
            release.set()
        startup.result(5)
    assert trace.call_args_list == [
        call("engine", "portfolio_exit_compensation:failed")
    ]
    token = gate.begin_authoritative_exit(**_EXIT)
    assert token is not None
    gate.finish_authoritative_exit(resume_after_reconcile=True, reconcile_generation=token)
    assert gate.submissions_halted
    engine._run_ops_kill_switch = type(engine)._run_ops_kill_switch.__get__(engine)
    start = monotonic()
    engine._handle_command({"command": "KILL_SWITCH", "params": {"reason": "now"}})
    assert monotonic() - start < 0.2
    assert trace.call_args_list == [
        call("engine", "portfolio_exit_compensation:failed"),
        call("operator", "now"),
    ]
    assert emergency.stop_current_worker.call_args_list == [call(timeout=30.0)] * 2


@pytest.mark.parametrize("phase", ["listener", "read", "reconcile"])
def test_new_manual_stop_wins_even_if_both_writes_fail(boot, phase):
    engine = boot({"state": "OK"}, "OK", "UNCLEAN" if phase == "reconcile" else "CLEAN")
    engine.ops_safety.persist_kill_switch_state.side_effect = ConnectionError()

    def write(key, value):
        if key == engine._system_state_key:
            raise ConnectionError()
        return True

    engine.redis_client.set.side_effect = write

    def stop(*args, **kwargs):
        assert not engine._ops_command_lock.locked()
        engine._handle_command({"command": "KILL_SWITCH", "params": {"reason": "new"}})
        return {"auto_resume_safe": True}

    if phase == "read":
        engine.ops_safety.persist_engine_boot_state.side_effect = stop
    elif phase == "reconcile":
        engine._reconcile_recoverable_orders_on_startup.side_effect = stop
    else:
        engine._start_command_listener.side_effect = stop
    engine.startup()
    engine._run_ops_kill_switch.assert_called_once_with(
        actor="operator", reason="new", operator_origin=True
    )
    assert engine._kill_switch_halted and engine.execution_engine._submissions_halted


@pytest.mark.parametrize("failure", ["missing", "read", "write"])
def test_no_lock_evidence_verification_failure(boot, failure):
    engine = boot({"state": "OK"}, None if failure == "missing" else "OK")
    if failure == "read":
        engine.redis_client.get.side_effect = ConnectionError()
    if failure == "write":
        engine.ops_safety.persist_engine_boot_state.side_effect = ConnectionError()
        engine.redis_client.set.side_effect = ConnectionError()
    engine.startup()
    assert engine._startup_provenance == FAILED
    assert engine.execution_engine._submissions_halted
    engine._run_ops_kill_switch.assert_not_called()


@pytest.mark.parametrize(
    "code",
    [
        "rithmic_order_event_requires_reconciliation",
        "rithmic_external_order_detected_during_clear",
    ],
)
def test_other_order_stream_locks(boot, code):
    engine = boot(dict(DRIFT, reason=f"{code}: diagnostic_details_redacted"), "OK")
    engine.startup()
    assert engine._startup_provenance == UNKNOWN
    engine._run_ops_kill_switch.assert_not_called()


def _runtime(factory, state, *, generic=False, marker="UNCLEAN"):
    engine = prepare_boot_engine(
        factory() if generic else factory(
            adapter=_rithmic_adapter_for_reconnect_test(), audit_external_orders=True
        )
    )
    marker = {"state": marker, "boot_id": "previous"}
    db = {"state": state}
    cache = {
        engine._system_state_key: state,
        engine._system_boot_state_key: json.dumps(marker),
    }
    ops = engine.ops_safety
    ops._latest_state_payload = MagicMock(
        side_effect=lambda kind, **kw: dict(db) if kind == "kill_switch_state" else marker
    )
    ops.persist_engine_boot_state = MagicMock()
    ops.persist_kill_switch_state = MagicMock(
        side_effect=lambda state, **kw: db.update(state=state, **kw)
    )
    engine.redis_client.get.side_effect = cache.get
    engine.redis_client.set.side_effect = cache.__setitem__
    return engine, db, cache


@pytest.mark.parametrize("point", ["before_check", "during_resume", "after_resume"])
def test_order_drift(engine_factory, point):
    engine, db, cache = _runtime(engine_factory, "OK")
    execution = engine.execution_engine
    gate = execution._submission_gate_owner
    entered = Event()
    halt = engine._halt_for_kill_switch
    resume = execution.resume_submissions

    def signal_halt():
        entered.set()
        halt()

    def drift():
        engine._detect_external_order_drift(
            "rithmic_external_order_detected: symbol=sim"
        )

    with ThreadPoolExecutor(1) as pool:
        tasks = []

        def overlap():
            engine._halt_for_kill_switch = signal_halt
            task = pool.submit(drift)
            tasks.append(task)
            assert entered.wait(5)
            wait([task], timeout=0.1)
            if task.done():
                task.result()
            resume()

        if point == "during_resume":
            execution.resume_submissions = overlap
        elif point == "before_check":
            engine._reconcile_recoverable_orders_on_startup.side_effect = (
                lambda: drift() or {"auto_resume_safe": True}
            )
        else:
            engine._start_heartbeat.side_effect = drift
        engine.startup()
        for task in tasks:
            task.result(5)
    assert db["state"] == cache[engine._system_state_key] == LOCK
    assert engine._venue_runtime.external_order_drift.pending
    assert engine._kill_switch_halted and gate.submissions_halted
    assert gate.try_begin_submission() == "kill_switch_halted"
    engine._run_ops_kill_switch.assert_not_called()


def _prepare_clear(engine):
    ops = engine.ops_safety
    ops._positions = MagicMock(return_value=([], None))
    ops._open_orders = MagicMock(return_value=[])
    prep = engine._venue_runtime.kill_switch_clear_preparation
    prep._reconcile_owned_orders = MagicMock(return_value={"auto_resume_safe": True})
    prep._publish_authoritative_summary = MagicMock()
    prep._start_order_event_stream = MagicMock()


def test_command_payload(engine_factory, caplog):
    engine, db, _ = _runtime(engine_factory, "OK")
    ops = engine.ops_safety
    ops.persist_kill_switch_state = type(ops).persist_kill_switch_state.__get__(ops)
    ops._db_session_factory = MagicMock()
    params = dict(
        actor="rithmic_order_stream",
        reason="rithmic_external_order_detected: symbol=sim",
        idempotency_key="manual-1",
    )
    with patch("src.core.ops_safety.write_system_event") as event:
        engine._handle_command({"command": "KILL_SWITCH", "params": params})
        event.assert_called_once()
        data = event.call_args.kwargs
    assert data["event_subtype"] == "kill_switch_state"
    assert engine._run_ops_kill_switch.call_args.kwargs["operator_origin"] is True
    db.update(data["payload"])
    assert db == dict(
        DRIFT, operation_id="manual-1", version=ANY, open_ids=["manual-1"]
    )
    engine._run_ops_kill_switch.reset_mock()
    engine.startup()
    engine._run_ops_kill_switch.assert_not_called()
    assert engine._kill_switch_halted and engine.execution_engine._submissions_halted
    assert engine._startup_provenance == UNKNOWN
    assert "provenance=unsourced_lockdown reason=unknown_writer" in caplog.text


@pytest.mark.parametrize(
    "phase,k",
    [("listener", 1), ("kill_clear", 1), ("marker", 1), ("marker_kill_clear", 1)]
    + [(phase, k) for phase in ("db", "redis") for k in (1, 2, 3)],
)
@pytest.mark.parametrize("new_lock", [True, False])
def test_clear_then_set(engine_factory, caplog, phase, k, new_lock):
    engine, db, cache = _runtime(engine_factory, LOCK)
    _prepare_clear(engine)
    ops = engine.ops_safety
    key = engine._system_state_key
    gate = engine.execution_engine._submission_gate_owner

    def command():
        if phase in ("kill_clear", "marker_kill_clear"):
            engine._handle_command({"command": "KILL_SWITCH", "params": {"reason": "test"}})
            engine._run_ops_kill_switch.assert_called_once()
            engine._run_ops_kill_switch.reset_mock()
        if phase not in ("listener", "kill_clear"):
            for _ in range(k):
                engine._handle_command({"command": "CLEAR_KILL_SWITCH"})
            return
        engine._handle_command({"command": "CLEAR_KILL_SWITCH"})
        assert db["state"] == cache[key] == "OK"
        assert not gate.submissions_halted and not engine._kill_switch_halted
        if new_lock:
            cache[key] = LOCK

    def overlap(*args, **kwargs):
        assert not engine._ops_command_lock.locked()
        with ThreadPoolExecutor(1) as pool:
            pool.submit(command).result(5)

    reads = 0
    if phase in ("db", "redis"):
        reader = ops._latest_state_payload if phase == "db" else engine.redis_client.get
        read = reader.side_effect
        state_key = "kill_switch_state" if phase == "db" else key

        def intercept(name, **kw):
            nonlocal reads
            if name == state_key:
                reads += 1
                if reads == 1:
                    overlap()
            return read(name)

        reader.side_effect = intercept
    elif phase in ("marker", "marker_kill_clear"):
        ops.persist_engine_boot_state.side_effect = overlap
    else:
        engine._start_command_listener.side_effect = overlap
    engine.startup()
    if phase in ("db", "redis"):
        assert reads == 1
    ops.persist_engine_boot_state.assert_called_once()
    engine._run_ops_kill_switch.assert_not_called()
    overlapping = phase not in ("listener", "kill_clear")
    locked = overlapping or new_lock
    assert caplog.text.count("startup in progress") == (k if overlapping else 0)
    assert db["state"] == (LOCK if overlapping else "OK")
    assert cache[key] == (LOCK if locked else "OK")
    assert engine._kill_switch_halted is gate.submissions_halted is locked
    admission = gate.try_begin_submission()
    if admission is None:
        gate.finish_submission()
    assert admission == ("kill_switch_halted" if locked else None)
    if locked:
        assert engine._startup_provenance == UNKNOWN
        assert "P0 startup LOCKDOWN" in caplog.text
        if not overlapping:
            assert "db=OK redis=LOCKDOWN" in caplog.text
            assert "reason=redis_only" in caplog.text


@pytest.mark.parametrize("generic", [False, True])
@pytest.mark.parametrize("point", ["listener", "db", "fresh", "old", "marker", "assessed"])
@pytest.mark.parametrize("outcome", ["ok", "db", "no_write", "lost_ack"])
def test_clear_during_assessment(engine_factory, caplog, generic, point, outcome):
    engine, db, cache = _runtime(engine_factory, "OK", generic=generic)
    ops = engine.ops_safety
    if generic:
        ops._positions = MagicMock(return_value=([], None))
        ops._open_orders = MagicMock(return_value=[])
    else:
        _prepare_clear(engine)
    gate = engine.execution_engine._submission_gate_owner
    key = engine._system_state_key
    cache[key] = LOCK
    command = {"command": "CLEAR_KILL_SWITCH"}
    prepare = engine._venue_runtime.prepare_kill_switch_clear
    engine._venue_runtime.prepare_kill_switch_clear = MagicMock(wraps=prepare)
    snapshots = []

    def snapshot():
        return (
            dict(db), dict(cache), gate.generation, gate.submissions_halted,
            engine._kill_switch_halted, ops.persist_kill_switch_state.call_count,
            engine.redis_client.set.call_count,
            engine._venue_runtime.prepare_kill_switch_clear.call_count,
        )

    def attempt():
        if len(snapshots) == (1 if point in ("listener", "assessed") else 2):
            return
        before = snapshot()
        with ThreadPoolExecutor(1) as pool:
            pool.submit(engine._handle_command, command).result(5)
        snapshots.append((before, snapshot()))

    def listener():
        engine._handle_command(command)
        assert db["state"] == cache[key] == "OK"
        cache[key] = LOCK

    read = ops._latest_state_payload.side_effect
    assess = engine._boot_state_service.assess_startup

    def read_db(kind, **kw):
        if kind == "kill_switch_state" and point == "db":
            attempt()
            cache[key] = LOCK
        return read(kind)

    def get(name):
        if name == key and point == "fresh":
            attempt()
            cache[key] = LOCK
        value = cache.get(name)
        if name == key and point == "old":
            attempt()
        return value

    def marker(*args, **kwargs):
        if point == "marker":
            attempt()
        if point != "assessed":
            attempt()

    def assessed(**kwargs):
        result = assess(**kwargs)
        if point == "assessed":
            attempt()
        return result

    if point == "listener":
        engine._start_command_listener.side_effect = listener
    if point in ("fresh", "db"):
        cache[key] = "OK"
    ops._latest_state_payload.side_effect = read_db
    engine.redis_client.get.side_effect = get
    ops.persist_engine_boot_state.side_effect = marker
    engine._boot_state_service.assess_startup = assessed
    engine.startup()
    assert len(snapshots) == (1 if point in ("listener", "assessed") else 2)
    assert all(before == after for before, after in snapshots)
    assert caplog.text.count("startup in progress") == len(snapshots)
    assert "retry" in caplog.text
    assert ops.persist_kill_switch_state.call_count == int(point == "listener")
    assert engine.redis_client.get.call_args_list.count(call(key)) == 1
    assert ops._latest_state_payload.call_args_list.count(call("kill_switch_state", startup=True)) == 1
    ops.persist_engine_boot_state.assert_called_once()
    assert "P0 startup LOCKDOWN db=OK redis=LOCKDOWN" in caplog.text
    assert db["state"] == "OK" and cache[key] == LOCK
    assert engine._kill_switch_halted and gate.submissions_halted
    assert gate.try_begin_submission() == "kill_switch_halted"
    token = gate.begin_authoritative_exit(**_EXIT)
    assert token is not None
    gate.finish_authoritative_exit(resume_after_reconcile=True, reconcile_generation=token)
    assert gate.submissions_halted
    engine._run_ops_kill_switch.assert_not_called()

    def write(name, value):
        if outcome != "no_write":
            cache[name] = value
        if outcome != "ok":
            raise ConnectionError(outcome)

    if outcome == "db":
        ops.persist_kill_switch_state.side_effect = ConnectionError()
    engine.redis_client.set.side_effect = write
    engine._handle_command(command)
    assert ops.persist_kill_switch_state.call_count == 1 + (point == "listener")
    assert cache[key] == ("OK" if outcome in ("ok", "lost_ack") else LOCK)
    assert engine._kill_switch_halted is gate.submissions_halted is (outcome != "ok")
    generation = gate.begin_authoritative_exit(**_EXIT)
    assert generation is not None
    gate.finish_authoritative_exit(
        resume_after_reconcile=True, reconcile_generation=generation
    )
    assert gate.submissions_halted is (outcome != "ok")


@pytest.mark.parametrize("store", ["db", "redis"])
@pytest.mark.parametrize("fault", ["state", "marker", "none"])
def test_clear_after_snapshot(engine_factory, caplog, store, fault):
    engine, db, cache = _runtime(engine_factory, LOCK)
    _prepare_clear(engine)
    ops = engine.ops_safety
    reader = ops._latest_state_payload if store == "db" else engine.redis_client.get
    key = "kill_switch_state" if store == "db" else engine._system_state_key
    read = reader.side_effect

    def intercept(name, **kw):
        if fault == ("state" if name == key else "marker"):
            raise ConnectionError()
        return read(name)

    reader.side_effect = intercept
    ops.persist_engine_boot_state.side_effect = lambda *a, **kw: engine._handle_command(
        {"command": "CLEAR_KILL_SWITCH"}
    )
    engine.startup()
    assert reader.call_args_list[0] == (call(key, startup=True) if store == "db" else call(key))
    assert sum(c.args == (key,) for c in reader.call_args_list) == 1
    assert "startup in progress" in caplog.text
    assert "P0 startup LOCKDOWN" in caplog.text
    assert db["state"] == cache[engine._system_state_key] == LOCK
    ops.persist_kill_switch_state.assert_not_called()
    assert engine._kill_switch_halted and engine.execution_engine._submissions_halted
    engine._handle_command({"command": "CLEAR_KILL_SWITCH"})
    assert db["state"] == cache[engine._system_state_key] == "OK"
    assert not engine._kill_switch_halted and not engine.execution_engine._submissions_halted


def test_clear_in_flight(engine_factory):
    engine, db, cache = _runtime(engine_factory, LOCK)
    _prepare_clear(engine)
    ops = engine.ops_safety
    entered, release, checking = Event(), Event(), Event()
    write = ops.persist_kill_switch_state.side_effect
    check = engine._check_system_state

    def pause(*args, **kwargs):
        entered.set()
        assert release.wait(5)
        write(*args, **kwargs)

    def start_check():
        checking.set()
        return check()

    ops.persist_kill_switch_state.side_effect = pause
    engine._check_system_state = start_check
    with ThreadPoolExecutor(2) as pool:
        clear = pool.submit(engine._handle_command, {"command": "CLEAR_KILL_SWITCH"})
        try:
            assert entered.wait(5)
            startup = pool.submit(engine.startup)
            assert checking.wait(5)
            assert not wait([startup], timeout=0.1).done
            ops._latest_state_payload.assert_not_called()
        finally:
            release.set()
        clear.result(5)
        startup.result(5)
    assert db["state"] == cache[engine._system_state_key] == "OK"
    assert engine._startup_lock_cause == "unclean_boot"
    assert not engine._kill_switch_halted and not engine.execution_engine._submissions_halted


def test_clear_after_assessment_error(engine_factory):
    engine, db, cache = _runtime(engine_factory, LOCK)
    _prepare_clear(engine)
    engine._boot_state_service.assess_startup = MagicMock(side_effect=RuntimeError("boot"))
    with pytest.raises(RuntimeError, match="boot"):
        engine._check_system_state()
    engine._handle_command({"command": "CLEAR_KILL_SWITCH"})
    assert db["state"] == cache[engine._system_state_key] == "OK"


def test_no_id_collision(engine_factory, caplog):
    def serialize(command):
        engine, _, _ = _runtime(engine_factory, "OK")
        ops = engine.ops_safety
        ops.persist_kill_switch_state = type(ops).persist_kill_switch_state.__get__(ops)
        ops._db_session_factory = MagicMock()
        reason = "rithmic_external_order_detected: symbol=sim"
        with patch("src.core.ops_safety.write_system_event") as event:
            if command:
                params = dict(actor="rithmic_order_stream", reason=reason)
                engine._handle_command({"command": "KILL_SWITCH", "params": params})
                assert engine._run_ops_kill_switch.call_args.kwargs["operator_origin"] is True
            else:
                engine._detect_external_order_drift(reason)
                engine._run_ops_kill_switch.assert_not_called()
            event.assert_called_once()
            return event.call_args.kwargs["payload"]

    payload = serialize(True)
    drift = serialize(False)
    for written in (payload, drift):
        assert written == dict(DRIFT, version=ANY, open_ids=[ANY])
    engine, db, _ = _runtime(engine_factory, LOCK)
    db.update(payload)
    engine.startup()
    engine._run_ops_kill_switch.assert_not_called()
    assert engine._kill_switch_halted and engine.execution_engine._submissions_halted
    assert engine._startup_provenance == UNKNOWN
    assert "provenance=unsourced_lockdown reason=unknown_writer" in caplog.text


def test_unclean_after_listener_clear_waits_for_reconciliation(engine_factory):
    engine, _, _ = _runtime(engine_factory, LOCK)
    _prepare_clear(engine)
    gate = engine.execution_engine._submission_gate_owner

    def listener():
        engine._handle_command({"command": "CLEAR_KILL_SWITCH"})
        assert not gate.submissions_halted

        assert gate.halt_for_reconcile(timeout=0)
        gate.resume_after_reconcile()

    def reconcile():
        assert engine._kill_switch_halted and gate.submissions_halted

    engine._start_command_listener.side_effect = listener
    engine._reconcile_startup_balance.side_effect = reconcile
    engine.startup()


@pytest.mark.parametrize("state", [[], {}], ids=["array", "object"])
def test_unhashable_db_state_releases_clear_and_exit(engine_factory, signal_factory, caplog, state):
    engine, db, cache = _runtime(engine_factory, "OK")
    _prepare_clear(engine)
    db["state"] = state
    ops = engine.ops_safety
    gate = engine.execution_engine._submission_gate_owner
    paused, release = Event(), Event()

    def diagnostic(key):
        paused.set()
        release.wait(5)
        return cache.get(key)

    def check_exit():
        assert engine._runtime_signal_allowed(signal_factory(signal_type=SignalType.EXIT_LONG))
        generation = gate.begin_authoritative_exit(**_EXIT)
        assert generation is not None
        gate.finish_authoritative_exit(resume_after_reconcile=True, reconcile_generation=generation)

    engine.redis_client.get.side_effect = diagnostic
    with ThreadPoolExecutor(1) as pool:
        startup = pool.submit(engine.startup)
        try:
            assert paused.wait(2)
            assert not engine._startup_assessing
            assert engine._startup_lock_cause == FAILED and gate.submissions_halted
            assert "P0 startup LOCKDOWN db=None redis=None provenance=state_verification_failed " \
                "reason=db_read_failed phase=db_state" in caplog.text
            ops.persist_engine_boot_state.assert_called_once_with("UNCLEAN", boot_id=engine._boot_id)
            engine._handle_command({"command": "CLEAR_KILL_SWITCH"})
            assert db["state"] == cache[engine._system_state_key] == "OK"
            check_exit()
            assert not startup.done()
        finally:
            release.set()
        startup.result(5)
    check_exit()
    ops._latest_state_payload.assert_called_once_with("kill_switch_state", startup=True)
    assert engine.redis_client.get.call_args_list == [
        call(engine._system_state_key),
        call(f"{engine._system_state_key}:record"),
    ]
    ops.persist_engine_boot_state.assert_called_once()
    ops.persist_kill_switch_state.assert_called_once()


def test_skip_markers_after_state_error(engine_factory, caplog):
    engine, _, _ = _runtime(engine_factory, "OK")
    _prepare_clear(engine)
    ops = engine.ops_safety
    engine.redis_client.get.side_effect = ConnectionError()
    engine.startup()
    ops._latest_state_payload.assert_called_once_with("kill_switch_state", startup=True)
    engine.redis_client.get.assert_called_once_with(engine._system_state_key)
    ops.persist_engine_boot_state.assert_called_once_with("UNCLEAN", boot_id=engine._boot_id)
    assert "provenance=state_verification_failed reason=redis_read_failed" in caplog.text
    assert engine._kill_switch_halted
    engine._handle_command({"command": "CLEAR_KILL_SWITCH"})
    assert not engine.execution_engine._submissions_halted


@pytest.mark.parametrize(
    "reply,verdict,reason",
    [
        (LOCK, UNKNOWN, "redis_only"),
        ("OK", FAILED, "db_read_failed"),
        (None, FAILED, "db_and_redis_read_failed"),
    ],
)
def test_clear_during_diagnostic_get(engine_factory, caplog, reply, verdict, reason):
    engine, db, cache = _runtime(engine_factory, LOCK)
    _prepare_clear(engine)
    ops = engine.ops_safety
    ops._latest_state_payload.side_effect = ConnectionError()
    paused, release = Event(), Event()

    def diagnostic(key):
        paused.set()
        release.wait(5)
        if reply is None:
            raise ConnectionError()
        return reply

    engine.redis_client.get.side_effect = diagnostic
    gate = engine.execution_engine._submission_gate_owner
    with ThreadPoolExecutor(1) as pool:
        startup = pool.submit(engine.startup)
        try:
            assert paused.wait(2)
            assert not engine._startup_assessing and not engine._ops_command_lock.locked()
            assert engine._kill_switch_halted and gate.submissions_halted
            assert engine._startup_lock_cause == FAILED
            ops.persist_engine_boot_state.assert_called_once_with(
                "UNCLEAN", boot_id=engine._boot_id
            )
            engine._handle_command({"command": "CLEAR_KILL_SWITCH"})
            assert db["state"] == cache[engine._system_state_key] == "OK"
            generation = gate.begin_authoritative_exit(**_EXIT)
            assert generation is not None
            gate.finish_authoritative_exit(
                resume_after_reconcile=True, reconcile_generation=generation
            )
            assert not startup.done()
        finally:
            release.set()
        startup.result(5)
    assert not engine._kill_switch_halted and not gate.submissions_halted
    assert engine._startup_provenance == verdict
    assert (
        f"Startup evidence db=None redis={reply} provenance={verdict} reason={reason}"
        in caplog.text
    )
    ops._latest_state_payload.assert_called_once_with("kill_switch_state", startup=True)
    keys = [engine._system_state_key]
    if reply is not None:
        keys.append(f"{engine._system_state_key}:record")
    assert engine.redis_client.get.call_args_list == [call(key) for key in keys]
    ops.persist_engine_boot_state.assert_called_once()
    ops.persist_kill_switch_state.assert_called_once()
    engine._run_ops_kill_switch.assert_not_called()


@pytest.mark.parametrize(
    "round_,source",
    [
        (round_, source)
        for round_ in ("startup_check", "startup_resume", "periodic", "reconnect")
        for source in ("command", "redis", "db", "both")
        if source == "command" or round_.startswith("startup")
    ],
)
def test_kill_between_read_and_apply(engine_factory, round_, source):
    engine, db, cache = _runtime(
        engine_factory, "OK", marker="CLEAN" if round_ == "startup_check" else "UNCLEAN"
    )
    gate = engine.execution_engine._submission_gate_owner
    key = engine._system_state_key
    landed, tasks = [], []

    def kill(pool):
        landed.append(True)
        if source == "command":
            tasks.append(
                pool.submit(
                    engine._handle_command,
                    {"command": "KILL_SWITCH", "params": {"reason": "stop"}},
                )
            )
            wait(tasks, timeout=0.2)
            return
        if source in ("db", "both"):
            db.update(STOP)
        if source in ("redis", "both"):
            cache[key] = LOCK

    with ThreadPoolExecutor(1) as pool:
        if round_ == "startup_check":
            engine.ops_safety.persist_engine_boot_state.side_effect = (
                lambda *args, **kwargs: kill(pool)
            )
            engine.startup()
        elif round_ == "startup_resume":
            engine._reconcile_recoverable_orders_on_startup.side_effect = lambda: (
                kill(pool) or {"auto_resume_safe": True}
            )
            engine.startup()
        else:
            engine.startup()
            assert not gate.submissions_halted
            adapter = engine.execution_engine.adapter
            adapter.close = MagicMock()
            adapter.start_order_event_stream = MagicMock()
            adapter.connection_generation = MagicMock(return_value=2)
            engine._stop_exchange_order_event_stream = MagicMock(return_value=True)
            engine._publish_authoritative_account_summary = MagicMock()
            engine.execution_engine.reconcile_owned_orders = MagicMock(
                side_effect=lambda: kill(pool) or _authoritative_rithmic_summary()
            )
            if round_ == "periodic":
                _install_venue_runtime_recovery_service(engine, adapter)
                assert _run_selected_venue_runtime_recovery(engine) is True
            else:
                _install_rithmic_order_reconnect_service(engine, adapter)
                assert engine._reconcile_owned_orders_on_reconnect() is True
        for task in tasks:
            task.result(5)

    assert landed
    assert engine._kill_switch_halted and gate.submissions_halted
    assert gate.try_begin_submission() == "kill_switch_halted"
    if source in ("db", "both"):
        assert db == STOP
    if source in ("redis", "both"):
        assert cache[key] == LOCK
    if source == "command":
        assert db["state"] == cache[key] == LOCK and db["reason"] == "stop"
    token = gate.begin_authoritative_exit(**_EXIT)
    assert token is not None
    gate.finish_authoritative_exit(resume_after_reconcile=True, reconcile_generation=token)
    assert gate.submissions_halted


@pytest.mark.parametrize("round_", ["startup_check", "startup_resume"])
def test_unreadable_kill_state_before_resume_stays_locked(engine_factory, round_):
    engine, _, _ = _runtime(
        engine_factory, "OK", marker="CLEAN" if round_ == "startup_check" else "UNCLEAN"
    )
    gate = engine.execution_engine._submission_gate_owner

    def break_reads(*args, **kwargs):
        engine.redis_client.get.side_effect = ConnectionError()
        return {"auto_resume_safe": True}

    if round_ == "startup_check":
        engine.ops_safety.persist_engine_boot_state.side_effect = break_reads
    else:
        engine._reconcile_recoverable_orders_on_startup.side_effect = break_reads
    engine.startup()
    assert engine._kill_switch_halted and gate.submissions_halted
    assert gate.begin_authoritative_exit(**_EXIT) is not None
    engine.scan_strategies.assert_called_once()


def test_persisted_kill_after_listener_clear_halts_again(engine_factory):
    engine, _, cache = _runtime(engine_factory, "OK", marker="CLEAN")
    _prepare_clear(engine)
    gate = engine.execution_engine._submission_gate_owner

    def listener():
        engine._handle_command({"command": "CLEAR_KILL_SWITCH"})
        assert not gate.submissions_halted

    engine._start_command_listener.side_effect = listener
    engine.ops_safety.persist_engine_boot_state.side_effect = (
        lambda *args, **kwargs: cache.__setitem__(engine._system_state_key, LOCK)
    )
    engine.startup()
    assert engine._kill_switch_halted and gate.submissions_halted


def _at_reread(engine, round_, action):
    if round_ == "startup_check":
        engine.ops_safety.persist_engine_boot_state.side_effect = lambda *a, **kw: action()
    else:
        engine._reconcile_recoverable_orders_on_startup.side_effect = lambda: (
            action() or {"auto_resume_safe": True}
        )


@pytest.mark.parametrize("round_", ["startup_check", "startup_resume"])
@pytest.mark.parametrize(
    "cause,message",
    [
        pytest.param(
            "lockdown",
            "P0 startup LOCKDOWN db=OK redis=LOCKDOWN provenance=unsourced_lockdown "
            "reason=written_during_startup error=None",
            id="lockdown",
        ),
        pytest.param(
            "unreadable",
            "P0 startup LOCKDOWN db=OK redis=None provenance=state_verification_failed "
            "reason=reread_failed error=",
            id="unreadable",
        ),
    ],
)
def test_new_lock_raises_p0(engine_factory, caplog, round_, cause, message):
    engine, _, cache = _runtime(
        engine_factory, "OK", marker="CLEAN" if round_ == "startup_check" else "UNCLEAN"
    )

    def act():
        caplog.clear()
        if cause == "lockdown":
            cache[engine._system_state_key] = LOCK
        else:
            engine.redis_client.get.side_effect = ConnectionError()

    _at_reread(engine, round_, act)
    with caplog.at_level(logging.INFO):
        engine.startup()
    assert engine._kill_switch_halted
    assert [r.getMessage() for r in caplog.records if r.levelno == logging.CRITICAL] == [message]
    reads = [
        c
        for c in engine.ops_safety._latest_state_payload.call_args_list
        if c.args == ("kill_switch_state",)
    ]
    assert len(reads) > 1
    assert all(c.kwargs == {"startup": True} for c in reads)


@pytest.mark.parametrize("round_", ["startup_check", "startup_resume"])
def test_healthy_reread_is_quiet_and_closes_its_client(engine_factory, caplog, round_):
    engine, _, cache = _runtime(
        engine_factory, "OK", marker="CLEAN" if round_ == "startup_check" else "UNCLEAN"
    )
    reread_client = MagicMock()
    reread_client.get.side_effect = cache.get
    factory = engine._boot_state_service._startup_redis_factory
    _at_reread(engine, round_, lambda: setattr(factory, "return_value", reread_client))
    with caplog.at_level(logging.INFO):
        engine.startup()
    assert not engine._kill_switch_halted
    assert [
        r.getMessage() for r in caplog.records if r.levelno == logging.CRITICAL
    ] == []
    reread_client.get.assert_called_once_with(engine._system_state_key)
    reread_client.close.assert_called_once_with()


@pytest.mark.parametrize("round_", ["startup_check", "startup_resume"])
def test_silent_redis_reread_is_bounded(engine_factory, round_):
    engine, _, _ = _runtime(
        engine_factory, "OK", marker="CLEAN" if round_ == "startup_check" else "UNCLEAN"
    )
    factory = engine._boot_state_service._startup_redis_factory
    with socket.socket() as server:
        server.bind(("127.0.0.1", 0))
        server.listen(16)
        silent = dict(host="127.0.0.1", port=server.getsockname()[1])
        long_lived = create_redis_client(**silent)

        def go_silent():
            engine.redis_client.get.side_effect = long_lived.get
            factory.side_effect = lambda **kw: create_redis_client(**silent, **kw)

        _at_reread(engine, round_, go_silent)
        worker = Thread(target=engine.startup, daemon=True)
        worker.start()
        worker.join(12)
        hung = worker.is_alive()
        long_lived.close()
    assert not hung
    assert engine._kill_switch_halted and engine.execution_engine._submissions_halted
    engine._restore_active_strategies_on_startup.assert_called_once()


@pytest.mark.parametrize("round_", ["startup_check", "startup_resume"])
def test_kill_served_while_reread_blocks(engine_factory, round_):
    engine, db, cache = _runtime(
        engine_factory, "OK", marker="CLEAN" if round_ == "startup_check" else "UNCLEAN"
    )
    entered, release = Event(), Event()
    worker = Thread(target=engine.startup, daemon=True)

    def blocked_get(key):
        if key == engine._system_state_key and current_thread() is worker:
            entered.set()
            release.wait(10)
        return cache.get(key)

    def block():
        engine.redis_client.get.side_effect = blocked_get

    _at_reread(engine, round_, block)
    with ThreadPoolExecutor(1) as pool:
        worker.start()
        try:
            assert entered.wait(5)
            pool.submit(
                engine._handle_command,
                {"command": "KILL_SWITCH", "params": {"reason": "stop"}},
            ).result(2)
            assert engine._kill_switch_halted and db["reason"] == "stop"
        finally:
            release.set()
            worker.join(5)
    assert not worker.is_alive()
    assert engine._kill_switch_halted and engine.execution_engine._submissions_halted
