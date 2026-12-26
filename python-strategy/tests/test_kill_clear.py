import json
from concurrent.futures import ThreadPoolExecutor
from threading import Event, Thread
from unittest.mock import MagicMock, call

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from src.core.orm_models import Base, SystemEvent
from src.core.strategy_command_idempotency import kill_switch_operation_key
from tests.test_kill_record import (
    KEY,
    RECORD,
    _assess,
    _events,
    _kill,
    _lock,
    _ops,
    _record,
)

CLEAR = {"command": "CLEAR_KILL_SWITCH", "params": {}}


@pytest.fixture
def sessions(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path}/events.db")
    Base.metadata.create_all(engine, tables=[SystemEvent.__table__])
    yield sessionmaker(bind=engine)
    engine.dispose()


@pytest.fixture
def clearing(engine_factory, sessions):
    engine = engine_factory()
    store: dict = {}
    ops = engine.ops_safety
    ops._db_session_factory = sessions
    ops._positions = MagicMock(return_value=([], None))
    ops._open_orders = MagicMock(return_value=[])
    engine.redis_client.get.side_effect = store.get
    engine.redis_client.mset.side_effect = store.update
    engine._run_ops_kill_switch = MagicMock(return_value={})
    engine.executor = ThreadPoolExecutor(5)
    yield engine, store
    engine.running = False
    engine._clear_executor.shutdown()
    engine.executor.shutdown()


def _drain(engine):
    engine._clear_executor.submit(lambda: None).result(5)


def _kill_events(sessions):
    return [e for e in _events(sessions) if "open_ids" in e]


def _wait_kills(engine):
    engine.executor.shutdown()
    engine.executor = ThreadPoolExecutor(5)


def _words(engine, store, sessions):
    record = json.loads(store[f"{engine._system_state_key}:record"])
    last = _kill_events(sessions)[-1]
    assert last["state"] == store[engine._system_state_key]
    assert last["open_ids"] == record["open_ids"]
    return last["state"], last["open_ids"]


def _halted(engine):
    gate = engine.execution_engine
    assert engine._kill_switch_halted == gate._submission_gate_owner.submissions_halted
    return engine._kill_switch_halted


def _restart_locked(engine, store, sessions):
    record = store[f"{engine._system_state_key}:record"]
    values = {KEY: store[engine._system_state_key], RECORD: record}
    restarted = _ops(sessions)
    return _assess(restarted, values).locked, _record(restarted)["open_ids"]


def _blocking_flatten(engine, *keys):
    entered = {key: Event() for key in keys}
    release = {key: Event() for key in keys}

    def flatten(**kwargs):
        key = kwargs.get("operation_id")
        if key in entered:
            entered[key].set()
            assert release[key].wait(5)
        return {}

    engine._run_ops_kill_switch.side_effect = flatten
    return entered, release


def test_clear_waits_for_its_flatten_and_keeps_a_later_kill(clearing, sessions):
    engine, store = clearing
    entered, release = _blocking_flatten(engine, "a", "b")
    engine._receive_command(_kill("a"))
    assert entered["a"].wait(5)
    engine._receive_command(CLEAR)
    engine._receive_command(_kill("b"))
    assert store[engine._system_state_key] == "LOCKDOWN" and _halted(engine)
    assert [e["state"] for e in _kill_events(sessions)] == ["LOCKDOWN"]

    release["a"].set()
    assert entered["b"].wait(5)
    _drain(engine)

    assert store[engine._system_state_key] == "LOCKDOWN"
    assert _kill_events(sessions)[-1]["state"] == "LOCKDOWN"
    assert _halted(engine)
    release["b"].set()
    _wait_kills(engine)
    locked, ids = _restart_locked(engine, store, sessions)
    assert locked and "b" in ids

    engine._receive_command(CLEAR)
    _drain(engine)
    assert _words(engine, store, sessions) == ("OK", [])
    assert not _halted(engine)


@pytest.mark.parametrize("during", ["database", "redis"])
@pytest.mark.parametrize("handled", [True, False], ids=["handled", "receipt-only"])
def test_kill_inside_the_clear_write(clearing, sessions, during, handled):
    engine, store = clearing
    engine._handle_command(_kill("a"))
    queued = []
    if not handled:
        engine.executor.shutdown()
        engine.executor = MagicMock()
        engine.executor.submit.side_effect = lambda *a, **k: queued.append((a, k))

    def kill_b():
        engine._receive_command(_kill("b"))
        if handled:
            _wait_kills(engine)

    fired = []

    def once():
        if not fired:
            fired.append(True)
            kill_b()

    write = engine.ops_safety._write_event

    def database(**kwargs):
        if during == "database" and kwargs["result"]["state"] == "OK":
            once()
        write(**kwargs)

    def redis(values):
        if during == "redis" and values[engine._system_state_key] == "OK":
            once()
        store.update(values)

    engine.ops_safety._write_event = database
    engine.redis_client.mset.side_effect = redis

    engine._receive_command(CLEAR)
    _drain(engine)

    assert fired
    assert _words(engine, store, sessions) == ("LOCKDOWN", ["b"])
    assert _halted(engine)
    assert _restart_locked(engine, store, sessions) == (True, ["b"])
    for args, kwargs in queued:
        args[0](*args[1:], **kwargs)
    assert _words(engine, store, sessions) == ("LOCKDOWN", ["b"])


def test_lockdown_without_ids_is_released(clearing, sessions):
    engine, store = clearing
    engine._halt_for_kill_switch()

    engine._receive_command(CLEAR)
    _drain(engine)

    assert _words(engine, store, sessions) == ("OK", [])
    assert not _halted(engine)


def test_system_lock_during_clear_stays(clearing, sessions):
    engine, store = clearing
    engine._handle_command(_kill("a"))

    def lock(*_args, **_kwargs):
        engine._halt_for_kill_switch()
        engine.ops_safety.persist_kill_switch_state(
            "LOCKDOWN", actor="rithmic_order_stream", reason="drift"
        )
        engine._write_system_state("LOCKDOWN")
        return []

    engine.ops_safety._open_orders.side_effect = lock
    engine._receive_command(CLEAR)
    _drain(engine)

    state, ids = _words(engine, store, sessions)
    assert state == "LOCKDOWN" and len(ids) == 1 and ids[0].startswith("lock:")
    assert _halted(engine)


def _stub_startup(engine):
    engine._start_command_listener = lambda: None
    for name in (
        "_reconcile_startup_balance",
        "_initialize_strategy_state_cache_on_startup",
        "_start_strategy_state_subscriber_on_startup",
        "_reconcile_recoverable_orders_on_startup",
        "_start_exchange_order_event_stream",
        "_start_heartbeat",
        "_start_runtime_reconciliation",
        "scan_strategies",
        "_restore_active_strategies_on_startup",
    ):
        setattr(engine, name, MagicMock(return_value=None))


def _watch_prepare(engine):
    prepared = Event()
    prepare = engine._venue_runtime.prepare_kill_switch_clear

    def watched():
        prepared.set()
        return prepare()

    engine._venue_runtime.prepare_kill_switch_clear = watched
    return prepared


def test_clear_during_the_startup_read(clearing, sessions):
    engine, store = clearing
    _lock(_ops(sessions), "old")
    ops = engine.ops_safety
    load = ops.load_kill_record
    reading, release = Event(), Event()

    def slow_load(*args):
        reading.set()
        assert release.wait(5)
        load(*args)

    ops.load_kill_record = slow_load
    store[engine._system_state_key] = "LOCKDOWN"
    engine._boot_state_service._startup_redis_factory = lambda **_: MagicMock(
        get=store.get
    )
    _stub_startup(engine)
    prepared = _watch_prepare(engine)
    early = []
    engine._reconcile_recoverable_orders_on_startup.side_effect = lambda: early.append(
        prepared.wait(0.3)
    )
    startup = Thread(
        target=engine.startup, kwargs={"leadership_guard": lambda: None}
    )
    startup.start()
    assert reading.wait(5)
    engine._receive_command(CLEAR)
    engine._receive_command(_kill("b"))
    _wait_kills(engine)
    engine._run_ops_kill_switch.assert_called_once()
    assert [e["open_ids"] for e in _kill_events(sessions)] == [["old"], ["b"]]

    release.set()
    startup.join(5)
    _drain(engine)

    assert early == [False] and prepared.is_set()
    assert _words(engine, store, sessions) == ("LOCKDOWN", ["b"])
    assert _record(ops)["open_ids"] == ["b"]
    assert _halted(engine)


@pytest.mark.parametrize("down", ["database", "redis"])
def test_second_clear_after_a_failed_store(clearing, sessions, down):
    engine, store = clearing
    engine._handle_command(_kill("a"))
    sessions_factory = engine.ops_safety._db_session_factory
    if down == "database":
        engine.ops_safety._db_session_factory = MagicMock(
            side_effect=RuntimeError("db down")
        )
    else:
        engine.redis_client.mset.side_effect = RuntimeError("redis down")

    engine._receive_command(CLEAR)
    _drain(engine)

    assert _record(engine.ops_safety)["open_ids"] == ["a"]
    assert _halted(engine)
    engine.ops_safety._db_session_factory = sessions_factory
    engine.redis_client.mset.side_effect = store.update
    engine._receive_command(CLEAR)
    _drain(engine)
    assert _words(engine, store, sessions) == ("OK", [])
    assert not _halted(engine)


@pytest.mark.parametrize("source", ["loaded", "event", "system", "repeat", "keyless"])
def test_clear_does_not_wait_for_an_id_without_a_flatten(clearing, sessions, source):
    engine, store = clearing
    ops = engine.ops_safety
    if source == "loaded":
        ops.load_kill_record(
            {"state": "LOCKDOWN", "version": 1, "open_ids": ["k"]}, "LOCKDOWN", None
        )
    elif source == "event":
        ops.load_kill_record({"state": "LOCKDOWN", "event_id": 7}, "LOCKDOWN", None)
    elif source == "system":
        _lock(ops, actor="rithmic_order_stream")
    elif source == "repeat":
        key = kill_switch_operation_key(
            key_builder=engine.runtime_environment.key,
            actor="operator",
            idempotency_key="k1",
        )
        engine.redis_client.get.side_effect = {key: "completed"}.get
        engine._receive_command(_kill())
    else:
        engine._receive_command({"command": "KILL_SWITCH", "params": {}})
    _wait_kills(engine)
    engine._halt_for_kill_switch()

    engine._receive_command(CLEAR)
    _drain(engine)

    assert _words(engine, store, sessions) == ("OK", [])
    assert not _halted(engine)


def test_same_key_again_after_clear_receipt_stays(clearing, sessions):
    engine, store = clearing
    entered, release = _blocking_flatten(engine, "a")
    engine._receive_command(_kill("a"))
    assert entered["a"].wait(5)
    engine._receive_command(CLEAR)
    engine._receive_command(_kill("a"))
    release["a"].set()
    _wait_kills(engine)
    _drain(engine)

    assert _words(engine, store, sessions) == ("LOCKDOWN", ["a"])
    assert _halted(engine)


def test_two_clears_run_one_after_the_other(clearing, sessions):
    engine, store = clearing
    engine._handle_command(_kill("a"))

    engine._receive_command(CLEAR)
    engine._receive_command(CLEAR)
    _drain(engine)

    assert [e["state"] for e in _kill_events(sessions)] == ["LOCKDOWN", "OK", "OK"]
    assert not _halted(engine)


def test_shutdown_while_a_clear_waits(clearing, sessions):
    engine, store = clearing
    entered, release = _blocking_flatten(engine, "a")
    engine._receive_command(_kill("a"))
    assert entered["a"].wait(5)
    engine._receive_command(CLEAR)

    engine.running = False
    _drain(engine)

    assert [e["state"] for e in _kill_events(sessions)] == ["LOCKDOWN"]
    assert _halted(engine)
    release["a"].set()


def test_kill_never_takes_the_clear_lock(clearing):
    engine, _ = clearing
    with engine._clear_lock:
        engine._receive_command(_kill("a"))
        _wait_kills(engine)
    engine._run_ops_kill_switch.assert_called_once()


def test_kill_is_not_held_while_clear_writes(clearing, sessions):
    engine, _ = clearing
    engine.ops_safety._run_kill_switch = MagicMock(return_value=({}, False))
    flattened = []

    def kill_during_write(values):
        if not flattened:
            worker = Thread(
                target=engine.ops_safety.kill_switch, kwargs={"actor": "operator"}
            )
            worker.start()
            worker.join(5)
            flattened.append(not worker.is_alive())

    engine.redis_client.mset.side_effect = kill_during_write
    engine._receive_command(CLEAR)
    _drain(engine)

    assert flattened == [True]


def test_keyless_kill_handled_after_clear_receipt_is_released(clearing, sessions):
    engine, store = clearing
    engine.executor.shutdown()
    engine.executor = MagicMock()
    engine._receive_command({"command": "KILL_SWITCH", "params": {}})
    engine._receive_command(CLEAR)

    handler, data = engine.executor.submit.call_args.args
    handler(data, **engine.executor.submit.call_args.kwargs)
    _drain(engine)

    assert _words(engine, store, sessions) == ("OK", [])
    assert not _halted(engine)


def test_clear_queued_before_a_failed_startup_does_not_run(clearing, sessions):
    engine, _ = clearing
    _stub_startup(engine)
    prepared = _watch_prepare(engine)
    engine._start_command_listener = lambda: engine._receive_command(CLEAR)
    engine._reconcile_recoverable_orders_on_startup.side_effect = RuntimeError("down")

    with pytest.raises(RuntimeError, match="down"):
        engine.startup(leadership_guard=lambda: None)

    assert not prepared.wait(0.3)
    engine.running = False
    _drain(engine)
    assert not prepared.is_set()
    assert _halted(engine)


@pytest.mark.parametrize("fault", ["database", "leadership"])
def test_kill_stored_during_clear_write_survives_a_lost_rewrite(
    clearing, sessions, fault
):
    engine, store = clearing
    engine._handle_command(_kill("a"))
    write = engine.ops_safety._write_event
    clear_writes = []

    def database(**kwargs):
        if kwargs["operation_id"] is None:
            clear_writes.append(True)
            if len(clear_writes) == 1:
                engine._receive_command(_kill("b"))
                _wait_kills(engine)
            elif fault == "database":
                raise RuntimeError("db down")
        write(**kwargs)

    def redis(values):
        store.update(values)
        if fault == "leadership" and values[engine._system_state_key] == "OK":
            engine._leadership_guard = MagicMock(side_effect=RuntimeError("lost"))

    engine.ops_safety._write_event = database
    engine.redis_client.mset.side_effect = redis

    engine._receive_command(CLEAR)
    _drain(engine)
    _wait_kills(engine)

    assert _restart_locked(engine, store, sessions) == (True, ["b"])


@pytest.mark.parametrize("kind", ["kill", "system"])
@pytest.mark.parametrize("point", ["word_record", "before_mset"])
def test_lock_during_clear_redis_write_survives_a_database_outage(
    clearing, sessions, point, kind
):
    engine, store = clearing
    ops = engine.ops_safety
    engine._handle_command(_kill("a"))
    record = ops.kill_record_json
    fired = []

    def system_lock():
        engine._halt_for_kill_switch()
        with pytest.raises(RuntimeError, match="db down"):
            _lock(ops, actor="rithmic_order_stream")
        engine._write_system_state("LOCKDOWN")

    def lock_now(at):
        if at != point or fired:
            return
        fired.append(True)
        ops._db_session_factory = MagicMock(side_effect=RuntimeError("db down"))
        if kind == "kill":
            engine._receive_command(_kill("b"))
            _wait_kills(engine)
        else:
            engine.executor.submit(system_lock).result(5)
        assert store[engine._system_state_key] == "LOCKDOWN"

    def record_json(state=None):
        lock_now("word_record")
        return record(state)

    def redis(values):
        lock_now("before_mset")
        store.update(values)

    ops.kill_record_json = record_json
    engine.redis_client.mset.side_effect = redis
    engine._receive_command(CLEAR)
    _drain(engine)

    assert fired and _halted(engine)
    assert [e["state"] for e in _kill_events(sessions)] == ["LOCKDOWN", "OK"]
    assert store[engine._system_state_key] == "LOCKDOWN"
    locked, ids = _restart_locked(engine, store, sessions)
    assert locked and len(ids) == 1
    assert ids[0] == "b" if kind == "kill" else ids[0].startswith("lock:")


@pytest.mark.parametrize("state", ["OK", "LOCKDOWN"])
def test_system_state_without_a_new_lock_is_written_once(clearing, state):
    engine, store = clearing
    engine.ops_safety.kill_received("a")

    engine._write_system_state(state)

    engine.redis_client.mset.assert_called_once()
    assert store[engine._system_state_key] == state


def test_release_runs_under_the_record_lock(clearing):
    ops = clearing[0].ops_safety
    held = []

    assert ops.release_if_clear(lambda: held.append(ops._kill_record_lock.locked()))
    assert held == [True]


def test_startup_reads_done_between_reconcile_result_and_heartbeat(clearing):
    engine, _ = clearing
    _stub_startup(engine)
    seen = []

    def watch(name, result=None):
        def step(*_args):
            seen.append((name, engine._startup_reads_done.is_set()))
            return result

        return step

    engine._check_system_state = MagicMock(return_value=True)
    engine._can_auto_resume_after_startup_recovery = watch("apply", True)
    engine._persisted_lockdown = MagicMock(return_value=False)
    engine._resume_after_kill_switch = watch("resume")
    engine._start_heartbeat = watch("heartbeat")
    engine._restore_active_strategies_on_startup = watch("restore")

    engine.startup(leadership_guard=lambda: None)

    assert seen == [
        ("apply", False),
        ("resume", False),
        ("heartbeat", True),
        ("restore", True),
    ]


def test_stays_locked_warning_is_logged_outside_the_record_lock(clearing):
    ops = clearing[0].ops_safety
    ops.kill_received("a")
    held = []
    ops._logger = MagicMock()
    ops._logger.warning.side_effect = lambda *_: held.append(
        ops._kill_record_lock.locked()
    )

    assert not ops.release_if_clear(MagicMock())
    assert held == [False]


def test_lock_after_the_kill_lock_in_the_same_thread_gets_its_own_id(clearing):
    ops = clearing[0].ops_safety
    ops.kill_received("a")

    with ops.kill_flight("a"):
        _lock(ops)
        _lock(ops, actor="rithmic_order_stream")

    ids = _record(ops)["open_ids"]
    assert ids[0] == "a" and len(ids) == 2 and ids[1].startswith("lock:")


def test_runtime_recovery_waits_for_a_clear(clearing):
    engine, _ = clearing
    ran = Event()
    recovery = Thread(target=engine._run_runtime_recovery_exclusive, args=(ran.set,))

    with engine._clear_lock:
        recovery.start()
        assert not ran.wait(0.2)

    assert ran.wait(5)
    recovery.join(5)


def test_startup_resume_waits_for_a_clear(clearing):
    engine, _ = clearing
    _stub_startup(engine)
    engine._check_system_state = MagicMock(return_value=True)
    engine._can_auto_resume_after_startup_recovery = MagicMock(return_value=True)
    engine._persisted_lockdown = MagicMock(return_value=False)
    held, resumed = Event(), Event()
    engine._resume_after_kill_switch = resumed.set

    def reconcile():
        engine._clear_lock.acquire()
        held.set()

    engine._reconcile_recoverable_orders_on_startup.side_effect = reconcile
    startup = Thread(
        target=engine.startup, kwargs={"leadership_guard": lambda: None}
    )
    startup.start()
    assert held.wait(5)
    assert not resumed.wait(0.2)

    engine._clear_lock.release()
    startup.join(5)
    assert resumed.is_set()


def test_shutdown_stops_the_clear_waiter_before_the_executor(clearing):
    engine, _ = clearing
    executors = engine._clear_executor, engine.executor
    order = MagicMock()
    engine._clear_executor, engine.executor = order.clear, order.commands

    engine._shutdown_executors()

    engine._clear_executor, engine.executor = executors
    stop = {"wait": True, "cancel_futures": False}
    assert order.mock_calls == [
        call.clear.shutdown(**stop),
        call.commands.shutdown(**stop),
    ]
