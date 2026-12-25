import json
import logging
from threading import Event
from unittest.mock import MagicMock

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from src.control_plane.ops_status_query import OpsStatusQuery
from src.core.engine_boot_state_service import EngineBootStateService
from src.core.ops_safety import OpsSafetyService
from src.core.orm_models import Base, SystemEvent
from src.core.runtime_environment import RuntimeEnvironment
from src.core.strategy_command_idempotency import kill_switch_operation_key
from tests.test_r2_boot_provenance import _runtime

KEY = "fluxtrade:test:system:state"
RECORD = f"{KEY}:record"


@pytest.fixture
def sessions():
    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine, tables=[SystemEvent.__table__])
    yield sessionmaker(bind=engine)
    engine.dispose()


def _ops(sessions):
    return OpsSafetyService(MagicMock(), MagicMock(), sessions)


def _events(sessions):
    with sessions() as session:
        rows = session.execute(select(SystemEvent).order_by(SystemEvent.id)).scalars()
        return [row.payload for row in rows]


def _record(ops):
    return json.loads(ops.kill_record_json())


def _seed(sessions, **payload):
    with sessions() as session:
        event = SystemEvent(
            event_type="ops", event_subtype="kill_switch_state", payload=payload
        )
        session.add(event)
        session.commit()
        return event.id


def _lock(ops, operation_id=None, actor="operator"):
    ops.persist_kill_switch_state(
        "LOCKDOWN", actor=actor, reason=None, operation_id=operation_id
    )


def test_ids_open_once_and_versions_rise(sessions):
    ops = _ops(sessions)
    _lock(ops, "a")
    _lock(ops, "b")
    _lock(ops, "a")
    _lock(ops, actor="rithmic_order_stream")

    events = _events(sessions)
    assert [e["open_ids"] for e in events[:3]] == [["a"], ["a", "b"], ["a", "b"]]
    system_id = events[3]["open_ids"][2]
    assert system_id.startswith("lock:")
    assert events[3]["open_ids"][:2] == ["a", "b"]
    assert "operation_id" not in events[3]
    versions = [e["version"] for e in events]
    assert versions == sorted(set(versions))
    assert _record(ops) == {
        "version": versions[-1],
        "open_ids": ["a", "b", system_id],
        "actor": "rithmic_order_stream",
        "operation_id": None,
    }

    ops.persist_kill_switch_state("OK", actor="operator", reason=None)
    cleared = _events(sessions)[-1]
    assert cleared["state"] == "OK" and cleared["open_ids"] == []
    assert cleared["version"] > versions[-1]
    assert _record(ops)["open_ids"] == []


def test_failed_database_write_keeps_lock_id_and_keeps_ids_on_clear():
    broken = OpsSafetyService(
        MagicMock(), MagicMock(), MagicMock(side_effect=RuntimeError("db down"))
    )
    with pytest.raises(RuntimeError):
        _lock(broken, "a")
    version = _record(broken)["version"]
    assert _record(broken)["open_ids"] == ["a"]
    with pytest.raises(RuntimeError):
        broken.persist_kill_switch_state("OK", actor="operator", reason=None)
    assert _record(broken)["open_ids"] == ["a"]
    assert _record(broken)["version"] > version


def _stored(version, *ids):
    return {"version": version, "open_ids": list(ids)}


@pytest.mark.parametrize(
    "db,redis_version,expected",
    [(5, 9, ["redis"]), (9, 5, ["db"])],
    ids=["redis-newer", "db-newer"],
)
def test_startup_takes_newest_record(sessions, db, redis_version, expected):
    far = 10**15
    _seed(sessions, state="LOCKDOWN", **_stored(far + db, "db"))
    values = {
        KEY: b"LOCKDOWN",
        RECORD: json.dumps(_stored(far + redis_version, "redis")).encode(),
    }
    ops = _ops(sessions)
    result = _assess(ops, values)

    assert result.locked
    assert _record(ops)["open_ids"] == expected
    _lock(ops, "next")
    assert _record(ops)["version"] == far + 10


def _assess(ops, values):
    client = MagicMock()
    client.get.side_effect = values.get
    return _assess_with(ops, client)


def _assess_with(ops, client):
    return EngineBootStateService(
        ops_safety=ops,
        redis_client=MagicMock(),
        startup_redis_factory=lambda **_: client,
        system_state_key=KEY,
        system_boot_state_key="boot",
        boot_id="now",
        logger=logging.getLogger("boot"),
    ).assess_startup()


@pytest.mark.parametrize(
    "stale", [None, json.dumps(_stored(7, "old"))], ids=["no-record", "older-record"]
)
def test_versionless_lockdown_stays_locked_and_alerts(sessions, caplog, stale):
    event_id = _seed(sessions, state="LOCKDOWN", actor="operator")
    ops = _ops(sessions)
    result = _assess(ops, {KEY: "LOCKDOWN", RECORD: stale})

    assert result.locked and result.db_state == "LOCKDOWN"
    assert str(event_id) in _record(ops)["open_ids"]
    assert f"versionless_lockdown event_id={event_id}" in caplog.text


@pytest.mark.parametrize(
    "record", ["not json", "[1]", '{"version": "9", "open_ids": []}', None]
)
def test_unusable_record_changes_nothing(sessions, record):
    _seed(sessions, state="LOCKDOWN", **_stored(3, "a"))
    ops = _ops(sessions)
    assert _assess(ops, {KEY: "LOCKDOWN", RECORD: record}).locked
    assert _record(ops)["open_ids"] == ["a"]


@pytest.mark.parametrize("ids", [[{}], [["x"]], [7]], ids=["dict", "list", "int"])
@pytest.mark.parametrize("store", ["database", "redis"])
def test_record_with_bad_ids_is_ignored_at_startup(sessions, store, ids):
    bad, good = _stored(9, "x"), _stored(3, "a")
    bad["open_ids"] = ids
    db, redis = (bad, good) if store == "database" else (good, bad)
    _seed(sessions, state="LOCKDOWN", **db)
    ops = _ops(sessions)
    assert _assess(ops, {KEY: "LOCKDOWN", RECORD: json.dumps(redis)}).locked
    assert _record(ops)["open_ids"] == ["a"]


@pytest.mark.parametrize(
    "db_word,redis_word,db_ids,redis_record,expected",
    [
        ("OK", "LOCKDOWN", [], _stored(9, "k"), ["k"]),
        ("LOCKDOWN", "OK", ["d"], _stored(1), ["d"]),
    ],
    ids=["db-was-down", "redis-was-down"],
)
def test_one_store_down_at_kill_then_restart_keeps_id(
    sessions, db_word, redis_word, db_ids, redis_record, expected
):
    _seed(sessions, state=db_word, **_stored(5, *db_ids))
    ops = _ops(sessions)
    values = {KEY: redis_word, RECORD: json.dumps(redis_record)}
    assert _assess(ops, values).locked
    assert _record(ops)["open_ids"] == expected


def test_restart_after_partial_clear_is_locked_without_ids(sessions):
    ops = _ops(sessions)
    _lock(ops, "k")
    stale = ops.kill_record_json()
    ops.persist_kill_switch_state("OK", actor="operator", reason=None)
    restarted = _ops(sessions)
    assert _assess(restarted, {KEY: "LOCKDOWN", RECORD: stale}).locked
    assert _record(restarted)["open_ids"] == []


def test_lock_during_clear_write_keeps_its_id(sessions):
    ops = _ops(sessions)
    _lock(ops, "k")
    write = ops._write_event

    def lock_first(**kwargs):
        ops._write_event = write
        _lock(ops, "late")
        write(**kwargs)

    ops._write_event = lock_first
    ops.persist_kill_switch_state("OK", actor="operator", reason=None)
    assert _record(ops)["open_ids"] == ["late"]


def test_lock_before_startup_load_survives_it(sessions):
    ops = _ops(sessions)
    _lock(ops, "early")
    ops.load_kill_record({"state": "OK", **_stored(1)}, "OK", None)
    assert _record(ops)["open_ids"] == ["early"]


def test_record_read_failure_keeps_verdict(sessions):
    _seed(sessions, state="OK", **_stored(3))
    ops = _ops(sessions)
    ops.persist_engine_boot_state("CLEAN", boot_id="x")
    values = {KEY: "OK", "boot": '{"state":"CLEAN","boot_id":"x"}'}
    client = MagicMock()

    def get(key):
        if key == RECORD:
            raise RuntimeError("redis down")
        return values[key]

    client.get.side_effect = get
    assert not _assess_with(ops, client).locked


def test_version_rises_when_clock_goes_back(sessions, monkeypatch):
    ops = _ops(sessions)
    _lock(ops, "a")
    version = _record(ops)["version"]
    monkeypatch.setattr("src.core.ops_safety.time.time_ns", lambda: 1)
    _lock(ops, "b")
    assert _record(ops)["version"] == version + 1
    restarted = _ops(sessions)
    _assess(restarted, {KEY: "LOCKDOWN", RECORD: ops.kill_record_json()})
    _lock(restarted, "c")
    assert _record(restarted)["version"] == version + 2


def test_stale_ids_are_not_open_when_both_states_are_ok(sessions):
    _seed(sessions, state="OK")
    ops = _ops(sessions)
    _assess(ops, {KEY: "OK", RECORD: json.dumps(_stored(3, "old"))})
    assert _record(ops)["open_ids"] == []


@pytest.mark.parametrize("state", ["LOCKDOWN", "OK"])
def test_engine_startup_survives_bad_ids_in_database(engine_factory, state):
    engine, db, _ = _runtime(engine_factory, "LOCKDOWN")
    payload: dict = db
    payload.update(state=state, version=1, open_ids=[{}])
    engine.startup()
    assert engine._kill_switch_halted


def test_old_readers_still_see_the_state_word(sessions):
    ops = _ops(sessions)
    _lock(ops, "a")
    redis = MagicMock()
    redis.get.return_value = b"LOCKDOWN"
    redis.pubsub_numsub.return_value = [("cmd", 1)]
    assert ops.latest_kill_switch_state() == "LOCKDOWN"
    status = OpsStatusQuery(redis, sessions, RuntimeEnvironment("test")).read()
    assert status["state"] == status["durable_state"] == "LOCKDOWN"


@pytest.fixture
def live(engine_factory, sessions):
    engine = engine_factory()
    store: dict = {}
    trace: list = []
    engine.ops_safety._db_session_factory = sessions
    engine.redis_client.get.side_effect = store.get
    engine.redis_client.set.side_effect = lambda k, v, **_: store.__setitem__(k, v)

    def mset(values):
        trace.append("redis")
        store.update(values)

    engine.redis_client.mset.side_effect = mset
    engine._halt_for_kill_switch = MagicMock(
        side_effect=lambda: trace.append("halt")
    )
    engine._run_ops_kill_switch = MagicMock(
        side_effect=lambda **_: trace.append("flatten") or {}
    )
    engine.executor = MagicMock()
    return engine, store, trace


def _kill(key="k1"):
    return {
        "command": "KILL_SWITCH",
        "params": {"actor": "operator", "idempotency_key": key},
    }


def test_kill_writes_word_and_record_together(live, sessions):
    engine, store, trace = live
    engine._receive_command(_kill())
    assert trace == ["halt"]
    engine._handle_command(_kill())

    assert store[engine._system_state_key] == "LOCKDOWN"
    record = json.loads(store[f"{engine._system_state_key}:record"])
    assert record == {
        "version": _events(sessions)[-1]["version"],
        "open_ids": ["k1"],
        "actor": "operator",
        "operation_id": "k1",
    }
    assert trace == ["halt", "halt", "redis", "flatten"]


@pytest.mark.parametrize("loaded", [False, True], ids=["load-failed", "loaded"])
def test_repeated_completed_kill(live, sessions, loaded):
    engine, store, trace = live
    key = kill_switch_operation_key(
        key_builder=engine.runtime_environment.key,
        actor="operator",
        idempotency_key="k1",
    )
    store[key] = "completed"
    if loaded:
        engine._completed_kill_switches = frozenset({key})

    engine._receive_command(_kill())
    engine._handle_command(_kill())

    engine._run_ops_kill_switch.assert_not_called()
    if loaded:
        assert trace == [] and _events(sessions) == []
        assert engine._system_state_key not in store
    else:
        assert trace == ["halt", "halt", "redis"]
        assert [(e["state"], e["open_ids"]) for e in _events(sessions)] == [
            ("LOCKDOWN", ["k1"])
        ]
        assert store[engine._system_state_key] == "LOCKDOWN"


@pytest.mark.parametrize("down", ["database", "redis"])
def test_store_down_at_kill_behaves_as_before(live, sessions, down):
    engine, store, _ = live
    if down == "database":
        engine.ops_safety._db_session_factory = MagicMock(
            side_effect=RuntimeError("db down")
        )
    else:
        engine.redis_client.mset.side_effect = RuntimeError("redis down")
    engine._mark_kill_switch_operation_completed = MagicMock()

    engine._handle_command(_kill())

    engine._run_ops_kill_switch.assert_called_once()
    engine._mark_kill_switch_operation_completed.assert_not_called()
    if down == "database":
        record = json.loads(store[f"{engine._system_state_key}:record"])
        assert record["open_ids"] == ["k1"]
    else:
        assert _events(sessions)[-1]["open_ids"] == ["k1"]


def test_entries_stop_while_both_stores_hang(live):
    engine, _, trace = live
    hang = Event()
    engine.redis_client.mset.side_effect = lambda _: hang.wait(30)
    engine.ops_safety._db_session_factory = MagicMock(
        side_effect=lambda: hang.wait(30)
    )
    engine._receive_command(_kill())
    assert trace == ["halt"]
    hang.set()


def test_system_lock_and_kill_open_together(live, sessions):
    engine, store, _ = live
    engine._handle_command(_kill())
    engine.ops_safety.persist_kill_switch_state(
        "LOCKDOWN", actor="rithmic_order_stream", reason="drift"
    )
    engine._write_system_state("LOCKDOWN")

    ids = json.loads(store[f"{engine._system_state_key}:record"])["open_ids"]
    assert len(ids) == 2 and ids[0] == "k1" and ids[1].startswith("lock:")


def test_clear_writes_empty_record(live):
    engine, store, _ = live
    engine._handle_command(_kill())
    engine.ops_safety.persist_kill_switch_state("OK", actor="operator", reason=None)
    engine._ops_command_service._persist_clear_redis()

    record = json.loads(store[f"{engine._system_state_key}:record"])
    assert store[engine._system_state_key] == "OK" and record["open_ids"] == []
