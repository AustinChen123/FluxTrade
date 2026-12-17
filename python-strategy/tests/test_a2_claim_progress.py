import os
import re
from concurrent.futures import Future
from threading import Thread
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
import redis

from src.core import consumer
from src.core.models import Trade

FIRST, SECOND, NEW = "1000-0", "2000-0", "3000-0"


def _fields(mid: str) -> dict[str, str]:
    return dict(
        trade_id=mid,
        product_id="BINANCE:BTCUSDT-PERP",
        price="42000",
        quantity="0.1",
        side="buy",
        timestamp="1704067200000",
    )


def _exercise(real: bool, together: bool = False) -> list[str]:
    stream = f"stream:market:binance:{uuid4().hex}"
    group = f"a234-{uuid4().hex}"
    last = {FIRST: -60, SECOND: -60 if together else -30}
    events: list[str] = []
    claims: list[tuple[int, str]] = []
    now = 0

    def replay(model: object) -> None:
        assert isinstance(model, Trade)
        events.append(f"replay {model.id}")

    def receive(model: object) -> None:
        assert isinstance(model, Trade)
        events.append(f"new {model.id}")
        reader.request_stop()

    client: Any
    if real:
        url = os.getenv("FLUXTRADE_REDIS_INTEGRATION_URL")
        if not url:
            pytest.skip("requires isolated Redis")
        client = redis.Redis.from_url(url, decode_responses=True, socket_timeout=2)
    else:
        client = MagicMock()
        client.scan_iter.return_value = (stream,)
        client.xinfo_groups.return_value = [{"name": group}]
        client.smembers.side_effect = (
            lambda key: {stream} if key == reader._stream_registry_key else set()
        )
        client.xpending.side_effect = lambda *_: {"pending": len(last)}
        client.time.return_value = (1704067200, 0)
    with patch.object(consumer, "create_redis_client", return_value=client):
        reader = consumer.DataConsumer(
            [stream], receive, pending_replay_callback=replay, group_name=group
        )
    keys = stream, reader._stream_registry_key, reader._ownership_key
    execute = client.eval

    def simulated(script: str, *args: Any) -> Any:
        if script == consumer.XAUTOCLAIM_WITH_QUARANTINE:
            idle, cursor, count = args[-3:]
            assert count == 1
            for mid, tick in last.items():
                if mid >= cursor and (now - tick) * 1000 >= idle:
                    following = SECOND if mid == FIRST and SECOND in last else "0-0"
                    return [1, [following, [[mid, _fields(mid)]], []]]
            return [1, ["0-0", [], []]]
        if script == consumer.FENCED_XACK:
            return [1, 1]
        if script == consumer.FENCED_XREADGROUP:
            return [1, [[stream, [[NEW, _fields(NEW)]]]]]
        assert script in (
            consumer.RELEASE_OWNERSHIP_LEASE,
            consumer.RENEW_OWNERSHIP_LEASE,
        )
        return 1

    def observe(script: str, *args: Any) -> Any:
        if script == consumer.FENCED_XREADGROUP:
            events.append("read")
        result = execute(script, *args) if real else simulated(script, *args)
        if script == consumer.XAUTOCLAIM_WITH_QUARANTINE:
            assert result[0] == 1 and not result[1][2]
            for mid, _ in result[1][1]:
                claims.append((now, mid))
                last[mid] = now
        if script == consumer.FENCED_XACK:
            assert result == [1, 1]
            mid = args[-1]
            events.append(f"ack {mid}")
            if mid != NEW:
                del last[mid]
        return result

    def set_idle() -> None:
        for entry in client.xpending_range(stream, group, "-", "+", 2):
            mid = entry["message_id"]
            assert client.xclaim(
                stream,
                group,
                entry["consumer"],
                0,
                [mid],
                idle=(now - last[mid]) * 1000,
                justid=True,
            ) == [mid]

    def wait(seconds: float) -> bool:
        nonlocal now
        assert seconds == 1.0
        if now == 120:
            reader.request_stop()
            return True
        now += 1
        if real:
            set_idle()
        return False

    done: Future[None] = Future()

    def run() -> None:
        try:
            reader.start()
        except BaseException as exc:
            done.set_exception(exc)
        else:
            done.set_result(None)

    try:
        if real:
            client.xgroup_create(stream, group, id="0", mkstream=True)
            for mid in (FIRST, SECOND, NEW):
                assert client.xadd(stream, _fields(mid), id=mid) == mid
            batch = client.xreadgroup(group, "legacy", {stream: ">"}, count=2)
            assert [mid for mid, _ in batch[0][1]] == [FIRST, SECOND]
            set_idle()
        else:
            client.get.return_value = reader._ownership_token
        with (
            patch.object(client, "eval", side_effect=observe),
            patch.object(reader._stop_requested, "wait", side_effect=wait),
        ):
            worker = Thread(target=run, daemon=True)
            worker.start()
            try:
                done.result(timeout=5)
            finally:
                reader.request_stop()
                worker.join(timeout=5)
                assert not worker.is_alive()
        if not events:
            assert now == 120
            assert claims == [
                (0, FIRST),
                (30, SECOND),
                (60, FIRST),
                (90, SECOND),
                (120, FIRST),
            ]
            diagnostic = reader._callback_failure_diagnostic
            assert diagnostic is not None
            assert diagnostic["signature"] == ("pending_delivery", "start", ())
            assert diagnostic["repeat_count"] == 120
            if real:
                assert client.xpending(stream, group)["pending"] == 2
        elif real:
            assert client.xpending(stream, group)["pending"] == 0
        return events
    finally:
        reader.stop()
        consumer.CONSUMER_LAG_MS.remove(stream)
        if real:
            try:
                client.delete(*keys)
                assert client.exists(*keys) == 0
            finally:
                client.close()
        assert all(
            sample.labels["stream_key"] != stream
            for metric in consumer.CONSUMER_LAG_MS.collect()
            for sample in metric.samples
        )


def _check(actual: list[str]) -> None:
    expected = [
        "replay 1000-0",
        "ack 1000-0",
        "replay 2000-0",
        "ack 2000-0",
        "read",
        "new 3000-0",
        "ack 3000-0",
    ]
    assert actual == expected, f"progress expected={expected!r}, actual={actual!r}"


_stalled = pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError,
        match=r"\A"
        + re.escape(
            "progress expected=['replay 1000-0', 'ack 1000-0', 'replay 2000-0', "
            "'ack 2000-0', 'read', 'new 3000-0', 'ack 3000-0'], actual=[]"
        )
        + r"(?:\n|\Z)",
    ),
    reason="AUDIT-D-19: short claims alternate without replay or ACK across two cycles",
)


def test_simulated_both_idle():
    _check(_exercise(False, together=True))


@_stalled
def test_simulated_two_cycles():
    _check(_exercise(False))


@pytest.mark.integration
@_stalled
def test_redis_staggered_claim():
    _check(_exercise(True))


@pytest.mark.integration
def test_redis_both_idle():
    _check(_exercise(True, together=True))
