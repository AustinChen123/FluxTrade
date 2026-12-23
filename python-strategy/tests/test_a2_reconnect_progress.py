from concurrent.futures import Future
from threading import Thread
from unittest.mock import MagicMock, patch

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from src.core import consumer
from src.core.models import Trade

STREAM = "stream:market:binance:btcusdt"
MESSAGE = "1704067200000-0"


def _waits(progress: bool) -> list[float]:
    transport = MagicMock()
    transport.set.return_value = True
    transport.smembers.return_value = set()
    transport.scan_iter.return_value = ()
    transport.xpending.return_value = {"pending": 0}
    transport.time.return_value = (1704067200, 0)
    steps = ["failure", "wait"]
    if progress:
        steps.extend(["read", "callback", "ack"])
    steps.extend(["failure", "wait"])
    delays: list[float] = []

    def observe(event: str) -> None:
        assert steps and steps[0] == event
        steps.pop(0)

    def receive(model: object) -> None:
        observe("callback")
        assert isinstance(model, Trade)
        assert model.id == "trade-33"

    with patch.object(consumer, "create_redis_client", return_value=transport):
        reader = consumer.DataConsumer([STREAM], receive)
    token = reader._ownership_token
    transport.get.return_value = token

    def execute(script: str, *args: object) -> object:
        if script in (consumer.RELEASE_OWNERSHIP_LEASE, consumer.RENEW_OWNERSHIP_LEASE):
            return 1
        if script == consumer.FENCED_XACK:
            observe("ack")
            assert args == (1, reader._ownership_key, token, STREAM, reader.group_name, MESSAGE)
            return [1, 1]
        assert script == consumer.FENCED_XREADGROUP
        assert args == (
            2, reader._ownership_key, STREAM, token, reader.group_name, reader.consumer_name, 1
        )
        assert steps
        if steps[0] == "failure":
            observe("failure")
            raise RedisConnectionError("read disconnected")
        observe("read")
        fields = [
            "trade_id", "trade-33", "product_id", "BINANCE:BTCUSDT-PERP",
            "price", "42000", "quantity", "0.1", "side", "buy", "timestamp", "1704067200000",
        ]
        return [1, [[STREAM, [[MESSAGE, fields]]]]]

    def wait(seconds: float) -> bool:
        observe("wait")
        assert type(seconds) is float
        delays.append(seconds)
        if not steps:
            reader.request_stop()
        return reader._stop_requested.is_set()

    transport.eval.side_effect = execute
    with patch.object(reader._stop_requested, "wait", side_effect=wait):
        done: Future[None] = Future()

        def run() -> None:
            try:
                reader.start()
            except BaseException as exc:
                done.set_exception(exc)
            else:
                done.set_result(None)

        worker = Thread(target=run, daemon=True)
        worker.start()
        try:
            done.result(timeout=5)
        finally:
            reader.request_stop()
            worker.join(timeout=5)
            reader.stop()
            assert not worker.is_alive()
    assert not steps
    return delays


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError,
        match=r"\Aafter ACK expected=\[1\.0, 1\.0\], actual=\[1\.0, 2\.0\](?:\n|\Z)",
    ),
    reason="AUDIT-D-18: acknowledged delivery leaves the next reconnect delay doubled",
)
def test_ack_resets_reconnect_delay():
    actual = _waits(progress=True)
    expected = [1.0, 1.0]
    assert actual == expected, f"after ACK expected={expected!r}, actual={actual!r}"


def test_consecutive_failures_double_delay():
    assert _waits(progress=False) == [1.0, 2.0]
