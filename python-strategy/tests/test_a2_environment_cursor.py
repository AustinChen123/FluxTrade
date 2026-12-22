import os
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from threading import Timer
from typing import Any
from unittest.mock import patch
from urllib.parse import urlsplit
from uuid import uuid4

import pytest
import redis

from src import main
from src.core import consumer
from src.core.models import Trade

pytestmark = pytest.mark.integration
GROUP = "strategy_group"


class _Constructed(Exception):
    pass


def _reader(client: Any, environment: str) -> consumer.DataConsumer:
    readers: list[consumer.DataConsumer] = []

    def construct(*args: Any, **kwargs: Any) -> None:
        readers.append(consumer.DataConsumer(*args, **kwargs))
        raise _Constructed

    with (
        patch.dict(
            os.environ,
            FLUXTRADE_ENVIRONMENT=environment,
            ADAPTER_MODE="simulated",
            AUDIT_EXTERNAL_ORDERS="false",
            MARKET_PENDING_CLAIM_IDLE_MS="0",
        ),
        patch.object(consumer, "create_redis_client", return_value=client),
        patch.object(main, "DataConsumer", construct),
        pytest.raises(_Constructed),
    ):
        main.main()
    (reader,) = readers
    assert reader.group_name == GROUP
    assert (
        reader._ownership_key
        == f"fluxtrade:{environment}:consumer:strategy_group:owner"
    )
    return reader


Readers = tuple[consumer.DataConsumer, consumer.DataConsumer]
Owner = Callable[[Any, str], consumer.DataConsumer]


@contextmanager
def _case(shared: bool = False) -> Iterator[tuple[str, Readers, Owner]]:
    url = os.getenv("FLUXTRADE_REDIS_INTEGRATION_URL")
    if not url:
        pytest.skip("requires isolated Redis")
    stream = f"stream:market:binance:{uuid4().hex}"
    with ExitStack() as stack:

        def database(path: str) -> Any:
            client = redis.Redis.from_url(
                urlsplit(url)._replace(path=path).geturl(),
                decode_responses=True,
                socket_timeout=2,
                socket_connect_timeout=2,
            )
            stack.callback(client.close)
            return client

        first = database("/1")
        second = first if shared else database("/2")
        keys: dict[Any, set[str]] = {}

        def owner(client: Any, environment: str) -> consumer.DataConsumer:
            reader = _reader(client, environment)
            written = keys.get(client, set())
            names = {
                stream,
                reader._stream_registry_key,
                reader._ownership_key,
            } - written
            if names:
                assert client.exists(*names) == 0
                written.update(names)
                keys[client] = written
            stack.callback(reader.stop)
            reader._acquire_ownership()
            reader.running = True
            return reader

        def cleanup() -> None:
            for client, names in keys.items():
                client.delete(*names)
                assert client.exists(*names) == 0
            consumer.CONSUMER_LAG_MS.remove(stream)
            assert all(
                sample.labels["stream_key"] != stream
                for metric in consumer.CONSUMER_LAG_MS.collect()
                for sample in metric.samples
            )

        stack.callback(cleanup)
        test = owner(first, "test")
        live = owner(second, "live")
        for reader in (test, live):
            reader._ensure_consumer_groups([stream])
        yield stream, (test, live), owner


def _publish(client: Any, stream: str, mid: str) -> dict[str, str]:
    fields = dict(
        trade_id=mid,
        product_id="BINANCE:BTCUSDT-PERP",
        price="42000",
        quantity="0.1",
        side="buy",
        timestamp="1704067200000",
    )
    assert client.xadd(stream, fields, id=mid) == mid
    return fields


def _consume(reader: consumer.DataConsumer, stream: str) -> list[str]:
    events: list[str] = []

    def receive(model: object) -> None:
        assert isinstance(model, Trade)
        events.append(model.id)
        reader.request_stop()

    reader.callback = receive
    reader.channels = [stream]
    timer = Timer(3, reader.request_stop)
    timer.start()
    try:
        reader._consume_loop()
    finally:
        timer.cancel()
        timer.join(timeout=2)
        assert not timer.is_alive()
    return events


def test_separate_databases_ack_independently():
    with _case() as (stream, (test, live), _):
        for reader in (test, live):
            _publish(reader.redis_client, stream, "1000-0")
        for reader in (test, live):
            client: Any = reader.redis_client
            assert _consume(reader, stream) == ["1000-0"]
            assert client.xpending(stream, GROUP)["pending"] == 0


def test_separate_databases_restart_pending():
    with _case() as (stream, readers, owner):
        for reader in readers:
            client: Any = reader.redis_client
            fields = _publish(client, stream, "1000-0")
            reader._register_stream_before_read(stream)
            assert reader._read_next_owned_message(stream) == [
                (stream, [("1000-0", fields)])
            ]
            assert client.xpending(stream, GROUP)["pending"] == 1
        for environment, old in zip(("test", "live"), readers, strict=True):
            client = old.redis_client
            old.stop()
            assert client.smembers(old._stream_registry_key) == {stream}
            new = owner(client, environment)
            assert new.consumer_name != old.consumer_name
            replayed: list[str] = []

            def replay(model: object) -> None:
                assert isinstance(model, Trade)
                replayed.append(model.id)

            new.pending_replay_callback = replay
            _publish(client, stream, "2000-0")
            new._load_durable_stream_gate()
            assert replayed == ["1000-0"]
            assert client.xpending(stream, GROUP)["pending"] == 0
            assert _consume(new, stream) == ["2000-0"]
            assert client.xpending(stream, GROUP)["pending"] == 0
            assert client.xlen(stream) == 2


def test_shared_database_observes_one_cursor():
    with _case(shared=True) as (stream, (test, live), owner):
        client: Any = test.redis_client
        assert [row["name"] for row in client.xinfo_groups(stream)] == [GROUP]
        _publish(client, stream, "1000-0")
        assert _consume(test, stream) == ["1000-0"]
        assert client.xpending(stream, GROUP)["pending"] == 0
        live._register_stream_before_read(stream)
        assert live._read_next_owned_message(stream) == []
        live.stop()
        restarted = owner(client, "live")
        restarted._load_durable_stream_gate()
        restarted._ensure_consumer_groups([stream])
        assert restarted._read_next_owned_message(stream) == []
        _publish(client, stream, "2000-0")
        assert _consume(restarted, stream) == ["2000-0"]
        assert client.xpending(stream, GROUP)["pending"] == 0
