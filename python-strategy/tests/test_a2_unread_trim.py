import json
import logging
import os
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import pytest
import redis

from src.core.consumer import DataConsumer, MarketStreamPendingError
from src.core.metrics import CONSUMER_LAG_MS
from src.core.models import Trade

pytestmark = pytest.mark.integration
_BATCH = """
for i = 1, 1000 do
    redis.call('XADD', KEYS[1], 'MAXLEN', '~', 100000, '*', 'json', ARGV[1])
end
return redis.call('XRANGE', KEYS[1], '-', '+', 'COUNT', 1)
"""


def _payload(identity: str) -> str:
    return json.dumps(
        dict(
            id=identity,
            product_id="RITHMIC:MNQ-202609",
            price=1,
            quantity=1,
            side="buy",
            timestamp=1,
        ),
        separators=(",", ":"),
    )


@pytest.fixture
def stream():
    url = os.getenv("FLUXTRADE_REDIS_INTEGRATION_URL")
    if not url:
        pytest.skip("FLUXTRADE_REDIS_INTEGRATION_URL is not configured")
    group = uuid4().hex
    key = f"stream:market:{group}"
    delivered = []

    def receive(message):
        assert type(message) is Trade
        delivered.append(message.id)
        consumer.request_stop()

    channels = iter([[key]])
    with redis.Redis.from_url(url, decode_responses=True, socket_timeout=5) as client:
        with patch("src.core.consumer.create_redis_client", return_value=client):
            consumer = DataConsumer(
                [key],
                receive,
                group_name=group,
                pending_claim_idle_ms=0,
                pending_replay_callback=receive,
                channel_provider=lambda: next(channels),
            )
        keys = (
            key,
            consumer._stream_registry_key,
            consumer._ownership_key,
            consumer._quarantine_key,
        )
        try:
            yield client, key, consumer, delivered
        finally:
            CONSUMER_LAG_MS.remove(key)
            client.delete(*keys)
            assert client.exists(*keys) == 0
            assert all(
                sample.labels["stream_key"] != key
                for metric in CONSUMER_LAG_MS.collect()
                for sample in metric.samples
            )


def _append(client: Any, key: str, identity: str):
    return client.xadd(
        key, {"json": _payload(identity)}, maxlen=100000, approximate=True
    )


def _trim(client, key, consumer, *, pending):
    group = consumer.group_name
    client.xgroup_create(key, group, id="$", mkstream=True)
    client.sadd(consumer._stream_registry_key, key)
    anchor = _append(client, key, "a")
    assert client.xreadgroup(group, "old", {key: ">"}) == [
        [key, [(anchor, {"json": _payload("a")})]]
    ]
    if not pending:
        assert client.xack(key, group, anchor) == 1
    assert client.xpending(key, group)["pending"] == int(pending)
    unread = _append(client, key, "u")
    for _ in range(110):
        (first,) = client.eval(_BATCH, 1, key, _payload("s"))
        if first[1] == ["json", _payload("s")]:
            break
    else:
        pytest.fail("unread prefix was not trimmed")
    assert client.xrange(key, "-", unread) == []
    (info,) = client.xinfo_groups(key)
    assert (info["name"], info["last-delivered-id"]) == (group, anchor)
    assert client.xpending(key, group)["pending"] == int(pending)
    return anchor


def _consume(consumer):
    consumer._acquire_ownership()
    try:
        consumer.running = True
        consumer._consume_loop()
    finally:
        consumer._release_ownership()


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError,
        match=r"\Aunread gap not signalled first, events=\['delivery:s'\](?:\n|\Z)",
    ),
    reason="AUDIT-D-06: existing group silently delivers the survivor after unread trim",
)
def test_unread_prefix_loss(stream, caplog):
    client, key, consumer, _ = stream
    _trim(client, key, consumer, pending=False)
    events = _observe(stream, caplog)
    assert events[:1] == ["gap"], f"unread gap not signalled first, events={events}"


def test_contiguous_backlog_is_not_a_gap(stream, caplog):
    client, key, consumer, _ = stream
    _trim(client, key, consumer, pending=False)
    info = client.xinfo_stream(key)
    client.xgroup_setid(
        key,
        consumer.group_name,
        info["first-entry"][0],
        entries_read=info["entries-added"] - info["length"] + 1,
    )
    assert _observe(stream, caplog) == ["delivery:s"]


def _observe(stream, caplog):
    client, key, consumer, delivered = stream
    assert not consumer._durable_registry_loaded
    events = []
    receive = consumer.callback

    def note(*raised):
        texts = [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]
        texts += client.smembers(consumer._quarantine_key)
        texts += raised
        if "gap" not in events and any(key in t for t in texts):
            events.append("gap")

    def observe(message):
        note()
        events.append(f"delivery:{message.id}")
        receive(message)

    consumer.configure_callbacks(
        on_message_callback=observe,
        channel_provider=lambda: [key],
        pending_replay_callback=observe,
    )
    try:
        _consume(consumer)
    except Exception as error:
        note(str(error))
    else:
        note()
    return events


def test_first_subscription_at_tail(stream):
    client, key, consumer, delivered = stream
    old = _append(client, key, "a")
    consumer._ensure_consumer_groups()
    assert client.xinfo_groups(key)[0]["last-delivered-id"] == old
    _append(client, key, "s")
    _consume(consumer)
    assert delivered == ["s"]
    assert client.xpending(key, consumer.group_name)["pending"] == 0


def test_trimmed_pending_is_quarantined(stream):
    client, key, consumer, delivered = stream
    anchor = _trim(client, key, consumer, pending=True)
    with pytest.raises(
        MarketStreamPendingError, match="pending market payload was deleted"
    ):
        _consume(consumer)
    assert delivered == []
    (record,) = client.smembers(consumer._quarantine_key)
    assert json.loads(record) == {
        "stream": key,
        "message_id": anchor,
        "reason": "payload_deleted_while_pending",
    }
