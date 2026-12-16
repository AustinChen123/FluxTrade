import logging
from collections import deque
from decimal import Decimal
from threading import Event, Thread
from typing import cast
from unittest.mock import MagicMock, patch

import pytest

from src.core.execution import ExecutionEngine
from src.core.generic_order_event_stream import GenericOrderEventStream
from src.core.interfaces.exchange import ExchangeOrderEvent
from src.core.models import OrderSide, OrderStatus
from tests.conftest import MockClock, MockExchangeAdapter, MockOrderRepository
from tests.test_ops_safety import PRODUCT_ID, _make_null_db_session_factory, _make_order

FIRST = Decimal("1.25")
NEXT = Decimal("0.5")
PRICE = Decimal("50000")
ZERO = Decimal(0)


class HaltedFillStoppedStream(AssertionError):
    pass


class Exchange(MockExchangeAdapter):
    exchange_id = "BINANCE"

    def __init__(self):
        super().__init__()
        self.events: deque[ExchangeOrderEvent] = deque()

    def start_order_event_stream(self):
        pass

    def poll_order_event(self):
        return self.events.popleft()


def _exercise(halted: bool):
    exchange = Exchange()
    repo = MockOrderRepository()
    with patch("src.core.order_manager.create_redis_client") as factory:
        cache = factory.return_value
        engine = ExecutionEngine(
            db_session=MagicMock(),
            db_session_factory=_make_null_db_session_factory(),
            adapter=exchange,
            clock=MockClock(),
            order_repository=repo,
            audit_external_orders=True,
            is_backtest=False,
        )
    position = {}
    cache.hgetall.return_value = position

    def project_to_cache(*, args):
        position.update(quantity=args[8], entry_price=args[9])

    script = cache.register_script.return_value
    script.side_effect = project_to_cache
    for name, quantity in (("first", FIRST), ("next", NEXT)):
        order = _make_order(name, OrderStatus.SUBMITTED.value, side=OrderSide.BUY)
        order.quantity = quantity
        order.filled_quantity = ZERO
        repo.add_order(order)
        event = ExchangeOrderEvent(
            status="filled",
            product_id=PRODUCT_ID,
            client_order_id=order.client_order_id,
            exchange_order_id=order.exchange_order_id,
            cumulative_filled_quantity=quantity,
            cumulative_average_price=PRICE,
        )
        exchange.events.append(event)
        if name == "first":
            exchange.events.append(event)

    if halted:
        assert engine.halt_and_drain(timeout=1)
    stop = Event()
    workers: list[Thread] = []
    results = []

    def process(event: object):
        result = engine.process_exchange_order_event(cast(ExchangeOrderEvent, event))
        results.append(
            (result, len(repo.trades), script.call_count, position["quantity"])
        )
        return result

    def halt():
        engine.halt_and_drain(timeout=1)

    stream = GenericOrderEventStream(
        adapter_loader=lambda: exchange,
        is_running=lambda: bool(exchange.events),
        stop_event=lambda: stop,
        assert_leadership=lambda: None,
        process_event=process,
        latch_stream_failure=engine.latch_order_event_stream_failure,
        halt_submissions=halt,
        publish_worker=lambda worker: workers.append(cast(Thread, worker)),
        current_worker=lambda: workers[0],
        event_logger=logging.getLogger(__name__),
    )
    stream.start()
    (worker,) = workers
    worker.join(timeout=5)
    assert not worker.is_alive()
    ledger = (
        ("first", FIRST, 1, FIRST),
        ("first", ZERO, 1, FIRST),
        ("next", NEXT, 2, FIRST + NEXT),
    )
    for (result, trades, writes, projected), (name, delta, count, balance) in zip(
        results, ledger[: len(results)], strict=True
    ):
        assert result["order_id"] == name
        assert type(result["fill_quantity"]) is Decimal
        assert result["fill_quantity"] == delta
        assert trades == writes == count
        assert type(projected) is str and Decimal(projected) == balance
    assert all(
        type(t.quantity) is type(t.price) is Decimal
        and t.side is OrderSide.BUY
        and t.product_id == PRODUCT_ID
        and t.price == PRICE
        for t in repo.trades
    )
    booked = [(t.order_id, t.quantity) for t in repo.trades]
    assert booked[:1] == [("first", FIRST)]
    if halted and len(results) == 1 and engine.order_event_stream_failed:
        first = results[0][0]
        assert first["action"] == "unresolved_conditional_order_placement_failed"
        assert first["failures"] == [
            {
                "order_id": "first",
                "order_type": "market",
                "reason": "kill_switch_halted",
            }
        ]
        assert booked == [("first", FIRST)]
        assert [e.client_order_id for e in exchange.events] == ["cli-first", "cli-next"]
        raise HaltedFillStoppedStream(
            "no-leg fill left resend and next fill unconsumed"
        )
    assert len(results) == len(ledger) and not exchange.events
    assert booked == [("first", FIRST), ("next", NEXT)]
    assert all(row[0]["action"] == "applied" for row in results)
    assert not engine.order_event_stream_failed


@pytest.mark.xfail(
    strict=True,
    raises=HaltedFillStoppedStream,
    reason="AUDIT-A-02: halt rejects empty conditional placement and stops the stream",
)
def test_halted_fill():
    _exercise(True)


def test_running_fill():
    _exercise(False)
