"""Position book in memory: its own thread, no I/O."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from decimal import Decimal
from functools import wraps
from types import MappingProxyType
from typing import Concatenate, ParamSpec, TypeVar

from src.core.book_writer import raise_alert
from src.core.interfaces.exchange import ExchangeOrderEvent
from src.core.notifications import NotificationSink
from src.core.orm_models import Order

_TERMINAL_STATUSES = frozenset({"filled", "cancelled", "rejected", "failed"})
_TERMINAL_NOTIFICATIONS = frozenset({"cancel", "reject", "complete"})
_SIDES = {"BUY": 1, "SELL": -1, "SHORT_SELL": -1}
_ZERO = Decimal(0)

P = ParamSpec("P")
R = TypeVar("R")


@dataclass(frozen=True)
class BookOrder:
    client_order_id: str
    strategy_id: str
    product_id: str
    side: int
    quantity: Decimal
    basket_id: str | None
    filled: Decimal = _ZERO
    done: bool = False


@dataclass(frozen=True)
class BookView:
    net: Decimal
    manual: Decimal
    sleeves: Mapping[str, Decimal]
    orders: tuple[BookOrder, ...]
    ask_pnl: bool


def _event_key(event: ExchangeOrderEvent) -> str | None:
    return event.exchange_order_id or event.client_order_id


def _is_terminal(event: ExchangeOrderEvent) -> bool:
    note = str((event.raw or {}).get("notification_type") or "").lower()
    return event.status in _TERMINAL_STATUSES or note in _TERMINAL_NOTIFICATIONS


@dataclass(frozen=True)
class SnapshotMark:
    """What one ORDER snapshot holds, to tell which queued events it replaces."""

    runtime: int
    sequence: int
    filled: Mapping[str, Decimal]
    ended: frozenset[str]

    @classmethod
    def of(
        cls, rows: Iterable[ExchangeOrderEvent], runtime: int, sequence: int
    ) -> SnapshotMark:
        rows = tuple(rows)
        filled: dict[str, Decimal] = {}
        for row in rows:
            key = _event_key(row)
            if key:
                filled[key] = max(
                    filled.get(key, _ZERO), row.cumulative_filled_quantity or _ZERO
                )
        ended = frozenset(_event_key(row) or "" for row in rows if _is_terminal(row))
        return cls(runtime, sequence, MappingProxyType(filled), ended)

    def covers(self, event: ExchangeOrderEvent, runtime: int, sequence: int) -> bool:
        key = _event_key(event) or ""
        return (
            runtime == self.runtime
            and sequence <= self.sequence
            and key in self.filled
            and (event.cumulative_filled_quantity or _ZERO) <= self.filled[key]
            and (key in self.ended or not _is_terminal(event))
        )


@dataclass
class _Basket:
    product_id: str
    client_ids: set[str] = field(default_factory=set)
    filled: Decimal = _ZERO
    side: int = 0
    done: bool = False


def _on_book_thread(
    method: Callable[Concatenate[PositionBook, P], R],
) -> Callable[Concatenate[PositionBook, P], Future[R]]:
    @wraps(method)
    def submit(self: PositionBook, *args: P.args, **kwargs: P.kwargs) -> Future[R]:
        def run() -> R:
            try:
                return method(self, *args, **kwargs)
            except Exception as error:
                raise_alert(self._sink, "book_failed", method.__name__, error)
                raise

        return self._thread.submit(run)

    return submit


class PositionBook:
    """Every call runs on the book thread, in call order, and returns a Future."""

    def __init__(self, *, notification_sink: NotificationSink | None = None) -> None:
        self._sink = notification_sink
        self._thread = ThreadPoolExecutor(1, thread_name_prefix="position-book")
        self._orders: dict[str, BookOrder] = {}
        self._links: dict[str, str] = {}
        self._basket_of: dict[str, str] = {}
        self._baskets: dict[str, _Basket] = {}
        self._hand: dict[str, Decimal] = {}
        self._fills: dict[str, int] = {}
        self._questions: dict[str, tuple[int, int]] = {}
        self._asked_twice: set[str] = set()
        self._adjusted: set[str] = set()
        self._ask_pnl: set[str] = set()
        self._tickets = 0
        self._seeded = False
        self._snapshot: SnapshotMark | None = None

    def close(self) -> None:
        self._thread.shutdown()

    def order_queued(self, order: Order) -> Future[None]:
        side = str(getattr(order.side, "value", order.side)).lower()
        return self._add_order(
            BookOrder(
                client_order_id=str(order.client_order_id),
                strategy_id=str(order.strategy_id),
                product_id=str(order.product_id),
                side=1 if side == "buy" else -1,
                quantity=order.quantity,
                basket_id=order.exchange_order_id,
            )
        )

    @_on_book_thread
    def _add_order(self, order: BookOrder) -> None:
        self._orders[order.client_order_id] = order
        if order.basket_id:
            self._link(order.client_order_id, order.basket_id)

    @_on_book_thread
    def order_linked(self, client_order_id: str, basket_id: str) -> None:
        self._link(client_order_id, basket_id)

    @_on_book_thread
    def order_event(
        self, event: ExchangeOrderEvent, runtime: int, sequence: int
    ) -> bool:
        """False: the last ORDER snapshot already holds it (SnapshotMark.covers)."""
        self._apply(event)
        return not (
            self._snapshot is not None
            and self._snapshot.covers(event, runtime, sequence)
        )

    @_on_book_thread
    def order_snapshot(
        self, rows: Iterable[ExchangeOrderEvent], runtime: int, sequence: int
    ) -> None:
        rows = tuple(rows)
        for row in rows:
            self._apply(row)
        self._snapshot = SnapshotMark.of(rows, runtime, sequence)
        self._seeded = True

    @_on_book_thread
    def line_lost(self) -> None:
        self._seeded = False
        self._questions.clear()
        self._asked_twice.clear()

    @_on_book_thread
    def close_sent(self, product_id: str) -> None:
        self._questions.pop(product_id, None)
        self._asked_twice.discard(product_id)

    @_on_book_thread
    def pnl_asked(self, product_id: str) -> int | None:
        """Ticket for one PNL question; None until the ORDER snapshot has ended."""
        if not self._seeded:
            return None
        if product_id in self._questions:
            self._asked_twice.discard(product_id)
        self._tickets += 1
        self._questions[product_id] = (self._tickets, self._fills.get(product_id, 0))
        return self._tickets

    @_on_book_thread
    def pnl_answer(self, product_id: str, ticket: int, net: Decimal) -> bool:
        """True: the caller must ask once more."""
        question = self._questions.get(product_id)
        if question is None or question[0] != ticket:
            return False
        del self._questions[product_id]
        if question[1] != self._fills.get(product_id, 0):
            return True
        current = self._view(product_id)
        if net != current.net and product_id not in self._asked_twice:
            self._asked_twice.add(product_id)
            return True
        self._asked_twice.discard(product_id)
        self._ask_pnl.discard(product_id)
        if net != current.net:
            self._adjusted.add(product_id)
        self._hand[product_id] = self._hand.get(product_id, _ZERO) + net - current.net
        return False

    @_on_book_thread
    def view(self, product_id: str) -> BookView:
        return self._view(product_id)

    def _link(self, client_order_id: str, basket_id: str) -> None:
        self._links[basket_id] = client_order_id
        self._basket_of[client_order_id] = basket_id

    def _apply(self, event: ExchangeOrderEvent) -> None:
        key = _event_key(event)
        if not key:
            return
        raw = event.raw or {}
        basket = self._baskets.setdefault(key, _Basket(event.product_id))
        if event.client_order_id:
            basket.client_ids.add(event.client_order_id)
        basket.side = basket.side or _SIDES.get(
            str(raw.get("transaction_type") or "").upper(), 0
        )
        filled = event.cumulative_filled_quantity
        basket.done = basket.done or (filled is not None and _is_terminal(event))
        if filled is not None and filled > basket.filled:
            basket.filled = filled
            self._fills[event.product_id] = self._fills.get(event.product_id, 0) + 1
            if event.product_id in self._adjusted:
                self._adjusted.discard(event.product_id)
                self._ask_pnl.add(event.product_id)

    def _view(self, product_id: str) -> BookView:
        filled: dict[str, Decimal] = {}
        done: set[str] = set()
        manual = self._hand.get(product_id, _ZERO)
        for key, basket in self._baskets.items():
            if basket.product_id != product_id:
                continue
            owner = self._links.get(key)
            if owner not in self._orders:
                owner = next((c for c in basket.client_ids if c in self._orders), None)
            if owner is None:
                manual += basket.side * basket.filled
                continue
            filled[owner] = max(filled.get(owner, _ZERO), basket.filled)
            if basket.done:
                done.add(owner)
        orders: list[BookOrder] = []
        sleeves: dict[str, Decimal] = {}
        for client_id, order in self._orders.items():
            if order.product_id != product_id:
                continue
            total = filled.get(client_id, _ZERO)
            sleeves[order.strategy_id] = (
                sleeves.get(order.strategy_id, _ZERO) + order.side * total
            )
            orders.append(
                BookOrder(
                    client_order_id=client_id,
                    strategy_id=order.strategy_id,
                    product_id=product_id,
                    side=order.side,
                    quantity=order.quantity,
                    basket_id=order.basket_id or self._basket_of.get(client_id),
                    filled=total,
                    done=client_id in done or total >= order.quantity,
                )
            )
        return BookView(
            net=sum(sleeves.values(), manual),
            manual=manual,
            sleeves=MappingProxyType(sleeves),
            orders=tuple(orders),
            ask_pnl=product_id in self._ask_pnl,
        )
