from __future__ import annotations

from typing import Callable, Protocol


class RithmicOrderAck(Protocol):
    client_order_id: str
    basket_id: str


class RithmicLedgerOrder(Protocol):
    client_order_id: str | None
    exchange_order_id: str | None
    basket_id: str
    status: str
    notification_type: str | None
    quantity: str
    filled_quantity: str | None
    average_fill_price: str | None


class RithmicLedgerFill(Protocol):
    basket_id: str
    fill_id: str
    fill_quantity: str
    fill_price: str


class RithmicLedgerPosition(Protocol):
    exchange: str
    symbol: str
    net_quantity: str


class RithmicLedgerAccountSummary(Protocol):
    account_balance: str | None
    day_pnl: str | None
    timestamp_ms: int | None


class RithmicLedgerSnapshot(Protocol):
    account_id: str
    account_currency: str | None
    sequence: int | None
    orders: list[RithmicLedgerOrder]
    fills: list[RithmicLedgerFill]


class RithmicPnlPositions(Protocol):
    positions: list[RithmicLedgerPosition]
    account_summary: RithmicLedgerAccountSummary | None


class RithmicLineState(Protocol):
    kind: str
    summary: str
    cause: str
    latch_path: str | None
    since_ms: int


class RithmicPnlClient(Protocol):
    @property
    def is_connected(self) -> bool: ...

    @property
    def stopped_reason(self) -> str | None: ...

    @property
    def line_state(self) -> RithmicLineState | None: ...

    def position(self, time_limit: float) -> RithmicPnlPositions: ...

    def stop(self) -> None: ...


class RithmicOrderEvent(Protocol):
    sequence: int
    account_id: str
    client_order_id: str | None
    basket_id: str
    original_basket_id: str | None
    linked_basket_ids: str | None
    exchange_order_id: str | None
    exchange: str
    symbol: str
    status: str
    notification_type: str
    price: str | None
    trigger_price: str | None
    price_type: str | None
    bracket_type: str | None
    last_fill_quantity: str | None
    last_fill_price: str | None
    cumulative_filled_quantity: str | None
    cumulative_average_price: str | None
    timestamp_ms: int | None


class RithmicOrderClient(Protocol):
    def __init__(self, profile: str, account_id: str | None = None) -> None: ...

    @property
    def is_connected(self) -> bool: ...

    @property
    def line_state(self) -> RithmicLineState | None: ...

    def connection_generation(self) -> int: ...

    def stop(self) -> None: ...

    def resume_submissions(self, generation: int, sequence: int) -> bool: ...

    def submit(
        self,
        client_order_id: str,
        exchange: str,
        symbol: str,
        quantity: str,
        side: str,
        order_type: str,
        price: str | None = None,
    ) -> RithmicOrderAck: ...

    def submit_bracket(
        self,
        client_order_id: str,
        exchange: str,
        symbol: str,
        quantity: str,
        side: str,
        order_type: str,
        price: str | None = None,
        stop_ticks: int | None = None,
        target_ticks: int | None = None,
    ) -> RithmicOrderAck: ...

    def modify_protection(
        self,
        basket_id: str,
        exchange: str,
        symbol: str,
        quantity: str,
        leg_type: str,
        price: str,
    ) -> bool: ...

    def cancel(self, basket_id: str) -> bool: ...

    def exit_position(
        self,
        exchange: str,
        symbol: str,
        window_name: str | None = None,
    ) -> bool: ...

    def lookup(
        self,
        client_order_id: str,
        exchange: str,
        symbol: str,
    ) -> RithmicLedgerOrder | None: ...

    def lookup_attempts(
        self,
        client_order_id: str,
        exchange: str,
        symbol: str,
    ) -> list[RithmicLedgerOrder]: ...

    def snapshot(
        self,
        account_id: str | None = None,
        *,
        fill_window: tuple[int, int] | None = None,
        time_limit: float | None = None,
    ) -> RithmicLedgerSnapshot: ...

    def start_pnl(self, snapshot: RithmicLedgerSnapshot) -> RithmicPnlClient: ...

    def poll_event(self) -> RithmicOrderEvent | None: ...


type RithmicOrderClientFactory = Callable[[str, str | None], RithmicOrderClient]
