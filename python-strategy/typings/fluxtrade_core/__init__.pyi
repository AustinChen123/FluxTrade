from __future__ import annotations

from typing import Never, final

_ProfileBin = tuple[int, str, str, int]
_ProfileDay = tuple[int, int, list[_ProfileBin] | tuple[_ProfileBin, ...]]

@final
class VolumeProfileMergeResult:
    def __init__(self, _not_constructible: Never) -> None: ...
    @property
    def product_id(self) -> str: ...
    @property
    def window_start_ms(self) -> int: ...
    @property
    def window_end_ms(self) -> int: ...
    @property
    def bin_origin(self) -> str: ...
    @property
    def bin_step(self) -> str: ...
    @property
    def unit(self) -> str: ...
    @property
    def bins(self) -> list[tuple[int, str, str, int]]: ...
    @property
    def base_volume(self) -> str: ...
    @property
    def quote_volume(self) -> str: ...
    @property
    def aggregate_count(self) -> int: ...
    @property
    def poc_index(self) -> int | None: ...
    @property
    def poc_low(self) -> str | None: ...
    @property
    def poc_high_exclusive(self) -> str | None: ...

def merge_volume_profiles(
    product_id: str,
    bin_origin: str,
    bin_step: str,
    unit: str,
    days: list[_ProfileDay] | tuple[_ProfileDay, ...],
    output_step: str,
) -> VolumeProfileMergeResult: ...

class Candlestick:
    product_id: str
    timeframe: str
    timestamp: int
    open: str
    high: str
    low: str
    close: str
    volume: str

    def __init__(
        self,
        product_id: str,
        timeframe: str,
        timestamp: int,
        open: str,
        high: str,
        low: str,
        close: str,
        volume: str,
    ) -> None: ...

class Trade:
    id: str
    product_id: str
    price: str
    quantity: str
    side: str
    timestamp: int

    def __init__(
        self,
        id: str,
        product_id: str,
        price: str,
        quantity: str,
        side: str,
        timestamp: int,
    ) -> None: ...

class Order:
    id: str
    product_id: str
    strategy_id: str
    side: str
    order_type: str
    price: str
    quantity: str
    timestamp: int
    trigger_price: str | None
    trailing_distance: str | None
    linked_order_id: str | None
    reduce_only: bool
    parent_order_id: str | None

    def __init__(
        self,
        id: str,
        product_id: str,
        side: str,
        order_type: str,
        price: str,
        quantity: str,
        timestamp: int,
        trigger_price: str | None = None,
        trailing_distance: str | None = None,
        linked_order_id: str | None = None,
        strategy_id: str = "",
        reduce_only: bool = False,
        parent_order_id: str | None = None,
    ) -> None: ...

class FillEvent:
    order_id: str
    product_id: str
    strategy_id: str
    price: str
    quantity: str
    fee: str
    timestamp: int
    fill_type: str

    def __init__(
        self,
        order_id: str,
        product_id: str,
        price: str,
        quantity: str,
        fee: str,
        timestamp: int,
        fill_type: str = "MARKET",
        strategy_id: str = "",
    ) -> None: ...

class Position:
    product_id: str
    strategy_id: str
    side: str
    quantity: str
    entry_price: str
    unrealized_pnl: str

    def __init__(
        self,
        product_id: str,
        side: str,
        quantity: str,
        entry_price: str,
        unrealized_pnl: str,
        strategy_id: str = "",
    ) -> None: ...

class ScaledCandlestick:
    product_id: str
    timeframe: str
    timestamp: int
    open_units: int
    high_units: int
    low_units: int
    close_units: int
    volume_units: int

    def __init__(
        self,
        product_id: str,
        timeframe: str,
        timestamp: int,
        open_units: int,
        high_units: int,
        low_units: int,
        close_units: int,
        volume_units: int,
    ) -> None: ...

class CandleAggregator:
    def __init__(self) -> None: ...
    def add_candle(
        self, candle: Candlestick, target_timeframe: str
    ) -> Candlestick | None: ...
    def reset_product(self, product_id: str) -> None: ...
    @staticmethod
    def can_aggregate(source_timeframe: str, target_timeframe: str) -> bool: ...

class PyMatchingEngine:
    balance: str
    positions: dict[str, Position]
    open_orders: list[Order]

    def __init__(
        self,
        initial_balance: str,
        maker_fee: str = "0",
        taker_fee: str = "0",
        contract_multiplier: str = "1",
        fee_model: str = "percentage_notional",
        settlement_model: str = "derivatives",
        base_asset: str = "",
        quote_asset: str = "",
        spot_fee_asset: str = "quote",
        market_slippage_bps: str = "0",
        market_slippage_price_tick: str | None = None,
        spot_quantity_step: str | None = None,
    ) -> None: ...
    def submit_order(self, order: Order) -> str: ...
    def get_positions(self) -> dict[str, Position]: ...
    def get_position(self, strategy_id: str, product_id: str) -> Position | None: ...
    def drain_rejections(self) -> list[dict[str, str]]: ...
    def drain_warnings(self) -> list[dict[str, str]]: ...
    def get_asset_balance(self, asset: str, balance_type: str) -> str: ...
    def apply_external_funding(self, asset: str, amount: str) -> str: ...
    def cash_spot_account_snapshot(self, mark_price: str) -> dict[str, str]: ...
    def on_candle(self, candle: Candlestick) -> list[FillEvent]: ...
    def on_matching_tick(self, candle: Candlestick) -> list[FillEvent]: ...
    def set_scaled_precision(self, price_tick: str, volume_step: str) -> None: ...
    def on_scaled_candle(self, candle: ScaledCandlestick) -> list[FillEvent]: ...
    def cancel_order(self, order_id: str) -> bool: ...
class ScenarioReplayInputError(ValueError): ...
class ScenarioReplayLookupError(LookupError): ...
class ScenarioReplayConflictError(ValueError): ...
class ScenarioReplayInvariantError(RuntimeError): ...

class _SyntheticScenarioReplaySession:
    def __init__(self, profile_id: str, account_key: str, configuration: str | None = None) -> None: ...
    def apply_group(self, request: str) -> str: ...
    def capture_snapshot(self, request: str) -> str: ...
    def build_delivery(self, request: str) -> str: ...
    def inspect_state(self) -> str: ...
    def historical_market_step(self, request: str) -> str: ...
