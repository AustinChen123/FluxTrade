from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    from src.core.adapters.rithmic_adapter import RithmicExchangeAdapter
    from src.core.adapters.rithmic_native_types import (
        RithmicLedgerOrder,
        RithmicLedgerPosition,
        RithmicLedgerSnapshot,
        RithmicPnlClient,
        RithmicPnlPositions,
    )

_LOGGER = logging.getLogger("RithmicAdapter")


class RithmicLiveSnapshot:
    def __init__(
        self,
        order: RithmicLedgerSnapshot,
        pnl: RithmicPnlPositions | None,
        positions_unknown: str,
        history_asked: bool,
        runtime: int,
    ) -> None:
        self.ledger = order
        self.runtime = runtime
        self.account_id = order.account_id
        self.account_currency = order.account_currency
        self.sequence = order.sequence
        self.orders = order.orders
        self.fills = order.fills
        self.account_summary = None if pnl is None else pnl.account_summary
        self._positions = None if pnl is None else pnl.positions
        self._positions_unknown = positions_unknown
        self._history_asked = history_asked

    @property
    def positions(self) -> list[RithmicLedgerPosition]:
        if self._positions is None:
            raise RuntimeError(f"rithmic_positions_unknown: {self._positions_unknown}")
        return list(self._positions)

    @property
    def order_history(self) -> list[RithmicLedgerOrder]:
        if self._history_asked:
            raise RuntimeError("rithmic_order_history_unavailable")
        return []


def load_rithmic_live_snapshot(
    adapter: RithmicExchangeAdapter,
    pnl_client: object | None,
    profile: str,
    account_id: str | None,
    *,
    recovery_basket_ids: list[str] | None = None,
    fill_start_index: int | None = None,
    fill_finish_index: int | None = None,
    position_time_limit: float = 30.0,
) -> Any:
    del profile
    with adapter._client_lock:
        client = adapter._require_client()
        runtime = adapter._order_runtime
    fill_window = (
        None
        if fill_start_index is None
        else (fill_start_index, cast(int, fill_finish_index))
    )
    order = client.snapshot(account_id, fill_window=fill_window)
    pnl = None
    unknown = "rithmic_pnl_not_started"
    if pnl_client is not None:
        try:
            pnl = cast("RithmicPnlClient", pnl_client).position(position_time_limit)
        except RuntimeError as error:
            unknown = str(error)
            _LOGGER.warning("Rithmic PNL position unknown: %s", unknown)
    return RithmicLiveSnapshot(order, pnl, unknown, bool(recovery_basket_ids), runtime)
