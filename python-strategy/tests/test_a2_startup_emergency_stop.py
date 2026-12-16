import json
from decimal import Decimal
from unittest.mock import MagicMock, call, patch

import pytest

from conftest import MockClock, MockExchangeAdapter
from src.core.engine import StrategyEngine
from src.core.models import OrderStatus
from tests.test_ops_safety import PRODUCT_ID, _make_order, _make_position


def _startup(state: str, *, failed_lookup: bool, expected_calls: int):
    held = Decimal("2")
    account = MagicMock()
    account.get_all_positions.return_value = [_make_position(quantity=Decimal("2"))]
    adapter = MockExchangeAdapter()
    lookup = MagicMock(side_effect=RuntimeError("order status unavailable"))
    adapter.get_order_by_client_id = lookup
    boot = {"state": "CLEAN", "boot_id": "previous"}
    with (
        patch("src.core.engine.create_redis_client") as redis,
        patch("src.core.order_manager.create_redis_client"),
    ):
        engine = StrategyEngine(
            db_session=MagicMock(),
            db_session_factory=MagicMock(),
            clock=MockClock(),
            adapter=adapter,
            adapter_config={
                "mode": "live",
                "balance_asset": "USDT",
                "instrument_product_ids": [PRODUCT_ID],
            },
            account_service=account,
            audit_external_orders=True,
            is_backtest=False,
        )

    redis.return_value.get.side_effect = {
        engine._system_state_key: state,
        engine._system_boot_state_key: json.dumps(boot),
    }.get
    safety = engine.ops_safety
    safety.latest_kill_switch_state = MagicMock(return_value=state)
    safety.latest_engine_boot_state = MagicMock(return_value=boot)
    safety.persist_engine_boot_state = MagicMock()
    kill = MagicMock(return_value={})
    safety.kill_switch = kill
    repo = MagicMock()
    repo.list_legacy_orders_by_statuses.return_value = []
    order = _make_order("pending", OrderStatus.SUBMITTED.value)
    repo.list_client_orders_by_statuses.return_value = [order] if failed_lookup else []
    engine.execution_engine.order_manager.repo = repo
    engine.notification_dispatcher.start = MagicMock()
    for phase in (
        "_start_command_listener",
        "_reconcile_startup_balance",
        "_initialize_strategy_state_cache_on_startup",
        "_start_strategy_state_subscriber_on_startup",
        "_start_exchange_order_event_stream",
        "_start_heartbeat",
        "_start_runtime_reconciliation",
        "scan_strategies",
        "_restore_active_strategies_on_startup",
    ):
        setattr(engine, phase, MagicMock())

    check = engine._check_system_state
    causes = []

    def assess():
        locked = check()
        causes.append(engine._startup_lock_cause)
        return locked

    engine._check_system_state = assess
    engine.startup()
    assert causes == ["explicit_lockdown" if state == "LOCKDOWN" else None]

    (position,) = engine.account_service.get_all_positions()
    assert position.product_id == PRODUCT_ID
    assert type(position.quantity) is Decimal and position.quantity == held
    assert not adapter.open_orders
    assert engine._kill_switch_halted is (state == "LOCKDOWN")
    if failed_lookup:
        lookup.assert_called_once_with("cli-pending", PRODUCT_ID, order_type="market")
        assert engine._startup_reconciliation_entry_admission_safe is False
    else:
        lookup.assert_not_called()
        assert engine._startup_reconciliation_entry_admission_safe is True
    count = kill.call_count
    assert count == expected_calls, f"startup kill expected={expected_calls}, observed={count}"
    assert kill.call_args_list == [
        call(actor="startup_recovery", reason="persisted_lockdown")
    ] * expected_calls


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError, match=r"\Astartup kill expected=1, observed=0(?:\n|\Z)"
    ),
    reason="AUDIT-A-06: failed order lookup overwrites explicit_lockdown and skips startup kill",
)
def test_explicit_lockdown_with_failed_lookup():
    _startup("LOCKDOWN", failed_lookup=True, expected_calls=1)


def test_clean_boot_with_failed_lookup():
    _startup("OK", failed_lookup=True, expected_calls=0)


def test_explicit_lockdown_without_pending_orders():
    _startup("LOCKDOWN", failed_lookup=False, expected_calls=1)
