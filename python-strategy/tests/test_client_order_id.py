import pytest

from src.core.client_order_id import (
    attempt_client_order_id,
    generate_client_order_id,
    is_valid_client_order_id,
    market_signal_client_order_id,
    parse_client_order_id,
    split_attempt_client_order_id,
)


def test_generate_client_order_id_uses_canonical_format() -> None:
    coid = generate_client_order_id(
        "strategy_1",
        "worker_a",
        "entry",
        clock_ns=lambda: 1704067200000000000,
    )

    parts = coid.split("-")
    assert parts[:3] == ["strategy_1", "worker_a", "entry"]
    assert parts[3].isdigit()
    assert int(parts[3]) >= 1704067200000000000
    assert parse_client_order_id(coid).strategy_id == "strategy_1"
    assert parse_client_order_id(coid).instance_id == "worker_a"
    assert parse_client_order_id(coid).action == "entry"
    assert parse_client_order_id(coid).ts_ns >= 1704067200000000000


def test_strategy_id_may_contain_hyphens_without_ambiguous_parsing() -> None:
    coid = generate_client_order_id(
        "always-long",
        "worker_a",
        "entry",
        clock_ns=lambda: 1704067200000000000,
    )

    assert parse_client_order_id(coid).strategy_id == "always-long"


def test_generate_client_order_id_is_unique_for_repeated_clock_values() -> None:
    coids = {
        generate_client_order_id(
            "strategy_1",
            "worker_a",
            "entry",
            clock_ns=lambda: 1704067200000000000,
        )
        for _ in range(100)
    }

    assert len(coids) == 100
    assert len({parse_client_order_id(coid).ts_ns for coid in coids}) == 100


def test_market_signal_client_order_id_is_replay_stable_and_ordinal_scoped() -> None:
    args = (
        "strategy_1",
        "RITHMIC:MNQ-202609",
        "1m",
        1704067200000,
        "long",
    )

    first = market_signal_client_order_id(*args, 0)
    replay = market_signal_client_order_id(*args, 0)
    second_signal = market_signal_client_order_id(*args, 1)

    assert first == replay
    assert first != second_signal
    assert is_valid_client_order_id(first)


@pytest.mark.parametrize(
    "coid",
    [
        "",
        "missing-parts",
        "strategy-worker-entry-not_numeric",
        "strategy-worker--1704067200000000000",
        "strategy-worker-entry-1704067200000000000-extra",
    ],
)
def test_invalid_client_order_id_rejected(coid: str) -> None:
    assert is_valid_client_order_id(coid) is False
    with pytest.raises(ValueError):
        parse_client_order_id(coid)


@pytest.mark.parametrize(
    "base",
    ["s-i-exit-100", "multi-part-i-exit-100", "s-market-exit_long_0-7", "s-i-x.a1-9"],
)
def test_attempt_ids_round_trip_within_the_id_rules(base: str) -> None:
    assert attempt_client_order_id(base, 1) == base
    assert split_attempt_client_order_id(base) == (base, 1)
    for attempt in (2, 9, 10, 123):
        attempt_id = attempt_client_order_id(base, attempt)
        assert attempt_id != base
        assert parse_client_order_id(attempt_id).ts_ns == parse_client_order_id(base).ts_ns
        assert split_attempt_client_order_id(attempt_id) == (base, attempt)
        assert attempt_client_order_id(attempt_id, 3) == attempt_client_order_id(base, 3)
        assert attempt_client_order_id(attempt_id, 1) == base


def test_attempt_id_format_is_what_the_order_line_matches() -> None:
    assert attempt_client_order_id("s-i-exit-100", 2) == "s-i-exit.a2-100"


def test_attempt_id_keeps_the_length_limit_and_positive_numbers() -> None:
    base = f"{'s' * 114}-i-exit-100"
    longest = f"{'s' * (128 - len('-i-exit.a2-100'))}-i-exit-100"
    assert len(attempt_client_order_id(longest, 2)) == 128
    with pytest.raises(ValueError, match="128"):
        attempt_client_order_id(base + "0000", 2)
    with pytest.raises(ValueError, match="positive"):
        attempt_client_order_id("s-i-exit-100", 0)
