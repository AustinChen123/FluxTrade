import json
import random
import threading
from decimal import Decimal
from pathlib import Path

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError
from sqlalchemy.exc import (
    DatabaseError,
    IntegrityError,
    InterfaceError,
    OperationalError,
)
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from src.core.book_writer import BookWriter
from src.core.interfaces.exchange import ExchangeOrderEvent
from src.core.models import OrderSide
from src.core.orm_models import Order
from src.core.position_book import PositionBook, SnapshotMark

PRODUCT = "RITHMIC:MNQ-202703"
FIXTURE = Path(__file__).parent / "fixtures" / "rithmic_trade1_order_events.json"


def D(value):
    return Decimal(str(value))


def order(cid, strategy="s1", side="buy", quantity=1, basket=None):
    return Order(
        client_order_id=cid,
        strategy_id=strategy,
        product_id=PRODUCT,
        side=side,
        quantity=D(quantity),
        exchange_order_id=basket,
    )


def event(basket, cum, cid=None, side="BUY", status="quantity_unresolved", note="fill"):
    return ExchangeOrderEvent(
        status=status,
        product_id=PRODUCT,
        client_order_id=cid,
        exchange_order_id=basket,
        cumulative_filled_quantity=D(cum),
        raw={"transaction_type": side, "notification_type": note, "quantity": None},
    )


@pytest.fixture
def book():
    value = PositionBook()
    yield value
    value.close()


def view(book):
    return book.view(PRODUCT).result(timeout=2)


def send(book, *events, runtime=1, sequence=1):
    for item in events:
        book.order_event(item, runtime, sequence).result(timeout=2)


def test_recorded_fills_without_quantity_end_in_the_right_book(book):
    book.order_queued(order("client-2", "s1", "buy"))
    book.order_queued(order("client-3", "s2", "sell"))
    for row in json.loads(FIXTURE.read_text()):
        filled = D(row["cumulative_filled_quantity"]) > 0
        send(
            book,
            ExchangeOrderEvent(
                status="quantity_unresolved" if filled else row["status"],
                product_id=PRODUCT,
                client_order_id=row["client_order_id"],
                exchange_order_id=row["basket_id"],
                cumulative_filled_quantity=D(row["cumulative_filled_quantity"]),
                raw={**row, "quantity": None},
            ),
        )
    result = view(book)
    assert result.sleeves == {"s1": D(1), "s2": D(-1)}
    assert (result.manual, result.net) == (D(0), D(0))
    assert [o.done for o in result.orders] == [True, True]


@pytest.mark.parametrize("link", ["ack", "order_row", "event"])
def test_fill_before_the_basket_link_ends_in_the_sleeve(book, link):
    send(book, event("b1", 2, cid="c1" if link == "event" else None))
    assert view(book).manual == D(2)
    book.order_queued(
        order("c1", quantity=2, basket="b1" if link == "order_row" else None)
    )
    if link == "ack":
        book.order_linked("c1", "b1")
    result = view(book)
    assert (result.sleeves, result.manual, result.net) == ({"s1": D(2)}, D(0), D(2))


def test_partials_two_sleeves_opposing_and_a_hand_order(book):
    book.order_queued(order("c1", "s1", "buy", 3, "b1"))
    book.order_queued(order("c2", "s2", "sell", 2, "b2"))
    send(
        book,
        event("b1", 1),
        event("b2", 2, side="SELL"),
        event("b1", 2),
        event("b1", 1),
    )
    send(book, event("hand", 4, side="SELL"), event("hand", 4, side="SELL"))
    result = view(book)
    assert result.sleeves == {"s1": D(2), "s2": D(-2)}
    assert (result.manual, result.net) == (D(-4), D(-4))
    assert [(o.filled, o.done) for o in result.orders] == [(D(2), False), (D(2), True)]


@pytest.mark.parametrize(
    "status,note",
    [
        ("cancelled", "cancel"),
        ("rejected", "reject"),
        ("failed", "status"),
        ("filled", "status"),
        ("quantity_unresolved", "cancel"),
        ("quantity_unresolved", "reject"),
        ("quantity_unresolved", "complete"),
    ],
)
def test_a_terminal_report_ends_the_working_order_and_stays(book, status, note):
    book.order_queued(order("c1", quantity=3))
    send(book, event("b1", 1, cid="c1", status=status, note=note))
    send(book, event("b1", 1, cid="c1", status="open", note="status"))
    assert view(book).orders[0].done


def test_a_non_terminal_report_keeps_the_order_working(book):
    book.order_queued(order("c1", quantity=3))
    send(book, event("b1", 1, cid="c1", status="cancel_rejected", note="notcancelled"))
    assert not view(book).orders[0].done


def test_view_is_immutable(book):
    book.order_queued(order("c1"))
    with pytest.raises(TypeError):
        view(book).sleeves["s1"] = D(9)  # type: ignore[index]


def seeded(book):
    book.order_snapshot([], 1, 0).result(timeout=2)
    book.order_queued(order("c1", quantity=5, basket="b1"))
    send(book, event("b1", 2))


def ask(book):
    return book.pnl_asked(PRODUCT).result(timeout=2)


def answer(book, ticket, net):
    return book.pnl_answer(PRODUCT, ticket, D(net)).result(timeout=2)


def test_pnl_waits_for_the_order_snapshot_of_this_line(book):
    assert ask(book) is None
    seeded(book)
    old = ask(book)
    book.line_lost()
    assert ask(book) is None
    assert answer(book, old, 0) is False
    assert view(book).manual == D(0)


def test_pnl_that_agrees_is_final(book):
    seeded(book)
    assert answer(book, ask(book), 2) is False


def test_pnl_lagging_is_asked_again_and_the_second_answer_is_used(book):
    seeded(book)
    assert answer(book, ask(book), 0) is True
    assert view(book).manual == D(0)
    assert answer(book, ask(book), -1) is False
    result = view(book)
    assert (result.sleeves, result.manual, result.net) == ({"s1": D(2)}, D(-3), D(-1))


def test_the_next_pnl_question_starts_again(book):
    seeded(book)
    answer(book, ask(book), 0)
    answer(book, ask(book), 2)
    assert answer(book, ask(book), 0) is True


def test_pnl_with_a_fill_in_between_is_not_used(book):
    seeded(book)
    assert answer(book, ask(book), 9) is True
    ticket = ask(book)
    send(book, event("b1", 3))
    assert answer(book, ticket, 9) is True
    assert view(book).manual == D(0)


def test_a_repeated_fill_is_no_fill_in_between(book):
    seeded(book)
    ticket = ask(book)
    send(book, event("b1", 2))
    assert answer(book, ticket, 2) is False


def test_a_close_sent_drops_the_open_question(book):
    seeded(book)
    assert answer(book, ask(book), 0) is True
    ticket = ask(book)
    book.close_sent(PRODUCT)
    assert answer(book, ticket, 0) is False
    assert view(book).manual == D(0)
    assert answer(book, ask(book), 0) is True


def test_an_older_question_and_a_silent_pnl_line_leave_manual(book):
    seeded(book)
    send(book, event("hand", 1))
    old = ask(book)
    ask(book)
    assert answer(book, old, 0) is False
    assert view(book).manual == D(1)


def test_snapshot_repairs_with_the_maximum(book):
    book.order_queued(order("c1", quantity=5, basket="b1"))
    send(book, event("b1", 3))
    book.order_snapshot([event("b1", 2), event("hand", 1)], 1, 5).result(timeout=2)
    result = view(book)
    assert (result.sleeves, result.manual) == ({"s1": D(3)}, D(1))


def test_event_sequence_counts_only_within_one_runtime(book):
    book.order_queued(order("c1", quantity=5, basket="b1"))
    assert book.order_event(event("b1", 1), 1, 3).result(timeout=2) is True
    book.order_snapshot([event("b1", 2)], 1, 7).result(timeout=2)
    assert book.order_event(event("b1", 1), 1, 7).result(timeout=2) is False
    assert book.order_event(event("b1", 3), 1, 8).result(timeout=2) is True
    assert book.order_event(event("b1", 4), 2, 1).result(timeout=2) is True
    assert view(book).sleeves == {"s1": D(4)}


def test_any_permutation_and_repetition_gives_the_same_book():
    steps = [
        lambda b: b.order_queued(order("c1", "s1", "buy", 3)),
        lambda b: b.order_queued(order("c2", "s2", "sell", 2)),
        lambda b: b.order_linked("c1", "b1"),
        lambda b: b.order_linked("c2", "b2"),
        lambda b: b.order_event(event("b1", 1), 1, 1),
        lambda b: b.order_event(event("b1", 3), 1, 2),
        lambda b: b.order_event(event("b2", 1, cid="c2", side="SELL"), 1, 3),
        lambda b: b.order_event(event("hand", 2, side="SELL"), 1, 4),
        lambda b: b.order_snapshot(
            [event("b1", 2), event("hand", 1, side="SELL")], 1, 2
        ),
        lambda b: b.order_event(event("b2", 1, note="cancel"), 1, 5),
    ]
    rng = random.Random(1)
    expected = None
    for _ in range(300):
        run = steps + rng.choices(steps, k=rng.randint(0, 8))
        rng.shuffle(run)
        book = PositionBook()
        for step in run:
            step(book)
        result = view(book)
        book.close()
        shape = (
            result.net,
            result.manual,
            dict(result.sleeves),
            sorted(result.orders, key=lambda o: o.client_order_id),
        )
        expected = expected or shape
        assert shape == expected
    assert expected is not None
    assert expected[:3] == (D(0), D(-2), {"s1": D(3), "s2": D(-1)})


def test_a_terminal_report_without_a_fill_quantity_settles_nothing(book):
    book.order_queued(order("c1", quantity=3))
    send(book, event("b1", 1, cid="c1"))
    send(book, ExchangeOrderEvent("cancelled", PRODUCT, "c1", "b1"))
    result = view(book)
    assert (result.orders[0].done, result.orders[0].filled) == (False, D(1))


def test_an_older_event_is_skipped_only_if_the_snapshot_holds_its_fill():
    mark = SnapshotMark.of([event("b1", 1), event("b1", 2)], 1, 7)
    assert mark.covers(event("b1", 2), 1, 7)
    assert not mark.covers(event("b1", 3), 1, 6)
    assert not mark.covers(event("b1", 2), 1, 8)
    assert not mark.covers(event("b1", 2), 2, 7)
    assert not mark.covers(event("b2", 1), 1, 6)


def test_a_silent_second_question_does_not_carry_over(book):
    seeded(book)
    assert answer(book, ask(book), 0) is True
    ask(book)
    assert answer(book, ask(book), 0) is True
    assert view(book).manual == D(0)


def test_a_lost_line_starts_the_pnl_question_again(book):
    seeded(book)
    assert answer(book, ask(book), 0) is True
    book.line_lost()
    book.order_snapshot([], 1, 1).result(timeout=2)
    assert answer(book, ask(book), 0) is True


@pytest.mark.parametrize("from_list", [False, True])
def test_a_fill_after_an_answer_that_changed_manual_asks_pnl_again(book, from_list):
    seeded(book)
    assert answer(book, ask(book), 5) is True
    assert answer(book, ask(book), 5) is False
    assert not view(book).ask_pnl
    assert answer(book, ask(book), 5) is False
    if from_list:
        book.order_snapshot([event("hand", 3)], 1, 2).result(timeout=2)
    else:
        send(book, event("b1", 5))
    assert view(book).ask_pnl
    book.close_sent(PRODUCT)
    assert view(book).ask_pnl
    assert answer(book, ask(book), 5) is True
    assert answer(book, ask(book), 5) is False
    result = view(book)
    assert (result.net, result.ask_pnl) == (D(5), False)


def test_a_fill_after_an_agreeing_answer_asks_nothing(book):
    seeded(book)
    answer(book, ask(book), 2)
    send(book, event("b1", 3))
    assert not view(book).ask_pnl


OTHER = "RITHMIC:MES-202703"


def test_two_products_stay_apart(book):
    book.order_snapshot([], 1, 0)
    book.order_queued(order("c1", quantity=3, basket="b1"))
    other = order("m1", "s2", "sell", 2, "m-b1")
    other.product_id = OTHER
    book.order_queued(other)
    send(book, event("b1", 1))
    mnq = ask(book)
    mes = book.pnl_asked(OTHER).result(timeout=2)
    fill = event("m-b1", 2, side="SELL")
    send(book, ExchangeOrderEvent(**{**vars(fill), "product_id": OTHER}))
    hand = event("m-hand", 4)
    send(book, ExchangeOrderEvent(**{**vars(hand), "product_id": OTHER}))
    book.close_sent(OTHER)
    assert book.pnl_answer(OTHER, mes, D(9)).result(timeout=2) is False
    assert answer(book, mnq, 9) is True
    first, second = view(book), book.view(OTHER).result(timeout=2)
    assert (first.net, first.manual, first.sleeves) == (D(1), D(0), {"s1": D(1)})
    assert (second.net, second.manual, second.sleeves) == (D(2), D(4), {"s2": D(-2)})
    assert [o.client_order_id for o in second.orders] == ["m1"]


def test_short_sell_and_an_enum_side(book):
    book.order_queued(order("c1", side=OrderSide.BUY))
    send(book, event("b1", 1, cid="c1"), event("hand", 3, side="SHORT_SELL"))
    result = view(book)
    assert (result.sleeves, result.manual) == ({"s1": D(1)}, D(-3))


def test_an_event_without_a_basket_and_the_same_order_with_one(book):
    book.order_queued(order("c1", quantity=3))
    send(book, event(None, 2, cid="c1"))
    assert view(book).sleeves == {"s1": D(2)}
    send(book, event("b1", 2, cid="c1"))
    book.order_linked("c1", "b1")
    result = view(book)
    assert (result.sleeves, result.manual) == ({"s1": D(2)}, D(0))
    assert result.orders[0].basket_id == "b1"


def test_the_basket_link_beats_the_client_id_in_a_row(book):
    book.order_queued(order("parent", quantity=2, basket="b1"))
    send(book, event("b1", 2, cid="parent"))
    book.order_queued(order("leg", side="sell", quantity=2))
    book.order_linked("leg", "b-leg")
    send(book, event("b-leg", 2, cid="parent", side="SELL"))
    result = view(book)
    assert (result.sleeves, result.net) == ({"s1": D(0)}, D(0))


class Sink:
    def __init__(self):
        self.alerts = []

    def emit(self, alert):
        self.alerts.append((alert.event_type, alert.reason))
        return True


def test_an_error_on_the_book_thread_is_logged_and_alerted(caplog):
    sink = Sink()
    book = PositionBook(notification_sink=sink)
    bad = ExchangeOrderEvent("open", PRODUCT, "c1", "b1", "1")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        book.order_event(bad, 1, 1).result(timeout=2)
    book.close()
    assert sink.alerts == [("book_failed", "order_event: TypeError")]
    assert "order_event" in caplog.text


@pytest.fixture
def writer():
    value = BookWriter(retry_seconds=0.01)
    yield value
    value.close(timeout=2)


@pytest.mark.parametrize("hung", ["db", "redis"])
def test_a_hung_write_holds_up_neither_the_caller_nor_the_book(book, writer, hung):
    release, done, written = threading.Event(), threading.Event(), []

    def pump():
        writer.put("row", lambda: (release.wait(), written.append(hung)))
        writer.put("fill", lambda: written.append("fill"))
        send(book, event("b1", 1))
        done.set()

    threading.Thread(target=pump, daemon=True).start()
    try:
        assert done.wait(2)
        assert view(book).net == D(1)
        assert written == []
    finally:
        release.set()
    writer.close(timeout=2)
    assert written == [hung, "fill"]


def run_jobs(*jobs):
    """Queue all jobs behind a gate, run them, return the alerts."""
    sink, gate, finished = Sink(), threading.Event(), threading.Event()
    writer = BookWriter(notification_sink=sink, retry_seconds=0.01)
    writer.put("gate", gate.wait)
    for name, job in jobs:
        writer.put(name, job)
    writer.put("end", finished.set)
    gate.set()
    assert finished.wait(2)
    writer.close(timeout=2)
    return sink.alerts


@pytest.mark.parametrize(
    "error",
    [
        OperationalError("s", {}, Exception()),
        InterfaceError("s", {}, Exception()),
        PoolTimeoutError(),
        RedisConnectionError(),
        RedisTimeoutError(),
    ],
    ids=lambda e: type(e).__name__,
)
def test_while_the_store_is_down_nothing_overtakes(error):
    written, failures = [], [2]

    def order_row():
        if failures[0]:
            failures[0] -= 1
            raise error
        written.append("order")

    alerts = run_jobs(
        ("order-row", order_row), ("fill", lambda: written.append("fill"))
    )
    assert written == ["order", "fill"]
    assert alerts == [("book_write_waiting", f"order-row: {type(error).__name__}")]


@pytest.mark.parametrize(
    "error",
    [IntegrityError("s", {}, Exception()), RuntimeError("duplicate row")],
    ids=lambda e: type(e).__name__,
)
def test_a_row_that_can_never_be_written_fails_alone(error):
    written = []

    def broken():
        raise error

    alerts = run_jobs(
        ("first", lambda: written.append(1)),
        ("bad-row", broken),
        ("kill-record", lambda: written.append(2)),
    )
    assert written == [1, 2]
    assert alerts == [("book_write_failed", f"bad-row: {type(error).__name__}")]


def test_close_names_the_job_it_drops_pauses_between_tries_and_writes_the_rest(caplog):
    written, tries, tried = [], [], threading.Event()

    def down():
        tries.append(1)
        tried.set()
        raise RedisConnectionError()

    sink = Sink()
    writer = BookWriter(notification_sink=sink, retry_seconds=60)
    writer.put("order-row", down)
    writer.put("fill", lambda: written.append("next"))
    assert tried.wait(2)
    assert not threading.Event().wait(0.1)
    assert len(tries) == 1
    writer.close(timeout=2)
    assert written == ["next"]
    assert sink.alerts[-1] == ("book_write_lost", "order-row: ConnectionError")
    assert "order-row" in caplog.text


def test_a_hung_close_and_a_late_put_name_what_is_lost(caplog):
    started, release = threading.Event(), threading.Event()
    sink = Sink()
    writer = BookWriter(notification_sink=sink)
    writer.put("hung-row", lambda: (started.set(), release.wait()))
    writer.put("kill-record", lambda: None)
    assert started.wait(2)
    writer.close(timeout=0.05)
    writer.put("late-fill", lambda: None)
    release.set()
    assert sink.alerts == [
        ("book_write_lost", "hung-row"),
        ("book_write_lost", "kill-record"),
        ("book_write_lost", "late-fill"),
    ]
    assert "late-fill" in caplog.text


def test_a_skipped_event_still_reaches_the_book(book):
    book.order_queued(order("c1"))
    book.order_snapshot([event("b1", 1)], 1, 5).result(timeout=2)
    assert book.order_event(event("b1", 1, cid="c1"), 1, 4).result(timeout=2) is False
    result = view(book)
    assert (result.sleeves, result.manual) == ({"s1": D(1)}, D(0))


def test_a_fill_of_another_product_is_no_fill_in_between(book):
    seeded(book)
    ticket = ask(book)
    fill = event("m-hand", 4)
    send(book, ExchangeOrderEvent(**{**vars(fill), "product_id": OTHER}))
    assert answer(book, ticket, 2) is False


@pytest.mark.parametrize(
    "older",
    [
        event("b9", 0, status="rejected", note="reject"),
        event("b9", 0, status="cancelled", note="cancel"),
        ExchangeOrderEvent("rejected", PRODUCT, exchange_order_id="b9"),
        event("b1", 1, status="cancelled", note="cancel"),
        event("b9", 0, status="open", note="status"),
    ],
    ids=[
        "reject-unlisted",
        "cancel-unlisted",
        "no-quantity",
        "cancel-row-open",
        "open-unlisted",
    ],
)
def test_a_snapshot_does_not_cover_a_report_it_does_not_hold(older):
    mark = SnapshotMark.of([event("b1", 1)], 1, 7)
    assert not mark.covers(older, 1, 6)


def test_a_terminal_row_covers_the_terminal_report():
    cancel = event("b1", 1, status="cancelled", note="cancel")
    assert SnapshotMark.of([cancel], 1, 7).covers(cancel, 1, 6)


def test_two_rows_of_one_basket_count_the_higher_fill():
    mark = SnapshotMark.of([event("b1", 2), event("b1", 1)], 1, 7)
    assert mark.covers(event("b1", 2), 1, 6)


def test_a_side_is_learned_from_a_later_row(book):
    send(book, ExchangeOrderEvent("open", PRODUCT, exchange_order_id="hand"))
    book.order_snapshot([event("hand", 2, side="SELL")], 1, 2).result(timeout=2)
    assert view(book).manual == D(-2)
    send(book, ExchangeOrderEvent("open", PRODUCT, exchange_order_id="hand"))
    assert view(book).manual == D(-2)


def test_ask_pnl_is_per_product(book):
    seeded(book)
    answer(book, ask(book), 5)
    answer(book, ask(book), 5)
    send(book, event("b1", 3))
    assert view(book).ask_pnl
    assert not book.view(OTHER).result(timeout=2).ask_pnl


def test_a_dbapi_error_that_lost_the_connection_is_waited_out():
    written, failures = [], [1]

    def order_row():
        if failures[0]:
            failures[0] -= 1
            raise DatabaseError("s", {}, Exception(), connection_invalidated=True)
        written.append("order")

    alerts = run_jobs(
        ("order-row", order_row), ("fill", lambda: written.append("fill"))
    )
    assert written == ["order", "fill"]
    assert alerts == [("book_write_waiting", "order-row: DatabaseError")]


def test_an_alert_sink_that_raises_does_not_end_the_writer(caplog):
    written, finished = [], threading.Event()

    class Broken:
        def emit(self, alert):
            raise OSError("sink")

    def bad():
        raise RuntimeError("duplicate row")

    writer = BookWriter(notification_sink=Broken())
    writer.put("bad-row", bad)
    writer.put("kill-record", lambda: (written.append(1), finished.set()))
    assert finished.wait(2)
    writer.close(timeout=2)
    assert written == [1]
    assert "Alert sink failed" in caplog.text
