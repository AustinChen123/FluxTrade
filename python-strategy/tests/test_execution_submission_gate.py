from __future__ import annotations

import threading
import sys
import time
from unittest.mock import MagicMock

import pytest

from src.core.execution_submission_gate import (
    DrainCoordinatorUnavailable,
    ExecutionSubmissionGate,
)
from src.core.models import SignalType


_EXIT = {"signal": MagicMock(), "resend": MagicMock()}


def _gate() -> tuple[ExecutionSubmissionGate, MagicMock]:
    logger = MagicMock()
    return (
        ExecutionSubmissionGate(
            lambda: logger.exception("Submission drain callback failed")
        ),
        logger,
    )


@pytest.mark.parametrize(
    ("kill_halted", "reconcile_halted", "stream_failed", "expected"),
    [
        (False, False, False, None),
        (True, False, False, "kill_switch_halted"),
        (False, True, False, "reconcile_halted"),
        (True, True, False, "kill_switch_halted"),
        (False, False, True, "order_event_stream_failed"),
        (True, False, True, "kill_switch_halted"),
        (False, True, True, "order_event_stream_failed"),
        (True, True, True, "kill_switch_halted"),
    ],
)
def test_admission_matrix_preserves_independent_halts_and_reason_precedence(
    kill_halted: bool,
    reconcile_halted: bool,
    stream_failed: bool,
    expected: str | None,
) -> None:
    gate, _logger = _gate()
    if reconcile_halted:
        gate.claim_reconcile_halt()
    if stream_failed:
        gate.latch_order_event_stream_failure()
    if kill_halted:
        assert gate.halt_and_drain(timeout=0) is True

    assert gate.try_begin_submission() == expected

    assert gate.submissions_halted is kill_halted
    assert gate.reconcile_halted is reconcile_halted
    assert gate.order_event_stream_failed is stream_failed
    assert gate.in_flight == (1 if expected is None else 0)
    if expected is None:
        gate.finish_submission()
        assert gate.in_flight == 0


def test_resuming_each_halt_never_clears_the_other() -> None:
    gate, _logger = _gate()
    gate.halt_for_reconcile(timeout=0)
    gate.halt_and_drain(timeout=0)

    gate.resume_after_reconcile()
    assert gate.reconcile_halted is False
    assert gate.submissions_halted is True

    gate.halt_for_reconcile(timeout=0)
    gate.resume_submissions()
    assert gate.reconcile_halted is True
    assert gate.submissions_halted is False


def test_order_event_stream_failure_is_process_lifetime_and_blocks_new_risk() -> (
    None
):
    gate, _logger = _gate()

    gate.latch_order_event_stream_failure()
    gate.resume_submissions()
    gate.resume_after_reconcile()

    assert gate.order_event_stream_failed is True
    assert gate.try_begin_submission() == "order_event_stream_failed"
    token = gate.begin_authoritative_exit(**_EXIT)
    assert token is not None
    gate.finish_authoritative_exit(resume_after_reconcile=True, reconcile_generation=token)
    assert gate.in_flight == 0


def test_order_event_stream_failure_latch_is_idempotent_across_threads() -> None:
    gate, _logger = _gate()
    threads = [
        threading.Thread(target=gate.latch_order_event_stream_failure) for _ in range(4)
    ]

    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=1)

    assert all(not thread.is_alive() for thread in threads)
    assert gate.order_event_stream_failed is True
    assert gate.try_begin_submission() == "order_event_stream_failed"


def test_queued_callbacks_detach_only_on_zero_and_run_fifo_exactly_once() -> None:
    gate, _logger = _gate()
    assert gate.try_begin_submission() is None
    assert gate.try_begin_submission() is None
    calls: list[str] = []
    gate.run_when_submissions_drained(lambda: calls.append("first"))
    gate.run_when_submissions_drained(lambda: calls.append("second"))

    gate.finish_submission()
    assert calls == []

    gate.finish_submission()
    assert calls == ["first", "second"]
    assert gate.in_flight == 0


def test_immediate_callback_runs_outside_lock_and_propagates_original_error() -> None:
    gate, logger = _gate()
    observed: list[bool] = []

    def prove_lock_released() -> None:
        completed = threading.Event()
        thread = threading.Thread(
            target=lambda: (observed.append(gate.reconcile_halted), completed.set())
        )
        thread.start()
        assert completed.wait(timeout=1)
        thread.join(timeout=1)
        assert not thread.is_alive()

    gate.run_when_submissions_drained(prove_lock_released)
    assert observed == [False]

    sentinel = RuntimeError("immediate callback sentinel")
    with pytest.raises(RuntimeError) as raised:
        gate.run_when_submissions_drained(lambda: (_ for _ in ()).throw(sentinel))

    assert raised.value is sentinel
    logger.exception.assert_not_called()


def test_queued_callback_error_is_logged_and_does_not_skip_later_callbacks() -> None:
    logger = MagicMock()
    error_contexts: list[BaseException | None] = []
    logger.exception.side_effect = lambda *_args: error_contexts.append(sys.exception())
    gate = ExecutionSubmissionGate(
        lambda: logger.exception("Submission drain callback failed")
    )
    assert gate.try_begin_submission() is None
    sentinel = RuntimeError("queued callback sentinel")
    calls: list[str] = []
    gate.run_when_submissions_drained(lambda: (_ for _ in ()).throw(sentinel))
    gate.run_when_submissions_drained(lambda: calls.append("after-error"))

    gate.finish_submission()

    assert calls == ["after-error"]
    logger.exception.assert_called_once_with("Submission drain callback failed")
    assert error_contexts == [sentinel]


def test_queued_callback_runs_outside_lock_and_can_reenter_gate() -> None:
    gate, _logger = _gate()
    assert gate.try_begin_submission() is None
    completed = threading.Event()

    def callback() -> None:
        thread = threading.Thread(
            target=lambda: (gate.claim_reconcile_halt(), completed.set())
        )
        thread.start()
        assert completed.wait(timeout=1)
        thread.join(timeout=1)
        assert not thread.is_alive()

    gate.run_when_submissions_drained(callback)
    gate.finish_submission()

    assert gate.reconcile_halted is True


def test_matching_and_stale_tracked_reconcile_claims_are_consumed() -> None:
    gate, _logger = _gate()
    assert gate.halt_for_reconcile(timeout=0) is True
    first_generation = gate.generation

    gate.resume_after_reconcile()
    assert gate.reconcile_halted is False

    assert gate.halt_for_reconcile(timeout=0) is True
    tracked_generation = gate.generation
    raw_generation = gate.claim_reconcile_halt()
    assert raw_generation == tracked_generation + 1

    gate.resume_after_reconcile()
    assert gate.reconcile_halted is True
    assert gate.generation == raw_generation

    gate.resume_after_reconcile()
    assert gate.reconcile_halted is False
    assert first_generation < tracked_generation < raw_generation


def test_reconcile_claims_are_thread_local_and_newer_cross_thread_claim_wins() -> None:
    gate, _logger = _gate()
    first_claimed = threading.Event()
    second_claimed = threading.Event()
    resume_first = threading.Event()
    resume_second = threading.Event()
    first_resumed = threading.Event()
    second_resumed = threading.Event()

    def first_owner() -> None:
        gate.halt_for_reconcile(timeout=0)
        first_claimed.set()
        assert resume_first.wait(timeout=1)
        gate.resume_after_reconcile()
        first_resumed.set()

    def second_owner() -> None:
        assert first_claimed.wait(timeout=1)
        gate.halt_for_reconcile(timeout=0)
        second_claimed.set()
        assert resume_second.wait(timeout=1)
        gate.resume_after_reconcile()
        second_resumed.set()

    first_thread = threading.Thread(target=first_owner)
    second_thread = threading.Thread(target=second_owner)
    first_thread.start()
    second_thread.start()
    assert second_claimed.wait(timeout=1)
    newer_generation = gate.generation

    resume_first.set()
    assert first_resumed.wait(timeout=1)
    assert gate.reconcile_halted is True
    assert gate.generation == newer_generation

    resume_second.set()
    assert second_resumed.wait(timeout=1)
    first_thread.join(timeout=1)
    second_thread.join(timeout=1)

    assert not first_thread.is_alive()
    assert not second_thread.is_alive()
    assert gate.reconcile_halted is False


def test_tracked_then_raw_safety_claim_advances_two_generations() -> None:
    gate, _logger = _gate()
    initial_generation = gate.generation

    gate.halt_for_reconcile(timeout=0)
    gate.claim_reconcile_halt()

    assert gate.generation == initial_generation + 2
    gate.resume_after_reconcile()
    assert gate.reconcile_halted is True


def test_authoritative_begin_preserves_existing_halts() -> None:
    kill_gate, _logger = _gate()
    kill_gate.halt_and_drain(timeout=0, covers_closes=False)
    kill_generation = kill_gate.generation
    token = kill_gate.begin_authoritative_exit(**_EXIT)
    assert token is not None
    kill_gate.finish_authoritative_exit(resume_after_reconcile=True, reconcile_generation=token)
    assert kill_gate.generation == kill_generation
    assert kill_gate.in_flight == 0

    reconcile_gate, _logger = _gate()
    reconcile_gate.claim_reconcile_halt()
    reconcile_generation = reconcile_gate.generation
    token = reconcile_gate.begin_authoritative_exit(**_EXIT)
    assert token is not None
    reconcile_gate.finish_authoritative_exit(resume_after_reconcile=True, reconcile_generation=token)
    assert reconcile_gate.generation == reconcile_generation
    assert reconcile_gate.in_flight == 0


def test_authoritative_exit_does_not_drain_or_finish_an_entry() -> None:
    gate, _logger = _gate()
    assert gate.try_begin_submission() is None
    token = gate.begin_authoritative_exit(**_EXIT)
    assert token is not None
    assert gate.reconcile_halted
    assert gate.try_begin_submission() == "reconcile_halted"
    assert gate.in_flight == 2
    assert gate.halt_and_drain(timeout=0) is False
    gate.finish_authoritative_exit(resume_after_reconcile=True, reconcile_generation=token)
    assert gate.in_flight == 1
    assert gate.submissions_halted
    assert not gate.reconcile_halted
    gate.finish_submission()
    assert gate.in_flight == 0


@pytest.mark.parametrize("resume_after_reconcile", [False, True])
def test_authoritative_finish_obeys_explicit_resume_disposition(
    resume_after_reconcile: bool,
) -> None:
    gate, _logger = _gate()
    generation = gate.begin_authoritative_exit(**_EXIT)
    assert generation is not None
    assert gate.in_flight == 1
    assert gate.authoritative_exit_active is True
    second = gate.begin_authoritative_exit(**_EXIT)
    assert second is not None and second != generation
    gate.finish_authoritative_exit(resume_after_reconcile=True, reconcile_generation=second)
    assert gate.authoritative_exit_active

    gate.finish_authoritative_exit(
        resume_after_reconcile=resume_after_reconcile,
        reconcile_generation=generation,
    )

    assert gate.in_flight == 0
    assert gate.reconcile_halted is (not resume_after_reconcile)


@pytest.mark.parametrize("resume_after_reconcile", [False, True])
def test_authoritative_finish_drains_queued_callbacks_with_error_context(
    resume_after_reconcile: bool,
) -> None:
    logger = MagicMock()
    error_contexts: list[BaseException | None] = []
    logger.exception.side_effect = lambda *_args: error_contexts.append(sys.exception())
    gate = ExecutionSubmissionGate(
        lambda: logger.exception("Submission drain callback failed")
    )
    generation = gate.begin_authoritative_exit(**_EXIT)
    assert generation is not None
    sentinel = RuntimeError("authoritative callback sentinel")
    calls: list[str] = []
    gate.run_when_submissions_drained(lambda: (_ for _ in ()).throw(sentinel))
    gate.run_when_submissions_drained(lambda: calls.append("after-error"))

    gate.finish_authoritative_exit(
        resume_after_reconcile=resume_after_reconcile,
        reconcile_generation=generation,
    )

    deadline = time.monotonic() + 3
    while calls != ["after-error"] and time.monotonic() < deadline:
        time.sleep(0.01)
    assert calls == ["after-error"]
    assert error_contexts == [sentinel]
    logger.exception.assert_called_once_with("Submission drain callback failed")
    assert gate.in_flight == 0
    assert gate.reconcile_halted is (not resume_after_reconcile)


def test_authoritative_finish_never_clears_newer_generation_or_kill_halt() -> None:
    gate, _logger = _gate()
    generation = gate.begin_authoritative_exit(**_EXIT)
    assert generation is not None
    newer_generation = gate.claim_reconcile_halt()
    assert gate.halt_and_drain(timeout=0) is False

    gate.finish_authoritative_exit(
        resume_after_reconcile=True,
        reconcile_generation=generation,
    )

    assert gate.in_flight == 0
    assert gate.submissions_halted is True
    assert gate.reconcile_halted is True
    assert gate.generation == newer_generation


def test_covered_closes_coalesce_until_resume() -> None:
    gate, _logger = _gate()
    gate.halt_and_drain(timeout=0)
    assert gate.begin_normal_exit(**_EXIT) is False
    assert gate.begin_authoritative_exit(**_EXIT) is None
    assert gate.in_flight == 0
    gate.resume_submissions()
    assert gate.begin_normal_exit(**_EXIT) is True
    gate.finish_normal_exit()
    token = gate.begin_authoritative_exit(**_EXIT)
    assert token is not None
    gate.finish_authoritative_exit(
        resume_after_reconcile=True, reconcile_generation=token
    )


def test_closes_only_drain_ignores_entry_and_its_lock() -> None:
    gate, _logger = _gate()
    assert gate.try_begin_submission() is None
    with gate._condition:
        result: list[bool] = []
        worker = threading.Thread(
            target=lambda: result.append(
                gate.halt_and_drain(timeout=1, include_entries=False)
            )
        )
        worker.start()
        worker.join(3)
    assert result == [True]
    assert gate.submissions_halted
    gate.finish_submission()


def test_halt_for_reconcile_skips_queued_close() -> None:
    gate, _logger = _gate()
    token = gate.begin_authoritative_exit(**_EXIT)
    assert token is not None
    gate.queue_authoritative_exit(token)
    assert gate.halt_for_reconcile(timeout=0.2)
    gate.mark_authoritative_exit_sending()
    assert not gate.halt_for_reconcile(timeout=0.05)
    gate.finish_authoritative_exit(
        resume_after_reconcile=True, reconcile_generation=token
    )


def test_pending_recovery_is_requeued_after_second_drain_timeout() -> None:
    gate, _logger = _gate()
    runs: list[bool] = []

    def recovery() -> None:
        if not runs:
            gate.begin_normal_exit(**_EXIT)
        runs.append(gate.halt_and_drain(timeout=0.05, covers_closes=False))

    assert gate.begin_normal_exit(**_EXIT)
    gate.run_when_submissions_drained(recovery)
    gate.finish_normal_exit()
    deadline = time.monotonic() + 3
    while runs != [False] and time.monotonic() < deadline:
        time.sleep(0.01)
    assert runs == [False]
    gate.finish_normal_exit()
    while len(runs) < 2 and time.monotonic() < deadline:
        time.sleep(0.01)
    assert runs == [False, True]


def _refuse_start(monkeypatch):
    def start(thread):
        raise RuntimeError("can't start new thread")

    monkeypatch.setattr(threading.Thread, "start", start)


def test_coordinator_start_failure_refuses_registration_only(monkeypatch):
    errors = []
    gate = ExecutionSubmissionGate(lambda: errors.append("error"))
    assert gate.begin_normal_exit(**_EXIT)
    calls = []
    _refuse_start(monkeypatch)
    with pytest.raises(DrainCoordinatorUnavailable):
        gate.run_when_submissions_drained(lambda: calls.append("drained"))
    assert not gate._coordinator_running
    assert not gate._drain_callbacks.get("pending")
    gate._drain_callbacks["pending"] = [lambda: calls.append("stranded")]
    gate.finish_normal_exit()
    assert not gate._coordinator_running
    assert not calls
    assert errors == ["error", "error"]


def test_dying_coordinator_resets_running_flag(monkeypatch):
    gate = ExecutionSubmissionGate(lambda: None)
    gate._coordinator_running = True

    def die():
        raise RuntimeError("coordinator died")

    monkeypatch.setattr(gate, "_detach_callbacks_if_drained_locked", die)
    with pytest.raises(RuntimeError, match="coordinator died"):
        gate._coordinate()
    assert not gate._coordinator_running


def test_handback_runs_when_its_thread_cannot_start(monkeypatch, signal_factory):
    errors = []
    gate = ExecutionSubmissionGate(lambda: errors.append("error"))
    signal = signal_factory(signal_type=SignalType.EXIT_LONG)
    calls = []
    assert gate.halt_and_drain(timeout=0)
    assert not gate.begin_normal_exit(signal, lambda: calls.append("resent"))
    _refuse_start(monkeypatch)
    gate.release_close_cover(lambda product_id: False)
    gate.release_close_cover(lambda product_id: False)
    assert calls == ["resent"]
    assert errors == ["error"]


def test_new_halt_covers_a_previously_failed_product(signal_factory):
    gate = ExecutionSubmissionGate(lambda: None)
    signal = signal_factory(signal_type=SignalType.EXIT_LONG)
    assert gate.halt_and_drain(timeout=0)
    gate.uncover_product(signal.product_id)
    assert gate.begin_normal_exit(signal, lambda: None)
    gate.finish_normal_exit()
    gate.release_close_cover()
    assert gate.halt_and_drain(timeout=0)
    assert not gate.begin_normal_exit(signal, lambda: None)


def test_hand_back_sends_only_uncovered_exits(monkeypatch, signal_factory):
    gate = ExecutionSubmissionGate(lambda: None)
    signal = signal_factory(signal_type=SignalType.EXIT_LONG)
    calls = []
    assert gate.halt_and_drain(timeout=0)
    assert not gate.begin_normal_exit(signal, lambda: calls.append("resent"))
    _refuse_start(monkeypatch)
    gate.hand_back_uncovered_exits()
    assert calls == []
    gate.uncover_product(signal.product_id)
    gate.hand_back_uncovered_exits()
    assert calls == ["resent"]
