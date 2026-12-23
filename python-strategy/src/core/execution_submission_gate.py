"""Venue-neutral execution submission concurrency owner."""

from __future__ import annotations

import threading
from time import monotonic
from itertools import count
from collections.abc import Callable, Iterator
from contextlib import contextmanager

from src.core.models import Signal


class DrainCoordinatorUnavailable(RuntimeError):
    pass


class ExecutionSubmissionGate:
    """Own kill-switch, reconcile, drain, and authoritative-exit state."""

    def __init__(self, on_callback_error: Callable[[], None]) -> None:
        self._on_callback_error = on_callback_error
        self._condition = threading.Condition()
        self._submissions_halted = False
        self._reconcile_halted = False
        self._order_event_stream_failed = False
        self._reconcile_generation = 0
        self._reconcile_claim = threading.local()
        self._in_flight = 0
        self._exit_condition = threading.Condition()
        self._exit_tokens = count(1)
        self._active_exits: dict[int, int] = {}
        self._normal_exits = 0
        self._queued_exits: set[int] = set()
        self._exit_callbacks: dict[int, list[Callable[[], None]]] = {}
        self._exit_failures = 0
        self._cleared_exit_failures = 0
        self._drain_callbacks: dict[str, list[Callable[[], None]]] = {}
        self._closes_covered = False
        self._uncovered_products: set[str] = set()
        self._covered_exits: list[tuple[str, Callable[[], object]]] = []
        self._handback_deferral = threading.local()
        self._wake = threading.Condition()
        self._wake_seq = 0
        self._coordinator_running = False
        self._callback_run = threading.local()

    @property
    def submissions_halted(self) -> bool:
        with self._condition:
            return self._submissions_halted

    @property
    def reconcile_halted(self) -> bool:
        with self._condition:
            return self._entry_reconcile_blocked()

    def _entry_reconcile_blocked(self) -> bool:
        return (
            self._reconcile_halted
            or bool(self._active_exits)
            or self._exit_failures != self._cleared_exit_failures
        )

    @property
    def order_event_stream_failed(self) -> bool:
        with self._condition:
            return self._order_event_stream_failed

    @property
    def generation(self) -> int:
        with self._condition:
            return self._reconcile_generation

    @property
    def in_flight(self) -> int:
        return self._in_flight + self._normal_exits + len(self._active_exits)

    @property
    def authoritative_exit_active(self) -> bool:
        with self._exit_condition:
            return threading.get_ident() in self._active_exits.values()

    def try_begin_submission(self) -> str | None:
        with self._condition:
            if self._submissions_halted:
                return "kill_switch_halted"
            if self._order_event_stream_failed:
                return "order_event_stream_failed"
            if self._entry_reconcile_blocked():
                return "reconcile_halted"
            self._in_flight += 1
            return None

    def finish_submission(self) -> None:
        with self._condition:
            self._in_flight -= 1
            callbacks = self._detach_callbacks_if_drained_locked()
            self._condition.notify_all()
        self._run_queued_callbacks(callbacks, retry_on_timeout=True)
        self._poke_coordinator()

    def halt_and_drain(
        self,
        timeout: float = 30.0,
        *,
        include_entries: bool = True,
        covers_closes: bool = True,
    ) -> bool:
        deadline = monotonic() + timeout
        if include_entries:
            with self._condition:
                self._submissions_halted = True
                if not self._condition.wait_for(
                    lambda: self._in_flight == 0, timeout
                ):
                    self._note_drain_timeout()
                    return False
        else:
            self._submissions_halted = True
        if self._wait_for_exits(deadline, cover=covers_closes):
            return True
        self._note_drain_timeout()
        return False

    def _note_drain_timeout(self) -> None:
        if getattr(self._callback_run, "retry_on_timeout", False):
            self._callback_run.timed_out = True

    def _wait_for_exits(self, deadline: float, *, cover: bool = False) -> bool:
        def drained() -> bool:
            return not self._normal_exits and len(self._active_exits) == len(
                self._queued_exits
            )

        with self._exit_condition:
            if not self._exit_condition.wait_for(drained, deadline - monotonic()):
                return False
            if cover:
                self._closes_covered = True
                self._uncovered_products.clear()
            return True

    def _cover_exit_locked(
        self, signal: Signal, resend: Callable[[], object]
    ) -> bool:
        if not self._closes_covered or signal.product_id in self._uncovered_products:
            return False
        self._covered_exits.append((signal.product_id, resend))
        return True

    def begin_normal_exit(
        self, signal: Signal, resend: Callable[[], object]
    ) -> bool:
        with self._exit_condition:
            if self._cover_exit_locked(signal, resend):
                return False
            self._normal_exits += 1
            return True

    def finish_normal_exit(self) -> None:
        with self._exit_condition:
            self._normal_exits -= 1
            self._exit_condition.notify_all()
        self._poke_coordinator()

    def queue_authoritative_exit(self, token: int) -> None:
        with self._exit_condition:
            self._queued_exits.add(token)
            self._exit_callbacks[token] = []
            self._exit_condition.notify_all()

    def _current_exit(self) -> int | None:
        owner = threading.get_ident()
        return next(
            (token for token in reversed(self._exit_callbacks)
             if self._active_exits[token] == owner),
            None,
        )

    def mark_authoritative_exit_sending(self) -> None:
        with self._exit_condition:
            token = self._current_exit()
            if token is not None:
                self._queued_exits.discard(token)

    def run_when_submissions_drained(self, callback: Callable[[], None]) -> None:
        with self._exit_condition:
            token = self._current_exit()
            if token is not None:
                self._exit_callbacks[token].append(callback)
                return
        with self._condition, self._exit_condition:
            if self._in_flight or self._normal_exits or self._active_exits:
                self._drain_callbacks.setdefault("pending", []).append(callback)
                queued = True
            else:
                queued = False
        if not queued:
            callback()
        elif not self._poke_coordinator():
            with self._condition, self._exit_condition:
                pending = self._drain_callbacks.get("pending", [])
                if callback in pending:
                    pending.remove(callback)
                    raise DrainCoordinatorUnavailable(
                        "submission_drain_coordinator_unavailable"
                    )

    def uncover_product(self, product_id: str) -> None:
        with self._exit_condition:
            self._uncovered_products.add(product_id)

    def uncover_closes(self) -> None:
        with self._exit_condition:
            self._closes_covered = False

    def release_close_cover(
        self, is_flat: Callable[[str], bool] | None = None
    ) -> None:
        self.uncover_closes()
        self.hand_back_uncovered_exits(is_flat)

    def hand_back_uncovered_exits(
        self, is_flat: Callable[[str], bool] | None = None
    ) -> None:
        with self._exit_condition:
            batch, kept = [], []
            for item in self._covered_exits:
                covered = (
                    self._closes_covered and item[0] not in self._uncovered_products
                )
                (kept if covered else batch).append(item)
            self._covered_exits = kept
        for product_id, resend in batch:

            def run(product_id=product_id, resend=resend) -> None:
                try:
                    if is_flat is not None and is_flat(product_id):
                        return
                except Exception:
                    self._on_callback_error()
                try:
                    resend()
                except Exception:
                    self._on_callback_error()

            try:
                threading.Thread(
                    target=run, name="covered-exit-handback", daemon=True
                ).start()
            except Exception:
                self._on_callback_error()
                pending = getattr(self._handback_deferral, "pending", None)
                if pending is None:
                    run()
                else:
                    pending.append(run)

    @contextmanager
    def deferred_inline_handbacks(self) -> Iterator[None]:
        pending: list[Callable[[], None]] = []
        self._handback_deferral.pending = pending
        try:
            yield
        finally:
            del self._handback_deferral.pending
            for run in pending:
                run()

    def resume_submissions(self) -> None:
        self.release_close_cover()
        with self._condition:
            self._submissions_halted = False
            self._condition.notify_all()

    def latch_order_event_stream_failure(self) -> None:
        with self._condition:
            self._order_event_stream_failed = True
            self._condition.notify_all()

    def halt_for_reconcile(self, timeout: float = 0.0) -> bool:
        deadline = monotonic() + timeout
        with self._condition:
            self._reconcile_claim.exit_failures = self._exit_failures
            generation = self._claim_reconcile_halt_locked()
            self._reconcile_claim.generation = generation
            if not self._condition.wait_for(lambda: self._in_flight == 0, timeout):
                return False
        return self._wait_for_exits(deadline)

    def claim_reconcile_halt(self) -> int:
        with self._condition:
            return self._claim_reconcile_halt_locked()

    def resume_after_reconcile(self) -> None:
        expected_generation = getattr(
            self._reconcile_claim,
            "generation",
            None,
        )
        with self._condition:
            if (
                expected_generation is None
                or self._reconcile_generation == expected_generation
            ):
                self._reconcile_halted = False
                self._cleared_exit_failures = getattr(
                    self._reconcile_claim, "exit_failures", self._exit_failures
                )
            self._condition.notify_all()
        if expected_generation is not None:
            del self._reconcile_claim.generation
            del self._reconcile_claim.exit_failures

    def begin_authoritative_exit(
        self, *, signal: Signal, resend: Callable[[], object]
    ) -> int | None:
        with self._exit_condition:
            if self._cover_exit_locked(signal, resend):
                return None
            token = next(self._exit_tokens)
            self._active_exits[token] = threading.get_ident()
            return token

    def latch_exit_failure(self) -> None:
        with self._exit_condition:
            self._exit_failures += 1

    def finish_authoritative_exit(
        self,
        *,
        resume_after_reconcile: bool,
        reconcile_generation: int,
    ) -> None:
        with self._exit_condition:
            if not resume_after_reconcile:
                self._exit_failures += 1
            self._queued_exits.discard(reconcile_generation)
            del self._active_exits[reconcile_generation]
            callbacks = self._exit_callbacks.pop(reconcile_generation, [])
            self._exit_condition.notify_all()
        self._run_queued_callbacks(callbacks)
        self._poke_coordinator()

    def _claim_reconcile_halt_locked(self) -> int:
        self._reconcile_generation += 1
        self._reconcile_halted = True
        return self._reconcile_generation

    def _detach_callbacks_if_drained_locked(self) -> list[Callable[[], None]]:
        if self._in_flight or self._normal_exits or self._active_exits:
            return []
        return self._drain_callbacks.pop("pending", [])

    def _run_queued_callbacks(
        self,
        callbacks: list[Callable[[], None]],
        *,
        retry_on_timeout: bool = False,
    ) -> None:
        for callback in callbacks:
            self._callback_run.retry_on_timeout = retry_on_timeout
            self._callback_run.timed_out = False
            try:
                callback()
            except Exception:
                self._on_callback_error()
            finally:
                timed_out = self._callback_run.timed_out
                self._callback_run.retry_on_timeout = False
                self._callback_run.timed_out = False
            if timed_out:
                with self._condition, self._exit_condition:
                    self._drain_callbacks.setdefault("pending", []).append(callback)
                self._poke_coordinator()

    def _poke_coordinator(self) -> bool:
        with self._wake:
            if not (self._coordinator_running or self._drain_callbacks.get("pending")):
                return True
            self._wake_seq += 1
            self._wake.notify_all()
            if not self._coordinator_running:
                try:
                    threading.Thread(
                        target=self._coordinate,
                        name="submission-drain-coordinator",
                        daemon=True,
                    ).start()
                except Exception:
                    self._on_callback_error()
                    return False
                self._coordinator_running = True
            return True

    def _coordinate(self) -> None:
        try:
            self._coordinate_until_drained()
        except BaseException:
            with self._wake:
                self._coordinator_running = False
            raise

    def _coordinate_until_drained(self) -> None:
        while True:
            with self._wake:
                seen = self._wake_seq
            with self._condition, self._exit_condition:
                callbacks = self._detach_callbacks_if_drained_locked()
                waiting = bool(self._drain_callbacks.get("pending"))
            if callbacks:
                self._run_queued_callbacks(callbacks, retry_on_timeout=True)
                continue
            with self._wake:
                if self._wake_seq == seen:
                    if not waiting:
                        self._coordinator_running = False
                        return
                    self._wake.wait_for(lambda: self._wake_seq != seen)
