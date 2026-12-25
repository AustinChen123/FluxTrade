"""Durable engine boot-state verification and startup classification."""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass
from typing import Any

from redis.backoff import NoBackoff
from redis.retry import Retry

from src.core.ops_safety import OpsSafetyService


@dataclass(frozen=True)
class EngineBootStateAssessment:
    """One immutable startup disposition derived from both durable stores."""

    provenance: str | None
    locked: bool
    lock_cause: str | None
    auto_recovery_allowed: bool
    read_failed: bool
    boot_marker_persisted: bool
    db_state: str | None
    redis_state: str | None
    db_boot: dict[str, str] | None
    redis_boot: dict[str, str] | None


class EngineBootStateService:
    """Read and persist boot markers without owning submission mutations."""

    def __init__(
        self,
        *,
        ops_safety: OpsSafetyService,
        redis_client: Any,
        startup_redis_factory: Callable[..., Any],
        system_state_key: str,
        system_boot_state_key: str,
        boot_id: str,
        logger: logging.Logger,
        on_db_failure: Callable[[], None] | None = None,
    ) -> None:
        self._ops_safety = ops_safety
        self._redis_client = redis_client
        self._startup_redis_factory = startup_redis_factory
        self._system_state_key = system_state_key
        self._system_boot_state_key = system_boot_state_key
        self._boot_id = boot_id
        self._logger = logger
        self._on_db_failure = on_db_failure

    def assess_startup(self) -> EngineBootStateAssessment:
        read_failed = False
        boot_marker_persisted = None
        state_error = None
        event = db_state = redis_state = None
        try:
            event = self._ops_safety._latest_state_payload(
                "kill_switch_state", startup=True
            )
            state = event.get("state") if event else None
            db_state = state if state in {"LOCKDOWN", "OK"} else None
        except Exception as error:
            self._logger.critical(
                "P0 startup LOCKDOWN db=None redis=None provenance=state_verification_failed "
                "reason=db_read_failed phase=db_state error=%s", error
            )
            read_failed = True
            state_error = "db_read_failed"
            boot_marker_persisted = self.persist("UNCLEAN")
            if self._on_db_failure is not None:
                self._on_db_failure()
        db_boot = redis_boot = record = None
        phase = "redis_state"
        failure = None
        try:
            with closing(self._startup_client()) as client:
                value = client.get(self._system_state_key)
                if isinstance(value, bytes):
                    value = value.decode("utf-8")
                redis_state = value if isinstance(value, str) else None
                if not read_failed:
                    phase = "db_marker"
                    db_boot = self._ops_safety.latest_engine_boot_state(startup=True)
                    phase = "redis_marker"
                    redis_boot = self.decode_boot_state(
                        client.get(self._system_boot_state_key)
                    )
                try:
                    record = client.get(f"{self._system_state_key}:record")
                except Exception:
                    self._logger.exception("Failed to read kill state record from Redis")
        except Exception as error:
            failure = error
            read_failed = True
            if phase == "redis_state":
                state_error = "db_and_redis_read_failed" if state_error else "redis_read_failed"
        self._ops_safety.load_kill_record(event, redis_state, record)
        provenance = None
        reason = state_error
        if "LOCKDOWN" in {db_state, redis_state}:
            provenance = "unsourced_lockdown"
            reason = "redis_only"
            if db_state == "LOCKDOWN" and event:
                reason = "unknown_writer"
                operation_id = event.get("operation_id")
                if (
                    event.get("actor") == "operator"
                    and isinstance(operation_id, str)
                    and operation_id
                ):
                    provenance = "explicit_lockdown"
                    reason = "operator_command"
        if boot_marker_persisted is not None:
            self._logger.warning(
                "Startup evidence db=%s redis=%s provenance=%s reason=%s error=%s",
                db_state, redis_state, provenance or "state_verification_failed", reason, failure,
            )
        elif read_failed or reason:
            self._logger.critical(
                "P0 startup LOCKDOWN db=%s redis=%s provenance=%s reason=%s%s",
                db_state,
                redis_state,
                provenance or "state_verification_failed",
                reason or "marker_read_failed",
                f" phase={phase} error={failure}" if read_failed else "",
            )

        if boot_marker_persisted is None:
            boot_marker_persisted = self.persist("UNCLEAN")
        states_disagree = db_state != redis_state
        kill_state_clear = db_state == "OK" and redis_state == "OK"
        previous_boot_clean = (
            db_boot is not None
            and db_boot == redis_boot
            and db_boot.get("state") == "CLEAN"
        )
        previous_boot_unclean = (
            db_boot is not None
            and db_boot == redis_boot
            and db_boot.get("state") == "UNCLEAN"
        )
        auto_recovery_allowed = bool(
            not read_failed
            and boot_marker_persisted
            and not states_disagree
            and kill_state_clear
            and previous_boot_unclean
        )
        if provenance:
            lock_cause = provenance
        elif auto_recovery_allowed:
            lock_cause = "unclean_boot"
        elif (
            read_failed
            or not boot_marker_persisted
            or states_disagree
            or not kill_state_clear
            or not previous_boot_clean
        ):
            lock_cause = provenance = "state_verification_failed"
        else:
            lock_cause = None

        return EngineBootStateAssessment(
            provenance=provenance,
            locked=lock_cause is not None,
            lock_cause=lock_cause,
            auto_recovery_allowed=auto_recovery_allowed,
            read_failed=read_failed,
            boot_marker_persisted=boot_marker_persisted,
            db_state=db_state,
            redis_state=redis_state,
            db_boot=db_boot,
            redis_boot=redis_boot,
        )

    def _startup_client(self) -> Any:
        return self._startup_redis_factory(
            socket_timeout=3,
            socket_connect_timeout=3,
            retry=Retry(NoBackoff(), 0),
        )

    def read_system_state(self) -> str | None:
        with closing(self._startup_client()) as client:
            value = client.get(self._system_state_key)
        return value.decode("utf-8") if isinstance(value, bytes) else value

    @staticmethod
    def decode_boot_state(value: object) -> dict[str, str] | None:
        if isinstance(value, bytes):
            value = value.decode("utf-8")
        if not isinstance(value, str):
            return None
        try:
            payload = json.loads(value)
        except (TypeError, ValueError):
            return None
        if not isinstance(payload, dict):
            return None
        state = payload.get("state")
        boot_id = payload.get("boot_id")
        if state not in {"CLEAN", "UNCLEAN"} or not isinstance(boot_id, str):
            return None
        return {"state": state, "boot_id": boot_id}

    def persist(self, state: str) -> bool:
        db_persisted = redis_persisted = False
        try:
            self._ops_safety.persist_engine_boot_state(
                state,
                boot_id=self._boot_id,
            )
            db_persisted = True
        except Exception:
            self._logger.exception("Failed to persist engine boot state to database")
        try:
            self._redis_client.set(
                self._system_boot_state_key,
                json.dumps(
                    {"state": state, "boot_id": self._boot_id},
                    separators=(",", ":"),
                ),
            )
            redis_persisted = True
        except Exception:
            self._logger.exception("Failed to persist engine boot state to Redis")
        return db_persisted or redis_persisted
