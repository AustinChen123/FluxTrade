from __future__ import annotations

import threading
from unittest.mock import MagicMock

import pytest

from src.core.adapters.rithmic_adapter import (
    RithmicExchangeAdapter,
    RithmicUndecodableOrderMessage,
)
from src.core.adapters.rithmic_order_event_stream import RithmicOrderEventStreamService
from src.core.interfaces.exchange import ExchangeError


@pytest.mark.parametrize("line_kept", [True, False])
def test_poll_order_event_names_an_undecodable_message(line_kept):
    error = RuntimeError("Rithmic order message could not be decoded")
    if line_kept:
        setattr(error, "line_kept", True)
    adapter = MagicMock()
    adapter._require_client.return_value.poll_event.side_effect = error

    with pytest.raises(ExchangeError) as raised:
        RithmicExchangeAdapter.poll_order_event(adapter)

    assert isinstance(raised.value, RithmicUndecodableOrderMessage) is line_kept


def test_undecodable_message_alerts_and_the_stream_goes_on():
    stop = threading.Event()
    workers: list[threading.Thread] = []
    halt = MagicMock()
    dispatcher = MagicMock()
    adapter = MagicMock()
    native = RuntimeError("Rithmic order message could not be decoded: x")
    setattr(native, "line_kept", True)
    setattr(
        native,
        "safe_diagnostic",
        {
            "schema_version": 1,
            "source_stage": "order_event",
            "stable_error_code": "rithmic_order_event_failed",
            "safe_cause": "unclassified",
            "retryable": False,
        },
    )
    client = MagicMock()
    client._require_client.return_value.poll_event.side_effect = native
    outcomes = [client]

    def poll():
        if outcomes:
            RithmicExchangeAdapter.poll_order_event(outcomes.pop())
        stop.set()

    adapter.poll_order_event.side_effect = poll
    reconcile = MagicMock(return_value=True)
    service = RithmicOrderEventStreamService(
        adapter=adapter,
        stop_event=stop,
        is_running=lambda: True,
        publish_worker=workers.append,
        reconcile_if_needed=reconcile,
        process_event=MagicMock(),
        lockdown=MagicMock(),
        assert_runtime_leadership=lambda: None,
        halt_submissions=halt,
        on_runtime_started=lambda: True,
        logger=MagicMock(),
        diagnostic_dispatcher=dispatcher,
    )

    service.start()
    workers[0].join(5)

    assert adapter.poll_order_event.call_count == 2
    assert reconcile.call_count == 2
    dispatcher.submit.assert_called_once()
    diagnostic = dispatcher.submit.call_args.args[0]
    assert dict(diagnostic.fields)["stable_error_code"] == "rithmic_order_event_failed"
    halt.assert_not_called()
