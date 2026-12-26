use super::*;
use crate::rithmic_ledger::{
    ledger::{AccountIdentity, AccountSummarySnapshot, InstrumentPositionSnapshot},
    order_runtime::OrderRuntimeHandle,
};
use std::{
    any::Any,
    sync::mpsc::{channel, Receiver},
    thread,
    time::{Duration, Instant},
};

const PROMPT: Duration = Duration::from_secs(2);

fn client(handle: PnlRuntimeHandle) -> Py<PyPnlClient> {
    Python::with_gil(|py| Py::new(py, PyPnlClient::new(handle)).unwrap())
}

fn next_command(
    mut next: impl FnMut() -> Box<dyn Any + Send> + Send + 'static,
) -> Receiver<Box<dyn Any + Send>> {
    let (seen, command) = channel();
    thread::spawn(move || {
        let _ = seen.send(next());
    });
    command
}

fn gil_is_free() -> bool {
    let (held, free) = channel();
    thread::spawn(move || Python::with_gil(|_| held.send(())));
    free.recv_timeout(PROMPT).is_ok()
}

#[test]
fn a_native_answer_keeps_its_rows_and_summary_and_flat_is_an_empty_list() {
    let account = AccountIdentity {
        fcm_id: "FCM".into(),
        ib_id: "IB".into(),
        account_id: "ACCOUNT".into(),
    };
    let row = InstrumentPositionSnapshot {
        account: account.clone(),
        exchange: "CME".into(),
        symbol: "MNQZ6".into(),
        net_quantity: -2,
        average_open_fill_price: None,
        open_pnl: None,
        day_pnl: None,
        timestamp_ms: None,
    };
    let summary = AccountSummarySnapshot {
        account: account.clone(),
        account_balance: Some("50000.25".parse().unwrap()),
        cash_on_hand: None,
        available_buying_power: None,
        day_pnl: None,
        net_quantity: None,
        timestamp_ms: None,
    };
    let answer = PyPnlPositions::from(PnlPositions {
        account: account.clone(),
        positions: vec![row],
        account_summary: Some(summary),
    });
    let flat = PyPnlPositions::from(PnlPositions {
        account,
        positions: vec![],
        account_summary: None,
    });
    Python::with_gil(|py| {
        let answer = Py::new(py, answer).unwrap();
        let rows = answer.getattr(py, "positions").unwrap();
        let row = rows.bind(py).get_item(0).unwrap();
        let text = |field: &str| row.getattr(field).unwrap().extract::<String>().unwrap();
        assert_eq!(text("exchange"), "CME");
        assert_eq!(text("symbol"), "MNQZ6");
        assert_eq!(text("net_quantity"), "-2");
        let balance = answer
            .getattr(py, "account_summary")
            .unwrap()
            .getattr(py, "account_balance")
            .unwrap();
        assert_eq!(balance.extract::<String>(py).unwrap(), "50000.25");
        let flat = Py::new(py, flat).unwrap();
        let rows = flat.getattr(py, "positions").unwrap();
        assert_eq!(rows.bind(py).len().unwrap(), 0);
        assert!(flat.getattr(py, "account_summary").unwrap().is_none(py));
    });
}

#[test]
fn stopping_the_client_leaves_the_gil_free_and_is_not_stopped_for_good() {
    let (handle, next, done) = PnlRuntimeHandle::scripted(true);
    let client = client(handle);
    let stopper = Python::with_gil(|py| client.clone_ref(py));
    let stop = thread::spawn(move || Python::with_gil(|py| stopper.borrow(py).stop(py)));
    let shutdown = next_command(next).recv_timeout(PROMPT).unwrap();
    let started = Instant::now();
    let free = gil_is_free();
    let waited = started.elapsed();
    drop(done);
    stop.join().unwrap();
    drop(shutdown);
    assert!(free && waited < PROMPT, "stop holds the GIL");
    Python::with_gil(|py| {
        let client = client.borrow(py);
        assert!(client.stopped_reason().is_none());
        let error = client.position(py, 1.0).err().unwrap().to_string();
        assert!(error.contains("stopped by the caller"), "{error}");
        assert!(!error.contains("for good"), "{error}");
    });
}

#[test]
fn a_pnl_question_leaves_the_gil_and_the_order_line_free() {
    let (handle, next, _done) = PnlRuntimeHandle::scripted(true);
    let client = client(handle);
    let asker = Python::with_gil(|py| client.clone_ref(py));
    let question = thread::spawn(move || {
        Python::with_gil(|py| asker.borrow(py).position(py, 30.0).map(|_| ()))
    });
    let asked = next_command(next).recv_timeout(PROMPT).unwrap();
    let free = gil_is_free();
    if free {
        let (order, mut next_order) = OrderRuntimeHandle::scripted(Duration::from_secs(10));
        let cancel = thread::spawn(move || order.cancel("basket".to_string()));
        drop(next_order(vec![]));
        assert!(cancel.join().unwrap().is_err());
    }
    drop(asked);
    assert!(free, "the question holds the GIL");
    assert!(question.join().unwrap().is_err());
}

#[test]
fn the_callers_limit_ends_the_question() {
    let (handle, next, _done) = PnlRuntimeHandle::scripted(true);
    let client = client(handle);
    let asked = next_command(next);
    let started = Instant::now();
    let error = Python::with_gil(|py| client.borrow(py).position(py, 0.2).err().unwrap());
    assert!(started.elapsed() < PROMPT);
    assert!(error.to_string().contains("got no answer"), "{error}");
    drop(asked);
}

#[test]
fn dropping_the_client_leaves_the_gil_free() {
    let (handle, next, done) = PnlRuntimeHandle::scripted(true);
    let client = client(handle);
    let dropper = thread::spawn(move || Python::with_gil(|_| drop(client)));
    let shutdown = next_command(next).recv_timeout(PROMPT).unwrap();
    let started = Instant::now();
    let free = gil_is_free();
    let waited = started.elapsed();
    drop(done);
    dropper.join().unwrap();
    drop(shutdown);
    assert!(free && waited < PROMPT, "the drop holds the GIL");
}

#[test]
fn a_stopped_session_and_a_reconnecting_one_read_differently() {
    let cause = "a rejected login is latched in /registry/login-rejected.75.73.json";
    let stopped = client(PnlRuntimeHandle::failing_for_test(cause).unwrap());
    let until = Instant::now() + PROMPT;
    Python::with_gil(|py| {
        let stopped = stopped.borrow(py);
        while stopped.stopped_reason().is_none() {
            assert!(Instant::now() < until, "never stopped");
            py.allow_threads(|| thread::sleep(Duration::from_millis(10)));
        }
        assert!(stopped.stopped_reason().unwrap().contains(cause));
        let state = stopped.line_state().unwrap();
        assert_eq!((state.kind, state.latch_path), ("stopped", None));
        assert!(state.cause.contains(cause));
        let error = stopped.position(py, 1.0).err().unwrap().to_string();
        assert!(error.contains("stopped for good"), "{error}");
        assert!(error.contains(cause), "{error}");
    });
    let (handle, _next, _done) = PnlRuntimeHandle::scripted(false);
    let reconnecting = client(handle);
    Python::with_gil(|py| {
        let reconnecting = reconnecting.borrow(py);
        assert!(reconnecting.stopped_reason().is_none());
        assert!(reconnecting.line_state().is_none());
        let error = reconnecting.position(py, 1.0).err().unwrap().to_string();
        assert!(error.contains("reconnecting"), "{error}");
        assert!(!error.contains("stopped"), "{error}");
    });
}
