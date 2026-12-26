use super::{
    rithmic_ledger::{PyLedgerAccountSummary, PyLedgerPosition},
    rithmic_order::{seconds, PyLineState},
};
use crate::rithmic_ledger::pnl_runtime::{PnlPositions, PnlRuntimeHandle};
use pyo3::{exceptions::PyRuntimeError, prelude::*};

#[pyclass(frozen, name = "RithmicPnlPositions")]
pub struct PyPnlPositions {
    positions: Vec<PyLedgerPosition>,
    account_summary: Option<PyLedgerAccountSummary>,
}

#[pymethods]
impl PyPnlPositions {
    #[getter]
    fn positions(&self) -> Vec<PyLedgerPosition> {
        self.positions.clone()
    }

    #[getter]
    fn account_summary(&self) -> Option<PyLedgerAccountSummary> {
        self.account_summary.clone()
    }
}

impl From<PnlPositions> for PyPnlPositions {
    fn from(answer: PnlPositions) -> Self {
        Self {
            positions: answer
                .positions
                .into_iter()
                .map(PyLedgerPosition::from)
                .collect(),
            account_summary: answer.account_summary.map(PyLedgerAccountSummary::from),
        }
    }
}

#[pyclass(name = "RithmicPnlClient")]
pub struct PyPnlClient {
    runtime: Option<PnlRuntimeHandle>,
}

impl PyPnlClient {
    pub(super) fn new(runtime: PnlRuntimeHandle) -> Self {
        Self {
            runtime: Some(runtime),
        }
    }

    fn runtime(&self) -> &PnlRuntimeHandle {
        self.runtime
            .as_ref()
            .expect("the PNL runtime is taken only on drop")
    }
}

#[pymethods]
impl PyPnlClient {
    #[getter]
    fn is_connected(&self) -> bool {
        self.runtime().is_connected()
    }

    #[getter]
    fn stopped_reason(&self) -> Option<String> {
        self.runtime().stopped_reason()
    }

    #[getter]
    fn line_state(&self) -> Option<PyLineState> {
        self.runtime().line_state().map(PyLineState::from)
    }

    fn position(&self, py: Python<'_>, time_limit: f64) -> PyResult<PyPnlPositions> {
        let limit = seconds(time_limit)?;
        let runtime = self.runtime();
        py.allow_threads(|| runtime.position(limit))
            .map(PyPnlPositions::from)
            .map_err(|error| PyRuntimeError::new_err(format!("{error:#}")))
    }

    fn stop(&self, py: Python<'_>) {
        let runtime = self.runtime();
        py.allow_threads(|| runtime.stop());
    }
}

impl Drop for PyPnlClient {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            Python::with_gil(|py| py.allow_threads(move || drop(runtime)));
        }
    }
}

#[cfg(test)]
#[path = "rithmic_pnl/tests.rs"]
mod tests;
