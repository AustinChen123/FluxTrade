use ::pyo3::prelude::*;

mod aggregator;
mod binding;
mod model;
#[cfg(feature = "rithmic")]
mod rithmic_ledger;
pub mod volume_profile;

/// A Python module implemented in Rust.
#[pymodule]
fn fluxtrade_core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    #[cfg(all(feature = "rithmic", not(test)))]
    {
        crate::rithmic_ledger::initialize_capture_owner();
    }
    #[cfg(feature = "rithmic")]
    {
        m.add_function(wrap_pyfunction!(shutdown_rithmic_capture, m)?)?;
        m.add_function(wrap_pyfunction!(drain_rithmic_logouts, m)?)?;
        let atexit = m.py().import("atexit")?;
        atexit.call_method1("register", (m.getattr("shutdown_rithmic_capture")?,))?;
        // atexit runs last-registered first: handed-off logouts drain before capture shutdown.
        atexit.call_method1("register", (m.getattr("drain_rithmic_logouts")?,))?;
    }
    // Data Models
    m.add_class::<binding::models::Candlestick>()?;
    m.add_class::<binding::models::Order>()?;
    m.add_class::<binding::models::Trade>()?;
    m.add_class::<binding::models::FillEvent>()?;
    m.add_class::<binding::models::Position>()?;
    m.add_class::<binding::scaled::ScaledCandlestick>()?;
    m.add_class::<binding::aggregator::PyCandleAggregator>()?;
    m.add_class::<binding::volume_profile::VolumeProfileMergeResult>()?;
    m.add_function(wrap_pyfunction!(
        binding::volume_profile::merge_volume_profiles,
        m
    )?)?;

    #[cfg(feature = "rithmic")]
    {
        m.add_class::<binding::rithmic_ledger::PyLedgerOrder>()?;
        m.add_class::<binding::rithmic_ledger::PyLedgerFill>()?;
        m.add_class::<binding::rithmic_ledger::PyLedgerPosition>()?;
        m.add_class::<binding::rithmic_ledger::PyLedgerAccountSummary>()?;
        m.add_class::<binding::rithmic_ledger::PyLedgerSnapshot>()?;
        m.add_class::<binding::rithmic_market::PyLastTradeSnapshot>()?;
        m.add_class::<binding::rithmic_order::PyOrderAck>()?;
        m.add_class::<binding::rithmic_order::PyOrderEvent>()?;
        m.add_class::<binding::rithmic_order::PyLineState>()?;
        m.add_class::<binding::rithmic_order::PyOrderClient>()?;
        m.add_class::<binding::rithmic_pnl::PyPnlClient>()?;
        m.add_class::<binding::rithmic_pnl::PyPnlPositions>()?;
        m.add_function(wrap_pyfunction!(
            binding::rithmic_order::rithmic_order_capabilities,
            m
        )?)?;
        m.add_function(wrap_pyfunction!(
            binding::rithmic_ledger::rithmic_ledger_snapshot,
            m
        )?)?;
        m.add_function(wrap_pyfunction!(
            binding::rithmic_market::rithmic_offline_last_trade_snapshot,
            m
        )?)?;
    }

    // Core Engine
    m.add_class::<binding::matcher::PyMatchingEngine>()?;
    binding::matcher::register_synthetic_scenario(m)?;

    Ok(())
}

#[cfg(feature = "rithmic")]
#[pyfunction]
fn shutdown_rithmic_capture() {
    crate::rithmic_ledger::shutdown_capture_owner();
}

#[cfg(feature = "rithmic")]
#[pyfunction]
fn drain_rithmic_logouts(py: Python<'_>) -> bool {
    py.allow_threads(crate::rithmic_ledger::logout_finisher::drain_at_exit)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn volume_profile_python_surface_is_registered() {
        Python::with_gil(|py| {
            let module = PyModule::new(py, "fluxtrade_core").unwrap();
            fluxtrade_core(&module).unwrap();
            assert!(module.hasattr("VolumeProfileMergeResult").unwrap());
            assert!(module.hasattr("merge_volume_profiles").unwrap());
        });
    }

    #[cfg(feature = "rithmic")]
    #[test]
    fn rithmic_ledger_python_surface_is_registered() {
        Python::with_gil(|py| {
            let module = PyModule::new(py, "fluxtrade_core").unwrap();
            fluxtrade_core(&module).unwrap();

            for name in [
                "RithmicLedgerOrder",
                "RithmicLedgerFill",
                "RithmicLedgerPosition",
                "RithmicLedgerAccountSummary",
                "RithmicLedgerSnapshot",
                "rithmic_ledger_snapshot",
                "RithmicLastTradeSnapshot",
                "rithmic_offline_last_trade_snapshot",
                "RithmicOrderAck",
                "RithmicOrderEvent",
                "RithmicOrderClient",
                "RithmicPnlClient",
                "RithmicPnlPositions",
                "rithmic_order_capabilities",
            ] {
                assert!(
                    module.hasattr(name).unwrap(),
                    "missing Python export: {name}"
                );
            }
        });
    }

    #[cfg(feature = "rithmic")]
    #[test]
    fn rithmic_logout_drain_is_registered_at_exit() {
        Python::with_gil(|py| {
            let modules = py.import("sys").unwrap().getattr("modules").unwrap();
            let real = py.import("atexit").unwrap();
            let registered = pyo3::types::PyList::empty(py);
            let fake = PyModule::new(py, "atexit").unwrap();
            fake.setattr("register", registered.getattr("append").unwrap())
                .unwrap();
            modules.set_item("atexit", &fake).unwrap();
            let module = PyModule::new(py, "fluxtrade_core").unwrap();
            let built = fluxtrade_core(&module);
            modules.set_item("atexit", real).unwrap();
            built.unwrap();
            let position = |name: &str| {
                let callback = module.getattr(name).unwrap();
                registered
                    .iter()
                    .position(|item| item.is(&callback))
                    .unwrap_or_else(|| panic!("{name} is not registered with atexit"))
            };
            // atexit runs last-registered first: the logout drain precedes capture shutdown.
            assert!(position("drain_rithmic_logouts") > position("shutdown_rithmic_capture"));
            let drain = module.getattr("drain_rithmic_logouts").unwrap();
            assert!(drain.call0().unwrap().extract::<bool>().is_ok());
        });
    }
}

#[cfg(test)]
mod process_guard;
