use std::sync::RwLock;

static PROCESS: RwLock<()> = RwLock::new(());

#[cfg(feature = "rithmic")]
pub(crate) fn flock() -> impl Drop {
    PROCESS.read().unwrap_or_else(|e| e.into_inner())
}

pub(crate) fn spawn() -> impl Drop {
    PROCESS.write().unwrap_or_else(|e| e.into_inner())
}
