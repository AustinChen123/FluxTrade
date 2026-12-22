use serde::Serialize;
#[cfg(not(test))]
use std::fs;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicIsize, Ordering};
#[cfg(not(test))]
use std::sync::OnceLock;

#[cfg(not(test))]
static PATH: OnceLock<Option<PathBuf>> = OnceLock::new();
#[cfg(not(test))]
static SESSIONS: AtomicIsize = AtomicIsize::new(0);
#[cfg(test)]
thread_local! { static TEST_SESSIONS: std::cell::Cell<isize> = const { std::cell::Cell::new(0) }; }
static WARNED: AtomicBool = AtomicBool::new(false);

#[cfg(test)]
thread_local! { static TEST_PATH: std::cell::RefCell<Option<Option<PathBuf>>> = const { std::cell::RefCell::new(None) }; }
#[cfg(test)]
thread_local! { static TEST_HEARTBEAT_PAUSE: std::cell::RefCell<Option<std::sync::Arc<tokio::sync::Notify>>> = const { std::cell::RefCell::new(None) }; }

#[derive(Serialize)]
struct Entry<'a> {
    ts_utc_ms: i64,
    pid: u32,
    process: String,
    plant: &'a str,
    event: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    socket: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ok: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    provider_response_code: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tp_max_session_count: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    op_max_session_count: Option<i32>,
    process_sessions: isize,
}

fn configured_path() -> Option<PathBuf> {
    #[cfg(test)]
    let configured = TEST_PATH.with(|value| value.borrow().clone().flatten());
    #[cfg(not(test))]
    let configured = PATH
        .get_or_init(|| {
            let path = std::env::var_os("FLUXTRADE_RITHMIC_LOGIN_LEDGER_PATH")
                .filter(|value| !value.is_empty())
                .map(PathBuf::from);
            if path.is_none() {
                tracing::warn!("Rithmic login ledger disabled: path is unset or empty");
            }
            path.filter(|path| match fs::symlink_metadata(path) {
                Ok(metadata) if !metadata.file_type().is_file() => {
                    tracing::warn!("Rithmic login ledger disabled: path is not a regular file");
                    false
                }
                _ => true,
            })
        })
        .clone();
    #[cfg(test)]
    return configured;
    #[cfg(not(test))]
    configured
}

#[cfg(test)]
pub(crate) fn set_test_path(path: PathBuf) {
    TEST_PATH.with(|value| *value.borrow_mut() = Some(Some(path)));
}

#[cfg(test)]
pub(crate) fn disable_for_test() {
    TEST_PATH.with(|value| *value.borrow_mut() = Some(None));
}

fn process_name() -> String {
    std::env::current_exe()
        .ok()
        .and_then(|path| {
            path.file_name()
                .map(|name| name.to_string_lossy().into_owned())
        })
        .unwrap_or_else(|| "unknown".into())
}

fn open_regular(path: &std::path::Path) -> std::io::Result<std::fs::File> {
    let file = OpenOptions::new()
        .read(true)
        .append(true)
        .create(true)
        .open(path)?;
    if !file.metadata()?.file_type().is_file() {
        return Err(std::io::Error::other("opened ledger is not a regular file"));
    }
    Ok(file)
}

#[allow(clippy::too_many_arguments)]
fn write(
    plant: &str,
    event: &str,
    socket: Option<&str>,
    ok: Option<bool>,
    error: Option<&str>,
    reason: Option<&str>,
    code: Option<u32>,
    sessions: isize,
) {
    let entry = Entry {
        ts_utc_ms: chrono::Utc::now().timestamp_millis(),
        pid: std::process::id(),
        process: process_name(),
        plant,
        event,
        socket,
        ok,
        error,
        reason,
        provider_response_code: code,
        tp_max_session_count: None,
        op_max_session_count: None,
        process_sessions: sessions,
    };
    append(&entry);
}

pub(crate) fn server_limits(
    plant: &str,
    tp_max_session_count: Option<i32>,
    op_max_session_count: Option<i32>,
) {
    let entry = Entry {
        ts_utc_ms: chrono::Utc::now().timestamp_millis(),
        pid: std::process::id(),
        process: process_name(),
        plant,
        event: "login_info_limits",
        socket: None,
        ok: None,
        error: None,
        reason: None,
        provider_response_code: None,
        tp_max_session_count,
        op_max_session_count,
        process_sessions: sessions(),
    };
    append(&entry);
}

fn append(entry: &Entry<'_>) {
    let Some(path) = configured_path() else {
        return;
    };
    let result = serde_json::to_vec(&entry)
        .map_err(std::io::Error::other)
        .and_then(|mut line| {
            line.push(b'\n');
            let mut file = open_regular(&path)?;
            file.write_all(&line)
        });
    if let Err(error) = result {
        if WARNED
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            tracing::warn!(%error, "Rithmic login ledger append failed");
        }
    }
}

fn sessions() -> isize {
    #[cfg(test)]
    {
        return TEST_SESSIONS.with(std::cell::Cell::get);
    }
    #[cfg(not(test))]
    {
        SESSIONS.load(Ordering::SeqCst)
    }
}
fn session_delta(delta: isize) -> isize {
    #[cfg(test)]
    {
        return TEST_SESSIONS.with(|count| {
            let value = count.get() + delta;
            count.set(value);
            value
        });
    }
    #[cfg(not(test))]
    {
        apply_delta(&SESSIONS, delta)
    }
}

pub(crate) fn socket(plant: &str, kind: &str, result: Result<(), &str>) {
    match result {
        Ok(()) => write(
            plant,
            "ws_connect",
            Some(kind),
            Some(true),
            None,
            None,
            None,
            sessions(),
        ),
        Err(error) => write(
            plant,
            "ws_connect",
            Some(kind),
            Some(false),
            Some(error),
            None,
            None,
            sessions(),
        ),
    }
}

pub(crate) fn login_sent(plant: &str) {
    write(
        plant,
        "login_sent",
        None,
        None,
        None,
        None,
        None,
        sessions(),
    );
}
pub(crate) fn rejected(plant: &str, reason: &str, code: Option<u32>) {
    write(
        plant,
        "login_rejected",
        None,
        None,
        None,
        Some(reason),
        code,
        sessions(),
    );
}

fn apply_delta(counter: &AtomicIsize, delta: isize) -> isize {
    counter.fetch_add(delta, Ordering::SeqCst) + delta
}

pub(crate) struct LoginGuard {
    plant: &'static str,
    counted: bool,
}
impl LoginGuard {
    pub(crate) fn new(plant: &'static str) -> Self {
        Self {
            plant,
            counted: false,
        }
    }
    pub(crate) fn login_ok(&mut self) {
        if !self.counted {
            self.counted = true;
            let count = session_delta(1);
            write(self.plant, "login_ok", None, None, None, None, None, count);
        }
    }
    pub(crate) fn logout(&self, event: &'static str, reason: Option<&str>) {
        write(
            self.plant,
            event,
            None,
            None,
            None,
            reason,
            None,
            sessions(),
        );
    }
}
impl Drop for LoginGuard {
    fn drop(&mut self) {
        let count = if self.counted {
            session_delta(-1)
        } else {
            sessions()
        };
        write(
            self.plant,
            "disconnect",
            None,
            None,
            None,
            None,
            None,
            count,
        );
    }
}

#[cfg(test)]
pub(crate) fn pause_before_heartbeat_for_test(notify: Option<std::sync::Arc<tokio::sync::Notify>>) {
    TEST_HEARTBEAT_PAUSE.with(|value| *value.borrow_mut() = notify);
}
#[cfg(test)]
pub(crate) async fn wait_before_heartbeat_for_test() {
    let notify = TEST_HEARTBEAT_PAUSE.with(|value| value.borrow().clone());
    if let Some(notify) = notify {
        notify.notify_one();
        std::future::pending::<()>().await;
    }
}

#[cfg(test)]
mod tests {
    use super::{apply_delta, open_regular};
    use serde_json::Value;
    use std::sync::atomic::{AtomicIsize, Ordering};
    use std::sync::mpsc;
    use std::time::Duration;

    fn open_regular_on_worker(path: std::path::PathBuf) -> std::io::Result<()> {
        let (sender, receiver) = mpsc::channel();
        std::thread::spawn(move || {
            let result = open_regular(&path).map(|_| ());
            let _ = sender.send(result);
        });
        receiver
            .recv_timeout(Duration::from_secs(3))
            .expect("open_regular blocked on a non-regular path")
    }

    #[test]
    fn session_counter_delta_logic_uses_injected_counter() {
        let counter = AtomicIsize::new(0);
        assert_eq!(apply_delta(&counter, 1), 1);
        assert_eq!(apply_delta(&counter, -1), 0);
        assert_eq!(counter.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn open_regular_rejects_fifo_and_symlink_to_fifo_without_blocking() {
        let _guard = crate::process_guard::spawn();
        let temp = tempfile::tempdir().unwrap();
        let fifo = temp.path().join("ledger.fifo");
        let status = std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap();
        assert!(status.success());
        let symlink = temp.path().join("ledger-link");
        std::os::unix::fs::symlink(&fifo, &symlink).unwrap();

        assert!(open_regular_on_worker(fifo).is_err());
        assert!(open_regular_on_worker(symlink).is_err());
    }

    #[test]
    fn open_regular_accepts_regular_file_without_blocking() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("ledger.jsonl");
        assert!(open_regular_on_worker(path).is_ok());
    }

    #[test]
    fn server_limits_line_has_exact_fields() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("ledger.jsonl");
        super::set_test_path(path.clone());
        super::server_limits("order", Some(1), Some(10));
        let lines = std::fs::read_to_string(&path).unwrap();
        let rows: Vec<Value> = lines
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        let keys: std::collections::BTreeSet<_> = row
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            [
                "ts_utc_ms",
                "pid",
                "process",
                "plant",
                "event",
                "tp_max_session_count",
                "op_max_session_count",
                "process_sessions"
            ]
            .into_iter()
            .collect()
        );
        assert_eq!(row["plant"], "order");
        assert_eq!(row["event"], "login_info_limits");
        assert_eq!(row["tp_max_session_count"], serde_json::json!(1));
        assert_eq!(row["op_max_session_count"], serde_json::json!(10));

        std::fs::write(&path, "").unwrap();
        super::server_limits("order", None, None);
        let line = std::fs::read_to_string(&path).unwrap();
        let row: Value = serde_json::from_str(line.trim()).unwrap();
        assert!(row.get("tp_max_session_count").is_none());
        assert!(row.get("op_max_session_count").is_none());

        std::fs::write(&path, "").unwrap();
        super::login_sent("order");
        let line = std::fs::read_to_string(&path).unwrap();
        let row: Value = serde_json::from_str(line.trim()).unwrap();
        assert!(row.get("tp_max_session_count").is_none());
        assert!(row.get("op_max_session_count").is_none());
        super::disable_for_test();
    }
}
