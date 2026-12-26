//! Cross-process admission registry for Rithmic sessions.
use rustix::fs::{flock, FlockOperation};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

impl std::fmt::Display for Refusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SameProfilePlantLive => write!(
                formatter,
                "rithmic session registry refused: same profile and plant already live"
            ),
            Self::PlantCapReached { live, residual } => write!(
                formatter,
                "rithmic session registry refused: plant cap reached (live: {live}, residual: {residual})"
            ),
            Self::LoginRejectedLatched(path) => write!(
                formatter,
                "rithmic session registry refused: a rejected login is latched in {}; only the owner removes it",
                path.display()
            ),
            Self::LoginQuotaExhausted => write!(
                formatter,
                "rithmic session registry refused: hourly login quota used up"
            ),
            Self::RegistryUnavailable(reason) => write!(
                formatter,
                "rithmic session registry unavailable: {reason}"
            ),
        }
    }
}

impl std::error::Error for Refusal {}

/// RITHMIC_SESSION_PLAN.md:248, 252 (owner 2026-11-28); ORDER 3: :318-319 (owner 2026-11-29, G-A).
fn plant_cap(plant: &str) -> Option<usize> {
    match plant {
        "ticker" => Some(1),
        "order" => Some(3),
        "pnl" | "history" => Some(2),
        _ => None,
    }
}
/// RITHMIC_SESSION_PLAN.md:117, 130-134: conservative ended-session holdoff.
const RESIDUAL_WINDOW_MS: i64 = 15 * 60 * 1000;
const QUOTA_WINDOW_MS: i64 = 60 * 60 * 1000;
fn hourly_quota(plant: &str) -> Option<usize> {
    match plant {
        "ticker" => Some(4),
        "history" => Some(8),
        _ => None,
    }
}
const DROP_LOCK_BUDGET: std::time::Duration = std::time::Duration::from_millis(100);
const LOCK_BUSY: &str = "registry lock busy";
static SHARED: LazyLock<Mutex<HashMap<PathBuf, Registry>>> = LazyLock::new(Default::default);

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SessionKey {
    pub(crate) user: String,
    pub(crate) system: String,
    pub(crate) plant: String,
    pub(crate) profile: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Refusal {
    SameProfilePlantLive,
    PlantCapReached { live: usize, residual: usize },
    RegistryUnavailable(String),
    LoginRejectedLatched(PathBuf),
    LoginQuotaExhausted,
}

#[derive(Clone, Serialize, Deserialize)]
struct Entry {
    id: String,
    user: String,
    system: String,
    plant: String,
    profile: String,
    pid: u32,
    alive: String,
    state: String,
    reserved_ms: i64,
    login_sent_ms: Option<i64>,
    ended_ms: Option<i64>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Login {
    user: String,
    system: String,
    plant: String,
    sent_ms: i64,
}

#[derive(Default, Serialize, Deserialize)]
struct State {
    entries: Vec<Entry>,
    #[serde(default)]
    logins: Vec<Login>,
}

struct Inner {
    dir: PathBuf,
    alive: File,
    owner_name: String,
    next_id: Mutex<u64>,
    pending: Mutex<Vec<PendingEnd>>,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    retry_pending: bool,
}

impl Drop for Inner {
    fn drop(&mut self) {
        // One alive file per Registry::open would otherwise accumulate forever.
        let _ = fs::remove_file(
            self.dir
                .join("alive")
                .join(format!("{}.lock", self.owner_name)),
        );
    }
}

#[derive(Clone)]
pub(crate) struct Registry(Arc<Inner>);

pub(crate) struct Reservation {
    registry: Registry,
    id: String,
    key: SessionKey,
    hourly_cap: Option<usize>,
    sent: bool,
    logged_out: bool,
    ended: bool,
}

#[derive(Clone)]
struct PendingEnd {
    id: String,
    residual: bool,
    ended_ms: i64,
}

impl Registry {
    /// One Registry per directory per process, so pending ends and the alive file outlive each connection.
    pub(crate) fn shared(dir: impl AsRef<Path>) -> Result<Self, Refusal> {
        // Build the finisher here so Reservation::drop on a close path never builds or waits for it.
        let _ = super::logout_finisher::global();
        let dir = dir.as_ref();
        let mut shared = SHARED
            .lock()
            .map_err(|_| unavailable("shared registries are unavailable"))?;
        shared.retain(|_, registry| registry.alive_path().exists());
        if let Some(registry) = shared.get(dir) {
            return Ok(registry.clone());
        }
        let registry = Self::open_with(
            dir,
            Arc::new(|| chrono::Utc::now().timestamp_millis()),
            true,
        )?;
        shared.insert(dir.to_owned(), registry.clone());
        Ok(registry)
    }

    pub(crate) fn open(
        dir: impl AsRef<Path>,
        clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    ) -> Result<Self, Refusal> {
        Self::open_with(dir.as_ref(), clock, false)
    }

    fn open_with(
        dir: &Path,
        clock: Arc<dyn Fn() -> i64 + Send + Sync>,
        retry_pending: bool,
    ) -> Result<Self, Refusal> {
        if !dir.is_absolute() {
            return Err(unavailable("registry path is not absolute"));
        }
        create_private_dir(dir, true)?;
        let alive_dir = dir.join("alive");
        create_private_dir(&alive_dir, false)?;
        let nonce = nonce();
        let owner_name = format!("{}-{nonce}", std::process::id());
        let alive_path = alive_dir.join(format!("{owner_name}.lock"));
        let alive = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .mode(0o600)
            .open(&alive_path)
            .map_err(|_| unavailable("cannot create process liveness file"))?;
        // shortcut: a fork() without exec keeps this flock alive in the child, so the parent's sessions stay "live" (refuse more, never allow more); upgrade if a forking caller appears.
        check_private(&alive_path)?;
        flock(&alive, FlockOperation::LockExclusive)
            .map_err(|_| unavailable("cannot lock process liveness file"))?;
        let registry = Self(Arc::new(Inner {
            dir: dir.to_owned(),
            alive,
            owner_name,
            next_id: Mutex::new(0),
            pending: Mutex::new(Vec::new()),
            clock,
            retry_pending,
        }));
        registry.with_state(|_, _| Ok(()))?;
        Ok(registry)
    }

    pub(crate) fn reserve(&self, key: &SessionKey) -> Result<Reservation, Refusal> {
        self.reserve_capped(key, None)
    }

    pub(crate) fn reserve_capped(
        &self,
        key: &SessionKey,
        hourly_cap: Option<usize>,
    ) -> Result<Reservation, Refusal> {
        let cap = plant_cap(&key.plant).ok_or_else(|| {
            Refusal::RegistryUnavailable(format!("unknown Rithmic plant {:?}", key.plant))
        })?;
        let id = {
            let mut next = self
                .0
                .next_id
                .lock()
                .map_err(|_| unavailable("reservation id unavailable"))?;
            *next += 1;
            format!("{}#{}", self.0.owner_name, *next)
        };
        self.with_state(|state, now_ms| {
            normalize_entries(&self.0.dir, state, now_ms)?;
            check_latch(&self.0.dir, &key.user, &key.system)?;
            // Entries retained as non-ended were observed alive during this operation's normalization.
            for entry in &state.entries {
                if entry.user == key.user
                    && entry.system == key.system
                    && entry.plant == key.plant
                    && entry.profile == key.profile
                    && entry.state != "ended"
                {
                    return Err(Refusal::SameProfilePlantLive);
                }
            }
            let (mut live, mut residual) = (0, 0);
            for entry in &state.entries {
                if entry.user == key.user && entry.system == key.system && entry.plant == key.plant
                {
                    if entry.state == "ended"
                        && entry
                            .ended_ms
                            .is_some_and(|ended| now_ms.saturating_sub(ended) < RESIDUAL_WINDOW_MS)
                    {
                        residual += 1;
                    } else if entry.state != "ended" {
                        live += 1;
                    }
                }
            }
            if live + residual + 1 > cap {
                return Err(Refusal::PlantCapReached { live, residual });
            }
            check_quota(state, key, hourly_cap, now_ms)?;
            state.entries.push(Entry {
                id: id.clone(),
                user: key.user.clone(),
                system: key.system.clone(),
                plant: key.plant.clone(),
                profile: key.profile.clone(),
                pid: std::process::id(),
                alive: self.0.owner_name.clone(),
                state: "reserved".into(),
                reserved_ms: now_ms,
                login_sent_ms: None,
                ended_ms: None,
            });
            Ok(())
        })?;
        Ok(Reservation {
            registry: self.clone(),
            id,
            key: key.clone(),
            hourly_cap,
            sent: false,
            logged_out: false,
            ended: false,
        })
    }

    fn with_state<T>(
        &self,
        operation: impl FnOnce(&mut State, i64) -> Result<T, Refusal>,
    ) -> Result<T, Refusal> {
        let lock_path = self.0.dir.join("registry.lock");
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .mode(0o600)
            .open(&lock_path)
            .map_err(|_| unavailable("cannot open registry lock"))?;
        check_private(&self.0.dir)?;
        check_private(&lock_path)?;
        flock(&lock, FlockOperation::LockExclusive)
            .map_err(|_| unavailable("cannot lock registry"))?;
        let now_ms = (self.0.clock)();
        let mut state = read_state(&self.0.dir)?;
        let pending = apply_pending(&self.0, &mut state)?;
        let result = operation(&mut state, now_ms);
        let should_persist = !matches!(result, Err(Refusal::RegistryUnavailable(_)));
        let persist_result = if should_persist {
            persist(&self.0.dir, &state)
        } else {
            Ok(())
        };
        if let Err(error) = persist_result {
            restore_pending(&self.0, pending)?;
            return Err(error);
        }
        if matches!(result, Err(Refusal::RegistryUnavailable(_))) {
            restore_pending(&self.0, pending)?;
        }
        result
    }
}

impl Reservation {
    pub(crate) fn mark_login_sent(&mut self) -> Result<(), Refusal> {
        self.registry.with_state(|state, now_ms| {
            check_latch(&self.registry.0.dir, &self.key.user, &self.key.system)?;
            check_quota(state, &self.key, self.hourly_cap, now_ms)?;
            let entry = state
                .entries
                .iter_mut()
                .find(|entry| entry.id == self.id && entry.state == "reserved")
                .ok_or_else(|| unavailable("reservation is missing"))?;
            entry.state = "login_sent".into();
            entry.login_sent_ms = Some(now_ms);
            state.logins.push(Login {
                user: self.key.user.clone(),
                system: self.key.system.clone(),
                plant: self.key.plant.clone(),
                sent_ms: now_ms,
            });
            Ok(())
        })?;
        self.sent = true;
        Ok(())
    }

    pub(crate) fn latch_login_reject(self, code: Option<u32>) {
        let path = latch_path(&self.registry.0.dir, &self.key.user, &self.key.system);
        let record = serde_json::json!({
            "time_ms": (self.registry.0.clock)(),
            "pid": std::process::id(),
            "plant": self.key.plant,
            "stage": "login_exchange",
            "code": code,
        })
        .to_string();
        let Err(error) = write_latch(&path, &record) else {
            tracing::error!(path = %path.display(), "Rithmic login rejected; latch written");
            return;
        };
        tracing::error!(path = %path.display(), %error, "Rithmic login rejected; latch write failed, retrying");
        let Some(finisher) = super::logout_finisher::global() else {
            return;
        };
        finisher.spawn_tracked(async move {
            let _reservation = self;
            while write_latch(&path, &record).is_err() {
                tokio::time::sleep(DROP_LOCK_BUDGET).await;
            }
            tracing::error!(path = %path.display(), "Rithmic login rejected; latch written");
        });
    }

    /// Call only after the server answered RequestLogout with ResponseLogout rp_code "0" (RITHMIC_SESSION_PLAN.md:249); R2 wires the caller.
    #[allow(dead_code)]
    pub(crate) fn mark_logged_out(&mut self) {
        self.logged_out = true;
    }

    /// Q2=B: call once RequestLogout is written; the entry ends now, residual until end_now.
    pub(crate) fn end_provisionally(&mut self) {
        self.end_without_waiting();
    }

    /// Call after mark_logged_out: the entry is removed now.
    pub(crate) fn end_now(&mut self) {
        self.end_without_waiting();
    }

    /// One non-blocking attempt; any failure (busy lock included) goes to pending, never spins.
    fn end_without_waiting(&mut self) {
        self.ended = true;
        let ended_ms = (self.registry.0.clock)();
        let residual = self.sent && !self.logged_out;
        if finish_reservation(&self.registry, &self.id, residual, ended_ms).is_err() {
            self.push_pending(residual, ended_ms);
        }
    }

    fn push_pending(&self, residual: bool, ended_ms: i64) {
        if let Ok(mut pending) = self.registry.0.pending.lock() {
            pending.push(PendingEnd {
                id: self.id.clone(),
                residual,
                ended_ms,
            });
        }
        if self.registry.0.retry_pending {
            spawn_pending_retry(self.registry.clone());
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.ended {
            return;
        }
        let ended_ms = (self.registry.0.clock)();
        let residual = self.sent && !self.logged_out;
        let started = Instant::now();
        loop {
            if finish_reservation(&self.registry, &self.id, residual, ended_ms).is_ok() {
                return;
            }
            if started.elapsed() >= DROP_LOCK_BUDGET {
                break;
            }
            if !registry_lock_is_busy(&self.registry) {
                break;
            }
            std::thread::yield_now();
        }
        self.push_pending(residual, ended_ms);
    }
}

impl Registry {
    fn alive_path(&self) -> PathBuf {
        self.0
            .dir
            .join("alive")
            .join(format!("{}.lock", self.0.owner_name))
    }
}

/// Retry every DROP_LOCK_BUDGET on the logout finisher so other processes stop counting the entry as live.
fn spawn_pending_retry(registry: Registry) {
    let Some(finisher) = super::logout_finisher::global() else {
        return; // pending then waits for this registry's next operation
    };
    finisher.spawn_tracked(async move {
        loop {
            tokio::time::sleep(DROP_LOCK_BUDGET).await;
            if !retry_once(&registry) {
                return;
            }
        }
    });
}

/// One attempt; false = stop. A busy lock never stops it: its holder may have taken pending and may restore it.
/// Unavailable registry or alive file gone: stop, pending waits for this registry's next operation.
fn retry_once(registry: &Registry) -> bool {
    if !registry.alive_path().exists() {
        return false;
    }
    match apply_pending_now(registry) {
        Ok(()) => registry
            .0
            .pending
            .lock()
            .map(|pending| !pending.is_empty())
            .unwrap_or(false),
        Err(error) => error == unavailable(LOCK_BUSY),
    }
}

fn apply_pending_now(registry: &Registry) -> Result<(), Refusal> {
    let _lock = try_lock_registry(registry)?;
    let mut state = read_state(&registry.0.dir)?;
    let pending = apply_pending(&registry.0, &mut state)?;
    if let Err(error) = persist(&registry.0.dir, &state) {
        restore_pending(&registry.0, pending)?;
        return Err(error);
    }
    Ok(())
}

fn try_lock_registry(registry: &Registry) -> Result<File, Refusal> {
    let lock_path = registry.0.dir.join("registry.lock");
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&lock_path)
        .map_err(|_| unavailable("cannot open registry lock"))?;
    check_private(&registry.0.dir)?;
    check_private(&lock_path)?;
    flock(&lock, FlockOperation::NonBlockingLockExclusive).map_err(lock_refusal)?;
    Ok(lock)
}

/// Only contention is "busy"; any other flock failure stops the retry with pending kept.
fn lock_refusal(error: rustix::io::Errno) -> Refusal {
    if error == rustix::io::Errno::AGAIN {
        unavailable(LOCK_BUSY)
    } else {
        unavailable("cannot lock registry")
    }
}

fn finish_reservation(
    registry: &Registry,
    id: &str,
    residual: bool,
    ended_ms: i64,
) -> Result<(), Refusal> {
    let _lock = try_lock_registry(registry)?;
    let mut state = read_state(&registry.0.dir)?;
    if residual {
        if let Some(entry) = state
            .entries
            .iter_mut()
            .find(|entry| entry.id == id && entry.state != "ended")
        {
            entry.state = "ended".into();
            entry.ended_ms = Some(ended_ms);
        }
    } else {
        state.entries.retain(|entry| entry.id != id);
    }
    persist(&registry.0.dir, &state)
}

fn registry_lock_is_busy(registry: &Registry) -> bool {
    let path = registry.0.dir.join("registry.lock");
    let Ok(lock) = OpenOptions::new().read(true).write(true).open(path) else {
        return false;
    };
    matches!(
        flock(&lock, FlockOperation::NonBlockingLockExclusive),
        Err(rustix::io::Errno::AGAIN)
    )
}

fn latch_path(dir: &Path, user: &str, system: &str) -> PathBuf {
    let hex = |text: &str| {
        text.bytes()
            .fold(String::new(), |hex, byte| format!("{hex}{byte:02x}"))
    };
    dir.join(format!("login-rejected.{}.{}.json", hex(user), hex(system)))
}

pub(crate) fn check_latch(dir: &Path, user: &str, system: &str) -> Result<(), Refusal> {
    let path = latch_path(dir, user, system);
    match fs::metadata(&path) {
        Ok(_) => {
            tracing::error!(path = %path.display(), "Rithmic login refused; latch file present");
            Err(Refusal::LoginRejectedLatched(path))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(unavailable("cannot read login reject latch")),
    }
}

fn write_latch(path: &Path, record: &str) -> std::io::Result<()> {
    let temporary = path.with_file_name(format!("login-rejected-{}.tmp", nonce()));
    let written = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&temporary)
        .and_then(|mut file| {
            file.write_all(record.as_bytes())?;
            file.sync_all()
        })
        .and_then(|()| fs::rename(&temporary, path));
    if written.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    written?;
    path.parent()
        .map_or(Ok(()), |dir| File::open(dir)?.sync_all())
}

fn check_quota(
    state: &mut State,
    key: &SessionKey,
    hourly_cap: Option<usize>,
    now_ms: i64,
) -> Result<(), Refusal> {
    state
        .logins
        .retain(|login| now_ms.saturating_sub(login.sent_ms) < QUOTA_WINDOW_MS);
    let used = state
        .logins
        .iter()
        .filter(|login| {
            login.user == key.user && login.system == key.system && login.plant == key.plant
        })
        .count();
    if hourly_quota(&key.plant)
        .or(hourly_cap)
        .is_some_and(|quota| used >= quota)
    {
        return Err(Refusal::LoginQuotaExhausted);
    }
    Ok(())
}

fn normalize_entries(dir: &Path, state: &mut State, now_ms: i64) -> Result<(), Refusal> {
    let mut kept = Vec::new();
    for mut entry in state.entries.drain(..) {
        if entry.state != "ended" && !owner_alive(dir, &entry)? {
            if entry.state == "reserved" {
                continue;
            }
            entry.state = "ended".into();
            entry.ended_ms = Some(now_ms);
        }
        if entry.state != "ended"
            || entry
                .ended_ms
                .is_some_and(|ended| now_ms.saturating_sub(ended) < RESIDUAL_WINDOW_MS)
        {
            kept.push(entry);
        }
    }
    state.entries = kept;
    Ok(())
}

fn apply_pending(inner: &Inner, state: &mut State) -> Result<Vec<PendingEnd>, Refusal> {
    let pending = std::mem::take(
        &mut *inner
            .pending
            .lock()
            .map_err(|_| unavailable("pending ends are unavailable"))?,
    );
    for end in &pending {
        if end.residual {
            if let Some(entry) = state
                .entries
                .iter_mut()
                .find(|entry| entry.id == end.id && entry.state != "ended")
            {
                entry.state = "ended".into();
                entry.ended_ms = Some(end.ended_ms);
            }
        } else {
            state.entries.retain(|entry| entry.id != end.id);
        }
    }
    Ok(pending)
}

fn restore_pending(inner: &Inner, mut pending: Vec<PendingEnd>) -> Result<(), Refusal> {
    if pending.is_empty() {
        return Ok(());
    }
    inner
        .pending
        .lock()
        .map_err(|_| unavailable("pending ends are unavailable"))?
        .append(&mut pending);
    Ok(())
}

fn read_state(dir: &Path) -> Result<State, Refusal> {
    let path = dir.join("sessions.json");
    match File::open(&path) {
        Ok(mut file) => {
            check_private(&path)?;
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)
                .map_err(|_| unavailable("cannot read registry"))?;
            let state =
                serde_json::from_slice(&bytes).map_err(|_| unavailable("registry is corrupt"))?;
            validate(&state)?;
            Ok(state)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(State::default()),
        Err(_) => Err(unavailable("cannot read registry")),
    }
}

fn validate(state: &State) -> Result<(), Refusal> {
    let mut ids = std::collections::HashSet::new();
    for entry in &state.entries {
        let valid_state = match entry.state.as_str() {
            "reserved" => entry.login_sent_ms.is_none() && entry.ended_ms.is_none(),
            "login_sent" => entry.login_sent_ms.is_some(),
            "ended" => entry.ended_ms.is_some(),
            _ => false,
        };
        if !valid_state
            || entry.id.is_empty()
            || entry.user.is_empty()
            || entry.system.is_empty()
            || entry.plant.is_empty()
            || entry.profile.is_empty()
            || entry.alive.is_empty()
            || !ids.insert(&entry.id)
        {
            return Err(unavailable("registry is corrupt"));
        }
    }
    Ok(())
}

fn persist(dir: &Path, state: &State) -> Result<(), Refusal> {
    let temporary = dir.join(format!("sessions-{}.tmp", nonce()));
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&temporary)
        .map_err(|_| unavailable("cannot create registry temporary file"))?;
    serde_json::to_writer(&mut file, state).map_err(|_| unavailable("cannot encode registry"))?;
    file.flush()
        .map_err(|_| unavailable("cannot flush registry"))?;
    check_private(&temporary)?;
    fs::rename(temporary, dir.join("sessions.json"))
        .map_err(|_| unavailable("cannot replace registry"))
}

fn owner_alive(dir: &Path, entry: &Entry) -> Result<bool, Refusal> {
    let path = dir.join("alive").join(format!("{}.lock", entry.alive));
    let file = match OpenOptions::new().read(true).write(true).open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(_) => return Err(unavailable("cannot inspect process liveness")),
    };
    let metadata = file
        .metadata()
        .map_err(|_| unavailable("registry metadata unavailable"))?;
    if metadata.permissions().mode() & 0o077 != 0 {
        return Err(unavailable("registry permissions are not private"));
    }
    match flock(&file, FlockOperation::NonBlockingLockExclusive) {
        Ok(()) => Ok(false),
        Err(rustix::io::Errno::AGAIN) => Ok(true),
        Err(_) => Err(unavailable("cannot inspect process liveness")),
    }
}

fn create_private_dir(path: &Path, recursive: bool) -> Result<(), Refusal> {
    let mut builder = fs::DirBuilder::new();
    builder.mode(0o700);
    if recursive {
        builder.recursive(true);
    }
    match builder.create(path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(_) => return Err(unavailable("cannot create registry directory")),
    }
    check_private(path)
}

fn check_private(path: &Path) -> Result<(), Refusal> {
    let metadata = fs::metadata(path).map_err(|_| unavailable("registry metadata unavailable"))?;
    if metadata.permissions().mode() & 0o077 != 0 {
        return Err(unavailable("registry permissions are not private"));
    }
    Ok(())
}

fn unavailable(reason: &str) -> Refusal {
    Refusal::RegistryUnavailable(reason.into())
}

fn nonce() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::BufRead;
    use std::sync::atomic::{AtomicI64, Ordering};
    use tempfile::TempDir;

    struct ChildGuard(std::process::Child);

    impl ChildGuard {
        fn kill_and_wait(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    impl Drop for ChildGuard {
        fn drop(&mut self) {
            self.kill_and_wait();
        }
    }

    fn directory() -> TempDir {
        let temp = tempfile::tempdir().unwrap();
        fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o700)).unwrap();
        temp
    }

    const NOW: i64 = 1_000_000;
    type TestClock = Arc<AtomicI64>;

    fn fixture() -> (TempDir, Registry, TestClock) {
        let temp = directory();
        let dir = temp.path().join("registry");
        let clock = Arc::new(AtomicI64::new(NOW));
        let source = clock.clone();
        let registry =
            Registry::open(dir, Arc::new(move || source.load(Ordering::SeqCst))).unwrap();
        (temp, registry, clock)
    }

    fn open_at(path: impl AsRef<Path>, clock: &TestClock) -> Registry {
        let source = clock.clone();
        Registry::open(path, Arc::new(move || source.load(Ordering::SeqCst))).unwrap()
    }

    fn key_for(profile: &str, plant: &str) -> SessionKey {
        SessionKey {
            user: "u".into(),
            system: "s".into(),
            plant: plant.into(),
            profile: profile.into(),
        }
    }

    #[test]
    fn end_provisionally_ends_the_entry_at_call_time() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, clock) = fixture();
        let mut reservation = registry.reserve(&key_for("provisional", "order")).unwrap();
        reservation.mark_login_sent().unwrap();
        clock.store(NOW + 7, Ordering::SeqCst);
        reservation.end_provisionally();
        let id = reservation.id.clone();
        let state = read_state(&registry.0.dir).unwrap();
        let entry = state.entries.iter().find(|entry| entry.id == id).unwrap();
        assert_eq!(entry.state, "ended");
        assert_eq!(entry.ended_ms, Some(NOW + 7));
        assert!(registry.0.pending.lock().unwrap().is_empty());

        clock.store(NOW + 9, Ordering::SeqCst);
        drop(reservation);
        let state = read_state(&registry.0.dir).unwrap();
        let entry = state.entries.iter().find(|entry| entry.id == id).unwrap();
        assert_eq!(entry.state, "ended");
        assert_eq!(entry.ended_ms, Some(NOW + 7));
    }

    #[test]
    fn end_now_after_confirmed_logout_removes_the_entry() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, _) = fixture();
        let mut reservation = registry.reserve(&key_for("confirmed", "order")).unwrap();
        reservation.mark_login_sent().unwrap();
        reservation.end_provisionally();
        reservation.mark_logged_out();
        reservation.end_now();
        let id = reservation.id.clone();
        assert!(!read_state(&registry.0.dir)
            .unwrap()
            .entries
            .iter()
            .any(|entry| entry.id == id));
        assert!(registry.0.pending.lock().unwrap().is_empty());
        drop(reservation);
        assert!(!read_state(&registry.0.dir)
            .unwrap()
            .entries
            .iter()
            .any(|entry| entry.id == id));
    }

    #[test]
    fn busy_lock_end_goes_pending_once_and_drop_adds_nothing() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, clock) = fixture();
        let mut reservation = registry.reserve(&key_for("busy", "order")).unwrap();
        reservation.mark_login_sent().unwrap();
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .open(registry.0.dir.join("registry.lock"))
            .unwrap();
        flock(&lock, FlockOperation::LockExclusive).unwrap();
        clock.store(NOW + 7, Ordering::SeqCst);
        reservation.end_provisionally();
        let id = reservation.id.clone();
        {
            let pending = registry.0.pending.lock().unwrap();
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[0].id, id);
            assert!(pending[0].residual);
            assert_eq!(pending[0].ended_ms, NOW + 7);
        }
        clock.store(NOW + 9, Ordering::SeqCst);
        drop(reservation);
        assert_eq!(registry.0.pending.lock().unwrap().len(), 1);
        flock(&lock, FlockOperation::Unlock).unwrap();
        let _other = registry.reserve(&key_for("other", "order")).unwrap();
        let state = read_state(&registry.0.dir).unwrap();
        let entry = state.entries.iter().find(|entry| entry.id == id).unwrap();
        assert_eq!(entry.state, "ended");
        assert_eq!(entry.ended_ms, Some(NOW + 7));
        assert!(registry.0.pending.lock().unwrap().is_empty());
    }

    #[test]
    fn shared_returns_one_registry_per_directory() {
        let _guard = crate::process_guard::flock();
        let temp = directory();
        let dir = temp.path().join("registry");
        let a = Registry::shared(&dir).unwrap();
        let b = Registry::shared(&dir).unwrap();
        assert!(Arc::ptr_eq(&a.0, &b.0));
        assert_eq!(fs::read_dir(dir.join("alive")).unwrap().count(), 1);
        let c = Registry::shared(temp.path().join("other")).unwrap();
        assert!(!Arc::ptr_eq(&a.0, &c.0));
    }

    #[test]
    fn shared_reopens_when_its_alive_file_is_gone() {
        let _guard = crate::process_guard::flock();
        let temp = directory();
        let dir = temp.path().join("registry");
        let a = Registry::shared(&dir).unwrap();
        fs::remove_file(a.alive_path()).unwrap();
        let b = Registry::shared(&dir).unwrap();
        assert!(!Arc::ptr_eq(&a.0, &b.0));
        assert_ne!(b.0.owner_name, a.0.owner_name);
        assert!(b.alive_path().exists());
    }

    #[test]
    fn shared_pending_end_applies_without_another_operation() {
        let _guard = crate::process_guard::flock();
        for logged_out in [true, false] {
            let temp = directory();
            let dir = temp.path().join("registry");
            let registry = Registry::shared(&dir).unwrap();
            let mut reservation = registry.reserve(&key_for("gb", "order")).unwrap();
            reservation.mark_login_sent().unwrap();
            if logged_out {
                reservation.mark_logged_out();
            }
            drop(registry);
            let lock_path = dir.join("registry.lock");
            let (locked_tx, locked_rx) = std::sync::mpsc::channel();
            let (dropped_tx, dropped_rx) = std::sync::mpsc::channel();
            let holder = std::thread::spawn(move || {
                let lock = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(lock_path)
                    .unwrap();
                flock(&lock, FlockOperation::LockExclusive).unwrap();
                locked_tx.send(()).unwrap();
                dropped_rx
                    .recv_timeout(std::time::Duration::from_secs(5))
                    .unwrap();
                std::thread::sleep(std::time::Duration::from_millis(350));
                flock(&lock, FlockOperation::Unlock).unwrap();
            });
            locked_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap();
            let before = chrono::Utc::now().timestamp_millis();
            let started = Instant::now();
            drop(reservation);
            assert!(started.elapsed() < std::time::Duration::from_millis(200));
            let after = chrono::Utc::now().timestamp_millis();
            let initial = read_state(&dir).unwrap();
            assert!(initial
                .entries
                .iter()
                .any(|e| e.profile == "gb" && e.state == "login_sent"));
            dropped_tx.send(()).unwrap();
            let deadline = Instant::now() + std::time::Duration::from_secs(3);
            let mut applied = false;
            while Instant::now() < deadline {
                let state = read_state(&dir).unwrap();
                applied = if logged_out {
                    !state.entries.iter().any(|e| e.profile == "gb")
                } else {
                    state.entries.iter().any(|e| {
                        e.profile == "gb"
                            && e.state == "ended"
                            && e.ended_ms.is_some_and(|t| before <= t && t <= after)
                    })
                };
                if applied {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            assert!(
                applied,
                "pending end was not retried without a Registry operation"
            );
            holder.join().unwrap();
        }
    }

    #[test]
    fn retry_once_keeps_retrying_while_an_operation_holds_taken_pending() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, _) = fixture();
        let mut reservation = registry.reserve(&key_for("r1", "order")).unwrap();
        reservation.mark_login_sent().unwrap();
        let end = PendingEnd {
            id: reservation.id.clone(),
            residual: false,
            ended_ms: NOW,
        };
        std::mem::forget(reservation);

        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .open(registry.0.dir.join("registry.lock"))
            .unwrap();
        flock(&lock, FlockOperation::LockExclusive).unwrap();
        assert!(retry_once(&registry));
        registry.0.pending.lock().unwrap().push(end.clone());
        flock(&lock, FlockOperation::Unlock).unwrap();

        assert!(!retry_once(&registry));
        assert!(registry.0.pending.lock().unwrap().is_empty());
        assert!(!read_state(&registry.0.dir)
            .unwrap()
            .entries
            .iter()
            .any(|entry| entry.id == end.id));
    }

    #[test]
    fn retry_once_stops_on_an_unavailable_registry_and_keeps_pending() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, _) = fixture();
        registry.0.pending.lock().unwrap().push(PendingEnd {
            id: "x".into(),
            residual: false,
            ended_ms: NOW,
        });
        fs::write(registry.0.dir.join("sessions.json"), b"{").unwrap();

        assert!(!retry_once(&registry));
        assert_eq!(registry.0.pending.lock().unwrap().len(), 1);
    }

    #[test]
    fn retry_once_stops_when_its_alive_file_is_gone() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, _) = fixture();
        registry.0.pending.lock().unwrap().push(PendingEnd {
            id: "x".into(),
            residual: false,
            ended_ms: NOW,
        });
        fs::remove_file(registry.alive_path()).unwrap();
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .open(registry.0.dir.join("registry.lock"))
            .unwrap();
        flock(&lock, FlockOperation::LockExclusive).unwrap();

        assert!(!retry_once(&registry));
        assert_eq!(registry.0.pending.lock().unwrap().len(), 1);
        flock(&lock, FlockOperation::Unlock).unwrap();
    }

    #[test]
    fn lock_refusal_marks_only_contention_as_busy() {
        let _guard = crate::process_guard::flock();
        assert_eq!(
            lock_refusal(rustix::io::Errno::AGAIN),
            unavailable(LOCK_BUSY)
        );
        assert_eq!(
            lock_refusal(rustix::io::Errno::NOLCK),
            unavailable("cannot lock registry")
        );
    }

    #[test]
    fn opened_registry_does_not_retry_pending_ends() {
        let _guard = crate::process_guard::flock();
        let (temp, registry, _) = fixture();
        let dir = temp.path().join("registry");
        let mut reservation = registry.reserve(&key_for("no-retry", "order")).unwrap();
        reservation.mark_login_sent().unwrap();
        reservation.mark_logged_out();
        let lock_path = dir.join("registry.lock");
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let lock = OpenOptions::new()
                .read(true)
                .write(true)
                .open(lock_path)
                .unwrap();
            flock(&lock, FlockOperation::LockExclusive).unwrap();
            locked_tx.send(()).unwrap();
            release_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap();
            flock(&lock, FlockOperation::Unlock).unwrap();
        });
        locked_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        drop(reservation);
        assert_eq!(registry.0.pending.lock().unwrap().len(), 1);
        release_tx.send(()).unwrap();
        holder.join().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(400));
        assert_eq!(registry.0.pending.lock().unwrap().len(), 1);
        assert!(read_state(&dir)
            .unwrap()
            .entries
            .iter()
            .any(|e| e.profile == "no-retry" && e.state == "login_sent"));
    }

    fn refusal(result: Result<Reservation, Refusal>) -> Refusal {
        match result {
            Err(error) => error,
            Ok(_) => panic!("expected reservation refusal"),
        }
    }

    #[test]
    fn refusal_display_and_anyhow_downcast_are_stable() {
        let _guard = crate::process_guard::flock();
        let cases = [
            (
                Refusal::SameProfilePlantLive,
                "same profile and plant already live",
            ),
            (
                Refusal::PlantCapReached {
                    live: 1,
                    residual: 2,
                },
                "plant cap reached (live: 1, residual: 2)",
            ),
            (
                Refusal::RegistryUnavailable("private reason".into()),
                "private reason",
            ),
        ];
        for (refusal, expected) in cases {
            assert!(refusal.to_string().contains(expected));
        }
        let error = anyhow::Error::new(Refusal::SameProfilePlantLive);
        assert_eq!(
            error.downcast_ref::<Refusal>(),
            Some(&Refusal::SameProfilePlantLive)
        );
    }

    #[test]
    fn owner_alive_uses_open_handle_permissions() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, _) = fixture();
        let reservation = login(&registry, &key("owner"));
        let alive_path = registry
            .0
            .dir
            .join("alive")
            .join(format!("{}.lock", registry.0.owner_name));
        fs::set_permissions(&alive_path, fs::Permissions::from_mode(0o660)).unwrap();
        assert!(matches!(
            registry.reserve(&key("candidate")),
            Err(Refusal::RegistryUnavailable(_))
        ));
        fs::set_permissions(&alive_path, fs::Permissions::from_mode(0o600)).unwrap();
        drop(reservation);
    }

    #[test]
    fn registry_owner_file_is_removed_and_ended_sessions_obey_residual_cap() {
        let _guard = crate::process_guard::flock();
        let temp = directory();
        let dir = temp.path().join("registry");
        let clock = Arc::new(AtomicI64::new(NOW));
        let a = open_at(&dir, &clock);
        let a_path = dir.join("alive").join(format!("{}.lock", a.0.owner_name));
        assert!(a_path.exists());
        let a_reservation = login(&a, &key_for("a", "order"));
        drop(a_reservation);
        drop(a);
        assert!(!a_path.exists());

        let b = open_at(&dir, &clock);
        let b_path = dir.join("alive").join(format!("{}.lock", b.0.owner_name));
        assert!(b_path.exists());
        let b_reservation = login(&b, &key_for("b", "order"));
        let _cap3_filler = login(&b, &key_for("cap3-filler-owner-file", "order"));
        assert_eq!(
            refusal(b.reserve(&key_for("c", "order"))),
            Refusal::PlantCapReached {
                live: 2,
                residual: 1
            }
        );
        drop(b_reservation);
        clock.store(NOW + RESIDUAL_WINDOW_MS, Ordering::SeqCst);
        assert!(b.reserve(&key_for("c", "order")).is_ok());
    }

    #[test]
    fn clock_is_read_after_the_registry_lock() {
        let _guard = crate::process_guard::flock();
        let temp = directory();
        let dir = temp.path().join("registry");
        let clock = Arc::new(AtomicI64::new(NOW));
        let (clock_tx, clock_rx) = std::sync::mpsc::channel();
        let clock_source = clock.clone();
        let registry = Registry::open(
            &dir,
            Arc::new(move || {
                let value = clock_source.load(Ordering::SeqCst);
                clock_tx.send(value).unwrap();
                value
            }),
        )
        .unwrap();
        let _open_clock_read = clock_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .unwrap();
        fs::write(
            dir.join("sessions.json"),
            serde_json::to_vec(&State {
                logins: Vec::new(),
                entries: vec![Entry {
                    id: "dead-login-sent".into(),
                    user: "user-a".into(),
                    system: "system-a".into(),
                    plant: "order".into(),
                    profile: "dead".into(),
                    pid: 999_998,
                    alive: "dead-owner-absent".into(),
                    state: "login_sent".into(),
                    reserved_ms: NOW,
                    login_sent_ms: Some(NOW),
                    ended_ms: None,
                }],
            })
            .unwrap(),
        )
        .unwrap();
        fs::set_permissions(dir.join("sessions.json"), fs::Permissions::from_mode(0o600)).unwrap();

        let lock_path = dir.join("registry.lock");
        let (locked_tx, locked_rx) = std::sync::mpsc::sync_channel(1);
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
        let holder = std::thread::spawn(move || {
            let lock = OpenOptions::new()
                .read(true)
                .write(true)
                .open(lock_path)
                .unwrap();
            flock(&lock, FlockOperation::LockExclusive).unwrap();
            locked_tx.send(()).unwrap();
            release_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap();
            flock(&lock, FlockOperation::Unlock).unwrap();
        });
        locked_rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .unwrap();
        let reserve_registry = registry.clone();
        let (result_tx, result_rx) = std::sync::mpsc::sync_channel(1);
        let reserver = std::thread::spawn(move || {
            result_tx.send(reserve_registry.reserve(&key("a"))).unwrap();
        });
        assert!(clock_rx
            .recv_timeout(std::time::Duration::from_millis(300))
            .is_err());
        let t1 = NOW + 10 * 60 * 1000;
        clock.store(t1, Ordering::SeqCst);
        release_tx.send(()).unwrap();
        holder.join().unwrap();
        let a = result_rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .unwrap()
            .unwrap();
        reserver.join().unwrap();
        assert_eq!(
            clock_rx.recv_timeout(std::time::Duration::from_secs(1)),
            Ok(t1)
        );
        let _cap3_filler = login(&registry, &key("cap3-filler-clock"));
        clock.store(t1 + 15 * 60 * 1000 - 1, Ordering::SeqCst);
        assert_eq!(
            refusal(registry.reserve(&key("b"))),
            Refusal::PlantCapReached {
                live: 2,
                residual: 1
            }
        );
        clock.store(t1 + 15 * 60 * 1000, Ordering::SeqCst);
        assert!(registry.reserve(&key("b")).is_ok());
        drop(a);
    }

    #[test]
    fn semantic_registry_validation_refuses_invalid_entries_without_rewriting() {
        let _guard = crate::process_guard::flock();
        let valid_entry = serde_json::json!({
            "id": "valid-id",
            "user": "user-a",
            "system": "system-a",
            "plant": "ticker",
            "profile": "profile-a",
            "pid": std::process::id(),
            "alive": "valid-owner",
            "state": "reserved",
            "reserved_ms": NOW,
            "login_sent_ms": null,
            "ended_ms": null
        });
        let invalid_cases: [(&str, Box<dyn Fn(&mut serde_json::Value)>); 6] = [
            (
                "unknown state",
                Box::new(|entry| entry["state"] = "unknown".into()),
            ),
            (
                "login_sent missing login_sent_ms",
                Box::new(|entry| entry["state"] = "login_sent".into()),
            ),
            (
                "ended missing ended_ms",
                Box::new(|entry| entry["state"] = "ended".into()),
            ),
            (
                "reserved has lifecycle timestamps",
                Box::new(|entry| entry["login_sent_ms"] = NOW.into()),
            ),
            (
                "duplicate id",
                Box::new(|entry| {
                    let copy = entry.clone();
                    entry["_duplicate"] = copy;
                }),
            ),
            (
                "empty required field",
                Box::new(|entry| entry["profile"] = "".into()),
            ),
        ];
        for (name, mutate) in invalid_cases {
            let (_temp, registry, _) = fixture();
            let mut entry = valid_entry.clone();
            mutate(&mut entry);
            let variants = if name == "empty required field" {
                ["id", "user", "system", "plant", "profile", "alive"]
                    .into_iter()
                    .map(|field| {
                        let mut invalid = valid_entry.clone();
                        invalid[field] = "".into();
                        invalid
                    })
                    .collect::<Vec<_>>()
            } else if name == "reserved has lifecycle timestamps" {
                ["login_sent_ms", "ended_ms"]
                    .into_iter()
                    .map(|field| {
                        let mut invalid = valid_entry.clone();
                        invalid[field] = NOW.into();
                        invalid
                    })
                    .collect::<Vec<_>>()
            } else {
                vec![entry]
            };
            for mut entry in variants {
                let entries = if let Some(duplicate) = entry.get("_duplicate").cloned() {
                    entry.as_object_mut().unwrap().remove("_duplicate");
                    vec![entry, duplicate]
                } else {
                    vec![entry]
                };
                let bytes = serde_json::to_vec(&serde_json::json!({"entries": entries})).unwrap();
                let path = registry.0.dir.join("sessions.json");
                fs::write(&path, &bytes).unwrap();
                fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
                assert!(
                    matches!(
                        registry.reserve(&key("candidate")),
                        Err(Refusal::RegistryUnavailable(_))
                    ),
                    "{name}"
                );
                assert_eq!(fs::read(&path).unwrap(), bytes, "{name}");
            }
        }

        let (_temp, registry, _) = fixture();
        let valid = serde_json::to_vec(&serde_json::json!({"entries": [valid_entry]})).unwrap();
        let path = registry.0.dir.join("sessions.json");
        fs::write(&path, valid).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        assert!(registry.reserve(&key("candidate")).is_ok());
    }

    fn key(profile: &str) -> SessionKey {
        SessionKey {
            user: "user-a".into(),
            system: "system-a".into(),
            plant: "order".into(),
            profile: profile.into(),
        }
    }

    #[test]
    fn per_plant_cap_matrix_is_ticker_one_order_three_others_two() {
        let _guard = crate::process_guard::flock();
        // RITHMIC_SESSION_PLAN.md:248, 252 (owner 2026-11-28); ORDER 3: :318-319 (owner 2026-11-29, G-A).
        let expected = [("ticker", 1), ("order", 3), ("pnl", 2), ("history", 2)];
        let witnessed: std::collections::BTreeSet<_> = expected
            .iter()
            .map(|(plant, cap)| {
                let (_temp, registry, _) = fixture();
                let mut reservations = Vec::new();
                for index in 0..*cap {
                    reservations.push(login(
                        &registry,
                        &key_for(&format!("{plant}-{index}"), plant),
                    ));
                }
                assert_eq!(
                    refusal(registry.reserve(&key_for("next", plant))),
                    Refusal::PlantCapReached {
                        live: *cap,
                        residual: 0
                    },
                    "plant={plant}"
                );
                drop(reservations);
                *plant
            })
            .collect();
        assert_eq!(expected.len(), 4);
        assert_eq!(witnessed, ["ticker", "order", "pnl", "history"].into());
    }

    #[test]
    fn ticker_residual_holds_the_single_slot_until_window() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, clock) = fixture();
        let ended = NOW + 10;
        let reservation = login(&registry, &key_for("first", "ticker"));
        clock.store(ended, Ordering::SeqCst);
        drop(reservation);
        clock.store(ended + RESIDUAL_WINDOW_MS - 1, Ordering::SeqCst);
        assert_eq!(
            refusal(registry.reserve(&key_for("blocked", "ticker"))),
            Refusal::PlantCapReached {
                live: 0,
                residual: 1
            }
        );
        clock.store(ended + RESIDUAL_WINDOW_MS, Ordering::SeqCst);
        assert!(registry.reserve(&key_for("allowed", "ticker")).is_ok());
    }

    #[test]
    fn unknown_plant_is_refused_before_registry_io() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, _) = fixture();
        let path = registry.0.dir.join("sessions.json");
        for label in ["", "TICKER", "Ticker", "md", "ticker "] {
            let before = fs::read(&path).ok();
            let result = registry.reserve(&key_for("unknown", label));
            let message = match result {
                Err(Refusal::RegistryUnavailable(message)) => message,
                Ok(_) => panic!("expected unknown-plant refusal for {label:?}"),
                Err(error) => panic!("unexpected refusal for {label:?}: {error:?}"),
            };
            assert!(message.contains(label), "{message:?} lacks {label:?}");
            assert_eq!(fs::read(&path).ok(), before, "plant={label:?}");
        }
        assert!(registry.reserve(&key_for("legal", "ticker")).is_ok());

        fs::write(&path, b"corrupt registry").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        let result = registry.reserve(&key_for("unknown", "md"));
        assert!(
            matches!(result, Err(Refusal::RegistryUnavailable(message)) if message.contains("md"))
        );
    }

    fn login(registry: &Registry, key: &SessionKey) -> Reservation {
        let mut reservation = registry.reserve(key).unwrap();
        reservation.mark_login_sent().unwrap();
        reservation
    }

    fn seed_ended(
        registry: &Registry,
        _clock: &TestClock,
        base_key: &SessionKey,
        count: usize,
        ended_at: i64,
    ) {
        registry
            .with_state(|state, _| {
                for index in 0..count {
                    state.entries.push(Entry {
                        id: format!("seed-{index}-{}", ended_at),
                        user: base_key.user.clone(),
                        system: base_key.system.clone(),
                        plant: base_key.plant.clone(),
                        profile: format!("seed-{index}"),
                        pid: std::process::id(),
                        alive: format!("seed-owner-{index}"),
                        state: "ended".into(),
                        reserved_ms: ended_at,
                        login_sent_ms: Some(ended_at),
                        ended_ms: Some(ended_at),
                    });
                }
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn closed_live_residual_matrix_matches_cap_formula() {
        let _guard = crate::process_guard::flock();
        for live_count in 0..=3 {
            for residual_count in 0..=3 {
                let (_temp, registry, clock) = fixture();
                let mut guards = Vec::new();
                for i in 0..live_count {
                    let owner = open_at(registry.0.dir.clone(), &clock);
                    guards.push(login(&owner, &key_for(&format!("held-{i}"), "order")));
                }
                seed_ended(
                    &registry,
                    &clock,
                    &key_for("residual", "order"),
                    residual_count,
                    NOW,
                );
                clock.store(NOW, Ordering::SeqCst);
                let expected_allow = live_count + residual_count + 1 <= 3; // design lines 116-117, 126, 130-134, G-A :318-319
                let result = registry.reserve(&key_for("candidate", "order"));
                if expected_allow {
                    assert!(
                        result.is_ok(),
                        "live={live_count}, residual={residual_count}"
                    );
                } else {
                    assert_eq!(
                        match result {
                            Err(error) => error,
                            Ok(_) => panic!("expected cap refusal"),
                        },
                        Refusal::PlantCapReached {
                            live: live_count,
                            residual: residual_count,
                        },
                        "live={live_count}, residual={residual_count}"
                    );
                }
                drop(guards);
            }
        }
    }

    #[test]
    fn residual_window_boundaries_are_exact() {
        let _guard = crate::process_guard::flock();
        for (age, counts) in [
            (15 * 60 * 1000 - 1, true),
            (15 * 60 * 1000, false),
            (15 * 60 * 1000 + 1, false),
        ] {
            let (_temp, registry, clock) = fixture();
            seed_ended(&registry, &clock, &key("seed"), 3, NOW - age);
            clock.store(NOW, Ordering::SeqCst);
            // Restore NOW after seeding without running a cleanup operation at that time.
            let result = registry.reserve(&key("new"));
            if counts {
                assert_eq!(
                    match result {
                        Err(error) => error,
                        Ok(_) => panic!("expected cap refusal"),
                    },
                    Refusal::PlantCapReached {
                        live: 0,
                        residual: 3,
                    }
                );
            } else {
                assert!(result.is_ok());
            }
        }
    }

    #[test]
    fn same_profile_plant_live_precedes_an_available_cap() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, _) = fixture();
        let _first = login(&registry, &key("same"));
        assert!(matches!(
            registry.reserve(&key("same")),
            Err(Refusal::SameProfilePlantLive)
        ));
    }

    #[test]
    fn different_profile_counts_toward_cap() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, clock) = fixture();
        let owner1 = open_at(registry.0.dir.clone(), &clock);
        let owner2 = open_at(registry.0.dir.clone(), &clock);
        let _first = login(&owner1, &key_for("one", "order"));
        let _second = login(&owner2, &key_for("two", "order"));
        let _cap3_filler = login(
            &registry,
            &key_for("cap3-filler-different-profile", "order"),
        );
        assert!(matches!(
            registry.reserve(&key_for("three", "order")),
            Err(Refusal::PlantCapReached {
                live: 3,
                residual: 0
            })
        ));
    }

    #[test]
    fn different_plant_is_independent() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, clock) = fixture();
        let owner1 = open_at(registry.0.dir.clone(), &clock);
        let owner2 = open_at(registry.0.dir.clone(), &clock);
        let _first = login(&owner1, &key("profile-one"));
        let _second = login(&owner2, &key("profile-two"));
        let mut other = key("profile");
        other.plant = "ticker".into();
        assert!(registry.reserve(&other).is_ok());
    }

    #[test]
    fn different_system_is_independent() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, clock) = fixture();
        let owner1 = open_at(registry.0.dir.clone(), &clock);
        let owner2 = open_at(registry.0.dir.clone(), &clock);
        let _first = login(&owner1, &key("profile-one"));
        let _second = login(&owner2, &key("profile-two"));
        let mut other = key("profile");
        other.system = "system-b".into();
        assert!(registry.reserve(&other).is_ok());
    }

    #[test]
    fn different_user_is_independent() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, clock) = fixture();
        let owner1 = open_at(registry.0.dir.clone(), &clock);
        let owner2 = open_at(registry.0.dir.clone(), &clock);
        let _first = login(&owner1, &key("profile-one"));
        let _second = login(&owner2, &key("profile-two"));
        let mut other = key("profile");
        other.user = "user-b".into();
        assert!(registry.reserve(&other).is_ok());
    }

    #[test]
    fn corrupt_registry_precedes_same_profile_live() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, _) = fixture();
        let _live = login(&registry, &key("same"));
        fs::write(registry.0.dir.join("sessions.json"), b"{").unwrap();
        assert!(matches!(
            registry.reserve(&key("same")),
            Err(Refusal::RegistryUnavailable(_))
        ));
    }

    #[test]
    fn same_profile_precedes_cap_reached() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, clock) = fixture();
        let owner1 = open_at(registry.0.dir.clone(), &clock);
        let owner2 = open_at(registry.0.dir.clone(), &clock);
        let _same = login(&owner1, &key("same"));
        let _other = login(&owner2, &key("other"));
        assert!(matches!(
            registry.reserve(&key("same")),
            Err(Refusal::SameProfilePlantLive)
        ));
    }

    #[test]
    fn drop_end_matrix_sent_by_logged_out() {
        let _guard = crate::process_guard::flock();
        // Design: RITHMIC_SESSION_PLAN.md:249; no confirmed logout retains residual.
        let expected = [
            (false, false, true),
            (false, true, true),
            (true, false, false),
            (true, true, true),
        ];
        let mut witnessed = 0;
        for (sent, logged_out, allowed) in expected {
            let (_temp, registry, _) = fixture();
            let mut reservation = registry.reserve(&key_for("a", "ticker")).unwrap();
            let id = reservation.id.clone();
            if sent {
                reservation.mark_login_sent().unwrap();
            }
            if logged_out {
                reservation.mark_logged_out();
            }
            drop(reservation);
            witnessed += 1;

            let result = registry.reserve(&key_for("b", "ticker"));
            assert_eq!(
                result.is_ok(),
                allowed,
                "sent={sent}, logged_out={logged_out}"
            );
            registry
                .with_state(|state, _| {
                    let entries: Vec<_> = state
                        .entries
                        .iter()
                        .filter(|entry| entry.id == id)
                        .collect();
                    if sent && !logged_out {
                        assert_eq!(entries.len(), 1);
                        assert_eq!(entries[0].state, "ended");
                    } else {
                        assert!(entries.is_empty());
                    }
                    Ok(())
                })
                .unwrap();
            if !allowed {
                assert_eq!(
                    refusal(result),
                    Refusal::PlantCapReached {
                        live: 0,
                        residual: 1
                    },
                    "sent={sent}, logged_out={logged_out}"
                );
            }
        }
        assert_eq!(witnessed, 4);
    }

    #[test]
    fn pending_logged_out_end_leaves_no_residual() {
        let _guard = crate::process_guard::flock();
        for logged_out in [true, false] {
            let (_temp, registry, _) = fixture();
            let mut reservation = registry.reserve(&key_for("a", "ticker")).unwrap();
            reservation.mark_login_sent().unwrap();
            if logged_out {
                reservation.mark_logged_out();
            }
            let lock_path = registry.0.dir.join("registry.lock");
            let (locked_tx, locked_rx) = std::sync::mpsc::sync_channel(1);
            let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
            let holder = std::thread::spawn(move || {
                let lock = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(lock_path)
                    .unwrap();
                flock(&lock, FlockOperation::LockExclusive).unwrap();
                locked_tx.send(()).unwrap();
                release_rx
                    .recv_timeout(std::time::Duration::from_secs(2))
                    .unwrap();
                flock(&lock, FlockOperation::Unlock).unwrap();
            });
            locked_rx
                .recv_timeout(std::time::Duration::from_secs(2))
                .unwrap();
            let started = Instant::now();
            drop(reservation);
            assert!(started.elapsed() < std::time::Duration::from_millis(200));
            assert_eq!(registry.0.pending.lock().unwrap().len(), 1);
            release_tx.send(()).unwrap();
            holder.join().unwrap();

            let result = registry.reserve(&key_for("b", "ticker"));
            if logged_out {
                assert!(result.is_ok());
                registry
                    .with_state(|state, _| {
                        assert!(!state.entries.iter().any(|entry| entry.profile == "a"));
                        Ok(())
                    })
                    .unwrap();
            } else {
                assert_eq!(
                    refusal(result),
                    Refusal::PlantCapReached {
                        live: 0,
                        residual: 1
                    }
                );
            }
        }
    }

    #[test]
    fn reservation_drop_before_and_after_login_sent() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, clock) = fixture();
        let reserved = registry.reserve(&key("reserved")).unwrap();
        let reserved_id = reserved.id.clone();
        drop(reserved);
        registry
            .with_state(|state, _| {
                assert!(!state.entries.iter().any(|entry| entry.id == reserved_id));
                Ok(())
            })
            .unwrap();
        let mut sent = registry.reserve(&key("sent-reservation")).unwrap();
        let sent_id = sent.id.clone();
        sent.mark_login_sent().unwrap();
        drop(sent);
        registry
            .with_state(|state, _| {
                let entry = state
                    .entries
                    .iter()
                    .find(|entry| entry.id == sent_id)
                    .unwrap();
                assert_eq!(entry.state, "ended");
                assert_eq!(entry.ended_ms, Some(NOW));
                Ok(())
            })
            .unwrap();
        let live_owner = open_at(registry.0.dir.clone(), &clock);
        let _live = login(&live_owner, &key("existing-live"));
        let _cap3_filler = login(&registry, &key("cap3-filler-reservation-drop"));
        assert!(matches!(
            registry.reserve(&key("fourth")),
            Err(Refusal::PlantCapReached {
                live: 2,
                residual: 1
            })
        ));
        drop(_live);
    }

    #[test]
    fn group_writable_directory_fails_closed() {
        let _guard = crate::process_guard::flock();
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("registry");
        fs::create_dir(&dir).unwrap();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o770)).unwrap();
        let clock = Arc::new(AtomicI64::new(NOW));
        let c = clock.clone();
        assert!(matches!(
            Registry::open(&dir, Arc::new(move || c.load(Ordering::SeqCst))),
            Err(Refusal::RegistryUnavailable(_))
        ));
    }

    #[test]
    fn group_writable_sessions_file_fails_closed() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, _) = fixture();
        fs::write(registry.0.dir.join("sessions.json"), b"{\"entries\":[]}").unwrap();
        fs::set_permissions(
            registry.0.dir.join("sessions.json"),
            fs::Permissions::from_mode(0o660),
        )
        .unwrap();
        assert!(matches!(
            registry.reserve(&key("x")),
            Err(Refusal::RegistryUnavailable(_))
        ));
        fs::set_permissions(
            registry.0.dir.join("sessions.json"),
            fs::Permissions::from_mode(0o600),
        )
        .unwrap();
        let (_legal_temp, legal_registry, _) = fixture();
        fs::write(
            legal_registry.0.dir.join("sessions.json"),
            b"{\"entries\":[]}",
        )
        .unwrap();
        fs::set_permissions(
            legal_registry.0.dir.join("sessions.json"),
            fs::Permissions::from_mode(0o600),
        )
        .unwrap();
        assert!(legal_registry.reserve(&key("x")).is_ok());
    }

    #[test]
    fn missing_registry_directory_fails_closed() {
        let _guard = crate::process_guard::flock();
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("absent");
        let (_other, _registry, clock) = fixture();
        let registry = open_at(&path, &clock);
        fs::remove_dir_all(&path).unwrap();
        assert!(matches!(
            registry.reserve(&key("x")),
            Err(Refusal::RegistryUnavailable(_))
        ));
    }

    #[test]
    fn unreadable_registry_directory_fails_closed() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, _) = fixture();
        fs::set_permissions(&registry.0.dir, fs::Permissions::from_mode(0o000)).unwrap();
        let result = registry.reserve(&key("x"));
        fs::set_permissions(&registry.0.dir, fs::Permissions::from_mode(0o700)).unwrap();
        assert!(matches!(result, Err(Refusal::RegistryUnavailable(_))));
    }

    #[test]
    fn dead_reserved_is_removed_and_dead_login_sent_starts_residual_on_first_observation() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, clock) = fixture();
        let missing_alive = "dead-owner-absent";
        registry
            .with_state(|state, _| {
                state.entries.push(Entry {
                    id: "dead-reserved".into(),
                    user: "user-a".into(),
                    system: "system-a".into(),
                    plant: "order".into(),
                    profile: "reserved".into(),
                    pid: 999_999,
                    alive: missing_alive.into(),
                    state: "reserved".into(),
                    reserved_ms: NOW,
                    login_sent_ms: None,
                    ended_ms: None,
                });
                state.entries.push(Entry {
                    id: "dead-login-sent".into(),
                    user: "user-a".into(),
                    system: "system-a".into(),
                    plant: "order".into(),
                    profile: "sent".into(),
                    pid: 999_998,
                    alive: "dead-owner-sent".into(),
                    state: "login_sent".into(),
                    reserved_ms: NOW,
                    login_sent_ms: Some(NOW),
                    ended_ms: None,
                });
                Ok(())
            })
            .unwrap();
        clock.store(NOW + 10, Ordering::SeqCst);
        let first = registry.reserve(&key("first-observation")).unwrap();
        let state: State =
            serde_json::from_slice(&fs::read(registry.0.dir.join("sessions.json")).unwrap())
                .unwrap();
        assert!(!state
            .entries
            .iter()
            .any(|entry| entry.id == "dead-reserved"));
        let dead = state
            .entries
            .iter()
            .find(|entry| entry.id == "dead-login-sent")
            .unwrap();
        assert_eq!(dead.ended_ms, Some(NOW + 10));
        std::mem::forget(first);
        let _cap3_filler = login(&registry, &key("cap3-filler-dead-reserved"));
        clock.store(NOW + 20, Ordering::SeqCst);
        assert!(matches!(
            registry.reserve(&key("blocked")),
            Err(Refusal::PlantCapReached {
                live: 2,
                residual: 1
            })
        ));
    }

    #[test]
    fn refused_reserve_persists_dead_owner_residual_start() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, clock) = fixture();
        let owner = open_at(registry.0.dir.clone(), &clock);
        let _live = login(&owner, &key("live"));
        registry
            .with_state(|state, _| {
                state.entries.push(Entry {
                    id: "dead-login-sent-refusal-cap3-filler".into(),
                    user: "user-a".into(),
                    system: "system-a".into(),
                    plant: "order".into(),
                    profile: "dead-cap3-filler".into(),
                    pid: 999_996,
                    alive: "dead-owner-refusal-cap3-filler-absent".into(),
                    state: "login_sent".into(),
                    reserved_ms: NOW,
                    login_sent_ms: Some(NOW),
                    ended_ms: None,
                });
                Ok(())
            })
            .unwrap();
        registry
            .with_state(|state, _| {
                state.entries.push(Entry {
                    id: "dead-login-sent-refusal".into(),
                    user: "user-a".into(),
                    system: "system-a".into(),
                    plant: "order".into(),
                    profile: "dead".into(),
                    pid: 999_997,
                    alive: "dead-owner-refusal-absent".into(),
                    state: "login_sent".into(),
                    reserved_ms: NOW,
                    login_sent_ms: Some(NOW),
                    ended_ms: None,
                });
                Ok(())
            })
            .unwrap();
        let at = NOW + 100;
        clock.store(at, Ordering::SeqCst);
        assert_eq!(
            match registry.reserve(&key("candidate")) {
                Err(error) => error,
                Ok(_) => panic!("expected cap refusal"),
            },
            Refusal::PlantCapReached {
                live: 1,
                residual: 2
            }
        );
        clock.store(at + 15 * 60 * 1000 - 1, Ordering::SeqCst);
        assert_eq!(
            match registry.reserve(&key("candidate")) {
                Err(error) => error,
                Ok(_) => panic!("expected cap refusal"),
            },
            Refusal::PlantCapReached {
                live: 1,
                residual: 2
            }
        );
        clock.store(at + 15 * 60 * 1000, Ordering::SeqCst);
        assert!(registry.reserve(&key("candidate")).is_ok());
    }

    #[test]
    fn pending_unsent_end_is_applied_and_leaves_no_residual() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, clock) = fixture();
        let owner = open_at(registry.0.dir.clone(), &clock);
        let _live = login(&owner, &key("live"));
        let unsent = registry.reserve(&key("unsent")).unwrap();
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .open(registry.0.dir.join("registry.lock"))
            .unwrap();
        flock(&lock, FlockOperation::LockExclusive).unwrap();
        drop(unsent);
        flock(&lock, FlockOperation::Unlock).unwrap();
        assert!(registry.reserve(&key("after-unsent")).is_ok());
    }

    #[test]
    fn pending_end_survives_a_registry_unavailable_operation() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, clock) = fixture();
        let dropped = login(&registry, &key("dropped"));
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .open(registry.0.dir.join("registry.lock"))
            .unwrap();
        flock(&lock, FlockOperation::LockExclusive).unwrap();
        drop(dropped);
        flock(&lock, FlockOperation::Unlock).unwrap();

        let bad_owner = open_at(registry.0.dir.clone(), &clock);
        let _bad_live = login(&bad_owner, &key("unavailable"));
        let _cap3_filler = login(&bad_owner, &key("cap3-filler-pending-end"));
        let bad_alive = registry
            .0
            .dir
            .join("alive")
            .join(format!("{}.lock", bad_owner.0.owner_name));
        fs::set_permissions(&bad_alive, fs::Permissions::from_mode(0o660)).unwrap();
        assert_eq!(registry.0.pending.lock().unwrap().len(), 1);
        assert!(matches!(
            registry.reserve(&key("unavailable-candidate")),
            Err(Refusal::RegistryUnavailable(_))
        ));
        assert_eq!(registry.0.pending.lock().unwrap().len(), 1);
        fs::set_permissions(&bad_alive, fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(
            match registry.reserve(&key("dropped-candidate")) {
                Err(error) => error,
                Ok(_) => panic!("expected cap refusal"),
            },
            Refusal::PlantCapReached {
                live: 2,
                residual: 1
            }
        );
    }

    #[test]
    fn drop_contention_is_bounded_and_pending_end_applies_next_operation() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, clock) = fixture();
        let owner = open_at(registry.0.dir.clone(), &clock);
        let reservation = login(&owner, &key("one"));
        let lock_path = owner.0.dir.join("registry.lock");
        let (locked_tx, locked_rx) = std::sync::mpsc::sync_channel(1);
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
        let holder = std::thread::spawn(move || {
            let lock = OpenOptions::new()
                .read(true)
                .write(true)
                .open(lock_path)
                .unwrap();
            flock(&lock, FlockOperation::LockExclusive).unwrap();
            locked_tx.send(()).unwrap();
            release_rx
                .recv_timeout(std::time::Duration::from_secs(2))
                .unwrap();
            flock(&lock, FlockOperation::Unlock).unwrap();
        });
        locked_rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .unwrap();
        let started = Instant::now();
        drop(reservation);
        assert!(started.elapsed() < std::time::Duration::from_millis(200));
        assert_eq!(owner.0.pending.lock().unwrap().len(), 1);
        release_tx.send(()).unwrap();
        holder.join().unwrap();
        let second = owner.reserve(&key("second")).unwrap();
        let _cap3_filler = login(&owner, &key("cap3-filler-drop-contention"));
        assert_eq!(
            match owner.reserve(&key("third")) {
                Err(error) => error,
                Ok(_) => panic!("expected cap refusal"),
            },
            Refusal::PlantCapReached {
                live: 2,
                residual: 1
            }
        );
        std::mem::forget(second);
    }

    #[test]
    fn cross_process_session_is_seen_and_residual_after_kill() {
        let _guard = crate::process_guard::spawn();
        let temp = directory();
        let dir = temp.path().join("registry");
        let clock = Arc::new(AtomicI64::new(NOW));
        let source = clock.clone();
        let registry =
            Registry::open(&dir, Arc::new(move || source.load(Ordering::SeqCst))).unwrap();
        let current_thread = std::thread::current();
        let parent_name = current_thread.name().unwrap();
        let child_name = format!(
            "{}::cross_process_child_holds_session",
            parent_name
                .rsplit_once("::")
                .map_or(parent_name, |(prefix, _)| prefix)
        );
        let mut child = ChildGuard(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", &child_name, "--nocapture", "--test-threads", "1"])
                .env("FLUXTRADE_TEST_SESSION_REGISTRY_CHILD_DIR", &dir)
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let stdout = child.0.stdout.take().unwrap();
        let stderr = child.0.stderr.take().unwrap();
        let (line_tx, line_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for line in std::io::BufReader::new(stdout).lines() {
                if line_tx.send(line).is_err() {
                    break;
                }
            }
        });
        let (err_tx, err_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for line in std::io::BufReader::new(stderr).lines() {
                if err_tx.send(line).is_err() {
                    break;
                }
            }
        });
        let deadline = Instant::now() + std::time::Duration::from_secs(30);
        let child_pid = loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "child READY handshake timed out");
            let line = line_rx.recv_timeout(remaining).unwrap_or_else(|error| {
                let diagnostic = err_rx.try_iter().collect::<Result<Vec<_>, _>>().unwrap_or_default().join(" | ");
                panic!("child stdout handshake failed ({error}); stderr: {diagnostic}; exact target: {child_name}");
            }).unwrap();
            // libtest prints "test <name> ... " without a newline before the child output.
            if let Some((_, pid)) = line.split_once("READY ") {
                break pid.parse::<u32>().unwrap();
            }
        };
        assert_ne!(child_pid, std::process::id());
        assert_eq!(
            refusal(registry.reserve(&key_for("p", "order"))),
            Refusal::SameProfilePlantLive
        );
        let q = registry.reserve(&key_for("q", "order")).unwrap();
        let _cap3_filler = registry
            .reserve(&key_for("cap3-filler-cross-process", "order"))
            .unwrap();
        assert_eq!(
            refusal(registry.reserve(&key_for("r", "order"))),
            Refusal::PlantCapReached {
                live: 3,
                residual: 0
            }
        );
        drop(q);

        child.kill_and_wait();
        clock.store(NOW + 1_000, Ordering::SeqCst);
        let a = registry.reserve(&key_for("a", "order")).unwrap();
        assert_eq!(
            refusal(registry.reserve(&key_for("b", "order"))),
            Refusal::PlantCapReached {
                live: 2,
                residual: 1
            }
        );
        drop(a);
        assert!(registry.reserve(&key_for("p", "order")).is_ok());
        // Above reservation is dropped at statement end.

        clock.store(NOW + 1_000 + 15 * 60 * 1000 - 1, Ordering::SeqCst);
        let before = registry.reserve(&key_for("before", "order")).unwrap();
        assert_eq!(
            refusal(registry.reserve(&key_for("before-two", "order"))),
            Refusal::PlantCapReached {
                live: 2,
                residual: 1
            }
        );
        drop(before);
        clock.store(NOW + 1_000 + 15 * 60 * 1000, Ordering::SeqCst);
        let first = registry.reserve(&key_for("after-one", "order")).unwrap();
        let second = registry.reserve(&key_for("after-two", "order")).unwrap();
        assert_eq!(
            refusal(registry.reserve(&key_for("after-three", "order"))),
            Refusal::PlantCapReached {
                live: 3,
                residual: 0
            }
        );
        drop((first, second));
    }

    #[test]
    fn cross_process_child_holds_session() {
        let _guard = crate::process_guard::flock();
        // This test is only a re-exec target; without the parent-provided directory it returns immediately.
        let Ok(dir) = std::env::var("FLUXTRADE_TEST_SESSION_REGISTRY_CHILD_DIR") else {
            return;
        };
        let clock = Arc::new(AtomicI64::new(NOW));
        let source = clock.clone();
        let registry =
            Registry::open(dir, Arc::new(move || source.load(Ordering::SeqCst))).unwrap();
        std::io::stderr().flush().unwrap();
        let mut reservation = registry.reserve(&key_for("p", "order")).unwrap();
        reservation.mark_login_sent().unwrap();
        std::io::stderr().flush().unwrap();
        writeln!(std::io::stdout().lock(), "READY {}", std::process::id()).unwrap();
        std::io::stdout().flush().unwrap();
        std::io::stderr().flush().unwrap();
        let mut input = String::new();
        let _ = std::io::stdin().read_line(&mut input);
    }

    #[test]
    fn pending_sent_end_keeps_drop_time() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, clock) = fixture();
        let live_owner = open_at(registry.0.dir.clone(), &clock);
        let _live = login(&live_owner, &key_for("live", "order"));
        let sent = login(&registry, &key_for("sent", "order"));
        let _cap3_filler = login(&registry, &key_for("cap3-filler-pending-sent", "order"));
        let lock_path = registry.0.dir.join("registry.lock");
        let (locked_tx, locked_rx) = std::sync::mpsc::sync_channel(1);
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
        let holder = std::thread::spawn(move || {
            let lock = OpenOptions::new()
                .read(true)
                .write(true)
                .open(lock_path)
                .unwrap();
            flock(&lock, FlockOperation::LockExclusive).unwrap();
            locked_tx.send(()).unwrap();
            release_rx
                .recv_timeout(std::time::Duration::from_secs(2))
                .unwrap();
            flock(&lock, FlockOperation::Unlock).unwrap();
        });
        locked_rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .unwrap();
        let started = Instant::now();
        drop(sent);
        assert!(started.elapsed() < std::time::Duration::from_millis(200));
        assert_eq!(registry.0.pending.lock().unwrap().len(), 1);

        clock.store(NOW + 10 * 60 * 1000, Ordering::SeqCst);
        release_tx.send(()).unwrap();
        holder.join().unwrap();
        assert_eq!(
            refusal(registry.reserve(&key_for("apply", "order"))),
            Refusal::PlantCapReached {
                live: 2,
                residual: 1
            }
        );
        clock.store(NOW + 15 * 60 * 1000 - 1, Ordering::SeqCst);
        assert_eq!(
            refusal(registry.reserve(&key_for("z", "order"))),
            Refusal::PlantCapReached {
                live: 2,
                residual: 1
            }
        );
        clock.store(NOW + 15 * 60 * 1000, Ordering::SeqCst);
        assert!(registry.reserve(&key_for("z", "order")).is_ok());
    }

    #[test]
    fn sent_drop_residual_counts_from_drop_time() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, clock) = fixture();
        let live_owner = open_at(registry.0.dir.clone(), &clock);
        let _live = login(&live_owner, &key("live"));
        let sent = login(&registry, &key("sent"));
        let _cap3_filler = login(&registry, &key("cap3-filler-sent-drop"));
        clock.store(NOW + 10 * 60 * 1000, Ordering::SeqCst);
        drop(sent);
        clock.store(NOW + 25 * 60 * 1000 - 1, Ordering::SeqCst);
        assert_eq!(
            refusal(registry.reserve(&key("before-expiry"))),
            Refusal::PlantCapReached {
                live: 2,
                residual: 1
            }
        );
        clock.store(NOW + 25 * 60 * 1000, Ordering::SeqCst);
        assert!(registry.reserve(&key("at-expiry")).is_ok());
    }

    #[test]
    fn same_profile_ended_session_does_not_block() {
        let _guard = crate::process_guard::flock();
        let (_temp, registry, _) = fixture();
        let sent = login(&registry, &key("p"));
        drop(sent);
        assert!(registry.reserve(&key("p")).is_ok());
    }

    #[test]
    fn latch_covers_all_plants_and_profiles_of_the_id() {
        let (_temp, registry, _clock) = fixture();
        write_latch(&latch_path(&registry.0.dir, "u", "s"), "{}").unwrap();
        for plant in ["ticker", "order", "pnl", "history"] {
            for profile in ["a", "b"] {
                let key = SessionKey {
                    user: "u".into(),
                    system: "s".into(),
                    plant: plant.into(),
                    profile: profile.into(),
                };
                assert!(matches!(
                    registry.reserve(&key),
                    Err(Refusal::LoginRejectedLatched(_))
                ));
            }
        }
    }

    #[test]
    fn owner_clear_is_exact() {
        let (_temp, registry, _clock) = fixture();
        let key = |user: &str, system: &str| SessionKey {
            user: user.into(),
            system: system.into(),
            plant: "order".into(),
            profile: format!("{user}-{system}"),
        };
        for user in ["u", "v"] {
            write_latch(&latch_path(&registry.0.dir, user, "s"), "{}").unwrap();
        }
        assert!(registry.reserve(&key("u", "t")).is_ok(), "other system");
        fs::remove_file(registry.0.dir.join("login-rejected.75.73.json")).unwrap();
        assert!(registry.reserve(&key("u", "s")).is_ok());
        assert_eq!(
            registry.reserve(&key("v", "s")).err(),
            Some(Refusal::LoginRejectedLatched(
                registry.0.dir.join("login-rejected.76.73.json")
            ))
        );
    }

    #[test]
    fn latch_written_after_reserve_refuses_the_login_send() {
        let (_temp, registry, _clock) = fixture();
        let key = SessionKey {
            user: "u".into(),
            system: "s".into(),
            plant: "ticker".into(),
            profile: "p".into(),
        };
        let mut reservation = registry.reserve(&key).unwrap();
        write_latch(&latch_path(&registry.0.dir, "u", "s"), "{}").unwrap();
        assert!(matches!(
            reservation.mark_login_sent(),
            Err(Refusal::LoginRejectedLatched(_))
        ));
    }

    #[test]
    fn unreadable_latch_is_unavailable_not_open() {
        let (_temp, registry, _clock) = fixture();
        let path = latch_path(&registry.0.dir, "u", "s");
        std::os::unix::fs::symlink(&path, &path).unwrap();
        let key = SessionKey {
            user: "u".into(),
            system: "s".into(),
            plant: "ticker".into(),
            profile: "p".into(),
        };
        assert!(matches!(
            registry.reserve(&key),
            Err(Refusal::RegistryUnavailable(_))
        ));
    }

    const HOUR_MS: i64 = 60 * 60 * 1000;

    fn confirmed_login(registry: &Registry, key: &SessionKey) {
        login(registry, key).mark_logged_out();
    }

    #[test]
    fn rolling_hour_boundary() {
        for (plant, quota) in [("ticker", 4), ("history", 8)] {
            let (_temp, registry, clock) = fixture();
            let key = key_for("p", plant);
            for _ in 0..quota {
                confirmed_login(&registry, &key);
            }
            assert_eq!(
                refusal(registry.reserve(&key)),
                Refusal::LoginQuotaExhausted
            );
            clock.store(NOW + HOUR_MS - 1, Ordering::SeqCst);
            assert_eq!(
                refusal(registry.reserve(&key)),
                Refusal::LoginQuotaExhausted
            );
            clock.store(NOW + HOUR_MS, Ordering::SeqCst);
            confirmed_login(&registry, &key);
        }
    }

    #[test]
    fn confirmed_logout_keeps_the_count() {
        let (_temp, registry, _clock) = fixture();
        let key = key_for("p", "ticker");
        for _ in 0..4 {
            confirmed_login(&registry, &key);
        }
        assert!(read_state(&registry.0.dir).unwrap().entries.is_empty());
        assert_eq!(
            refusal(registry.reserve(&key)),
            Refusal::LoginQuotaExhausted
        );
    }

    #[test]
    fn quota_is_per_id_and_plant_across_profiles_and_reopen() {
        let (_temp, registry, clock) = fixture();
        for profile in ["a", "b", "c", "d"] {
            confirmed_login(&registry, &key_for(profile, "ticker"));
        }
        let dir = registry.0.dir.clone();
        drop(registry);
        let registry = open_at(dir, &clock);
        assert_eq!(
            refusal(registry.reserve(&key_for("e", "ticker"))),
            Refusal::LoginQuotaExhausted
        );
        confirmed_login(&registry, &key_for("e", "history"));
        for (user, system) in [("v", "s"), ("u", "t")] {
            let key = SessionKey {
                user: user.into(),
                system: system.into(),
                ..key_for("e", "ticker")
            };
            confirmed_login(&registry, &key);
        }
    }

    #[test]
    fn last_slot_two_history_processes() {
        let (_temp, registry, clock) = fixture();
        let other = open_at(registry.0.dir.clone(), &clock);
        for _ in 0..7 {
            confirmed_login(&registry, &key_for("p", "history"));
        }
        let mut first = registry.reserve(&key_for("p", "history")).unwrap();
        let mut second = other.reserve(&key_for("q", "history")).unwrap();
        assert_eq!(first.mark_login_sent(), Ok(()));
        assert_eq!(second.mark_login_sent(), Err(Refusal::LoginQuotaExhausted));
    }

    #[test]
    fn a_caller_cap_is_checked_again_at_the_send() {
        let (_temp, registry, clock) = fixture();
        let other = open_at(registry.0.dir.clone(), &clock);
        for _ in 0..7 {
            confirmed_login(&registry, &key_for("p", "pnl"));
        }
        let mut first = registry
            .reserve_capped(&key_for("p", "pnl"), Some(8))
            .unwrap();
        let mut second = other.reserve_capped(&key_for("q", "pnl"), Some(8)).unwrap();
        assert_eq!(first.mark_login_sent(), Ok(()));
        assert_eq!(second.mark_login_sent(), Err(Refusal::LoginQuotaExhausted));
    }

    #[test]
    fn a_login_that_ages_out_before_the_send_frees_its_slot() {
        let (_temp, registry, clock) = fixture();
        confirmed_login(&registry, &key_for("p", "history"));
        clock.store(NOW + 1_000, Ordering::SeqCst);
        for _ in 0..6 {
            confirmed_login(&registry, &key_for("p", "history"));
        }
        let mut first = registry.reserve(&key_for("p", "history")).unwrap();
        let mut second = registry.reserve(&key_for("q", "history")).unwrap();
        first.mark_login_sent().unwrap();
        clock.store(NOW + HOUR_MS, Ordering::SeqCst);
        assert_eq!(second.mark_login_sent(), Ok(()));
    }

    #[test]
    fn a_reservation_that_never_sends_does_not_count() {
        let (_temp, registry, _clock) = fixture();
        let key = key_for("p", "ticker");
        for _ in 0..4 {
            drop(registry.reserve(&key).unwrap());
        }
        for _ in 0..4 {
            confirmed_login(&registry, &key);
        }
    }

    #[test]
    fn order_and_pnl_have_no_quota_yet() {
        let (_temp, registry, _clock) = fixture();
        for (plant, logins) in [("order", 13), ("pnl", 9)] {
            for _ in 0..logins {
                confirmed_login(&registry, &key_for("p", plant));
            }
        }
        confirmed_login(&registry, &key_for("p", "ticker"));
    }

    #[test]
    fn old_sessions_file_still_loads() {
        let (_temp, registry, _clock) = fixture();
        fs::write(registry.0.dir.join("sessions.json"), r#"{"entries":[]}"#).unwrap();
        confirmed_login(&registry, &key_for("p", "ticker"));
    }
}
