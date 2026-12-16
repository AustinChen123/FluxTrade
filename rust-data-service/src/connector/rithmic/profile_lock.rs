use anyhow::{ensure, Result};
use std::{
    collections::HashSet,
    sync::{LazyLock, Mutex},
};

static ACTIVE_PROFILES: LazyLock<Mutex<HashSet<String>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

pub(crate) struct ProfileLease {
    profile: String,
}

impl ProfileLease {
    pub(crate) fn acquire(profile: &str) -> Result<Self> {
        let profile = profile.trim();
        ensure!(!profile.is_empty(), "Rithmic profile must not be empty");
        let mut active = ACTIVE_PROFILES
            .lock()
            .map_err(|_| anyhow::anyhow!("Rithmic profile registry is unavailable"))?;
        ensure!(
            active.insert(profile.to_string()),
            "Rithmic profile already has an active session"
        );
        Ok(Self {
            profile: profile.to_string(),
        })
    }
}

impl Drop for ProfileLease {
    fn drop(&mut self) {
        if let Ok(mut active) = ACTIVE_PROFILES.lock() {
            active.remove(&self.profile);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        process::{Command, Stdio},
        sync::mpsc,
        thread,
        time::{Duration, Instant},
    };

    const CHILD_GATE: &str = "FLUXTRADE_PROFILE_LOCK_ISOLATED_CHILD";

    fn run_in_isolated_child() -> bool {
        if std::env::var_os(CHILD_GATE).is_some() {
            return false;
        }
        let _guard = crate::process_guard::spawn();
        let current = thread::current();
        let test_name = current.name().expect("test thread has a name");
        let mut child = Command::new(std::env::current_exe().expect("test executable"))
            .args(["--exact", test_name, "--test-threads", "1"])
            .env(CHILD_GATE, "1")
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("start isolated profile-lock test child");
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(status) = child.try_wait().expect("poll isolated child") {
                assert!(status.success(), "isolated child failed: {status}");
                return true;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("isolated child exceeded its 20-second hang guard");
            }
            thread::yield_now();
        }
    }

    #[test]
    fn profile_lease_is_exclusive_and_released_on_drop() {
        let first = ProfileLease::acquire("profile-lock-test").unwrap();
        assert!(ProfileLease::acquire("profile-lock-test").is_err());
        drop(first);
        assert!(ProfileLease::acquire("profile-lock-test").is_ok());
    }

    #[test]
    fn general_lease_unchanged() {
        let first = ProfileLease::acquire("general-sequence-test").unwrap();
        assert_eq!(
            ProfileLease::acquire("general-sequence-test")
                .err()
                .unwrap()
                .to_string(),
            "Rithmic profile already has an active session"
        );
        drop(first);
        assert!(ProfileLease::acquire("general-sequence-test").is_ok());
        assert_eq!(
            ProfileLease::acquire("  ").err().unwrap().to_string(),
            "Rithmic profile must not be empty"
        );
        let trimmed = ProfileLease::acquire("  general-trim-test  ").unwrap();
        assert_eq!(
            ProfileLease::acquire("general-trim-test")
                .err()
                .unwrap()
                .to_string(),
            "Rithmic profile already has an active session"
        );
        drop(trimmed);
        assert!(ProfileLease::acquire("general-trim-test").is_ok());
    }

    #[test]
    fn general_drop_preserves_other_general() {
        if run_in_isolated_child() {
            return;
        }
        let b = ProfileLease::acquire("B").unwrap();
        drop(ProfileLease::acquire("A").unwrap());
        assert_eq!(
            ProfileLease::acquire("B").err().unwrap().to_string(),
            "Rithmic profile already has an active session"
        );
        drop(ProfileLease::acquire("A").unwrap());
        drop(b);
        assert!(ProfileLease::acquire("B").is_ok());
    }

    #[test]
    fn older_general_drops_first() {
        if run_in_isolated_child() {
            return;
        }
        let a = ProfileLease::acquire("A").unwrap();
        let b = ProfileLease::acquire("B").unwrap();
        drop(a);
        assert!(ProfileLease::acquire("B").is_err());
        drop(ProfileLease::acquire("A").unwrap());
        drop(b);
        assert!(ACTIVE_PROFILES.lock().unwrap().is_empty());
    }

    #[test]
    fn general_drop_removes_after_contention() {
        if run_in_isolated_child() {
            return;
        }
        let lease = ProfileLease::acquire("held").unwrap();
        let held = ACTIVE_PROFILES.lock().unwrap();
        let (send, receive) = mpsc::sync_channel(0);
        let worker = thread::spawn(move || {
            send.send(()).unwrap();
            drop(lease);
            send.send(()).unwrap();
        });
        receive.recv().unwrap();
        assert_eq!(
            receive.recv_timeout(Duration::from_millis(100)),
            Err(mpsc::RecvTimeoutError::Timeout)
        );
        drop(held);
        receive.recv().unwrap();
        worker.join().unwrap();
        assert!(ACTIVE_PROFILES.lock().unwrap().is_empty());
    }
}
