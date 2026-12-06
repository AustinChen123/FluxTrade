use super::session::{LoginParameters, Plant};
use anyhow::{ensure, Context, Result};
use serde::Deserialize;
use std::{collections::HashMap, fs, path::Path};

#[cfg(test)]
use std::sync::{Mutex, OnceLock};

const CREDENTIALS_PATH_ENV: &str = "FLUXTRADE_CREDENTIALS_PATH";
const SESSION_REGISTRY_DIR_ENV: &str = "RITHMIC_SESSION_REGISTRY_DIR";

pub(crate) struct RuntimeConfig {
    pub url: String,
    pub login: LoginParameters,
}

#[cfg(test)]
static TEST_CREDENTIALS: OnceLock<Mutex<HashMap<String, std::path::PathBuf>>> = OnceLock::new();

#[cfg(test)]
pub(crate) struct TestCredentialsRegistration {
    profile: String,
}

#[cfg(test)]
pub(crate) struct TestProfile {
    pub profile: String,
    credentials_path: std::path::PathBuf,
    _directory: tempfile::TempDir,
    _registration: TestCredentialsRegistration,
}

#[cfg(test)]
impl TestProfile {
    pub(crate) fn for_loopback(address: std::net::SocketAddr) -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let profile = format!(
            "rithmic-test-{}",
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("credentials.toml");
        fs::write(
            &path,
            format!(
                "[rithmic.{profile}]\nuser='dummy-user'\npassword='dummy-password'\nsystem_name='test-system'\nurl='ws://{address}'\n"
            ),
        )
        .unwrap();
        let registration = register_test_credentials(profile.clone(), path.clone());
        Self {
            profile,
            credentials_path: path,
            _directory: directory,
            _registration: registration,
        }
    }

    pub(crate) fn set_loopback_url(&self, address: std::net::SocketAddr) {
        let contents = fs::read_to_string(&self.credentials_path).unwrap();
        let rewritten = contents
            .lines()
            .map(|line| {
                if line.starts_with("url=") {
                    format!("url='ws://{address}'")
                } else {
                    line.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join("\n");
        fs::write(&self.credentials_path, rewritten).unwrap();
    }
}

#[cfg(test)]
impl Drop for TestCredentialsRegistration {
    fn drop(&mut self) {
        if let Some(registry) = TEST_CREDENTIALS.get() {
            registry.lock().unwrap().remove(&self.profile);
        }
    }
}

#[cfg(test)]
pub(crate) fn register_test_credentials(
    profile: String,
    path: std::path::PathBuf,
) -> TestCredentialsRegistration {
    let registry = TEST_CREDENTIALS.get_or_init(|| Mutex::new(HashMap::new()));
    let previous = registry.lock().unwrap().insert(profile.clone(), path);
    assert!(previous.is_none(), "test profile names must be unique");
    TestCredentialsRegistration { profile }
}

#[derive(Deserialize)]
struct CredentialsFile {
    rithmic: HashMap<String, Profile>,
}

#[derive(Deserialize)]
struct Profile {
    user: String,
    password: String,
    system_name: String,
    url: String,
    app_name: Option<String>,
    app_version: Option<String>,
}

pub(crate) fn load(profile: &str, plant: Plant) -> Result<RuntimeConfig> {
    #[cfg(test)]
    let test_path = TEST_CREDENTIALS
        .get()
        .and_then(|registry| registry.lock().unwrap().get(profile).cloned());
    #[cfg(not(test))]
    let path = std::env::var(CREDENTIALS_PATH_ENV)
        .with_context(|| format!("{CREDENTIALS_PATH_ENV} is required for Rithmic"))?;
    #[cfg(test)]
    let path: std::path::PathBuf = match test_path {
        Some(path) => path,
        None => std::env::var(CREDENTIALS_PATH_ENV)
            .with_context(|| format!("{CREDENTIALS_PATH_ENV} is required for Rithmic"))?
            .into(),
    };
    let contents = fs::read_to_string(Path::new(&path)).with_context(|| {
        format!("failed to read Rithmic credentials from {CREDENTIALS_PATH_ENV}")
    })?;
    let mut config = parse(&contents, profile, plant)?;
    let canonical_path =
        fs::canonicalize(&path).context("failed to resolve Rithmic credentials path")?;
    let credentials_dir = canonical_path
        .parent()
        .context("Rithmic credentials path has no parent directory")?;
    config.login = config.login.with_session_registry(
        session_registry_dir(std::env::var_os(SESSION_REGISTRY_DIR_ENV), credentials_dir),
        profile.to_owned(),
    );
    Ok(config)
}

fn session_registry_dir(
    override_dir: Option<std::ffi::OsString>,
    credentials_dir: &Path,
) -> std::path::PathBuf {
    match override_dir.filter(|path| !path.is_empty()) {
        Some(path) => path.into(),
        None => credentials_dir.join("rithmic-sessions"),
    }
}

fn parse(contents: &str, profile: &str, plant: Plant) -> Result<RuntimeConfig> {
    ensure!(
        !profile.trim().is_empty(),
        "Rithmic profile must not be empty"
    );
    let mut credentials: CredentialsFile = toml::from_str(contents)
        .map_err(|_| anyhow::anyhow!("invalid Rithmic credentials TOML"))?;
    let profile = credentials
        .rithmic
        .remove(profile)
        .context("configured Rithmic profile was not found")?;
    let url = secure_url(&profile.url)?;
    let login = LoginParameters::new(
        profile.user,
        profile.password,
        profile.system_name,
        profile
            .app_name
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| "FluxTrade".to_string()),
        profile
            .app_version
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_string()),
        plant,
    )?;

    Ok(RuntimeConfig { url, login })
}

fn secure_url(value: &str) -> Result<String> {
    let value = value.trim();
    ensure!(!value.is_empty(), "Rithmic URL must not be empty");
    #[cfg(test)]
    if value.starts_with("ws://127.0.0.1:") {
        return Ok(value.to_string());
    }
    ensure!(!value.starts_with("ws://"), "Rithmic URL must use TLS");
    if value.starts_with("wss://") {
        Ok(value.to_string())
    } else {
        ensure!(!value.contains("://"), "unsupported Rithmic URL scheme");
        Ok(format!("wss://{value}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const VALID: &str = r#"
[rithmic.test]
user = "user"
password = "secret"
system_name = "test-system"
url = "example.invalid:443"
"#;

    #[test]
    fn registry_dir_override_wins() {
        assert_eq!(
            session_registry_dir(
                Some("/var/lib/fluxtrade/rithmic-sessions".into()),
                Path::new("/credentials")
            ),
            Path::new("/var/lib/fluxtrade/rithmic-sessions")
        );
    }

    #[test]
    fn registry_dir_defaults_next_to_credentials() {
        let expected = Path::new("/credentials/rithmic-sessions");
        assert_eq!(
            session_registry_dir(None, Path::new("/credentials")),
            expected
        );
        assert_eq!(
            session_registry_dir(Some("".into()), Path::new("/credentials")),
            expected
        );
    }

    #[test]
    fn profile_maps_to_tls_runtime_config_without_exposing_secrets() {
        let config = parse(VALID, "test", Plant::Ticker).unwrap();
        assert_eq!(config.url, "wss://example.invalid:443");
    }

    #[test]
    fn load_attaches_canonical_session_registry_and_login_identity() {
        let profile = TestProfile::for_loopback("127.0.0.1:12345".parse().unwrap());
        let config = load(&profile.profile, Plant::Ticker).unwrap();
        let credentials_path = fs::canonicalize(&profile.credentials_path).unwrap();
        let expected_dir = credentials_path.parent().unwrap().join("rithmic-sessions");
        assert_eq!(
            config.login.session_registry(),
            Some((expected_dir.as_path(), profile.profile.as_str()))
        );
        assert_eq!(config.login.user(), "dummy-user");
        assert_eq!(config.login.system_name(), "test-system");
    }

    #[test]
    fn blank_optional_app_identity_uses_defaults() {
        let contents = format!("{VALID}\napp_name = ' '\napp_version = ''");
        assert!(parse(&contents, "test", Plant::Ticker).is_ok());
    }

    #[test]
    fn profile_validation_matrix_fails_closed() {
        for (contents, profile) in [
            (VALID, "missing"),
            (VALID, ""),
            ("[rithmic.test]\nuser = 'user'", "test"),
            (
                "[rithmic.test]\nuser='user'\npassword='secret'\nsystem_name='system'\nurl='ws://example.invalid'",
                "test",
            ),
            (
                "[rithmic.test]\nuser='user'\npassword='secret'\nsystem_name='system'\nurl='https://example.invalid'",
                "test",
            ),
        ] {
            assert!(parse(contents, profile, Plant::History).is_err());
        }
    }

    #[test]
    fn parse_errors_do_not_echo_credentials() {
        let secret = "do-not-log-this";
        let contents = format!(
            "[rithmic.test]\nuser='user'\npassword='{secret}' trailing\nsystem_name='system'\nurl='example.invalid'"
        );
        let error = match parse(&contents, "test", Plant::Ticker) {
            Ok(_) => panic!("malformed credentials must fail"),
            Err(error) => error,
        };

        assert!(!format!("{error:#}").contains(secret));
    }
}
