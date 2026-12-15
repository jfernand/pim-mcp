use std::collections::BTreeMap;
use std::path::PathBuf;

use anyhow::{Context, Result};

use serde::{Deserialize, Serialize};

use crate::paths::config_dir;

/// The keyring service every secret is stored under.
pub const SERVICE: &str = crate::paths::APP;
/// The service name before the rename. Secrets still found only there are copied to
/// [`SERVICE`] the first time they are read.
pub const LEGACY_SERVICE: &str = crate::paths::LEGACY_APP;

/// Where secrets are kept: the `secret_store` setting in `config.toml`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum SecretStore {
    /// OS keyring (Secret Service on Linux, Keychain on macOS).
    #[default]
    Keyring,
    /// A 0600-permission JSON file next to the config. Use only if no keyring is available.
    File,
}

/// What a secret is. Together with the account id it names the secret.
#[derive(Debug, Clone, Copy)]
pub enum SecretKind {
    Password,
    OauthRefreshToken,
}

impl SecretKind {
    fn suffix(self) -> &'static str {
        match self {
            SecretKind::Password => "password",
            SecretKind::OauthRefreshToken => "oauth-refresh-token",
        }
    }
}

fn key(account_id: &str, kind: SecretKind) -> String {
    format!("{account_id}:{}", kind.suffix())
}

/// Read the secret of `kind` for `account_id`, or `None` if none is stored.
pub async fn get(store: SecretStore, account_id: &str, kind: SecretKind) -> Result<Option<String>> {
    let key = key(account_id, kind);
    run_blocking(move || match store {
        SecretStore::Keyring => match keyring_get(SERVICE, &key)? {
            Some(s) => Ok(Some(s)),
            None => {
                let old = keyring_get(LEGACY_SERVICE, &key)?;
                if let Some(s) = &old {
                    // Best effort: the secret is still readable under the old name.
                    let _ = keyring::Entry::new(SERVICE, &key).and_then(|e| e.set_password(s));
                }
                Ok(old)
            }
        },
        SecretStore::File => Ok(read_file()?.remove(&key)),
    })
    .await
}

fn keyring_get(service: &str, key: &str) -> Result<Option<String>> {
    match keyring::Entry::new(service, key)?.get_password() {
        Ok(s) => Ok(Some(s)),
        Err(keyring::Error::NoEntry) => Ok(None),
        Err(e) => Err(e).context("reading from OS keyring"),
    }
}

/// Store `value` as the secret of `kind` for `account_id`, replacing any earlier one.
pub async fn set(
    store: SecretStore,
    account_id: &str,
    kind: SecretKind,
    value: String,
) -> Result<()> {
    let key = key(account_id, kind);
    run_blocking(move || match store {
        SecretStore::Keyring => keyring::Entry::new(SERVICE, &key)?
            .set_password(&value)
            .context("writing to OS keyring"),
        SecretStore::File => {
            let mut map = read_file()?;
            map.insert(key, value);
            write_file(&map)
        }
    })
    .await
}

/// Delete the secret of `kind` for `account_id`, under the old service name too. Deleting
/// a secret that does not exist is not an error.
pub async fn delete(store: SecretStore, account_id: &str, kind: SecretKind) -> Result<()> {
    let key = key(account_id, kind);
    run_blocking(move || match store {
        SecretStore::Keyring => {
            for service in [SERVICE, LEGACY_SERVICE] {
                match keyring::Entry::new(service, &key)?.delete_credential() {
                    Ok(()) | Err(keyring::Error::NoEntry) => {}
                    Err(e) => return Err(e).context("deleting from OS keyring"),
                }
            }
            Ok(())
        }
        SecretStore::File => {
            let mut map = read_file()?;
            if map
                .remove(&key)
                .is_some()
            {
                write_file(&map)?;
            }
            Ok(())
        }
    })
    .await
}

/// Delete every secret of `account_id`.
pub async fn delete_all(store: SecretStore, account_id: &str) -> Result<()> {
    delete(store, account_id, SecretKind::Password).await?;
    delete(store, account_id, SecretKind::OauthRefreshToken).await
}

async fn run_blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(f).await?
}

fn file_path() -> Result<PathBuf> {
    Ok(config_dir()?.join("secrets.json"))
}

fn read_file() -> Result<BTreeMap<String, String>> {
    let path = file_path()?;
    match std::fs::read_to_string(&path) {
        Ok(s) => serde_json::from_str(&s).with_context(|| format!("parsing {}", path.display())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(BTreeMap::new()),
        Err(e) => Err(e).with_context(|| format!("reading {}", path.display())),
    }
}

fn write_file(map: &BTreeMap<String, String>) -> Result<()> {
    use std::io::Write;
    #[cfg(unix)]
    use std::os::unix::fs::OpenOptionsExt;

    let path = file_path()?;
    std::fs::create_dir_all(
        path.parent()
            .unwrap(),
    )?;
    let tmp = path.with_extension("json.tmp");
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true)
        .create(true)
        .truncate(true);
    #[cfg(unix)]
    opts.mode(0o600);
    let mut f = opts.open(&tmp)?;
    f.write_all(serde_json::to_string_pretty(map)?.as_bytes())?;
    drop(f);
    std::fs::rename(&tmp, &path)?;
    Ok(())
}
