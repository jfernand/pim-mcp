use std::path::PathBuf;

use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};

/// Well-known providers; each fills in server defaults for its accounts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum Provider {
    /// iCloud Mail (me.com, mac.com, icloud.com). Requires an app-specific password.
    Icloud,
    /// Gmail / Google Workspace. Supports OAuth2 or an app password.
    Gmail,
    /// Any other IMAP/SMTP server; hosts and ports must be given.
    Custom,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum AuthMethod {
    /// Username + password (for iCloud and Gmail this must be an app-specific password).
    Password,
    /// OAuth2 (XOAUTH2). Currently supported for Gmail only.
    Oauth2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum SmtpSecurity {
    /// Implicit TLS (usually port 465).
    Tls,
    /// STARTTLS upgrade (usually port 587).
    Starttls,
}

/// What delete_messages does by default.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum RemoveBy {
    /// Move messages to the Trash mailbox; they can be recovered from there.
    #[default]
    MoveToTrash,
    /// Delete messages permanently (expunge). They cannot be recovered.
    Delete,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Account {
    /// Short unique identifier used to refer to the account in tool calls.
    pub id: String,
    pub email: String,
    #[serde(default)]
    pub display_name: Option<String>,
    pub provider: Provider,
    pub auth: AuthMethod,
    /// Login name; defaults to the email address.
    #[serde(default)]
    pub username: Option<String>,
    pub imap_host: String,
    pub imap_port: u16,
    pub smtp_host: String,
    pub smtp_port: u16,
    pub smtp_security: SmtpSecurity,
    /// Whether to APPEND a copy of sent mail to the Sent mailbox.
    /// Gmail does this server-side; iCloud and most others do not.
    pub save_sent: bool,
    /// Remove messages by moving them to Trash or by deleting them permanently.
    #[serde(default)]
    pub remove_by: RemoveBy,
    /// Mailbox that deleted mail goes to, overriding the server's \Trash folder.
    /// iCloud flags "Deleted Messages", but Apple Mail clients may use "Trash".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trash_mailbox: Option<String>,
    /// ManageSieve (RFC 5804) server for server-side filters; defaults to `imap_host`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sieve_host: Option<String>,
    /// ManageSieve port; defaults to 4190.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sieve_port: Option<u16>,
}

impl Account {
    pub fn username(&self) -> &str {
        self.username
            .as_deref()
            .unwrap_or(&self.email)
    }

    /// The ManageSieve host: `sieve_host`, or the IMAP host.
    pub fn sieve_host(&self) -> &str {
        self.sieve_host
            .as_deref()
            .unwrap_or(&self.imap_host)
    }

    /// The ManageSieve port: `sieve_port`, or 4190.
    pub fn sieve_port(&self) -> u16 {
        self.sieve_port
            .unwrap_or(crate::sieve::DEFAULT_PORT)
    }
}

/// OAuth client credentials (a Google Cloud "Desktop app" client).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct GoogleOauthClient {
    pub client_id: String,
    pub client_secret: String,
}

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

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub secret_store: SecretStore,
    #[serde(default)]
    pub google_oauth: Option<GoogleOauthClient>,
    /// Ordered list; the first account is the default.
    #[serde(default, rename = "account")]
    pub accounts: Vec<Account>,
    /// The local message cache and command queue.
    #[serde(default)]
    pub cache: CacheConfig,
}

/// The `[cache]` section.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CacheConfig {
    /// Serve reads from a local cache and queue changes. When off, every tool talks to the
    /// server directly.
    pub enabled: bool,
    /// A read syncs the mailbox first if its last sync is older than this.
    pub freshness_secs: u64,
}

impl Default for CacheConfig {
    fn default() -> Self {
        CacheConfig {
            enabled: true,
            freshness_secs: 60,
        }
    }
}

/// The message cache's directory: `$EMAIL_MCP_CACHE_DIR`, or the platform cache directory
/// (`~/.cache/email-mcp/cache` on Linux). It holds a view that can be rebuilt, so it belongs
/// where the platform expects disposable data.
pub fn cache_dir() -> Result<PathBuf> {
    if let Ok(dir) = std::env::var("EMAIL_MCP_CACHE_DIR") {
        return Ok(PathBuf::from(dir));
    }
    Ok(project_dirs()?
        .cache_dir()
        .join("cache"))
}

/// The command queue's directory: `$EMAIL_MCP_DATA_DIR/queue`, or the platform data
/// directory (`~/.local/share/email-mcp/queue` on Linux). Pending changes must not be lost,
/// so the queue does not live under the cache directory.
pub fn queue_dir() -> Result<PathBuf> {
    if let Ok(dir) = std::env::var("EMAIL_MCP_DATA_DIR") {
        return Ok(PathBuf::from(dir).join("queue"));
    }
    Ok(project_dirs()?
        .data_dir()
        .join("queue"))
}

fn project_dirs() -> Result<directories::ProjectDirs> {
    directories::ProjectDirs::from("", "", "email-mcp")
        .ok_or_else(|| anyhow!("could not determine the user's directories"))
}

/// Create `dir` (and its parents) and make it private to the user (0700 on Unix): cached
/// and queued mail is stored in plain text.
pub fn ensure_private_dir(dir: &std::path::Path) -> Result<()> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
            .with_context(|| format!("restricting {}", dir.display()))?;
    }
    Ok(())
}

pub fn config_dir() -> Result<PathBuf> {
    if let Ok(dir) = std::env::var("EMAIL_MCP_CONFIG_DIR") {
        return Ok(PathBuf::from(dir));
    }
    Ok(project_dirs()?
        .config_dir()
        .to_path_buf())
}

impl Config {
    fn path() -> Result<PathBuf> {
        Ok(config_dir()?.join("config.toml"))
    }

    pub fn load() -> Result<Self> {
        let path = Self::path()?;
        match std::fs::read_to_string(&path) {
            Ok(s) => toml::from_str(&s).with_context(|| format!("parsing {}", path.display())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(e) => Err(e).with_context(|| format!("reading {}", path.display())),
        }
    }

    pub fn save(&self) -> Result<()> {
        let path = Self::path()?;
        std::fs::create_dir_all(
            path.parent()
                .unwrap(),
        )?;
        let tmp = path.with_extension("toml.tmp");
        std::fs::write(&tmp, toml::to_string_pretty(self)?)?;
        std::fs::rename(&tmp, &path)?;
        Ok(())
    }

    /// Resolve an account by id or email; `None` selects the default (first) account.
    pub fn find(&self, key: Option<&str>) -> Result<&Account> {
        match key {
            None => self
                .accounts
                .first()
                .ok_or_else(|| crate::error::SetupNeeded::NoAccounts.into()),
            Some(k) => self
                .accounts
                .iter()
                .find(|a| {
                    a.id.eq_ignore_ascii_case(k)
                        || a.email
                            .eq_ignore_ascii_case(k)
                })
                .ok_or_else(|| {
                    let known: Vec<_> = self
                        .accounts
                        .iter()
                        .map(|a| {
                            a.id.as_str()
                        })
                        .collect();
                    anyhow!("unknown account '{k}' (known: {})", known.join(", "))
                }),
        }
    }

    pub fn index_of(&self, key: &str) -> Result<usize> {
        let id = self
            .find(Some(key))?
            .id
            .clone();
        Ok(self
            .accounts
            .iter()
            .position(|a| a.id == id)
            .unwrap())
    }
}

/// Server defaults for a provider, given the email address.
pub struct ProviderDefaults {
    pub imap_host: &'static str,
    pub imap_port: u16,
    pub smtp_host: &'static str,
    pub smtp_port: u16,
    pub smtp_security: SmtpSecurity,
    pub save_sent: bool,
    pub auth: AuthMethod,
}

pub fn provider_defaults(provider: Provider) -> Option<ProviderDefaults> {
    match provider {
        Provider::Icloud => Some(ProviderDefaults {
            imap_host: "imap.mail.me.com",
            imap_port: 993,
            smtp_host: "smtp.mail.me.com",
            smtp_port: 587,
            smtp_security: SmtpSecurity::Starttls,
            save_sent: true,
            auth: AuthMethod::Password,
        }),
        Provider::Gmail => Some(ProviderDefaults {
            imap_host: "imap.gmail.com",
            imap_port: 993,
            smtp_host: "smtp.gmail.com",
            smtp_port: 465,
            smtp_security: SmtpSecurity::Tls,
            save_sent: false,
            auth: AuthMethod::Password,
        }),
        Provider::Custom => None,
    }
}

/// Guess the provider from an email domain.
pub fn guess_provider(email: &str) -> Provider {
    let domain = email
        .rsplit('@')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    match domain.as_str() {
        "me.com" | "mac.com" | "icloud.com" => Provider::Icloud,
        "gmail.com" | "googlemail.com" => Provider::Gmail,
        _ => Provider::Custom,
    }
}

pub fn validate_id(id: &str) -> Result<()> {
    if id.is_empty()
        || !id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        bail!("account id must be non-empty and contain only letters, digits, '-' or '_'");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_without_new_settings_still_loads() {
        let cfg: Config = toml::from_str(
            r#"
            [[account]]
            id = "me"
            email = "me@me.com"
            provider = "icloud"
            auth = "password"
            imap_host = "imap.mail.me.com"
            imap_port = 993
            smtp_host = "smtp.mail.me.com"
            smtp_port = 587
            smtp_security = "starttls"
            save_sent = true
            "#,
        )
        .unwrap();
        assert_eq!(cfg.cache, CacheConfig::default());
        assert!(
            cfg.cache
                .enabled
        );
        let a = &cfg.accounts[0];
        assert_eq!(a.remove_by, RemoveBy::MoveToTrash);
        assert_eq!(a.trash_mailbox, None);
        assert_eq!(a.sieve_host(), "imap.mail.me.com");
        assert_eq!(a.sieve_port(), 4190);
        // Unset trash_mailbox is not written back.
        assert!(
            !toml::to_string(&cfg)
                .unwrap()
                .contains("trash_mailbox")
        );
        assert!(
            !toml::to_string(&cfg)
                .unwrap()
                .contains("sieve_")
        );
    }

    #[test]
    fn cache_section_round_trips_and_fills_defaults() {
        let cfg: Config = toml::from_str("[cache]\nfreshness_secs = 300\n").unwrap();
        assert_eq!(
            cfg.cache,
            CacheConfig {
                enabled: true,
                freshness_secs: 300,
            }
        );
        let mut cfg = cfg;
        cfg.accounts
            .push(
                toml::from_str::<Config>(ACCOUNT)
                    .unwrap()
                    .accounts[0]
                    .clone(),
            );
        let back: Config = toml::from_str(&toml::to_string_pretty(&cfg).unwrap()).unwrap();
        assert_eq!(back.cache, cfg.cache);
        assert_eq!(
            back.accounts
                .len(),
            1
        );
    }

    const ACCOUNT: &str = r#"
        [[account]]
        id = "me"
        email = "me@me.com"
        provider = "icloud"
        auth = "password"
        imap_host = "imap.mail.me.com"
        imap_port = 993
        smtp_host = "smtp.mail.me.com"
        smtp_port = 587
        smtp_security = "starttls"
        save_sent = true
    "#;

    #[cfg(unix)]
    #[test]
    fn private_dirs_are_0700() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp
            .path()
            .join("a/b");
        ensure_private_dir(&dir).unwrap();
        ensure_private_dir(&dir).unwrap();
        let mode = std::fs::metadata(&dir)
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o700);
    }
}
