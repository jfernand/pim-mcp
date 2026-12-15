//! Shared foundations of the [pim-mcp](https://github.com/jfernand/pim-mcp) crates.
//!
//! - [`paths`]: where configuration, caches and durable data live, with environment
//!   overrides and a fallback to the directories of the project's old name, email-mcp.
//! - [`secrets`]: passwords and OAuth refresh tokens, in the OS keyring or a private file.
//! - [`tls`]: one trust store (Mozilla's roots minus eMudhra/emSign) for every TLS
//!   connection, as a rustls configuration and as an HTTP client.
//!
//! ```no_run
//! use pim_commons::secrets::{self, SecretKind, SecretStore};
//!
//! # async fn run() -> anyhow::Result<()> {
//! pim_commons::tls::init();
//! let config = pim_commons::paths::config_dir()?.join("config.toml");
//! let password = secrets::get(SecretStore::Keyring, "work", SecretKind::Password).await?;
//! # let _ = (config, password);
//! # Ok(())
//! # }
//! ```

pub mod paths;
pub mod secrets;
pub mod tls;

/// Compiles the README's examples as doctests, so they stay in step with the API.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;
