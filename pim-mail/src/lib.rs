//! A multi-account email engine for iCloud, Gmail and other IMAP/SMTP servers.
//!
//! [`Engine`] holds the configured accounts, their credentials (in the OS keyring) and one
//! IMAP session per account, and offers every operation as a typed async method:
//! accounts and sign-in ([`accounts`]), mailboxes ([`mailboxes`]), reading, searching and
//! organizing messages ([`messages`]), sending ([`sending`]), and server-side Sieve filters
//! over ManageSieve ([`filters`]). The lower layers — IMAP
//! commands, SMTP, message composition, TLS roots — are public for callers that need them.
//!
//! All connections use Mozilla's root store minus the eMudhra/emSign roots ([`tls`], from
//! [`pim_commons`]), and credentials live in the OS keyring ([`secrets`], also from
//! [`pim_commons`]).
//!
//! IMAP sessions are reached through the [`mail_server::MailServer`] trait. Tests (and, with
//! the `test-util` feature, other crates) can run an engine against the in-memory `fake`
//! server instead, with [`Engine::with_connector`], and inject dropped connections, stalls and
//! `NO` responses.
//!
//! ```no_run
//! use pim_mail::{Engine, tls};
//!
//! # async fn run() -> anyhow::Result<()> {
//! tls::init();
//! let engine = Engine::load()?; // ~/.config/pim-mcp/config.toml
//! let account = engine.account(None).await?; // the default account
//! let page = engine.list_messages(&account, "INBOX", false, 0, 10).await?;
//! for m in page.messages {
//!     println!("{} {:?} {}", m.uid, m.from, m.subject);
//! }
//! # Ok(())
//! # }
//! ```

pub mod accounts;
pub mod background;
pub mod cache;
pub mod cached;
pub mod compose;
pub mod config;
mod engine;
#[cfg(test)]
mod engine_tests;
pub mod envelope;

/// The stack size every thread that runs engine futures should have: 64 MiB.
///
/// async-imap parses each response with imap-proto, whose BODYSTRUCTURE parser recurses once
/// per MIME nesting level, so a message nested deeply enough overflows the stack and aborts
/// the process, before the engine sees the response. Measured on a release build: tokio's
/// default 2 MiB stack holds about 370 levels, 64 MiB about 12,000 (debug builds about a
/// sixth of that). Servers cap MIME nesting far lower (Dovecot at 100). Stack pages are
/// committed only when used, so the cost is address space.
pub const RECOMMENDED_STACK_SIZE: usize = 64 << 20;
pub mod error;
#[cfg(any(test, feature = "test-util"))]
pub mod fake;
pub mod filters;
pub mod imap;
pub mod mail_server;
pub mod mailboxes;
pub mod messages;
pub mod oauth;
pub mod queued;
pub mod sending;
pub mod sieve;
pub mod smtp;
pub mod tls;

pub use pim_commons::secrets;

pub use engine::{Engine, LoginState};
pub use error::{LoginRejected, SetupNeeded};

/// Compiles the README's examples as doctests, so they stay in step with the API.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;
