//! The IMAP operations the engine needs, behind a trait.
//!
//! [`MailServer`] is one session with a mail server: the primitive commands the engine's
//! operations, the cache sync and the command worker are built from. [`Connector`] opens such
//! sessions. The real implementations are [`imap::Session`] and [`ImapConnector`]; tests use
//! the in-memory `fake` module (with the `test-util` feature), which can also inject failures.
//!
//! Composite operations with server-dependent fallbacks — [`imap::move_messages`],
//! [`imap::expunge_uids`], [`imap::find_special`] — are written once, generically, on top of
//! these primitives, so the fallbacks run against the fake too.

use std::future::Future;

use anyhow::Result;
use futures::TryStreamExt;

use crate::config::Account;
use crate::imap::{self, Credential, MailboxInfo, Session, Summary};

/// How [`MailServer::store_flags`] and [`MailServer::store_gmail_labels`] change a message's
/// flags or labels.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlagOp {
    /// Add these (`+FLAGS`).
    Add,
    /// Remove these (`-FLAGS`).
    Remove,
    /// Replace all of them with these (`FLAGS`).
    Replace,
}

impl FlagOp {
    /// The STORE prefix: `+`, `-` or nothing.
    pub fn prefix(self) -> &'static str {
        match self {
            FlagOp::Add => "+",
            FlagOp::Remove => "-",
            FlagOp::Replace => "",
        }
    }
}

/// How a server refused a command: a tagged `NO` (the command was understood but not carried
/// out: missing mailbox, over quota, no permission) or `BAD` (the command was malformed or is
/// not supported).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    No,
    Bad,
}

/// A server's `NO` or `BAD` answer, as an error. Worded like async-imap's (`no response: …`,
/// `bad response: …`). Implementations other than the real session (the fake) return it, so
/// [`refusal`] can tell a refusal from a transport failure without matching on text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused {
    pub kind: Refusal,
    pub text: String,
}

impl Refused {
    pub fn no(text: impl std::fmt::Display) -> Self {
        Refused {
            kind: Refusal::No,
            text: text.to_string(),
        }
    }

    pub fn bad(text: impl std::fmt::Display) -> Self {
        Refused {
            kind: Refusal::Bad,
            text: text.to_string(),
        }
    }
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.kind {
            Refusal::No => write!(f, "no response: {}", self.text),
            Refusal::Bad => write!(f, "bad response: {}", self.text),
        }
    }
}

impl std::error::Error for Refused {}

/// Whether `err` is the server refusing a command (`NO` / `BAD`), as opposed to a failure to
/// get an answer at all (I/O error, dropped connection, timeout, unparsable response).
///
/// Walks the error's chain (context added with `anyhow` keeps it) for a [`Refused`] or an
/// [`async_imap::error::Error`]. async-imap's `Validate` (the command could not even be
/// written, e.g. a mailbox name with a line break) counts as `BAD`: sending it again cannot
/// help. Its `Append` (no continuation for APPEND) is ambiguous between a refusal and a dropped
/// connection and is **not** a refusal, so a caller retries rather than giving up.
pub fn refusal(err: &anyhow::Error) -> Option<Refusal> {
    use async_imap::error::Error as ImapError;
    err.chain()
        .find_map(|cause| {
            if let Some(r) = cause.downcast_ref::<Refused>() {
                return Some(Some(r.kind));
            }
            match cause.downcast_ref::<ImapError>()? {
                ImapError::No(_) => Some(Some(Refusal::No)),
                ImapError::Bad(_) | ImapError::Validate(_) => Some(Some(Refusal::Bad)),
                _ => Some(None),
            }
        })
        .flatten()
}

/// What SELECT reports about the mailbox it opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SelectedMailbox {
    /// Number of messages.
    pub exists: u32,
    pub uid_validity: Option<u32>,
    pub uid_next: Option<u32>,
    /// Present only when selected with CONDSTORE on a server that supports it.
    pub highest_modseq: Option<u64>,
}

/// What STATUS reports for a mailbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MailboxStatus {
    pub messages: u32,
    /// `None` when the server did not report UNSEEN.
    pub unseen: Option<u32>,
}

/// One message's flags as fetched for a sync (no Gmail labels; see [`crate::envelope::FlagState`]
/// for the full mutable state a summary fetch returns).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlagUpdate {
    pub uid: u32,
    pub flags: Vec<String>,
    /// The message's MODSEQ, on CONDSTORE servers.
    pub modseq: Option<u64>,
}

/// One session with a mail server. Commands that take UIDs act on the selected mailbox.
///
/// Every method returns a `Send` future, so engine operations can run on any executor thread.
pub trait MailServer: Send + 'static {
    /// Whether the server advertises `capability` (e.g. `MOVE`, `UIDPLUS`, `CONDSTORE`).
    fn has_capability(&mut self, capability: &str) -> impl Future<Output = Result<bool>> + Send;

    /// NOOP: checks the session is still alive.
    fn noop(&mut self) -> impl Future<Output = Result<()>> + Send;

    /// End the session. Never fails: a session being discarded is not worth waiting on.
    fn logout(self) -> impl Future<Output = ()> + Send
    where
        Self: Sized;

    /// LIST every mailbox.
    fn list_mailboxes(&mut self) -> impl Future<Output = Result<Vec<MailboxInfo>>> + Send;

    /// STATUS (MESSAGES UNSEEN) of a mailbox other than the selected one.
    fn status(&mut self, mailbox: &str) -> impl Future<Output = Result<MailboxStatus>> + Send;

    fn create_mailbox(&mut self, name: &str) -> impl Future<Output = Result<()>> + Send;

    fn delete_mailbox(&mut self, name: &str) -> impl Future<Output = Result<()>> + Send;

    fn rename_mailbox(&mut self, from: &str, to: &str) -> impl Future<Output = Result<()>> + Send;

    /// SELECT `mailbox`, with CONDSTORE if `condstore` (which then reports HIGHESTMODSEQ).
    fn select(
        &mut self,
        mailbox: &str,
        condstore: bool,
    ) -> impl Future<Output = Result<SelectedMailbox>> + Send;

    /// UID SEARCH: the UIDs matching `query`, newest (highest UID) first.
    fn search(&mut self, query: &str) -> impl Future<Output = Result<Vec<u32>>> + Send;

    /// Listing summaries (flags, size, arrival time, main headers) for `uids`, newest first.
    fn fetch_summaries(
        &mut self,
        uids: &[u32],
    ) -> impl Future<Output = Result<Vec<Summary>>> + Send;

    /// The whole message `uid`, without setting `\Seen`, and its flags.
    fn fetch_raw(
        &mut self,
        uid: u32,
    ) -> impl Future<Output = Result<(Vec<u8>, Vec<String>)>> + Send;

    /// Flags of every message, or with `changed_since` only of those whose MODSEQ is higher
    /// (`CHANGEDSINCE`, CONDSTORE servers only).
    fn fetch_flags(
        &mut self,
        changed_since: Option<u64>,
    ) -> impl Future<Output = Result<Vec<FlagUpdate>>> + Send;

    /// UID STORE flags. Does nothing if `uids` or `flags` is empty.
    fn store_flags(
        &mut self,
        uids: &[u32],
        op: FlagOp,
        flags: &[String],
    ) -> impl Future<Output = Result<()>> + Send;

    /// UID STORE X-GM-LABELS (Gmail only); `labels` are plain names, quoted here.
    /// Does nothing if `uids` or `labels` is empty.
    fn store_gmail_labels(
        &mut self,
        uids: &[u32],
        op: FlagOp,
        labels: &[String],
    ) -> impl Future<Output = Result<()>> + Send;

    /// UID COPY to mailbox `to`.
    fn copy_uids(&mut self, uids: &[u32], to: &str) -> impl Future<Output = Result<()>> + Send;

    /// UID MOVE to mailbox `to`. Only on servers with the MOVE capability; see
    /// [`imap::move_messages`] for the fallback.
    fn move_uids(&mut self, uids: &[u32], to: &str) -> impl Future<Output = Result<()>> + Send;

    /// UID EXPUNGE: remove those of `uids` flagged `\Deleted`. Only on servers with UIDPLUS;
    /// see [`imap::expunge_uids`] for the fallback.
    fn expunge_selected(&mut self, uids: &[u32]) -> impl Future<Output = Result<()>> + Send;

    /// EXPUNGE: remove every message flagged `\Deleted` in the selected mailbox.
    fn expunge_all(&mut self) -> impl Future<Output = Result<()>> + Send;

    /// APPEND `raw` to `mailbox` with `flags` (e.g. `\Seen`).
    fn append(
        &mut self,
        mailbox: &str,
        flags: &[String],
        raw: &[u8],
    ) -> impl Future<Output = Result<()>> + Send;
}

/// Opens [`MailServer`] sessions for an account.
pub trait Connector: Send + Sync + 'static {
    type Server: MailServer;

    /// Open a session. `credential` resolves the account's stored credential (from the keyring,
    /// refreshing OAuth tokens); a connector that needs no credential may leave it unpolled.
    fn connect(
        &self,
        account: &Account,
        credential: impl Future<Output = Result<Credential>> + Send,
    ) -> impl Future<Output = Result<Self::Server>> + Send;
}

/// Connects to the account's real IMAP server over TLS.
#[derive(Debug, Clone, Copy, Default)]
pub struct ImapConnector;

impl Connector for ImapConnector {
    type Server = Session;

    async fn connect(
        &self,
        account: &Account,
        credential: impl Future<Output = Result<Credential>> + Send,
    ) -> Result<Session> {
        let cred = credential.await?;
        imap::connect(account, &cred).await
    }
}

/// The real session: each method is one IMAP command (or the existing helper in [`imap`]).
impl MailServer for Session {
    async fn has_capability(&mut self, capability: &str) -> Result<bool> {
        Ok(async_imap::Session::capabilities(self)
            .await?
            .has_str(capability))
    }

    async fn noop(&mut self) -> Result<()> {
        Ok(async_imap::Session::noop(self).await?)
    }

    async fn logout(self) {
        imap::logout(self).await;
    }

    async fn list_mailboxes(&mut self) -> Result<Vec<MailboxInfo>> {
        imap::list_mailboxes(self).await
    }

    async fn status(&mut self, mailbox: &str) -> Result<MailboxStatus> {
        let st = async_imap::Session::status(self, mailbox, "(MESSAGES UNSEEN)").await?;
        Ok(MailboxStatus {
            messages: st.exists,
            unseen: st.unseen,
        })
    }

    async fn create_mailbox(&mut self, name: &str) -> Result<()> {
        Ok(self
            .create(name)
            .await?)
    }

    async fn delete_mailbox(&mut self, name: &str) -> Result<()> {
        Ok(self
            .delete(name)
            .await?)
    }

    async fn rename_mailbox(&mut self, from: &str, to: &str) -> Result<()> {
        Ok(self
            .rename(from, to)
            .await?)
    }

    async fn select(&mut self, mailbox: &str, condstore: bool) -> Result<SelectedMailbox> {
        let m = if condstore {
            async_imap::Session::select_condstore(self, mailbox).await?
        } else {
            async_imap::Session::select(self, mailbox).await?
        };
        Ok(SelectedMailbox {
            exists: m.exists,
            uid_validity: m.uid_validity,
            uid_next: m.uid_next,
            highest_modseq: m.highest_modseq,
        })
    }

    async fn search(&mut self, query: &str) -> Result<Vec<u32>> {
        imap::search(self, query).await
    }

    async fn fetch_summaries(&mut self, uids: &[u32]) -> Result<Vec<Summary>> {
        imap::fetch_summaries(self, uids).await
    }

    async fn fetch_raw(&mut self, uid: u32) -> Result<(Vec<u8>, Vec<String>)> {
        imap::fetch_raw(self, uid).await
    }

    async fn fetch_flags(&mut self, changed_since: Option<u64>) -> Result<Vec<FlagUpdate>> {
        let query = match changed_since {
            Some(m) => format!("(UID FLAGS) (CHANGEDSINCE {m})"),
            None => "(UID FLAGS)".to_owned(),
        };
        let fetches: Vec<async_imap::types::Fetch> = self
            .uid_fetch("1:*", query)
            .await?
            .try_collect()
            .await?;
        let mut out: Vec<FlagUpdate> = fetches
            .iter()
            .filter_map(|f| {
                Some(FlagUpdate {
                    uid: f.uid?,
                    flags: f
                        .flags()
                        .map(|fl| imap::flag_name(&fl))
                        .collect(),
                    modseq: f.modseq,
                })
            })
            .collect();
        out.sort_by_key(|f| f.uid);
        Ok(out)
    }

    async fn store_flags(&mut self, uids: &[u32], op: FlagOp, flags: &[String]) -> Result<()> {
        imap::store_flags(self, uids, op.prefix(), flags).await
    }

    async fn store_gmail_labels(
        &mut self,
        uids: &[u32],
        op: FlagOp,
        labels: &[String],
    ) -> Result<()> {
        if uids.is_empty() || labels.is_empty() {
            return Ok(());
        }
        let quoted = labels
            .iter()
            .map(|l| imap::quote(l))
            .collect::<Result<Vec<_>>>()?
            .join(" ");
        let _: Vec<_> = self
            .uid_store(
                imap::uid_set(uids),
                format!("{}X-GM-LABELS.SILENT ({quoted})", op.prefix()),
            )
            .await?
            .try_collect()
            .await?;
        Ok(())
    }

    async fn copy_uids(&mut self, uids: &[u32], to: &str) -> Result<()> {
        Ok(self
            .uid_copy(imap::uid_set(uids), to)
            .await?)
    }

    async fn move_uids(&mut self, uids: &[u32], to: &str) -> Result<()> {
        Ok(self
            .uid_mv(imap::uid_set(uids), to)
            .await?)
    }

    async fn expunge_selected(&mut self, uids: &[u32]) -> Result<()> {
        let _: Vec<_> = self
            .uid_expunge(imap::uid_set(uids))
            .await?
            .try_collect()
            .await?;
        Ok(())
    }

    async fn expunge_all(&mut self) -> Result<()> {
        let _: Vec<_> = self
            .expunge()
            .await?
            .try_collect()
            .await?;
        Ok(())
    }

    async fn append(&mut self, mailbox: &str, flags: &[String], raw: &[u8]) -> Result<()> {
        let flags = (!flags.is_empty()).then(|| format!("({})", flags.join(" ")));
        Ok(async_imap::Session::append(self, mailbox, flags.as_deref(), None, raw).await?)
    }
}
