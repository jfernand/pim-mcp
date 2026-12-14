//! The local message cache and the command queue (design ISSS-TR-0503 rev 5).
//!
//! The cache is a disposable view: *cache = server state as of the last sync + every pending
//! command's `apply_local`*. Its storage is reached through [`CacheTables`], so sync, replay
//! and the queue logic are written and tested against [`MemCache`] and the fake mail server;
//! the on-disk implementation (on `yabiir-tables`) plugs in behind the same trait.
//!
//! Message records are keyed by `(account, mailbox, uidvalidity, uid)`. Putting UIDVALIDITY
//! in the key means a UIDVALIDITY change can never make a stale record look current: the old
//! records live under a prefix nothing reads until [`CacheTables::clear_mailbox_except`]
//! removes them.

#[cfg(test)]
mod conformance;
pub mod disk;
pub mod memory;
pub mod queue;
pub mod search;
pub mod stores;
pub mod sync;
pub mod worker;

use anyhow::Result;
use serde::{Deserialize, Serialize};

pub use memory::MemCache;

use crate::envelope::{Envelope, FlagState};
use crate::imap::MailboxInfo;

/// Per-mailbox sync checkpoint. Written **last** by a sync: after a crash mid-sync the old
/// checkpoint makes the next sync redo the work, and every other write is an idempotent put
/// or delete.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MailboxState {
    pub uidvalidity: u32,
    /// The server's UIDNEXT at the last sync: every message with a UID below it — and at or
    /// above [`backfill_below`](Self::backfill_below) — has been fetched.
    pub uidnext: u32,
    /// The server's HIGHESTMODSEQ at the last sync (CONDSTORE servers only).
    pub highest_modseq: Option<u64>,
    /// Number of messages in the cache after the last sync (pending commands applied), and
    /// how many of them are unread. While a backfill is pending these cover only the fetched
    /// part of the mailbox.
    pub exists: u32,
    pub unread: u32,
    /// UTC seconds of the last completed sync.
    pub last_sync: i64,
    /// The server's EXISTS when the last sync selected the mailbox. With an unchanged UIDNEXT
    /// it proves nothing was expunged since, so a sync can skip `UID SEARCH ALL`.
    #[serde(default)]
    pub server_exists: u32,
    /// Messages with a UID below this may not have been fetched yet: a first sync fetched only
    /// the newest window and later syncs backfill the rest, newest first. 0 when none are
    /// missing. Whatever is cached below it is still kept current (flags, expunges).
    #[serde(default)]
    pub backfill_below: u32,
}

impl MailboxState {
    /// Whether older messages are still to be fetched.
    pub fn backfill_pending(&self) -> bool {
        self.backfill_below > 0
    }
}

/// The cached LIST of an account's mailboxes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MailboxList {
    pub mailboxes: Vec<CachedMailboxInfo>,
    /// UTC seconds when it was fetched.
    pub fetched: i64,
}

/// [`MailboxInfo`] in a storable form.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CachedMailboxInfo {
    pub name: String,
    pub special_use: Option<String>,
    pub selectable: bool,
}

impl From<&MailboxInfo> for CachedMailboxInfo {
    fn from(m: &MailboxInfo) -> Self {
        CachedMailboxInfo {
            name: m
                .name
                .clone(),
            special_use: m
                .special
                .map(|s| format!("{s:?}")),
            selectable: m.selectable,
        }
    }
}

/// One cached message: its UID with its immutable envelope and mutable flags.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachedMessage {
    pub uid: u32,
    pub envelope: Envelope,
    pub flags: FlagState,
}

/// The cache's storage. Every method is synchronous; the on-disk implementation does no fsync
/// on these writes (the cache is rebuildable). Async callers may make single-record calls (a
/// checkpoint, one message's flags) directly, but run scans (`uids`, `page`, search), bodies
/// and clearing on the blocking pool (`spawn_blocking`). Every write is idempotent.
///
/// `uidv` is the mailbox's UIDVALIDITY; records under another UIDVALIDITY are invisible to
/// every read that takes one.
pub trait CacheTables: Send + Sync {
    // ---- per mailbox ----
    fn mailbox_state(&self, acct: &str, mbox: &str) -> Result<Option<MailboxState>>;
    fn put_mailbox_state(&self, acct: &str, mbox: &str, state: &MailboxState) -> Result<()>;
    /// Every mailbox with a checkpoint, for an account.
    fn mailboxes(&self, acct: &str) -> Result<Vec<String>>;

    // ---- per account ----
    fn mailbox_list(&self, acct: &str) -> Result<Option<MailboxList>>;
    fn put_mailbox_list(&self, acct: &str, list: &MailboxList) -> Result<()>;

    // ---- per message ----
    /// Store a message's envelope and flags (both tables, one atomic write).
    fn put_message(&self, acct: &str, mbox: &str, uidv: u32, msg: &CachedMessage) -> Result<()>;
    fn envelope(&self, acct: &str, mbox: &str, uidv: u32, uid: u32) -> Result<Option<Envelope>>;
    fn flags(&self, acct: &str, mbox: &str, uidv: u32, uid: u32) -> Result<Option<FlagState>>;
    /// Rewrite only the flags record; a no-op if the message is not cached.
    fn put_flags(
        &self,
        acct: &str,
        mbox: &str,
        uidv: u32,
        uid: u32,
        flags: &FlagState,
    ) -> Result<()>;
    fn body(&self, acct: &str, mbox: &str, uidv: u32, uid: u32) -> Result<Option<Vec<u8>>>;
    /// Store a body and its extracted plain text together.
    fn put_body(
        &self,
        acct: &str,
        mbox: &str,
        uidv: u32,
        uid: u32,
        raw: &[u8],
        text: &str,
    ) -> Result<()>;
    fn text(&self, acct: &str, mbox: &str, uidv: u32, uid: u32) -> Result<Option<String>>;
    /// Remove envelope, flags, body and text of each UID, atomically. Missing UIDs are fine.
    fn remove_messages(&self, acct: &str, mbox: &str, uidv: u32, uids: &[u32]) -> Result<()>;

    // ---- scans ----
    /// Every cached UID of the mailbox under `uidv`, ascending.
    fn uids(&self, acct: &str, mbox: &str, uidv: u32) -> Result<Vec<u32>>;
    /// How many cached messages of the mailbox under `uidv` lack `\Seen`. The default reads
    /// each flags record; stores override it with one range scan.
    fn unread_count(&self, acct: &str, mbox: &str, uidv: u32) -> Result<u32> {
        let mut n = 0;
        for uid in self.uids(acct, mbox, uidv)? {
            if !self
                .flags(acct, mbox, uidv, uid)?
                .is_some_and(|f| f.has("\\Seen"))
            {
                n += 1;
            }
        }
        Ok(n)
    }
    /// Up to `limit` messages with UID < `before` (all, if `None`), newest (highest UID)
    /// first.
    fn page(
        &self,
        acct: &str,
        mbox: &str,
        uidv: u32,
        before: Option<u32>,
        limit: usize,
    ) -> Result<Vec<CachedMessage>>;

    // ---- clearing ----
    /// Remove every message record of the mailbox under any UIDVALIDITY other than `keep`
    /// (all of them, if `None`), and its checkpoint too when `keep` is `None`.
    fn clear_mailbox_except(&self, acct: &str, mbox: &str, keep: Option<u32>) -> Result<()>;
    /// Remove everything stored for the account.
    fn clear_account(&self, acct: &str) -> Result<()>;

    // ---- reporting ----
    /// Bytes the store occupies on disk, if it can tell (for `cache_status`). `None` by default.
    fn size_bytes(&self) -> Option<u64> {
        None
    }
}
