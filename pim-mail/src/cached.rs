//! Reads served from the local cache (cache plan step 4.2).
//!
//! When the engine has a [`CacheHandle`] ([`Engine::with_cache`]), listing, searching and
//! reading go through the cache: the mailbox is synced first if its last sync is older than
//! the freshness interval, it is marked stale ([`CacheHandle::mark_stale`]: changed on the
//! server behind the cache's back), or when forced, and the answer comes from the cached
//! tables. If the sync fails but the mailbox was synced before, the cached data is served and
//! marked stale — unless the account is not logged in or its credentials were refused, which
//! is an error. Without a handle every read goes to the server, exactly as before.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use anyhow::{Result, anyhow};

use crate::cache::queue::Queue;
use crate::cache::search::{LocalCriteria, search_mailbox};
use crate::cache::sync::{self, SyncOptions};
use crate::cache::worker::WorkerHandle;
use crate::cache::{CacheTables, CachedMessage, MailboxState};
use crate::config::Account;
use crate::engine::Engine;
use crate::imap::Summary;
use crate::mail_server::{Connector, FlagOp, MailServer};
use crate::mailboxes::canonical_mailbox;
use crate::messages::{
    FetchedMessage, MessagePage, MessageSummary, MessageView, Partial, SearchCriteria, summarize,
};

/// The cache and queue an engine reads through, and (once [`Engine::start_worker`] has run)
/// the worker that mutating operations are queued for.
///
/// Build it with [`CacheHandle::new`] and adjust the public settings as needed.
pub struct CacheHandle {
    pub tables: Arc<dyn CacheTables>,
    pub queue: Arc<Queue>,
    /// A read syncs first if the mailbox's last sync is older than this.
    pub freshness: Duration,
    pub sync: SyncOptions,
    /// How long a mutating operation waits for the server to confirm its command before
    /// reporting it `queued` (default [`MUTATION_WAIT`]).
    pub mutation_wait: Duration,
    worker: OnceLock<WorkerHandle>,
    /// Mailboxes changed on the server behind the cache's back (a direct mutation, a
    /// confirmed move's destination): the next read syncs them whatever their age. Each mark
    /// carries a generation, so a sync that started before the mark does not clear it.
    dirty: Mutex<HashMap<(String, String), u64>>,
    generation: AtomicU64,
}

/// A mailbox's first sync fetches only its newest this many messages, so it fits well
/// inside one call's deadline however large the mailbox is; older ones backfill.
pub const INITIAL_WINDOW: usize = 1000;

/// Older messages fetched per later sync while a backfill is pending (newest first).
pub const BACKFILL_PER_SYNC: usize = 2000;

/// The default [`CacheHandle::mutation_wait`]: 5 s.
pub const MUTATION_WAIT: Duration = Duration::from_secs(5);

/// The default [`CacheHandle::freshness`]: 60 s.
pub const FRESHNESS: Duration = Duration::from_secs(60);

impl CacheHandle {
    /// A handle over `tables` and `queue` with the default freshness (60 s), sync options and
    /// mutation wait (5 s), and no worker yet.
    pub fn new(tables: Arc<dyn CacheTables>, queue: Arc<Queue>) -> Self {
        CacheHandle {
            tables,
            queue,
            freshness: FRESHNESS,
            sync: SyncOptions {
                max_initial: Some(INITIAL_WINDOW),
                backfill: Some(BACKFILL_PER_SYNC),
                ..Default::default()
            },
            mutation_wait: MUTATION_WAIT,
            worker: OnceLock::new(),
            dirty: Mutex::default(),
            generation: AtomicU64::new(0),
        }
    }

    /// Mark `mbox` as changed on the server, so the next read syncs it even if its last sync
    /// is recent. Unlike resetting the checkpoint, this neither races a sync writing its
    /// checkpoint nor makes the mailbox look never synced.
    pub fn mark_stale(&self, acct: &str, mbox: &str) {
        let generation = self
            .generation
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        self.dirty_map()
            .insert(
                (acct.to_owned(), canonical_mailbox(mbox).to_owned()),
                generation,
            );
    }

    /// Whether `mbox` is marked by [`mark_stale`](Self::mark_stale) and awaits a sync.
    pub fn is_marked_stale(&self, acct: &str, mbox: &str) -> bool {
        self.mark_of(acct, mbox)
            .is_some()
    }

    fn dirty_map(&self) -> std::sync::MutexGuard<'_, HashMap<(String, String), u64>> {
        self.dirty
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    fn mark_of(&self, acct: &str, mbox: &str) -> Option<u64> {
        self.dirty_map()
            .get(&(acct.to_owned(), mbox.to_owned()))
            .copied()
    }

    /// Clear the mark of `mbox` after a sync that started when it was `seen`, unless a newer
    /// mark was made since.
    fn clear_mark(&self, acct: &str, mbox: &str, seen: Option<u64>) {
        let Some(seen) = seen else {
            return;
        };
        let mut map = self.dirty_map();
        let key = (acct.to_owned(), mbox.to_owned());
        if map.get(&key) == Some(&seen) {
            map.remove(&key);
        }
    }

    /// Forget every mark of an account (its cache is being cleared).
    pub(crate) fn clear_marks(&self, acct: &str) {
        self.dirty_map()
            .retain(|(a, _), _| a != acct);
    }

    /// The worker commands are queued for, once one is attached. Without it, mutating
    /// operations go straight to the server.
    pub fn worker(&self) -> Option<&WorkerHandle> {
        self.worker
            .get()
    }

    /// Attach the worker (see [`Engine::start_worker`]). Fails if one is already attached.
    pub fn set_worker(&self, worker: WorkerHandle) -> Result<()> {
        self.worker
            .set(worker)
            .map_err(|_| anyhow!("a command worker is already attached"))
    }
}

/// A mailbox's checkpoint after [`Engine::ensure_synced`].
#[derive(Debug, Clone)]
pub struct Synced {
    pub state: MailboxState,
    /// Set when the sync failed and the previous checkpoint's data is being served.
    pub stale: Option<String>,
}

impl<C: Connector> Engine<C> {
    /// Sync `mailbox` if its cache is older than the freshness interval or it is marked stale
    /// ([`CacheHandle::mark_stale`]), or always if `force`. Falls back to the cached data, marked stale, when the sync fails and the
    /// mailbox was synced before — unless it failed because the account is not logged in or
    /// its credentials were refused ([`crate::error::needs_user`]), which is an error. Errors
    /// without a cache.
    pub async fn ensure_synced(
        &self,
        account: &Account,
        mailbox: &str,
        force: bool,
    ) -> Result<Synced> {
        let mailbox = canonical_mailbox(mailbox);
        let h = self
            .cache_handle()
            .ok_or_else(|| anyhow!("the local cache is disabled"))?;
        let cached = h
            .tables
            .mailbox_state(&account.id, mailbox)?;
        let now = (h
            .sync
            .clock)();
        let mark = h.mark_of(&account.id, mailbox);
        if !force
            && mark.is_none()
            && let Some(s) = &cached
            && now.saturating_sub(s.last_sync)
                < h.freshness
                    .as_secs() as i64
        {
            return Ok(Synced {
                state: s.clone(),
                stale: None,
            });
        }
        let tables = h
            .tables
            .clone();
        let queue = h
            .queue
            .clone();
        let mut tries = 0;
        let synced = loop {
            let r = self
                .with_session(account, None, async |s| {
                    sync::sync_mailbox(s, &*tables, &*queue, &account.id, mailbox, &h.sync).await
                })
                .await;
            match r {
                // The connection is gone, but the message is now fetched without the part
                // that failed, so a new session gets past it.
                Err(e)
                    if crate::imap::retry_after_unparsable(&e)
                        && tries < crate::messages::UNPARSABLE_RETRIES =>
                {
                    tracing::warn!("{e:#}; retrying");
                    tries += 1;
                }
                r => break r,
            }
        };
        match (synced, cached) {
            (Ok(report), _) => {
                h.clear_mark(&account.id, mailbox, mark);
                Ok(Synced {
                    state: report.state,
                    stale: None,
                })
            }
            // Not logged in, or the credentials were refused: the user has to act, so say so
            // instead of quietly serving the cache.
            (Err(e), Some(_)) if crate::error::needs_user(&e) => Err(e),
            (Err(e), Some(state)) => Ok(Synced {
                state,
                stale: Some(format!("{e:#}")),
            }),
            (Err(e), None) => Err(e),
        }
    }

    /// Drop everything cached for `mailbox` and the mailboxes under it, after it was deleted or
    /// renamed on the server. Children are recognised by either common hierarchy delimiter.
    /// Failures are logged: the cache is a view, and a later sync of the name finds it gone.
    pub(crate) fn forget_mailbox(&self, account: &Account, mailbox: &str) {
        let Some(h) = self.cache_handle() else {
            return;
        };
        let mailbox = canonical_mailbox(mailbox);
        let cached = match h
            .tables
            .mailboxes(&account.id)
        {
            Ok(m) => m,
            Err(e) => {
                tracing::warn!("listing cached mailboxes of {}: {e:#}", account.id);
                return;
            }
        };
        for m in cached
            .iter()
            .filter(|m| {
                m.as_str() == mailbox
                    || m.strip_prefix(mailbox)
                        .is_some_and(|rest| rest.starts_with(['/', '.']))
            })
        {
            if let Err(e) = h
                .tables
                .clear_mailbox_except(&account.id, m, None)
            {
                tracing::warn!("clearing the cache of {} {m}: {e:#}", account.id);
            }
        }
    }

    /// After changing `mailbox` on the server directly (not through the queue): drop the
    /// `removed` UIDs (expunged there) from the cache and mark the mailbox stale, so the next
    /// read syncs it. Without this a direct delete stays visible — and readable — from the
    /// cache until the freshness interval runs out. A no-op without a cache.
    pub(crate) fn note_direct_change(&self, account: &Account, mailbox: &str, removed: &[u32]) {
        let Some(h) = self.cache_handle() else {
            return;
        };
        let mailbox = canonical_mailbox(mailbox);
        if !removed.is_empty() {
            let r = h
                .tables
                .mailbox_state(&account.id, mailbox)
                .and_then(|s| match s {
                    Some(s) => h
                        .tables
                        .remove_messages(&account.id, mailbox, s.uidvalidity, removed),
                    None => Ok(()),
                });
            if let Err(e) = r {
                tracing::warn!(
                    "removing expunged messages of {} {mailbox} from the cache: {e:#}",
                    account.id
                );
            }
        }
        h.mark_stale(&account.id, mailbox);
    }

    /// A listing from the cache, or `None` when the engine has no cache, or the mailbox is
    /// only partly fetched (a backfill is pending) and the page reaches below what is cached,
    /// in which case the caller asks the server. The newest pages of a large mailbox are
    /// served from the first, windowed sync while older messages backfill.
    pub(crate) async fn cached_list(
        &self,
        account: &Account,
        mailbox: &str,
        unread_only: bool,
        offset: usize,
        limit: usize,
    ) -> Result<Option<MessagePage>> {
        let mailbox = canonical_mailbox(mailbox);
        let Some(h) = self.cache_handle() else {
            return Ok(None);
        };
        let synced = self
            .ensure_synced(account, mailbox, false)
            .await?;
        let (tables, acct, mbox, state) = (
            h.tables
                .clone(),
            account
                .id
                .clone(),
            mailbox.to_owned(),
            synced
                .state
                .clone(),
        );
        let listed = blocking(move || {
            list_local(&*tables, &acct, &mbox, &state, unread_only, offset, limit)
        })
        .await?;
        Ok(listed.map(|(total, messages)| MessagePage {
            total,
            messages,
            stale: synced.stale,
            partial: None,
        }))
    }

    /// A search answered from the cache, or `None` when it has to run on the server: no
    /// cache, criteria the cache cannot evaluate, a pending backfill, or body-text criteria
    /// over messages whose text is not cached while the server is reachable.
    ///
    /// When the server is unreachable, an incomplete local answer is returned marked
    /// [`Partial`].
    pub(crate) async fn cached_search(
        &self,
        account: &Account,
        mailbox: &str,
        criteria: &SearchCriteria,
        limit: usize,
    ) -> Result<Option<MessagePage>> {
        let mailbox = canonical_mailbox(mailbox);
        let Some(h) = self.cache_handle() else {
            return Ok(None);
        };
        let Some(local) = LocalCriteria::new(criteria)? else {
            return Ok(None);
        };
        let synced = self
            .ensure_synced(account, mailbox, false)
            .await?;
        if synced
            .state
            .backfill_pending()
        {
            return Ok(None);
        }
        let (tables, acct, mbox, uidv) = (
            h.tables
                .clone(),
            account
                .id
                .clone(),
            mailbox.to_owned(),
            synced
                .state
                .uidvalidity,
        );
        let (found, messages) = blocking(move || {
            let found = search_mailbox(&*tables, &acct, &mbox, uidv, &local)?;
            let mut messages = vec![];
            for &uid in found
                .uids
                .iter()
                .take(limit)
            {
                let (Some(envelope), Some(flags)) = (
                    tables.envelope(&acct, &mbox, uidv, uid)?,
                    tables.flags(&acct, &mbox, uidv, uid)?,
                ) else {
                    continue;
                };
                messages.push(summary_of(&CachedMessage {
                    uid,
                    envelope,
                    flags,
                }));
            }
            Ok((found, messages))
        })
        .await?;
        let partial = if found.complete() {
            None
        } else if synced
            .stale
            .is_none()
        {
            // The server can answer completely.
            return Ok(None);
        } else {
            Some(Partial {
                searched: found.searched,
                of: found.candidates,
            })
        };
        Ok(Some(MessagePage {
            total: found
                .uids
                .len(),
            messages,
            stale: synced.stale,
            partial,
        }))
    }

    /// Read a message through the cache: the cached body if there is one, otherwise fetched
    /// from the server and stored with its plain text. `None` without a cache.
    ///
    /// Marking it read goes to the server as before, and the cached flags follow.
    pub(crate) async fn cached_fetch(
        &self,
        account: &Account,
        mailbox: &str,
        uid: u32,
        mark_read: bool,
    ) -> Result<Option<FetchedMessage>> {
        let mailbox = canonical_mailbox(mailbox);
        let Some(h) = self.cache_handle() else {
            return Ok(None);
        };
        let synced = self
            .ensure_synced(account, mailbox, false)
            .await?;
        let uidv = synced
            .state
            .uidvalidity;
        let (tables, acct, mbox) = (
            h.tables
                .clone(),
            account
                .id
                .clone(),
            mailbox.to_owned(),
        );
        if !mark_read
            && let Some((raw, flags)) = blocking(move || {
                let Some(raw) = tables.body(&acct, &mbox, uidv, uid)? else {
                    return Ok(None);
                };
                let flags = tables
                    .flags(&acct, &mbox, uidv, uid)?
                    .unwrap_or_default();
                Ok(Some((raw, flags.flags)))
            })
            .await?
        {
            return Ok(Some(FetchedMessage {
                raw,
                flags,
                stale: synced.stale,
            }));
        }
        let (server_uidv, fetched) = self
            .with_session(account, None, async |s| {
                let selected = s
                    .select(mailbox, false)
                    .await
                    .map_err(|e| anyhow!("could not open mailbox '{mailbox}': {e}"))?;
                let (raw, mut flags) = s
                    .fetch_raw(uid)
                    .await?;
                if mark_read {
                    s.store_flags(&[uid], FlagOp::Add, &["\\Seen".into()])
                        .await?;
                    if !flags
                        .iter()
                        .any(|f| f.eq_ignore_ascii_case("\\Seen"))
                    {
                        flags.push("\\Seen".into());
                    }
                }
                Ok((
                    selected.uid_validity,
                    FetchedMessage {
                        raw,
                        flags,
                        stale: None,
                    },
                ))
            })
            .await?;
        // Store only under the UIDVALIDITY the cache knows, and only for a cached message:
        // a UID from another UIDVALIDITY names a different message.
        if server_uidv == Some(uidv) {
            let (tables, queue, acct, mbox) = (
                h.tables
                    .clone(),
                h.queue
                    .clone(),
                account
                    .id
                    .clone(),
                mailbox.to_owned(),
            );
            let (raw, flags) = (
                fetched
                    .raw
                    .clone(),
                fetched
                    .flags
                    .clone(),
            );
            blocking(move || store_fetched(&*tables, &queue, &acct, &mbox, uidv, uid, &raw, flags))
                .await?;
        }
        Ok(Some(fetched))
    }
}

/// Run cache or queue work on the blocking pool: store scans, body reads and writes, and the
/// queue's fsynced writes would otherwise stall the async runtime's threads.
pub(crate) async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| anyhow!("a cache task failed: {e}"))?
}

/// The page `cached_list` serves, as `(total, messages)`; `None` when it has to come from
/// the server (see there).
fn list_local(
    tables: &dyn CacheTables,
    acct: &str,
    mailbox: &str,
    state: &MailboxState,
    unread_only: bool,
    offset: usize,
    limit: usize,
) -> Result<Option<(usize, Vec<MessageSummary>)>> {
    let uidv = state.uidvalidity;
    let summaries = |page: Vec<CachedMessage>| {
        page.iter()
            .map(summary_of)
            .collect::<Vec<_>>()
    };
    if state.backfill_pending() {
        // Every UID at or above backfill_below is cached; the newest pages lie there.
        let below = state.backfill_below;
        let complete = tables
            .uids(acct, mailbox, uidv)?
            .into_iter()
            .filter(|&u| u >= below)
            .count();
        if unread_only || offset.saturating_add(limit) > complete {
            return Ok(None);
        }
        let page: Vec<CachedMessage> = tables
            .page(acct, mailbox, uidv, None, offset + limit)?
            .into_iter()
            .skip(offset)
            .collect();
        return Ok(Some((state.server_exists as usize, summaries(page))));
    }
    if unread_only {
        let unread: Vec<CachedMessage> = tables
            .page(acct, mailbox, uidv, None, usize::MAX)?
            .into_iter()
            .filter(|m| {
                !m.flags
                    .has("\\Seen")
            })
            .collect();
        let total = unread.len();
        let page = unread
            .into_iter()
            .skip(offset)
            .take(limit)
            .collect();
        return Ok(Some((total, summaries(page))));
    }
    let total = tables
        .uids(acct, mailbox, uidv)?
        .len();
    let page = tables
        .page(acct, mailbox, uidv, None, offset.saturating_add(limit))?
        .into_iter()
        .skip(offset)
        .collect();
    Ok(Some((total, summaries(page))))
}

/// Store a message read from the server: its body and text, and its flags when they
/// changed (then re-applying the mailbox's queued commands, whose changes the server's flags
/// predate). Only for a message already cached under `uidv`.
#[allow(clippy::too_many_arguments)]
fn store_fetched(
    tables: &dyn CacheTables,
    queue: &Queue,
    acct: &str,
    mailbox: &str,
    uidv: u32,
    uid: u32,
    raw: &[u8],
    server_flags: Vec<String>,
) -> Result<()> {
    let Some(mut flags) = tables.flags(acct, mailbox, uidv, uid)? else {
        return Ok(());
    };
    let text = MessageView::parse(raw)
        .map(|v| v.text)
        .unwrap_or_default();
    tables.put_body(acct, mailbox, uidv, uid, raw, &text)?;
    if flags.flags != server_flags {
        flags.flags = server_flags;
        tables.put_flags(acct, mailbox, uidv, uid, &flags)?;
        queue.replay_mailbox(tables, acct, mailbox, uidv)?;
    }
    Ok(())
}

fn summary_of(m: &CachedMessage) -> crate::messages::MessageSummary {
    summarize(&Summary {
        uid: m.uid,
        envelope: m
            .envelope
            .clone(),
        flags: m
            .flags
            .clone(),
    })
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;
    use crate::accounts::NewAccount;
    use crate::cache::MemCache;
    use crate::cache::queue::MemQueue;
    use crate::config::{Config, Provider};
    use crate::fake::{Failure, FakeConnector, FakeServer, Op, rfc822};

    thread_local! {
        static NOW: Cell<i64> = const { Cell::new(1_000_000) };
    }

    fn now() -> i64 {
        NOW.with(Cell::get)
    }

    fn advance(secs: i64) {
        NOW.with(|n| n.set(n.get() + secs));
    }

    fn account() -> Account {
        NewAccount {
            email: "me@example.com".into(),
            provider: Some(Provider::Custom),
            imap_host: Some("imap.example.com".into()),
            smtp_host: Some("smtp.example.com".into()),
            ..Default::default()
        }
        .resolve()
        .unwrap()
    }

    struct Setup {
        server: FakeServer,
        engine: Engine<FakeConnector>,
        account: Account,
        cache: Arc<MemCache>,
    }

    fn setup() -> Setup {
        setup_with(SyncOptions {
            clock: now,
            ..Default::default()
        })
    }

    fn setup_with(sync: SyncOptions) -> Setup {
        let server = FakeServer::new();
        for (from, subject, body) in [
            ("Alice <alice@example.com>", "Lunch", "Pizza at noon"),
            ("Bob <bob@example.com>", "Report", "Numbers attached"),
            ("Carol <carol@example.com>", "Party", "Saturday"),
        ] {
            server.add_message("INBOX", rfc822(from, subject, body));
        }
        let account = account();
        let cache = Arc::new(MemCache::new());
        let queue = Arc::new(Queue::open(Arc::new(MemQueue::new())).unwrap());
        let engine = Engine::with_connector(
            Config {
                accounts: vec![account.clone()],
                ..Default::default()
            },
            server.connector(),
        )
        .with_cache({
            let mut h = CacheHandle::new(cache.clone(), queue);
            h.sync = sync;
            h
        });
        Setup {
            server,
            engine,
            account,
            cache,
        }
    }

    fn uids(page: &MessagePage) -> Vec<u32> {
        page.messages
            .iter()
            .map(|m| m.uid)
            .collect()
    }

    #[tokio::test]
    async fn listing_syncs_once_then_serves_from_the_cache() {
        let t = setup();
        let page = t
            .engine
            .list_messages(&t.account, "INBOX", false, 0, 2)
            .await
            .unwrap();
        assert_eq!(uids(&page), vec![3, 2]);
        assert_eq!(page.total, 3);
        assert_eq!(page.messages[0].subject, "Party");
        assert!(
            page.stale
                .is_none()
        );

        t.server
            .clear_calls();
        let next = t
            .engine
            .list_messages(&t.account, "INBOX", false, 2, 2)
            .await
            .unwrap();
        assert_eq!(uids(&next), vec![1]);
        assert_eq!(
            t.server
                .count(Op::Search)
                + t.server
                    .count(Op::FetchSummaries),
            0,
            "fresh: no server reads"
        );
    }

    #[tokio::test]
    async fn deleting_or_renaming_a_mailbox_forgets_its_cache() {
        let t = setup();
        t.server
            .add_mailbox("Work", None)
            .add_mailbox("Work/2026", None)
            .add_mailbox("Workshop", None);
        for m in ["Work", "Work/2026", "Workshop"] {
            t.server
                .add_message(m, rfc822("A <a@example.com>", m, "x"));
            t.engine
                .list_messages(&t.account, m, false, 0, 10)
                .await
                .unwrap();
        }
        let cached = || {
            t.cache
                .mailboxes(
                    &t.account
                        .id,
                )
                .unwrap()
        };
        t.engine
            .rename_mailbox(&t.account, "Work", "Jobs")
            .await
            .unwrap();
        assert_eq!(
            cached(),
            vec!["Workshop".to_string()],
            "Work and its children are gone, Workshop stays"
        );
        t.engine
            .list_messages(&t.account, "INBOX", false, 0, 10)
            .await
            .unwrap();
        t.engine
            .delete_mailbox(&t.account, "Workshop")
            .await
            .unwrap();
        assert_eq!(cached(), vec!["INBOX".to_string()]);
    }

    #[tokio::test]
    async fn newest_pages_come_from_the_window_while_older_ones_backfill() {
        let t = setup_with(SyncOptions {
            clock: now,
            max_initial: Some(2),
            backfill: Some(0),
            ..Default::default()
        });
        let page = t
            .engine
            .list_messages(&t.account, "INBOX", false, 0, 2)
            .await
            .unwrap();
        assert_eq!(uids(&page), vec![3, 2]);
        assert_eq!(page.total, 3, "the server's count, not the window's");
        assert_eq!(
            t.server
                .count(Op::FetchRaw),
            0
        );
        t.server
            .clear_calls();
        let page = t
            .engine
            .list_messages(&t.account, "INBOX", false, 0, 3)
            .await
            .unwrap();
        assert_eq!(
            uids(&page),
            vec![3, 2, 1],
            "past the window: from the server"
        );
        assert_eq!(
            t.server
                .count(Op::Search),
            1
        );
    }

    #[tokio::test]
    async fn a_stale_cache_resyncs_and_sees_new_mail() {
        let t = setup();
        t.engine
            .list_messages(&t.account, "INBOX", false, 0, 10)
            .await
            .unwrap();
        t.server
            .add_message("INBOX", rfc822("Dan <dan@example.com>", "New", "hi"));
        let page = t
            .engine
            .list_messages(&t.account, "INBOX", false, 0, 10)
            .await
            .unwrap();
        assert_eq!(uids(&page), vec![3, 2, 1], "within the freshness interval");
        advance(61);
        let page = t
            .engine
            .list_messages(&t.account, "INBOX", false, 0, 10)
            .await
            .unwrap();
        assert_eq!(uids(&page), vec![4, 3, 2, 1]);
    }

    #[tokio::test]
    async fn unread_only_filters_cached_flags() {
        let t = setup();
        t.engine
            .fetch_message(&t.account, "INBOX", 2, true)
            .await
            .unwrap();
        let page = t
            .engine
            .list_messages(&t.account, "INBOX", true, 0, 10)
            .await
            .unwrap();
        assert_eq!(uids(&page), vec![3, 1]);
        assert_eq!(page.total, 2);
    }

    #[tokio::test]
    async fn a_direct_delete_is_gone_from_the_cache_at_once() {
        let t = setup();
        t.engine
            .fetch_message(&t.account, "INBOX", 2, false)
            .await
            .unwrap();
        t.engine
            .delete_messages(&t.account, "INBOX", &[2])
            .await
            .unwrap();
        let page = t
            .engine
            .list_messages(&t.account, "INBOX", false, 0, 10)
            .await
            .unwrap();
        assert_eq!(uids(&page), vec![3, 1], "within the freshness interval");
        assert!(
            t.engine
                .fetch_message(&t.account, "INBOX", 2, false)
                .await
                .is_err(),
            "its cached body is gone too"
        );
    }

    #[tokio::test]
    async fn a_direct_flag_change_resyncs_and_keeps_the_checkpoint_time() {
        let t = setup();
        t.engine
            .list_messages(&t.account, "INBOX", false, 0, 10)
            .await
            .unwrap();
        t.engine
            .update_flags(&t.account, "INBOX", &[1], &["starred".into()], &[])
            .await
            .unwrap();
        let h = t
            .engine
            .cache_handle()
            .unwrap();
        assert!(
            h.is_marked_stale(
                &t.account
                    .id,
                "INBOX"
            )
        );
        assert_ne!(
            t.cache
                .mailbox_state(
                    &t.account
                        .id,
                    "INBOX"
                )
                .unwrap()
                .unwrap()
                .last_sync,
            0,
            "not reported as never synced"
        );
        let page = t
            .engine
            .list_messages(&t.account, "INBOX", false, 0, 10)
            .await
            .unwrap();
        assert!(page.messages[2].flagged);
        assert!(
            !h.is_marked_stale(
                &t.account
                    .id,
                "INBOX"
            )
        );
    }

    fn with_drafts(t: &Setup) {
        t.server
            .add_mailbox("Drafts", Some(crate::imap::SpecialUse::Drafts));
        t.server
            .add_message(
                "Drafts",
                rfc822("Me <me@example.com>", "Draft one", "first"),
            );
    }

    #[tokio::test]
    async fn a_sent_draft_cannot_be_read_and_sent_again() {
        let t = setup();
        with_drafts(&t);
        // send_draft reads the draft (caching its body), sends it, then removes it.
        let first = t
            .engine
            .fetch_message(&t.account, "Drafts", 1, false)
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&first.raw).contains("Draft one"));
        assert!(
            t.engine
                .remove_sent_draft(&t.account, "Drafts", 1)
                .await
        );
        // A second send_draft of the same UID starts with the same read: it must fail
        // instead of serving the cached body.
        assert!(
            t.engine
                .fetch_message(&t.account, "Drafts", 1, false)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn replacing_a_draft_shows_at_once() {
        let t = setup();
        with_drafts(&t);
        let page = t
            .engine
            .list_messages(&t.account, "Drafts", false, 0, 10)
            .await
            .unwrap();
        assert_eq!(uids(&page), vec![1]);
        t.engine
            .save_draft(
                &t.account,
                &crate::compose::Compose {
                    to: vec!["you@example.com".into()],
                    subject: "Draft two".into(),
                    text: Some("second".into()),
                    ..Default::default()
                },
                Some(1),
            )
            .await
            .unwrap();
        let page = t
            .engine
            .list_messages(&t.account, "Drafts", false, 0, 10)
            .await
            .unwrap();
        assert_eq!(uids(&page), vec![2]);
        assert_eq!(page.messages[0].subject, "Draft two");
    }

    #[tokio::test]
    async fn inbox_in_any_case_is_one_cached_mailbox() {
        let t = setup();
        let page = t
            .engine
            .list_messages(&t.account, "inbox", false, 0, 10)
            .await
            .unwrap();
        assert_eq!(uids(&page), vec![3, 2, 1]);
        t.server
            .clear_calls();
        let page = t
            .engine
            .list_messages(&t.account, "Inbox", false, 0, 10)
            .await
            .unwrap();
        assert_eq!(uids(&page), vec![3, 2, 1]);
        assert_eq!(
            t.server
                .count(Op::Search)
                + t.server
                    .count(Op::FetchSummaries),
            0,
            "served from the INBOX already synced"
        );
        assert_eq!(
            t.cache
                .mailboxes(
                    &t.account
                        .id
                )
                .unwrap(),
            vec!["INBOX".to_string()]
        );
    }

    #[tokio::test]
    async fn an_unreachable_server_serves_the_cache_marked_stale() {
        let t = setup();
        t.engine
            .list_messages(&t.account, "INBOX", false, 0, 10)
            .await
            .unwrap();
        advance(120);
        t.server
            .fail_always(Op::Connect, Failure::Disconnect);
        t.server
            .fail_always(Op::Noop, Failure::Disconnect);
        let page = t
            .engine
            .list_messages(&t.account, "INBOX", false, 0, 10)
            .await
            .unwrap();
        assert_eq!(uids(&page), vec![3, 2, 1]);
        assert!(
            page.stale
                .is_some()
        );
    }

    #[tokio::test]
    async fn refused_credentials_are_an_error_not_stale_data() {
        let t = setup();
        t.engine
            .list_messages(&t.account, "INBOX", false, 0, 10)
            .await
            .unwrap();
        advance(120);
        t.server
            .fail_always(Op::Noop, Failure::Disconnect);
        t.server
            .fail_always(
                Op::Connect,
                Failure::No("[AUTHENTICATIONFAILED] invalid".into()),
            );
        let err = t
            .engine
            .list_messages(&t.account, "INBOX", false, 0, 10)
            .await
            .unwrap_err();
        assert!(crate::error::needs_user(&err), "{err:#}");
        assert!(
            t.engine
                .fetch_message(&t.account, "INBOX", 1, false)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn never_synced_and_unreachable_is_an_error() {
        let t = setup();
        t.server
            .fail_always(Op::Connect, Failure::Disconnect);
        assert!(
            t.engine
                .list_messages(&t.account, "INBOX", false, 0, 10)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn reading_stores_the_body_and_the_second_read_is_local() {
        let t = setup();
        let first = t
            .engine
            .fetch_message(&t.account, "INBOX", 1, false)
            .await
            .unwrap();
        let uidv = t
            .cache
            .mailbox_state(
                &t.account
                    .id,
                "INBOX",
            )
            .unwrap()
            .unwrap()
            .uidvalidity;
        assert!(
            t.cache
                .text(
                    &t.account
                        .id,
                    "INBOX",
                    uidv,
                    1
                )
                .unwrap()
                .unwrap()
                .contains("Pizza")
        );
        t.server
            .clear_calls();
        let second = t
            .engine
            .fetch_message(&t.account, "INBOX", 1, false)
            .await
            .unwrap();
        assert_eq!(first.raw, second.raw);
        assert_eq!(
            t.server
                .count(Op::FetchRaw),
            0
        );
        assert!(
            !t.server
                .flags("INBOX", 1)
                .unwrap()
                .contains(&"\\Seen".to_string()),
            "peek"
        );
    }

    #[tokio::test]
    async fn a_sync_gets_past_a_response_the_parser_rejects() {
        let t = setup();
        t.server
            .fail_next(
                crate::fake::Op::FetchSummaries,
                crate::fake::Failure::Unparsable(2),
            );
        let page = t
            .engine
            .list_messages(&t.account, "INBOX", false, 0, 10)
            .await
            .unwrap();
        assert_eq!(page.total, 3);
        assert!(
            page.stale
                .is_none(),
            "synced, not served stale"
        );
        assert_eq!(
            t.server
                .count(Op::Connect),
            2
        );
    }

    #[tokio::test]
    async fn a_cached_read_while_the_server_is_unreachable_is_marked_stale() {
        let t = setup();
        let fresh = t
            .engine
            .fetch_message(&t.account, "INBOX", 1, false)
            .await
            .unwrap();
        assert!(
            fresh
                .stale
                .is_none()
        );
        advance(120);
        t.server
            .fail_always(Op::Connect, Failure::Disconnect);
        t.server
            .fail_always(Op::Noop, Failure::Disconnect);
        let cached = t
            .engine
            .fetch_message(&t.account, "INBOX", 1, false)
            .await
            .unwrap();
        assert_eq!(cached.raw, fresh.raw);
        assert!(
            cached
                .stale
                .is_some()
        );
    }

    #[tokio::test]
    async fn mark_read_goes_to_the_server_and_updates_cached_flags() {
        let t = setup();
        t.engine
            .fetch_message(&t.account, "INBOX", 1, true)
            .await
            .unwrap();
        assert!(
            t.server
                .flags("INBOX", 1)
                .unwrap()
                .contains(&"\\Seen".to_string())
        );
        let page = t
            .engine
            .list_messages(&t.account, "INBOX", false, 0, 10)
            .await
            .unwrap();
        assert!(!page.messages[2].unread, "uid 1 is now read in the cache");
    }

    #[tokio::test]
    async fn header_search_runs_locally() {
        let t = setup();
        t.engine
            .list_messages(&t.account, "INBOX", false, 0, 10)
            .await
            .unwrap();
        t.server
            .clear_calls();
        let (_, page) = t
            .engine
            .search(
                &t.account,
                "INBOX",
                &SearchCriteria {
                    from: Some("BOB".into()),
                    ..Default::default()
                },
                10,
            )
            .await
            .unwrap();
        assert_eq!(uids(&page), vec![2]);
        assert_eq!(
            t.server
                .count(Op::Search),
            0
        );
    }

    #[tokio::test]
    async fn body_search_uses_the_server_until_every_text_is_cached() {
        let t = setup();
        let crit = SearchCriteria {
            body: Some("saturday".into()),
            ..Default::default()
        };
        t.engine
            .list_messages(&t.account, "INBOX", false, 0, 10)
            .await
            .unwrap();
        t.server
            .clear_calls();
        let (_, page) = t
            .engine
            .search(&t.account, "INBOX", &crit, 10)
            .await
            .unwrap();
        assert_eq!(uids(&page), vec![3]);
        assert_eq!(
            t.server
                .count(Op::Search),
            1,
            "texts not cached: server search"
        );

        for uid in 1..=3 {
            t.engine
                .fetch_message(&t.account, "INBOX", uid, false)
                .await
                .unwrap();
        }
        t.server
            .clear_calls();
        let (_, page) = t
            .engine
            .search(&t.account, "INBOX", &crit, 10)
            .await
            .unwrap();
        assert_eq!(uids(&page), vec![3]);
        assert_eq!(
            t.server
                .count(Op::Search),
            0,
            "every text cached: local"
        );
        assert!(
            page.partial
                .is_none()
        );
    }

    #[tokio::test]
    async fn body_search_offline_is_partial() {
        let t = setup();
        t.engine
            .fetch_message(&t.account, "INBOX", 3, false)
            .await
            .unwrap();
        advance(120);
        t.server
            .fail_always(Op::Connect, Failure::Disconnect);
        t.server
            .fail_always(Op::Noop, Failure::Disconnect);
        let (_, page) = t
            .engine
            .search(
                &t.account,
                "INBOX",
                &SearchCriteria {
                    body: Some("saturday".into()),
                    ..Default::default()
                },
                10,
            )
            .await
            .unwrap();
        assert_eq!(uids(&page), vec![3]);
        assert_eq!(
            page.partial,
            Some(crate::messages::Partial { searched: 1, of: 3 })
        );
        assert!(
            page.stale
                .is_some()
        );
    }

    #[tokio::test]
    async fn gmail_and_raw_criteria_go_to_the_server() {
        let t = setup();
        t.server
            .clear_calls();
        t.engine
            .search(
                &t.account,
                "INBOX",
                &SearchCriteria {
                    raw: Some("ALL".into()),
                    ..Default::default()
                },
                10,
            )
            .await
            .unwrap();
        assert_eq!(
            t.server
                .count(Op::FetchFlags),
            0,
            "no sync for a server-only search"
        );
        assert_eq!(
            t.server
                .count(Op::Search),
            1
        );
    }

    #[tokio::test]
    async fn without_a_cache_nothing_changes() {
        let server = FakeServer::new();
        server.add_message("INBOX", rfc822("A <a@example.com>", "Hi", "x"));
        let a = account();
        let e = Engine::with_connector(
            Config {
                accounts: vec![a.clone()],
                ..Default::default()
            },
            server.connector(),
        );
        assert!(
            e.cache_handle()
                .is_none()
        );
        let page = e
            .list_messages(&a, "INBOX", false, 0, 10)
            .await
            .unwrap();
        assert_eq!(uids(&page), vec![1]);
        assert!(
            e.ensure_synced(&a, "INBOX", false)
                .await
                .is_err()
        );
    }
}
