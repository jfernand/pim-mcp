//! Mutations through the command queue (cache plan steps 5.3 and 5.4).
//!
//! When the engine has a [`CacheHandle`] with a worker attached ([`Engine::start_worker`]),
//! flag changes, moves, copies, permanent deletes and the Sent copy after a send are not run
//! on the server directly: they become a queued [`Op`], are applied to the cache at once (so
//! listings show them immediately and they survive a restart), and the caller waits up to
//! [`CacheHandle::mutation_wait`] for the worker to confirm them. The answer is a
//! [`Mutation`]: `Done` (the server confirmed it and a read-back agrees), `Failed` (refused
//! permanently; the mailbox is resynced so the cache reverts) or `Queued` (applied locally, not
//! yet confirmed — the worker keeps retrying).
//!
//! Without a cache or worker every operation takes the direct path, as before, and reports
//! `Done`, so callers handle one shape.
//!
//! Not queued (plan, "Not queued"): SMTP sending, mailbox create / delete / rename, account
//! and login operations, Gmail label changes, and drafts.
//!
//! Also here: the queue tools ([`Engine::pending_commands`], [`Engine::retry_command`],
//! [`Engine::discard_command`]), [`Engine::sync_mailbox`], [`Engine::cache_status`], and the
//! startup entry point [`Engine::start_worker`] with its [`EngineHooks`].

use std::sync::{Arc, Weak};
use std::time::Duration;

use anyhow::{Result, anyhow, bail};

use crate::cache::MailboxState;
use crate::cache::queue::{Command, Op, State, apply_local};
use crate::cache::worker::{CommandStatus, Hooks, Worker, WorkerConfig};
use crate::cached::{CacheHandle, Synced, blocking};
use crate::config::Account;
use crate::engine::Engine;
use crate::mail_server::Connector;
use crate::mailboxes::{canonical_mailbox, special_name};

/// How a mutating operation ended, as a tool reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mutation {
    pub status: CommandStatus,
    /// The queued commands' `seq`s (empty on the direct path).
    pub commands: Vec<u64>,
}

impl Mutation {
    /// Run directly on the server, which answered `OK`.
    pub fn direct() -> Self {
        Mutation {
            status: CommandStatus::Done,
            commands: vec![],
        }
    }
}

/// What [`Engine::discard_command`] did.
#[derive(Debug, Clone)]
pub struct Discarded {
    pub command: Command,
    /// Mailboxes resynced to undo the command's local effect.
    pub resynced: Vec<String>,
    /// Mailboxes whose resync failed, with the error; their cache is corrected by the next
    /// sync that succeeds.
    pub errors: Vec<(String, String)>,
}

/// Commands in the queue, by state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QueueDepth {
    pub pending: usize,
    pub in_flight: usize,
    pub failed: usize,
}

impl QueueDepth {
    fn count(&mut self, state: &State) {
        match state {
            State::Pending => self.pending += 1,
            State::InFlight { .. } => self.in_flight += 1,
            State::Failed { .. } => self.failed += 1,
        }
    }
}

/// One account's part of [`CacheStatus`].
#[derive(Debug, Clone)]
pub struct AccountCacheStatus {
    pub account: String,
    /// Every mailbox with a sync checkpoint, by name, with `exists` and `unread` counted from
    /// the cache as it is now rather than as of the last sync.
    pub mailboxes: Vec<(String, MailboxState)>,
    pub queue: QueueDepth,
}

/// What [`Engine::cache_status`] reports.
#[derive(Debug, Clone)]
pub struct CacheStatus {
    pub accounts: Vec<AccountCacheStatus>,
    /// Over the accounts reported.
    pub queue: QueueDepth,
    /// Whether a worker is attached (without one, nothing is queued).
    pub worker: bool,
    /// Store sizes in bytes, when the stores can tell.
    pub cache_bytes: Option<u64>,
    pub queue_bytes: Option<u64>,
}

fn disabled() -> anyhow::Error {
    anyhow!("the local cache is disabled: changes go straight to the server and nothing is queued")
}

impl<C: Connector> Engine<C> {
    fn cache_required(&self) -> Result<&CacheHandle> {
        self.cache_handle()
            .ok_or_else(disabled)
    }

    /// Whether mutating operations go through the queue (a cache with a worker attached).
    pub fn queued_mode(&self) -> bool {
        self.cache_handle()
            .is_some_and(|h| {
                h.worker()
                    .is_some()
            })
    }

    /// Start the command worker for this engine's cache: replay the queue into the cache
    /// (repairing a crash between a command's store and its local apply), attach the worker so
    /// mutating operations are queued from now on, and spawn it on the current tokio runtime.
    /// Its hooks are [`EngineHooks`]. Errors without a cache, or if a worker is already
    /// attached.
    pub fn start_worker(
        self: &Arc<Self>,
        config: WorkerConfig,
    ) -> Result<tokio::task::JoinHandle<()>> {
        let h = self.cache_required()?;
        h.queue
            .replay_all(&*h.tables)?;
        let worker = Worker::new(
            h.queue
                .clone(),
            Some(
                h.tables
                    .clone(),
            ),
            self.clone(),
            EngineHooks::new(self),
            config,
        );
        h.set_worker(worker.handle())?;
        Ok(worker.spawn())
    }

    /// Queue the op `build` makes from `mailbox`'s cached UIDVALIDITY, then wait up to `wait`
    /// for its outcome (`None`: don't wait, report where it stands). `Ok(None)` when not in
    /// queued mode, or when the mailbox has never been synced and cannot be: the caller takes
    /// the direct path.
    pub(crate) async fn enqueue_for(
        &self,
        account: &Account,
        mailbox: &str,
        wait: Option<Duration>,
        build: impl FnOnce(u32) -> Op,
    ) -> Result<Option<Mutation>> {
        let mailbox = canonical_mailbox(mailbox);
        if !self.queued_mode() {
            return Ok(None);
        }
        let Ok(synced) = self
            .ensure_synced(account, mailbox, false)
            .await
        else {
            return Ok(None);
        };
        let op = build(
            synced
                .state
                .uidvalidity,
        );
        self.enqueue_op(account, op, wait)
            .await
            .map(Some)
    }

    /// Queue `op` (applying it to the cache), wake the worker and wait up to `wait` for it.
    /// Requires queued mode.
    pub(crate) async fn enqueue_op(
        &self,
        account: &Account,
        op: Op,
        wait: Option<Duration>,
    ) -> Result<Mutation> {
        let h = self.cache_required()?;
        let worker = h
            .worker()
            .ok_or_else(|| anyhow!("no command worker is running"))?;
        // A failed local apply is repaired by the next replay; the command is queued anyway.
        let (queue, tables, acct) = (
            h.queue
                .clone(),
            h.tables
                .clone(),
            account
                .id
                .clone(),
        );
        // The store write is fsynced: off the async threads.
        let enqueued = blocking(move || queue.enqueue(&acct, op, &*tables)).await?;
        let seq = enqueued
            .command
            .seq;
        worker.notify();
        let status = match wait {
            Some(limit) => {
                worker
                    .wait(seq, limit)
                    .await?
            }
            None => worker.status(seq)?,
        };
        Ok(Mutation {
            status,
            commands: vec![seq],
        })
    }

    /// How long a mutating operation waits for its command.
    pub(crate) fn mutation_wait(&self) -> Option<Duration> {
        self.cache_handle()
            .map(|h| h.mutation_wait)
    }

    /// [`Engine::resolve_mailbox`], falling back to the cached mailbox list when the server
    /// cannot be reached, so a move to "trash" can be queued offline.
    pub(crate) async fn resolve_destination(
        &self,
        account: &Account,
        name: &str,
    ) -> Result<String> {
        let err = match self
            .resolve_mailbox(account, name)
            .await
        {
            Ok(m) => return Ok(m),
            Err(e) => e,
        };
        if let (Some(h), Some(kind)) = (self.cache_handle(), special_name(name))
            && let Ok(Some(list)) = h
                .tables
                .mailbox_list(&account.id)
        {
            let want = format!("{kind:?}");
            if let Some(m) = list
                .mailboxes
                .iter()
                .find(|m| {
                    m.special_use
                        .as_deref()
                        == Some(want.as_str())
                })
            {
                return Ok(m
                    .name
                    .clone());
            }
        }
        Err(err)
    }

    /// Delete the account's queued commands, then everything cached for it — in that order,
    /// so a crash in between never leaves commands whose local effect would be replayed into
    /// a cache that no longer has the account's mailboxes synced.
    pub(crate) fn drop_cached_account(&self, account_id: &str) -> Result<()> {
        let Some(h) = self.cache_handle() else {
            return Ok(());
        };
        for s in h
            .queue
            .list(Some(account_id))?
        {
            h.queue
                .remove(
                    s.command
                        .seq,
                )?;
        }
        h.clear_marks(account_id);
        h.tables
            .clear_account(account_id)
    }

    /// The account `account_id` now reaches a different mail store (see
    /// [`mail_store_changed`]): its queued commands target the old one, so each live one is
    /// marked [`State::Failed`] with an error saying so — kept for the user to retry against
    /// the new server or discard, never silently dropped — and everything cached for it is
    /// cleared. Returns how many commands were failed.
    pub(crate) fn retarget_account(&self, account_id: &str, change: &str) -> Result<usize> {
        let Some(h) = self.cache_handle() else {
            return Ok(0);
        };
        let error = format!(
            "not run: account '{account_id}' was changed ({change}) after this was queued, so \
             it was meant for the old server. retry_command sends it to the new one; \
             discard_command drops it"
        );
        let mut failed = 0;
        for s in h
            .queue
            .list(Some(account_id))?
        {
            let seq = s
                .command
                .seq;
            let mut current = Some(s);
            // The worker may change a command concurrently; re-read and try again.
            for _ in 0..5 {
                let Some(s) = current.take() else {
                    break;
                };
                if !s
                    .command
                    .state
                    .is_live()
                {
                    break;
                }
                if h.queue
                    .update(seq, s.version, |c| {
                        c.state = State::Failed {
                            error: error.clone(),
                        }
                    })?
                {
                    failed += 1;
                    break;
                }
                current = h
                    .queue
                    .store()
                    .get(seq)?;
            }
        }
        // Failed commands are not replayed, so the cleared cache stays clear.
        h.clear_marks(account_id);
        h.tables
            .clear_account(account_id)?;
        Ok(failed)
    }

    // ---- queue and cache tools ----

    /// Queued, in-flight and failed commands in `seq` order; only `account`'s (an account
    /// id) if given. Errors without a cache.
    pub fn pending_commands(&self, account: Option<&str>) -> Result<Vec<Command>> {
        Ok(self
            .cache_required()?
            .queue
            .list(account)?
            .into_iter()
            .map(|s| s.command)
            .collect())
    }

    /// Re-arm failed command `seq`: back to `Pending`, its local effect applied again, the
    /// worker woken; then wait for it like a new mutation. A command that is not failed is
    /// left alone and its current status reported.
    pub async fn retry_command(&self, seq: u64) -> Result<Mutation> {
        let h = self.cache_required()?;
        let worker = h
            .worker()
            .ok_or_else(|| anyhow!("no command worker is running"))?;
        let Some(s) = h
            .queue
            .store()
            .get(seq)?
        else {
            bail!("no command {seq} in the queue (it may already be done or discarded)");
        };
        if matches!(
            s.command
                .state,
            State::Failed { .. }
        ) {
            if !h
                .queue
                .update(seq, s.version, |c| {
                    c.state = State::Pending;
                    c.not_before = 0;
                })?
            {
                bail!("command {seq} changed while being retried; check pending_commands");
            }
            // The resync after the failure undid its local effect; show it again.
            let _ = apply_local(
                &s.command
                    .account,
                &s.command
                    .op,
                &*h.tables,
            );
            worker.notify();
        }
        Ok(Mutation {
            status: worker
                .wait(seq, h.mutation_wait)
                .await?,
            commands: vec![seq],
        })
    }

    /// Drop command `seq` from the queue, then force a sync of every mailbox it touches so
    /// the cache reverts to the server's state (sync restores messages a discarded move or
    /// delete removed locally). If it was already sent, the server may still apply it.
    pub async fn discard_command(&self, seq: u64) -> Result<Discarded> {
        let h = self.cache_required()?;
        let Some(s) = h
            .queue
            .store()
            .get(seq)?
        else {
            bail!("no command {seq} in the queue (it may already be done or discarded)");
        };
        h.queue
            .remove(seq)?;
        let command = s.command;
        let mut resynced = vec![];
        let mut errors = vec![];
        let account = self
            .account(Some(&command.account))
            .await;
        for mbox in command
            .op
            .mailboxes()
        {
            let r = match &account {
                Ok(a) => self
                    .resync_from_server(a, mbox)
                    .await
                    .and_then(|s| match s.stale {
                        Some(e) => Err(anyhow!(e)),
                        None => Ok(()),
                    }),
                Err(e) => Err(anyhow!("{e:#}")),
            };
            match r {
                Ok(()) => resynced.push(mbox.to_owned()),
                Err(e) => errors.push((mbox.to_owned(), format!("{e:#}"))),
            }
        }
        Ok(Discarded {
            command,
            resynced,
            errors,
        })
    }

    /// Sync `mailbox` from the server so the cache drops local effects of commands that
    /// failed or were discarded. Like a forced sync, but every message's flags are re-read:
    /// the checkpoint's HIGHESTMODSEQ is forgotten first, since an undone local flag change
    /// leaves the server's MODSEQ where it was and an incremental flag fetch would miss it.
    pub async fn resync_from_server(&self, account: &Account, mailbox: &str) -> Result<Synced> {
        let mailbox = canonical_mailbox(mailbox);
        let h = self.cache_required()?;
        // Under the account's session lock: a sync running now writes its checkpoint under
        // it too, so this edit is neither lost nor clobbers that checkpoint.
        self.with_account_lock(&account.id, || -> Result<()> {
            if let Some(mut state) = h
                .tables
                .mailbox_state(&account.id, mailbox)?
                && state
                    .highest_modseq
                    .is_some()
            {
                state.highest_modseq = None;
                h.tables
                    .put_mailbox_state(&account.id, mailbox, &state)?;
            }
            Ok(())
        })
        .await?;
        self.ensure_synced(account, mailbox, true)
            .await
    }

    /// Sync `mailbox` now, whatever its age. On failure the previous checkpoint is returned
    /// marked stale (an error if there is none). Errors without a cache.
    pub async fn sync_mailbox(&self, account: &Account, mailbox: &str) -> Result<Synced> {
        self.cache_required()?;
        self.ensure_synced(account, mailbox, true)
            .await
    }

    /// Per account: every synced mailbox's checkpoint (last sync, counts, pending backfill)
    /// and the queue depth by state; store sizes when known. `accounts` are account ids;
    /// `None` reports every configured account. Errors without a cache.
    pub async fn cache_status(&self, accounts: Option<&[String]>) -> Result<CacheStatus> {
        let h = self.cache_required()?;
        let ids: Vec<String> = match accounts {
            Some(a) => a.to_vec(),
            None => self
                .config
                .read()
                .await
                .accounts
                .iter()
                .map(|a| {
                    a.id.clone()
                })
                .collect(),
        };
        let mut out = CacheStatus {
            accounts: vec![],
            queue: QueueDepth::default(),
            worker: h
                .worker()
                .is_some(),
            cache_bytes: h
                .tables
                .size_bytes(),
            queue_bytes: h
                .queue
                .store()
                .size_bytes(),
        };
        for id in ids {
            let mut mailboxes = vec![];
            for m in h
                .tables
                .mailboxes(&id)?
            {
                if let Some(mut state) = h
                    .tables
                    .mailbox_state(&id, &m)?
                {
                    // The checkpoint's counts are as of the last sync; queued and direct
                    // changes since then show in the cache, so count what it holds now.
                    state.exists = h
                        .tables
                        .uids(&id, &m, state.uidvalidity)?
                        .len() as u32;
                    state.unread = h
                        .tables
                        .unread_count(&id, &m, state.uidvalidity)?;
                    mailboxes.push((m, state));
                }
            }
            let mut queue = QueueDepth::default();
            for s in h
                .queue
                .list(Some(&id))?
            {
                queue.count(
                    &s.command
                        .state,
                );
                out.queue
                    .count(
                        &s.command
                            .state,
                    );
            }
            out.accounts
                .push(AccountCacheStatus {
                    account: id,
                    mailboxes,
                    queue,
                });
        }
        Ok(out)
    }
}

/// The worker [`Hooks`] for an engine: a permanent failure resyncs the mailbox in the
/// background with [`Engine::resync_from_server`] (so the cache reverts to the server's
/// state), and a confirmed move, copy or append marks its destination stale
/// ([`CacheHandle::mark_stale`]), so the next read syncs it.
pub struct EngineHooks<C: Connector> {
    engine: Weak<Engine<C>>,
}

impl<C: Connector> EngineHooks<C> {
    pub fn new(engine: &Arc<Engine<C>>) -> Self {
        EngineHooks {
            engine: Arc::downgrade(engine),
        }
    }
}

impl<C: Connector> Hooks for EngineHooks<C> {
    fn resync(&self, account: &str, mailbox: &str) {
        let (Some(engine), Ok(rt)) = (
            self.engine
                .upgrade(),
            tokio::runtime::Handle::try_current(),
        ) else {
            return;
        };
        let (account, mailbox) = (account.to_owned(), canonical_mailbox(mailbox).to_owned());
        rt.spawn(async move {
            if let Ok(a) = engine
                .account(Some(&account))
                .await
            {
                let _ = engine
                    .resync_from_server(&a, &mailbox)
                    .await;
            }
        });
    }

    fn stale(&self, account: &str, mailbox: &str) {
        let Some(engine) = self
            .engine
            .upgrade()
        else {
            return;
        };
        if let Some(h) = engine.cache_handle() {
            h.mark_stale(account, mailbox);
        }
    }
}

/// What about the account changed so that it reaches a different mail store — IMAP host
/// or port, username, or provider — or `None` if it still reaches the same one. (A new
/// authentication method or SMTP setting reaches the same mailboxes.)
pub fn mail_store_changed(old: &Account, new: &Account) -> Option<String> {
    let mut what = vec![];
    if !old
        .imap_host
        .eq_ignore_ascii_case(&new.imap_host)
        || old.imap_port != new.imap_port
    {
        what.push(format!(
            "IMAP server {}:{} -> {}:{}",
            old.imap_host, old.imap_port, new.imap_host, new.imap_port
        ));
    }
    if old.username() != new.username() {
        what.push(format!("username {} -> {}", old.username(), new.username()));
    }
    if old.provider != new.provider {
        what.push(format!("provider {:?} -> {:?}", old.provider, new.provider));
    }
    (!what.is_empty()).then(|| what.join(", "))
}

/// UTC seconds as an RFC 3339 timestamp (for reporting command and sync times); `None` for 0
/// (never) or out of range.
pub fn utc_rfc3339(secs: i64) -> Option<String> {
    if secs == 0 {
        return None;
    }
    chrono::DateTime::from_timestamp(secs, 0)
        .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
}

#[cfg(test)]
mod tests;
