//! Mailbox sync (cache plan step 4.1): bring one mailbox's cache up to date with the server.
//!
//! [`sync_mailbox`] follows the plan's order — new mail, flag changes, expunges, replay of the
//! pending commands, and the [`MailboxState`] checkpoint **last**. Every write before the
//! checkpoint is an idempotent put or delete, so a sync cut short (a crash, a dropped
//! connection, a failed write) leaves the old checkpoint, and the next sync redoes the work and
//! ends exactly where an uninterrupted one would have.
//!
//! What the checkpoint promises: every server message with a UID in
//! `backfill_below..uidnext` is cached (or was removed locally by a pending command), its
//! flags are current as of `highest_modseq`, and nothing under another UIDVALIDITY is stored.
//!
//! The cache heals itself: a message of that range missing from the cache — removed by a
//! command's `apply_local` that has since failed or been discarded — is fetched again by the
//! next sync, and replay removes it again while its command is still live. So undoing a
//! command's local effect is just an ordinary sync.
//!
//! New mail is found by diffing `UID SEARCH ALL` — which the expunge pass needs anyway —
//! against the checkpoint, rather than with `UID SEARCH UID n:*`: when `n` is above every UID,
//! `n:*` still matches the highest message (RFC 3501's `*`), and filtering `uid >= uidnext`
//! is the guard either way.

use std::collections::BTreeSet;

use anyhow::{Result, anyhow};
use chrono::Utc;

use super::queue::Queue;
use super::{CacheTables, CachedMailboxInfo, CachedMessage, MailboxList, MailboxState};
use crate::envelope::FlagState;
use crate::imap::MailboxInfo;
use crate::mail_server::{FlagUpdate, MailServer};

#[cfg(test)]
mod tests;

/// Messages per summary FETCH, by default.
pub const DEFAULT_CHUNK: usize = 500;
/// Cached messages per flags FETCH when a sync reads every message's flags (servers without
/// CONDSTORE): the mailbox is read and written back a chunk at a time, never whole.
pub const FLAGS_CHUNK: usize = 5000;

/// How a sync fetches.
#[derive(Debug, Clone, Copy)]
pub struct SyncOptions {
    /// Messages per summary FETCH (and per cache batch). At least 1.
    pub chunk: usize,
    /// On a first sync (no checkpoint for the current UIDVALIDITY), fetch only the newest this
    /// many messages; the rest are left for backfill ([`MailboxState::backfill_below`]).
    /// `None`: fetch everything.
    pub max_initial: Option<usize>,
    /// On later syncs, fetch at most this many not-yet-fetched older messages, newest first,
    /// besides all new mail. `None`: all of them. `Some(0)`: no backfill in this pass.
    pub backfill: Option<usize>,
    /// The time recorded as `last_sync` (UTC seconds), read once per sync.
    pub clock: fn() -> i64,
}

impl Default for SyncOptions {
    fn default() -> Self {
        Self {
            chunk: DEFAULT_CHUNK,
            max_initial: None,
            backfill: None,
            clock: system_clock,
        }
    }
}

fn system_clock() -> i64 {
    Utc::now().timestamp()
}

/// Re-applies the pending commands that touch a mailbox, so a sync never resurrects what the
/// agent just changed (the cache invariant: server state + every pending `apply_local`).
///
/// Called after the server's data is written and before the checkpoint, with the mailbox's
/// current UIDVALIDITY; commands queued against another one are the queue's to fail. Must be
/// idempotent: a sync that fails after it ran runs it again next time.
pub trait Replay {
    fn replay(&self, cache: &dyn CacheTables, acct: &str, mbox: &str, uidv: u32) -> Result<()>;
}

/// No pending commands.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoReplay;

impl Replay for NoReplay {
    fn replay(&self, _: &dyn CacheTables, _: &str, _: &str, _: u32) -> Result<()> {
        Ok(())
    }
}

impl<F> Replay for F
where
    F: Fn(&dyn CacheTables, &str, &str, u32) -> Result<()>,
{
    fn replay(&self, cache: &dyn CacheTables, acct: &str, mbox: &str, uidv: u32) -> Result<()> {
        self(cache, acct, mbox, uidv)
    }
}

/// The command queue as sync's replay hook: [`Queue::replay_mailbox`] fails the commands
/// queued under another UIDVALIDITY, then re-applies the live ones touching the mailbox.
impl Replay for Queue {
    fn replay(&self, cache: &dyn CacheTables, acct: &str, mbox: &str, uidv: u32) -> Result<()> {
        self.replay_mailbox(cache, acct, mbox, uidv)
    }
}

/// What a completed [`sync_mailbox`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncReport {
    /// The checkpoint it wrote.
    pub state: MailboxState,
    /// There was no checkpoint for the server's UIDVALIDITY: the mailbox was fetched from
    /// scratch (up to [`SyncOptions::max_initial`]).
    pub fresh: bool,
    /// The cached UIDVALIDITY it replaced, if the server's had changed. Everything cached
    /// under it is gone, and commands queued against it can no longer apply.
    pub uidvalidity_changed: Option<u32>,
    /// UIDNEXT and EXISTS were unchanged and the cache held as many messages as the server,
    /// so `UID SEARCH ALL` was skipped.
    pub unchanged: bool,
    /// Messages whose summaries were fetched and written: new mail, backfill, and covered
    /// messages missing from the cache (healed; replay may remove them again).
    pub fetched: usize,
    /// Cached messages whose flags record was rewritten.
    pub flags_updated: usize,
    /// Cached messages removed because the server no longer has them.
    pub expunged: usize,
}

/// Sync mailbox `mbox` of account `acct` into `cache`, calling `replay` just before the
/// checkpoint. On error nothing is rolled back — the old checkpoint stays, and the next sync
/// converges.
pub async fn sync_mailbox<S, R>(
    server: &mut S,
    cache: &dyn CacheTables,
    replay: &R,
    acct: &str,
    mbox: &str,
    opts: &SyncOptions,
) -> Result<SyncReport>
where
    S: MailServer,
    R: Replay + Sync + ?Sized,
{
    let condstore = server
        .has_capability("CONDSTORE")
        .await?;
    let sel = server
        .select(mbox, condstore)
        .await?;
    let uidv = sel
        .uid_validity
        .ok_or_else(|| anyhow!("the server reported no UIDVALIDITY for {mbox}"))?;
    let now = (opts.clock)();
    let chunk = opts
        .chunk
        .max(1);

    let cached = cache.mailbox_state(acct, mbox)?;
    let uidvalidity_changed = cached
        .as_ref()
        .filter(|p| p.uidvalidity != uidv)
        .map(|p| p.uidvalidity);
    let prev = cached.filter(|p| p.uidvalidity == uidv);

    let mut report = SyncReport {
        state: MailboxState::default(),
        fresh: prev.is_none(),
        uidvalidity_changed,
        unchanged: false,
        fetched: 0,
        flags_updated: 0,
        expunged: 0,
    };

    // Same UIDNEXT means nothing arrived; with the same EXISTS too, nothing was expunged. If
    // the cache then holds as many messages as the server, none is missing either (a local
    // removal leaves EXISTS alone); with a backfill pending that can't be told without SEARCH.
    report.unchanged = match &prev {
        Some(p)
            if sel.uid_next == Some(p.uidnext)
                && sel.exists == p.server_exists
                && p.backfill_below == 0 =>
        {
            cache
                .uids(acct, mbox, uidv)?
                .iter()
                .filter(|&&u| u < p.uidnext)
                .count()
                == sel.exists as usize
        }
        _ => false,
    };

    let (uidnext, backfill_below) = match &prev {
        Some(p) if report.unchanged => (p.uidnext, p.backfill_below),
        _ => {
            let mut all = server
                .search("ALL")
                .await?;
            all.sort_unstable_by(|a, b| b.cmp(a));
            all.dedup();

            // What to fetch, newest first, and how many of them this pass.
            let (wanted, limit) = match &prev {
                None => (all.clone(), opts.max_initial),
                Some(p) => {
                    // New mail, and covered messages missing from the cache (healing).
                    let cached: BTreeSet<u32> = cache
                        .uids(acct, mbox, uidv)?
                        .into_iter()
                        .collect();
                    let new = all
                        .iter()
                        .copied()
                        .filter(|&u| {
                            u >= p.uidnext || (u >= p.backfill_below && !cached.contains(&u))
                        });
                    let older = all
                        .iter()
                        .copied()
                        .filter(|&u| u < p.backfill_below);
                    let new_count = new
                        .clone()
                        .count();
                    (
                        new.chain(older)
                            .collect::<Vec<u32>>(),
                        opts.backfill
                            .map(|b| new_count.saturating_add(b)),
                    )
                }
            };
            let take = limit.map_or(wanted.len(), |l| l.min(wanted.len()));
            let (fetch, rest) = wanted.split_at(take);
            for uids in fetch.chunks(chunk) {
                for s in server
                    .fetch_summaries(uids)
                    .await?
                {
                    cache.put_message(
                        acct,
                        mbox,
                        uidv,
                        &CachedMessage {
                            uid: s.uid,
                            envelope: s.envelope,
                            flags: s.flags,
                        },
                    )?;
                    report.fetched += 1;
                }
            }

            // Expunges: cached UIDs the server no longer has. A fresh sync also drops what an
            // earlier, interrupted fresh sync left outside this pass's window: it skips the
            // flags pass, so those records would go stale. They come back with the backfill.
            let on_server: BTreeSet<u32> = all
                .iter()
                .copied()
                .collect();
            let fetched: BTreeSet<u32> = fetch
                .iter()
                .copied()
                .collect();
            let mut gone = vec![];
            for u in cache.uids(acct, mbox, uidv)? {
                if !on_server.contains(&u) {
                    report.expunged += 1;
                    gone.push(u);
                } else if prev.is_none() && !fetched.contains(&u) {
                    gone.push(u);
                }
            }
            for uids in gone.chunks(chunk) {
                cache.remove_messages(acct, mbox, uidv, uids)?;
            }

            let fallback = all
                .first()
                .map_or(1, |u| u + 1)
                .max(
                    prev.as_ref()
                        .map_or(1, |p| p.uidnext),
                );
            (
                sel.uid_next
                    .unwrap_or(fallback),
                rest.first()
                    .map_or(0, |u| u + 1),
            )
        }
    };

    // Flag changes. A fresh sync's summaries carry current flags; the checkpoint's MODSEQ was
    // read before them, so anything changed since is picked up next time.
    let highest_modseq = sel
        .highest_modseq
        .filter(|_| condstore);
    if let Some(p) = &prev
        && sel.exists > 0
    {
        let since = p
            .highest_modseq
            .filter(|_| highest_modseq.is_some());
        if let Some(since) = since {
            if Some(since) != highest_modseq {
                let changed = server
                    .fetch_flags(Some(since))
                    .await?;
                report.flags_updated += update_flags(cache, acct, mbox, uidv, changed)?;
            }
        } else {
            // Every cached message's flags, a chunk of UIDs at a time, so neither the request
            // nor the answer holds the whole mailbox.
            for uids in cache
                .uids(acct, mbox, uidv)?
                .chunks(FLAGS_CHUNK)
            {
                let got = server
                    .fetch_flags_of(uids)
                    .await?;
                report.flags_updated += update_flags(cache, acct, mbox, uidv, got)?;
            }
        }
    }

    // Records under any other UIDVALIDITY are stale. Cleared before the checkpoint, so a crash
    // in between leaves the old checkpoint and the next sync clears again.
    if prev.is_none() {
        cache.clear_mailbox_except(acct, mbox, Some(uidv))?;
    }

    replay.replay(cache, acct, mbox, uidv)?;

    let exists = cache
        .uids(acct, mbox, uidv)?
        .len() as u32;
    let unread = cache.unread_count(acct, mbox, uidv)?;
    let state = MailboxState {
        uidvalidity: uidv,
        uidnext,
        highest_modseq,
        exists,
        unread,
        last_sync: now,
        server_exists: sel.exists,
        backfill_below,
    };
    cache.put_mailbox_state(acct, mbox, &state)?;
    report.state = state;
    Ok(report)
}

/// Write the flags of `updates` that differ from the cached ones (of cached messages only).
/// Returns how many were rewritten.
fn update_flags(
    cache: &dyn CacheTables,
    acct: &str,
    mbox: &str,
    uidv: u32,
    updates: Vec<FlagUpdate>,
) -> Result<usize> {
    let mut n = 0;
    for u in updates {
        let Some(old) = cache.flags(acct, mbox, uidv, u.uid)? else {
            continue;
        };
        // FlagUpdate carries no Gmail labels: keep the cached ones.
        let new = FlagState {
            flags: u.flags,
            modseq: u.modseq,
            gmail_labels: old
                .gmail_labels
                .clone(),
        };
        if !same_flags(&old, &new) {
            cache.put_flags(acct, mbox, uidv, u.uid, &new)?;
            n += 1;
        }
    }
    Ok(n)
}

/// Flags compared as sets (servers need not keep their order), MODSEQ exactly.
fn same_flags(a: &FlagState, b: &FlagState) -> bool {
    let set = |f: &FlagState| -> BTreeSet<String> {
        f.flags
            .iter()
            .cloned()
            .collect()
    };
    a.modseq == b.modseq && a.gmail_labels == b.gmail_labels && set(a) == set(b)
}

/// What [`sync_mailbox_list`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MailboxListReport {
    pub list: MailboxList,
    /// Cached mailboxes the server no longer lists, whose records and checkpoints were removed.
    pub removed: Vec<String>,
}

/// Fetch the account's mailbox LIST into the cache, and drop everything cached for mailboxes
/// that no longer exist (deleted or renamed on the server).
pub async fn sync_mailbox_list<S: MailServer>(
    server: &mut S,
    cache: &dyn CacheTables,
    acct: &str,
    opts: &SyncOptions,
) -> Result<MailboxListReport> {
    let infos: Vec<MailboxInfo> = server
        .list_mailboxes()
        .await?;
    let list = MailboxList {
        mailboxes: infos
            .iter()
            .map(CachedMailboxInfo::from)
            .collect(),
        fetched: (opts.clock)(),
    };
    cache.put_mailbox_list(acct, &list)?;
    let same = |a: &str, b: &str| {
        a == b || (a.eq_ignore_ascii_case("INBOX") && b.eq_ignore_ascii_case("INBOX"))
    };
    let mut removed = vec![];
    for mbox in cache.mailboxes(acct)? {
        let listed = infos
            .iter()
            .any(|i| i.selectable && same(&i.name, &mbox));
        if !listed {
            cache.clear_mailbox_except(acct, &mbox, None)?;
            removed.push(mbox);
        }
    }
    Ok(MailboxListReport { list, removed })
}
