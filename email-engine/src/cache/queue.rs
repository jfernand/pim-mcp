//! The command queue (cache plan § 5, step 5.1): the [`Command`] model, durable storage behind
//! [`QueueStore`], each op's idempotent [`apply_local`], and replay.
//!
//! The queue is the source of truth; the cache is a view. The invariant is
//! *cache = server state as of the last sync + every live command's `apply_local`*, kept by
//! write ordering instead of cross-store transactions:
//!
//! - [`Queue::enqueue`] stores the command first (the commit point), then applies it to the
//!   cache. A failure or crash in between is repaired by [`Queue::replay_all`] at startup.
//! - Sync writes server data, then calls [`Queue::replay_mailbox`] before its checkpoint, so a
//!   sync never resurrects what a pending command deleted.
//! - Failed commands are skipped by replay; the mailbox is resynced to undo their effect.

mod apply;
mod command;
mod store;
#[cfg(test)]
mod tests;

use std::sync::{Arc, Mutex};

use anyhow::{Result, bail};

pub use apply::{LocalEffect, apply_local, edit_flags};
pub use command::{Command, CopiedUids, Op, Prepared, State, Target};
pub use store::{MemQueue, QueueStore, Stored};

use super::CacheTables;

/// Error recorded on commands whose mailbox changed UIDVALIDITY under them.
pub(super) fn stale_error(mbox: &str, old: u32, new: u32) -> String {
    format!("UIDVALIDITY of {mbox} changed from {old} to {new}; the UIDs no longer exist")
}

/// The result of [`Queue::enqueue`]: the stored command, and the error from applying it to the
/// cache if that failed. The command is queued either way; a failed local apply is repaired by
/// the next replay.
#[derive(Debug)]
pub struct Enqueued {
    pub command: Command,
    pub local: Result<LocalEffect>,
}

/// The queue facade over a [`QueueStore`]: assigns sequence numbers and keeps the write
/// ordering the cache invariant depends on.
pub struct Queue {
    store: Arc<dyn QueueStore>,
    /// The next `seq` to assign. Held while inserting, so `seq` order is insertion order.
    next: Mutex<u64>,
}

impl Queue {
    /// Open the queue over `store`; numbering continues after the highest `seq` ever handed
    /// out (the store's high-water mark, or the highest stored `seq` if that is higher), so a
    /// `seq` already reported to the agent is never reused.
    pub fn open(store: Arc<dyn QueueStore>) -> Result<Self> {
        let next = store
            .last_seq()?
            .unwrap_or(0)
            .max(store.seq_high_water()?)
            + 1;
        Ok(Queue {
            store,
            next: Mutex::new(next),
        })
    }

    pub fn store(&self) -> &dyn QueueStore {
        &*self.store
    }

    /// Queue `op` for `account`: (1) store the command — durable, the commit point; (2) apply
    /// its local effect to `cache`. If (1) fails, nothing happened and the error is returned.
    /// A failure in (2) does not lose the command: it is reported in [`Enqueued::local`].
    pub fn enqueue(&self, account: &str, op: Op, cache: &dyn CacheTables) -> Result<Enqueued> {
        let command = {
            let mut next = self
                .next
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let command = Command {
                seq: *next,
                account: account.to_owned(),
                created: chrono::Utc::now().timestamp(),
                attempts: 0,
                state: State::Pending,
                not_before: 0,
                prepared: None,
                op,
            };
            // Never reuse a seq, even if a write below fails after writing something.
            *next += 1;
            // The mark goes first: a crash before the insert only skips a seq.
            self.store
                .set_seq_high_water(command.seq)?;
            self.store
                .insert(&command)?;
            command
        };
        let local = apply_local(&command.account, &command.op, cache);
        Ok(Enqueued { command, local })
    }

    /// Commands in `seq` order; only `account`'s if given.
    pub fn list(&self, account: Option<&str>) -> Result<Vec<Stored>> {
        self.store
            .list(account)
    }

    /// Re-apply every live (pending or in-flight) command, in `seq` order, to `cache`. Run at
    /// startup and after the cache is rebuilt. Commands whose mailbox is cached under another
    /// UIDVALIDITY are skipped (not failed: the checkpoint is a view; sync decides).
    pub fn replay_all(&self, cache: &dyn CacheTables) -> Result<()> {
        for s in self
            .store
            .list(None)?
        {
            let c = &s.command;
            if c.state
                .is_live()
            {
                apply_local(&c.account, &c.op, cache)?;
            }
        }
        Ok(())
    }

    /// Re-apply the live commands of `acct` with a local effect on `mbox`, in `seq` order,
    /// under the server's `uidv` — sync's replay hook, called after writing server data and
    /// before the checkpoint. Commands queued under another UIDVALIDITY are marked
    /// [`State::Failed`] instead.
    pub fn replay_mailbox(
        &self,
        cache: &dyn CacheTables,
        acct: &str,
        mbox: &str,
        uidv: u32,
    ) -> Result<()> {
        self.fail_stale(acct, mbox, uidv)?;
        for s in self
            .store
            .list(Some(acct))?
        {
            let c = &s.command;
            if c.state
                .is_live()
                && c.op
                    .affects_locally(mbox)
                && c.op
                    .source()
                    .is_some_and(|(_, v)| v == uidv)
            {
                apply::apply_unchecked(acct, &c.op, cache)?;
            }
        }
        Ok(())
    }

    /// Mark [`State::Failed`] every live command of `acct` naming UIDs of `mbox` under a
    /// UIDVALIDITY other than `new_uidv`. Returns their `seq`s. Uses conditional writes, so a
    /// concurrent worker update is re-read rather than overwritten.
    pub fn fail_stale(&self, acct: &str, mbox: &str, new_uidv: u32) -> Result<Vec<u64>> {
        let mut failed = Vec::new();
        for s in self
            .store
            .list(Some(acct))?
        {
            let mut cur = Some(s);
            while let Some(s) = cur.take() {
                let c = &s.command;
                let Some((m, old)) =
                    c.op.source()
                else {
                    break;
                };
                if m != mbox
                    || old == new_uidv
                    || !c
                        .state
                        .is_live()
                {
                    break;
                }
                let err = stale_error(mbox, old, new_uidv);
                if self.update(c.seq, s.version, |c| c.state = State::Failed { error: err })? {
                    failed.push(c.seq);
                } else {
                    cur = self
                        .store
                        .get(c.seq)?;
                }
            }
        }
        Ok(failed)
    }

    /// Rewrite command `seq` with `f` if its version is still `expected`. `Ok(false)` if it
    /// changed or is gone since it was read.
    pub fn update(&self, seq: u64, expected: u64, f: impl FnOnce(&mut Command)) -> Result<bool> {
        let Some(s) = self
            .store
            .get(seq)?
        else {
            return Ok(false);
        };
        if s.version != expected {
            return Ok(false);
        }
        let mut c = s.command;
        f(&mut c);
        if c.seq != seq {
            bail!("a command update may not change its seq");
        }
        self.store
            .replace(&c, expected)
    }

    /// Compare-and-set the state of command `seq` (read at version `expected`).
    pub fn transition(&self, seq: u64, expected: u64, new: State) -> Result<bool> {
        self.update(seq, expected, |c| c.state = new)
    }

    /// The worker's claim: `Pending` → `InFlight { since: now }` and `attempts += 1`, only if
    /// the command is still pending at version `expected`.
    pub fn claim(&self, seq: u64, expected: u64, now: i64) -> Result<bool> {
        let Some(s) = self
            .store
            .get(seq)?
        else {
            return Ok(false);
        };
        if s.version != expected
            || s.command
                .state
                != State::Pending
        {
            return Ok(false);
        }
        self.update(seq, expected, |c| {
            c.state = State::InFlight { since: now };
            c.attempts += 1;
        })
    }

    /// Remove a confirmed (or discarded) command.
    pub fn remove(&self, seq: u64) -> Result<()> {
        self.store
            .delete(seq)
    }
}
