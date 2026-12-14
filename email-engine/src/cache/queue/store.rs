//! [`QueueStore`]: durable storage for commands, and [`MemQueue`], an in-memory one for tests.

use std::collections::BTreeMap;
use std::sync::Mutex;

use anyhow::{Context, Result, bail};

use super::Command;

/// A stored command with its version. Every write of a key gives it a new, higher version
/// (yabiir's per-key versions), so a reader can make its next write conditional on nothing
/// having changed since it read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stored {
    pub version: u64,
    pub command: Command,
}

/// The queue store: the `commands` table, keyed by `seq`. **Every write is durable when it
/// returns** (the on-disk store syncs on put); the queue is the source of truth.
pub trait QueueStore: Send + Sync {
    /// The highest `seq` stored (a reverse scan with limit 1), if any.
    fn last_seq(&self) -> Result<Option<u64>>;
    /// The highest `seq` ever handed out, 0 if none: a single meta record, which survives the
    /// commands themselves being deleted. Seqs are reported to the agent, so one must never be
    /// reused, even after the queue empties and the process restarts.
    fn seq_high_water(&self) -> Result<u64>;
    /// Record `seq` as handed out (durable when it returns). Never lowers the mark.
    fn set_seq_high_water(&self, seq: u64) -> Result<()>;
    /// Store a new command. Fails if its `seq` is already taken (`Cond::Absent`).
    fn insert(&self, cmd: &Command) -> Result<()>;
    fn get(&self, seq: u64) -> Result<Option<Stored>>;
    /// Every command in `seq` order; only `account`'s if given.
    fn list(&self, account: Option<&str>) -> Result<Vec<Stored>>;
    /// Overwrite the command with `cmd.seq` **only if** its version is still `expected`
    /// (`Cond::Version`). `Ok(false)` if it changed or is gone: the caller's view is stale.
    fn replace(&self, cmd: &Command, expected: u64) -> Result<bool>;
    /// Delete a command; deleting a missing one is fine.
    fn delete(&self, seq: u64) -> Result<()>;
    /// Bytes the store occupies on disk, if it can tell (for `cache_status`). `None` by default.
    fn size_bytes(&self) -> Option<u64> {
        None
    }
}

#[derive(Default)]
struct Inner {
    /// seq → (version, JSON): stored encoded, like the real table, so the codec is exercised.
    rows: BTreeMap<u64, (u64, Vec<u8>)>,
    version: u64,
    /// The `seq` high-water mark (the meta record).
    high_water: u64,
    writes_left: Option<usize>,
}

/// An in-memory [`QueueStore`]. Writes can be made to fail, like [`MemCache`](crate::cache::MemCache).
#[derive(Default)]
pub struct MemQueue {
    t: Mutex<Inner>,
}

impl MemQueue {
    pub fn new() -> Self {
        Self::default()
    }

    /// Let `n` more writes succeed, then fail every write after them.
    pub fn fail_writes_after(&self, n: usize) {
        self.lock()
            .writes_left = Some(n);
    }

    /// Stop failing writes.
    pub fn heal(&self) {
        self.lock()
            .writes_left = None;
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.t
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    fn write<R>(&self, f: impl FnOnce(&mut Inner) -> Result<R>) -> Result<R> {
        let mut t = self.lock();
        if let Some(left) = t.writes_left {
            if left == 0 {
                bail!("simulated queue write failure");
            }
            t.writes_left = Some(left - 1);
        }
        f(&mut t)
    }
}

fn decode(seq: u64, version: u64, bytes: &[u8]) -> Result<Stored> {
    Ok(Stored {
        version,
        command: serde_json::from_slice(bytes)
            .with_context(|| format!("decoding command {seq}"))?,
    })
}

impl QueueStore for MemQueue {
    fn last_seq(&self) -> Result<Option<u64>> {
        Ok(self
            .lock()
            .rows
            .keys()
            .next_back()
            .copied())
    }

    fn seq_high_water(&self) -> Result<u64> {
        Ok(self
            .lock()
            .high_water)
    }

    fn set_seq_high_water(&self, seq: u64) -> Result<()> {
        self.write(|t| {
            t.high_water = t
                .high_water
                .max(seq);
            Ok(())
        })
    }

    fn insert(&self, cmd: &Command) -> Result<()> {
        let bytes = serde_json::to_vec(cmd)?;
        self.write(|t| {
            if t.rows
                .contains_key(&cmd.seq)
            {
                bail!("command {} already exists", cmd.seq);
            }
            t.version += 1;
            let v = t.version;
            t.rows
                .insert(cmd.seq, (v, bytes));
            Ok(())
        })
    }

    fn get(&self, seq: u64) -> Result<Option<Stored>> {
        let t = self.lock();
        t.rows
            .get(&seq)
            .map(|(v, b)| decode(seq, *v, b))
            .transpose()
    }

    fn list(&self, account: Option<&str>) -> Result<Vec<Stored>> {
        let t = self.lock();
        let mut out = Vec::new();
        for (seq, (v, b)) in &t.rows {
            let s = decode(*seq, *v, b)?;
            if account.is_none_or(|a| {
                s.command
                    .account
                    == a
            }) {
                out.push(s);
            }
        }
        Ok(out)
    }

    fn replace(&self, cmd: &Command, expected: u64) -> Result<bool> {
        let bytes = serde_json::to_vec(cmd)?;
        self.write(|t| {
            match t
                .rows
                .get(&cmd.seq)
            {
                Some((v, _)) if *v == expected => {}
                _ => return Ok(false),
            }
            t.version += 1;
            let v = t.version;
            t.rows
                .insert(cmd.seq, (v, bytes));
            Ok(true)
        })
    }

    fn delete(&self, seq: u64) -> Result<()> {
        self.write(|t| {
            t.rows
                .remove(&seq);
            Ok(())
        })
    }
}
