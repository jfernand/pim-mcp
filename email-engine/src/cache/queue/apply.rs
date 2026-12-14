//! The local effect of each [`Op`] on the cache. Every effect is idempotent — applying an op
//! (or a whole sequence of ops) twice leaves the cache as applying it once — so the cache can
//! always be repaired by replaying the queue.

use anyhow::Result;

use super::Op;
use crate::cache::CacheTables;
use crate::envelope::FlagState;

/// What [`apply_local`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalEffect {
    /// The effect was written (or was already there).
    Applied,
    /// The op has no local effect (`Copy`, `Append`).
    None,
    /// The cached mailbox is under another UIDVALIDITY than the op's: nothing was done. The
    /// command is stale (see [`super::Queue::fail_stale`]).
    UidvalidityMismatch { cached: u32 },
}

/// Apply `op`'s local effect for `acct`, checking it against the UIDVALIDITY of the cached
/// mailbox checkpoint. A mailbox without a checkpoint (never synced, or mid first sync) is
/// treated as matching: its records, if any, are keyed by UIDVALIDITY anyway.
pub fn apply_local(acct: &str, op: &Op, cache: &dyn CacheTables) -> Result<LocalEffect> {
    let Some((mbox, uidv)) = op.source() else {
        return Ok(LocalEffect::None);
    };
    if let Some(state) = cache.mailbox_state(acct, mbox)?
        && state.uidvalidity != uidv
    {
        return Ok(LocalEffect::UidvalidityMismatch {
            cached: state.uidvalidity,
        });
    }
    apply_unchecked(acct, op, cache)
}

/// Apply `op`'s local effect under the op's own UIDVALIDITY, without consulting the
/// checkpoint. For sync, which knows the server's UIDVALIDITY before its checkpoint is written.
pub(super) fn apply_unchecked(acct: &str, op: &Op, cache: &dyn CacheTables) -> Result<LocalEffect> {
    match op {
        Op::SetFlags {
            mailbox,
            uidvalidity,
            uids,
            add,
            remove,
        } => {
            for &uid in uids {
                let Some(old) = cache.flags(acct, mailbox, *uidvalidity, uid)? else {
                    continue;
                };
                let new = edit_flags(&old, add, remove);
                if new != old {
                    cache.put_flags(acct, mailbox, *uidvalidity, uid, &new)?;
                }
            }
            Ok(LocalEffect::Applied)
        }
        Op::Move {
            from: mailbox,
            uidvalidity,
            uids,
            ..
        }
        | Op::Expunge {
            mailbox,
            uidvalidity,
            uids,
        } => {
            cache.remove_messages(acct, mailbox, *uidvalidity, uids)?;
            Ok(LocalEffect::Applied)
        }
        Op::Copy { .. } | Op::Append { .. } => Ok(LocalEffect::None),
    }
}

/// `flags` minus `remove`, plus `add` (case-insensitive; a flag in both ends up set). Existing
/// flags keep their spelling and position — one that is removed and re-added stays put — and
/// missing added flags are appended once, so `edit(edit(f)) == edit(f)` exactly, order
/// included.
pub fn edit_flags(flags: &FlagState, add: &[String], remove: &[String]) -> FlagState {
    let mut out = flags.clone();
    let named = |list: &[String], f: &str| {
        list.iter()
            .any(|x| x.eq_ignore_ascii_case(f))
    };
    out.flags
        .retain(|f| !named(remove, f) || named(add, f));
    for a in add {
        if !out.has(a) {
            out.flags
                .push(a.clone());
        }
    }
    out
}
