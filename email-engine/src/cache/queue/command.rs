//! [`Command`], its [`State`] and the [`Op`] it carries: the queue table's records, stored as
//! JSON.

use serde::{Deserialize, Serialize};

/// One queued mutation. Keyed by `seq` in the queue store; `seq` order is execution order
/// within an account.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Command {
    pub seq: u64,
    pub account: String,
    /// UTC seconds when it was enqueued.
    pub created: i64,
    /// Execution attempts so far (the worker increments it).
    pub attempts: u32,
    pub state: State,
    /// UTC seconds before which the worker must not retry it (backoff); 0 means now.
    #[serde(default)]
    pub not_before: i64,
    /// What the worker recorded before it first sent the command to the server. Present means
    /// the command may already have reached the server, so the worker verifies before sending
    /// it again (see [`crate::cache::worker`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prepared: Option<Prepared>,
    pub op: Op,
}

/// The worker's record, written before a command is first sent, of what to look for when
/// verifying it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Prepared {
    /// The messages a `Move`, `Copy` or `Append` should make appear in its destination,
    /// identified by Message-ID. Empty for the other ops, and for messages without one.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub targets: Vec<Target>,
    /// What the server's `COPYUID` (UIDPLUS) reported for a `Copy` or `Move` that reached it:
    /// proof of which source messages were copied, and where. Recorded as soon as the answer
    /// arrives — for a `Move` without the MOVE capability, before the source is expunged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub copied: Option<CopiedUids>,
}

/// A `COPYUID`: the destination's UIDVALIDITY, and source → destination UID pairs.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CopiedUids {
    pub uid_validity: u32,
    pub uids: Vec<(u32, u32)>,
}

/// One message expected in a destination mailbox.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Target {
    /// Its UID in the source mailbox (`None` for `Append`).
    pub uid: Option<u32>,
    /// Its Message-ID, without angle brackets.
    pub message_id: String,
    /// How many messages with this Message-ID the destination held before the command was
    /// first sent; the command took effect once there are more.
    pub before: u32,
    /// The source message's INTERNALDATE (UTC seconds) and RFC822.SIZE, which a copy keeps:
    /// they tell this message's copy from an unrelated one with the same Message-ID. 0 when
    /// unknown (`Append`, older records).
    #[serde(default)]
    pub internal_date: i64,
    #[serde(default)]
    pub size: u32,
}

/// Where a command is in its life. A confirmed command is deleted, so there is no `Done`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum State {
    /// Waiting for the worker (first run, or a retry after a transient error).
    Pending,
    /// Claimed by the worker at `since` (UTC seconds). After a crash the outcome is unknown:
    /// the worker verifies before re-running it.
    InFlight { since: i64 },
    /// Permanently failed; replay skips it. Its local effect is undone by resyncing the mailbox.
    Failed { error: String },
}

impl State {
    /// Whether replay applies the command's local effect (pending and in-flight, not failed).
    pub fn is_live(&self) -> bool {
        !matches!(self, State::Failed { .. })
    }
}

/// The mutation itself. UIDs are only meaningful with their mailbox's `uidvalidity`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Op {
    /// Remove `remove`, then add `add` (so a flag in both ends up set). Flags compare
    /// case-insensitively, as IMAP system flags do.
    SetFlags {
        mailbox: String,
        uidvalidity: u32,
        uids: Vec<u32>,
        add: Vec<String>,
        remove: Vec<String>,
    },
    Move {
        from: String,
        uidvalidity: u32,
        uids: Vec<u32>,
        to: String,
    },
    Copy {
        from: String,
        uidvalidity: u32,
        uids: Vec<u32>,
        to: String,
    },
    Expunge {
        mailbox: String,
        uidvalidity: u32,
        uids: Vec<u32>,
    },
    /// Store a whole message (the Sent copy after a send).
    Append {
        mailbox: String,
        flags: Vec<String>,
        raw: Vec<u8>,
    },
}

impl Op {
    /// The mailbox whose UIDs the op names, with the UIDVALIDITY they belong to. `None` for
    /// `Append`, which names no existing message.
    pub fn source(&self) -> Option<(&str, u32)> {
        match self {
            Op::SetFlags {
                mailbox,
                uidvalidity,
                ..
            }
            | Op::Expunge {
                mailbox,
                uidvalidity,
                ..
            } => Some((mailbox, *uidvalidity)),
            Op::Move {
                from, uidvalidity, ..
            }
            | Op::Copy {
                from, uidvalidity, ..
            } => Some((from, *uidvalidity)),
            Op::Append { .. } => None,
        }
    }

    /// The mailbox new messages appear in once the server has run the op (it needs a sync
    /// afterwards): the destination of `Move` / `Copy`, the target of `Append`.
    pub fn destination(&self) -> Option<&str> {
        match self {
            Op::Move { to, .. } | Op::Copy { to, .. } => Some(to),
            Op::Append { mailbox, .. } => Some(mailbox),
            Op::SetFlags { .. } | Op::Expunge { .. } => None,
        }
    }

    /// Every mailbox the op touches: source first, then destination (deduplicated).
    pub fn mailboxes(&self) -> Vec<&str> {
        let mut v: Vec<&str> = self
            .source()
            .map(|(m, _)| m)
            .into_iter()
            .collect();
        if let Some(d) = self.destination()
            && !v.contains(&d)
        {
            v.push(d);
        }
        v
    }

    /// Whether the op has a local effect on `mbox`'s cached records (only its source can).
    pub fn affects_locally(&self, mbox: &str) -> bool {
        match self {
            Op::SetFlags { mailbox, .. } | Op::Expunge { mailbox, .. } => mailbox == mbox,
            Op::Move { from, .. } => from == mbox,
            Op::Copy { .. } | Op::Append { .. } => false,
        }
    }

    /// Short name for messages and listings.
    pub fn kind(&self) -> &'static str {
        match self {
            Op::SetFlags { .. } => "set_flags",
            Op::Move { .. } => "move",
            Op::Copy { .. } => "copy",
            Op::Expunge { .. } => "expunge",
            Op::Append { .. } => "append",
        }
    }
}
