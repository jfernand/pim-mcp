//! The command worker (cache plan § 5 "Worker" and "Confirmation and verification", step
//! 5.2): runs queued [`Command`]s against the mail server and reports their outcome.
//!
//! [`execute_one`] runs one command:
//!
//! 1. **Claim** it (compare-and-set `Pending` → `InFlight`, `attempts += 1`). A command found
//!    `InFlight` was claimed by a run that never recorded an outcome (a crash or restart): it
//!    goes back to `Pending` and is claimed again.
//! 2. **Select** the mailbox the op names and check its UIDVALIDITY is still the op's; a
//!    mismatch is a permanent failure (the UIDs mean other messages now).
//! 3. **Verify first** if the command may already have reached the server — it has a
//!    [`Prepared`] record, written just before the first send. If the read-back shows it took
//!    effect, it is confirmed **without being sent again**; this is what prevents duplicate
//!    copies and appends after a timeout or a dropped connection. Otherwise only what is still
//!    missing is sent.
//! 4. Otherwise **prepare**: record (durably) what verification will look for — the
//!    Message-IDs a `Move`, `Copy` or `Append` should make appear in the destination, with how
//!    many the destination held beforehand — then **send** it.
//! 5. **Read back** (the plan's verification table) and settle the [`Outcome`].
//!
//! | Op | Read-back |
//! |---|---|
//! | `SetFlags` | the UIDs' flags (a summary fetch) have every added flag and no removed one; UIDs that no longer exist are ignored |
//! | `Expunge` | `UID SEARCH UID {uids}` is empty |
//! | `Move` | `UID SEARCH UID {uids}` in the source is empty, and each recorded Message-ID has arrived in the destination |
//! | `Copy` | each recorded Message-ID whose source message still exists has arrived in the destination |
//! | `Append` | the destination holds one more message with the appended Message-ID |
//!
//! "Arrived" means `UID SEARCH HEADER Message-ID "<id>"` in the destination finds more
//! messages than the recorded count from before the first send, so a destination that already
//! held a copy does not fake a success.
//!
//! **Messages without a Message-ID** cannot be verified. A `Copy` or `Move` of one is trusted
//! to the server's `OK` and, after an unknown outcome, a `Copy` does not send it again (a lost
//! extra copy is harmless; a duplicate is not) while a `Move` does if it is still in the source.
//! An `Append` without one is confirmed on `OK` and, after an unknown outcome, **sent again**:
//! it is the Sent copy, and a duplicate is better than losing it. Mail composed by the engine
//! always carries a Message-ID, so this only matters for raw messages from elsewhere.
//!
//! [`Worker`] runs commands in the background: FIFO per account (a later command waits until
//! the earlier ones of its account are confirmed or failed), accounts in parallel, woken by
//! [`WorkerHandle::notify`] and by backoff deadlines. Every IMAP command it issues has a
//! deadline ([`Timed`]). [`WorkerHandle::wait`] lets a tool wait a few seconds for a command's
//! outcome.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio::sync::{Notify, broadcast};
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout};

use super::CacheTables;
use super::queue::{Op, Prepared, Queue, State, Target, stale_error};
use crate::imap::{self, MailboxInfo, Summary};
use crate::mail_server::{
    Connector, FlagOp, FlagUpdate, MailServer, MailboxStatus, SelectedMailbox, refusal,
};

#[cfg(test)]
mod tests;

/// Default deadline for every IMAP command the worker issues.
pub const COMMAND_TIMEOUT: Duration = Duration::from_secs(30);
/// The longest wait between two attempts of a command.
pub const MAX_BACKOFF_SECS: i64 = 300;

/// Seconds to wait after the `attempts`th failed attempt: 1, 2, 4, … capped at 5 minutes.
pub fn backoff_secs(attempts: u32) -> i64 {
    let exp = attempts
        .saturating_sub(1)
        .min(16);
    (1i64 << exp).min(MAX_BACKOFF_SECS)
}

// ---------------------------------------------------------------------------------------------
// Deadlines
// ---------------------------------------------------------------------------------------------

/// A command got no answer within its deadline. The session is in an unknown state and must
/// be dropped; whether the command took effect is unknown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimedOut {
    pub after: Duration,
}

impl std::fmt::Display for TimedOut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the server did not answer within {}s",
            self.after
                .as_secs()
        )
    }
}

impl std::error::Error for TimedOut {}

async fn within<T>(limit: Duration, fut: impl Future<Output = Result<T>>) -> Result<T> {
    timeout(limit, fut)
        .await
        .map_err(|_| anyhow::Error::new(TimedOut { after: limit }))?
}

/// A [`MailServer`] whose every command fails with [`TimedOut`] if the server does not answer
/// within `limit`. Composite operations built on the trait ([`imap::move_messages`],
/// [`imap::expunge_uids`]) get a deadline per command.
pub struct Timed<S> {
    inner: S,
    limit: Duration,
}

impl<S> Timed<S> {
    pub fn new(inner: S, limit: Duration) -> Self {
        Timed { inner, limit }
    }

    pub fn inner(&self) -> &S {
        &self.inner
    }

    pub fn into_inner(self) -> S {
        self.inner
    }
}

impl<S: MailServer> MailServer for Timed<S> {
    async fn has_capability(&mut self, capability: &str) -> Result<bool> {
        within(
            self.limit,
            self.inner
                .has_capability(capability),
        )
        .await
    }

    async fn noop(&mut self) -> Result<()> {
        within(
            self.limit,
            self.inner
                .noop(),
        )
        .await
    }

    async fn logout(self) {
        let _ = timeout(
            self.limit,
            self.inner
                .logout(),
        )
        .await;
    }

    async fn list_mailboxes(&mut self) -> Result<Vec<MailboxInfo>> {
        within(
            self.limit,
            self.inner
                .list_mailboxes(),
        )
        .await
    }

    async fn status(&mut self, mailbox: &str) -> Result<MailboxStatus> {
        within(
            self.limit,
            self.inner
                .status(mailbox),
        )
        .await
    }

    async fn create_mailbox(&mut self, name: &str) -> Result<()> {
        within(
            self.limit,
            self.inner
                .create_mailbox(name),
        )
        .await
    }

    async fn delete_mailbox(&mut self, name: &str) -> Result<()> {
        within(
            self.limit,
            self.inner
                .delete_mailbox(name),
        )
        .await
    }

    async fn rename_mailbox(&mut self, from: &str, to: &str) -> Result<()> {
        within(
            self.limit,
            self.inner
                .rename_mailbox(from, to),
        )
        .await
    }

    async fn select(&mut self, mailbox: &str, condstore: bool) -> Result<SelectedMailbox> {
        within(
            self.limit,
            self.inner
                .select(mailbox, condstore),
        )
        .await
    }

    async fn search(&mut self, query: &str) -> Result<Vec<u32>> {
        within(
            self.limit,
            self.inner
                .search(query),
        )
        .await
    }

    async fn fetch_summaries(&mut self, uids: &[u32]) -> Result<Vec<Summary>> {
        within(
            self.limit,
            self.inner
                .fetch_summaries(uids),
        )
        .await
    }

    async fn fetch_raw(&mut self, uid: u32) -> Result<(Vec<u8>, Vec<String>)> {
        within(
            self.limit,
            self.inner
                .fetch_raw(uid),
        )
        .await
    }

    async fn fetch_flags(&mut self, changed_since: Option<u64>) -> Result<Vec<FlagUpdate>> {
        within(
            self.limit,
            self.inner
                .fetch_flags(changed_since),
        )
        .await
    }

    async fn store_flags(&mut self, uids: &[u32], op: FlagOp, flags: &[String]) -> Result<()> {
        within(
            self.limit,
            self.inner
                .store_flags(uids, op, flags),
        )
        .await
    }

    async fn store_gmail_labels(
        &mut self,
        uids: &[u32],
        op: FlagOp,
        labels: &[String],
    ) -> Result<()> {
        within(
            self.limit,
            self.inner
                .store_gmail_labels(uids, op, labels),
        )
        .await
    }

    async fn copy_uids(&mut self, uids: &[u32], to: &str) -> Result<()> {
        within(
            self.limit,
            self.inner
                .copy_uids(uids, to),
        )
        .await
    }

    async fn move_uids(&mut self, uids: &[u32], to: &str) -> Result<()> {
        within(
            self.limit,
            self.inner
                .move_uids(uids, to),
        )
        .await
    }

    async fn expunge_selected(&mut self, uids: &[u32]) -> Result<()> {
        within(
            self.limit,
            self.inner
                .expunge_selected(uids),
        )
        .await
    }

    async fn expunge_all(&mut self) -> Result<()> {
        within(
            self.limit,
            self.inner
                .expunge_all(),
        )
        .await
    }

    async fn append(&mut self, mailbox: &str, flags: &[String], raw: &[u8]) -> Result<()> {
        within(
            self.limit,
            self.inner
                .append(mailbox, flags, raw),
        )
        .await
    }
}

// ---------------------------------------------------------------------------------------------
// Hooks and outcomes
// ---------------------------------------------------------------------------------------------

/// What the worker tells the rest of the engine. Called synchronously from the worker task:
/// implementations should only record or spawn work, not run a sync inline.
pub trait Hooks: Send + Sync + 'static {
    /// A command touching `mailbox` failed permanently. Its local effect is still in the
    /// cache (replay now skips it), and the server may hold part of it: resync the mailbox so
    /// the cache reverts to server truth.
    fn resync(&self, account: &str, mailbox: &str);

    /// A confirmed command made new messages appear in `mailbox` (the destination of a
    /// `Move`, `Copy` or `Append`): its cached state is stale until the next sync.
    fn stale(&self, account: &str, mailbox: &str) {
        let _ = (account, mailbox);
    }
}

/// No hooks.
impl Hooks for () {
    fn resync(&self, _: &str, _: &str) {}
}

/// Why a command goes back to the queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryKind {
    /// No answer, a dropped connection or a timeout: the outcome is unknown, and the session
    /// is discarded.
    Transient,
    /// The server answered `OK` but the read-back disagrees (the request was dropped or only
    /// partly applied).
    Unverified,
}

/// What [`execute_one`] did with a command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// The server confirmed it and the read-back agrees (or a verification before a retry
    /// found it already applied): it was removed from the queue.
    Confirmed,
    /// Back to `Pending`, not to be retried before `not_before` (UTC seconds).
    Retry {
        kind: RetryKind,
        error: String,
        not_before: i64,
    },
    /// Permanently failed (a `NO` or `BAD` answer, a UIDVALIDITY change, a missing mailbox):
    /// marked `Failed`, and the [`Hooks::resync`] hook was called for its mailboxes.
    Failed { error: String },
    /// Pending, but its backoff runs until `not_before`; nothing was done.
    NotDue { not_before: i64 },
    /// Nothing to do: the command is gone, already failed, or changed concurrently.
    Skipped,
}

/// Why an attempt did not confirm the command.
enum Fail {
    Permanent(String),
    Transient(String),
    Unverified(String),
    /// The command changed or disappeared under the worker (discarded, say).
    Gone,
    /// The queue store failed.
    Store(anyhow::Error),
}

type Step<T> = std::result::Result<T, Fail>;

/// Sort a server error into permanent (refused) or transient (no usable answer).
fn classify(e: anyhow::Error) -> Fail {
    let text = format!("{e:#}");
    if refusal(&e).is_some() {
        Fail::Permanent(text)
    } else {
        Fail::Transient(text)
    }
}

trait IntoStep<T> {
    fn step(self) -> Step<T>;
}

impl<T> IntoStep<T> for Result<T> {
    fn step(self) -> Step<T> {
        self.map_err(classify)
    }
}

fn store<T>(r: Result<T>) -> Step<T> {
    r.map_err(Fail::Store)
}

// ---------------------------------------------------------------------------------------------
// One command
// ---------------------------------------------------------------------------------------------

/// The command being run, with the version of its last write (for compare-and-set).
struct Run<'q> {
    queue: &'q Queue,
    seq: u64,
    version: u64,
    account: String,
    op: Op,
    attempts: u32,
    prepared: Option<Prepared>,
}

impl Run<'_> {
    /// Rewrite the command if it is unchanged since our last write; [`Fail::Gone`] otherwise.
    fn update(&mut self, f: impl FnOnce(&mut super::queue::Command)) -> Step<()> {
        if !store(
            self.queue
                .update(self.seq, self.version, f),
        )? {
            return Err(Fail::Gone);
        }
        let s = store(
            self.queue
                .store()
                .get(self.seq),
        )?
        .ok_or(Fail::Gone)?;
        self.version = s.version;
        Ok(())
    }
}

/// Run command `seq` once against `server` (see the module documentation). `now` is the
/// current time in UTC seconds; `cache` supplies Message-IDs of source messages when it has
/// them. `Err` only if the queue store fails.
///
/// After a [`RetryKind::Transient`] outcome the session is in an unknown state: discard it.
pub async fn execute_one<S: MailServer>(
    server: &mut S,
    queue: &Queue,
    cache: Option<&dyn CacheTables>,
    hooks: &dyn Hooks,
    seq: u64,
    now: i64,
) -> Result<Outcome> {
    let Some(mut cur) = queue
        .store()
        .get(seq)?
    else {
        return Ok(Outcome::Skipped);
    };
    match cur
        .command
        .state
    {
        State::Failed { .. } => return Ok(Outcome::Skipped),
        State::InFlight { .. } => {
            // Claimed by a run that recorded no outcome (a crash or restart). Its `prepared`
            // record, if any, makes this run verify before sending again.
            if !queue.transition(seq, cur.version, State::Pending)? {
                return Ok(Outcome::Skipped);
            }
            let Some(s) = queue
                .store()
                .get(seq)?
            else {
                return Ok(Outcome::Skipped);
            };
            cur = s;
        }
        State::Pending => {}
    }
    if cur
        .command
        .not_before
        > now
    {
        return Ok(Outcome::NotDue {
            not_before: cur
                .command
                .not_before,
        });
    }
    if !queue.claim(seq, cur.version, now)? {
        return Ok(Outcome::Skipped);
    }
    let Some(cur) = queue
        .store()
        .get(seq)?
    else {
        return Ok(Outcome::Skipped);
    };
    let c = cur.command;
    let mut run = Run {
        queue,
        seq,
        version: cur.version,
        account: c.account,
        op: c.op,
        attempts: c.attempts,
        prepared: c.prepared,
    };
    let result = attempt(server, &mut run, cache).await;
    finish(run, result, hooks, now)
}

/// Record the attempt's result in the queue and call the hooks.
fn finish(mut run: Run<'_>, result: Step<()>, hooks: &dyn Hooks, now: i64) -> Result<Outcome> {
    let (kind, error) = match result {
        Ok(()) => {
            run.queue
                .remove(run.seq)?;
            if let Some(dest) = run
                .op
                .destination()
            {
                hooks.stale(&run.account, dest);
            }
            return Ok(Outcome::Confirmed);
        }
        Err(Fail::Gone) => return Ok(Outcome::Skipped),
        Err(Fail::Store(e)) => return Err(e),
        Err(Fail::Permanent(error)) => {
            let failed = State::Failed {
                error: error.clone(),
            };
            match run.update(|c| c.state = failed) {
                Ok(()) => {}
                Err(Fail::Store(e)) => return Err(e),
                Err(_) => return Ok(Outcome::Skipped),
            }
            for mbox in run
                .op
                .mailboxes()
            {
                hooks.resync(&run.account, mbox);
            }
            return Ok(Outcome::Failed { error });
        }
        Err(Fail::Transient(e)) => (RetryKind::Transient, e),
        Err(Fail::Unverified(e)) => (RetryKind::Unverified, e),
    };
    let not_before = now + backoff_secs(run.attempts);
    match run.update(|c| {
        c.state = State::Pending;
        c.not_before = not_before;
    }) {
        Ok(()) => Ok(Outcome::Retry {
            kind,
            error,
            not_before,
        }),
        Err(Fail::Store(e)) => Err(e),
        Err(_) => Ok(Outcome::Skipped),
    }
}

/// One attempt: gate on UIDVALIDITY, verify first or prepare, send, read back.
async fn attempt<S: MailServer>(
    server: &mut S,
    run: &mut Run<'_>,
    cache: Option<&dyn CacheTables>,
) -> Step<()> {
    let op = run
        .op
        .clone();
    if let Some((mbox, uidv)) = op.source() {
        select_checked(server, mbox, uidv).await?;
    }
    let resend = match run
        .prepared
        .clone()
    {
        Some(p) => match verify(server, &op, &p, false).await? {
            Check::Done => return Ok(()),
            Check::Resend(r) => Some(r),
        },
        None => {
            let p = prepare(server, &op, &run.account, cache).await?;
            let rec = p.clone();
            run.update(|c| c.prepared = Some(rec))?;
            run.prepared = Some(p);
            None
        }
    };
    send(server, &op, resend).await?;
    let p = run
        .prepared
        .clone()
        .unwrap_or_default();
    match verify(server, &op, &p, true).await? {
        Check::Done => Ok(()),
        Check::Resend(_) => Err(Fail::Unverified(format!(
            "the server accepted the {} but reading it back shows it did not take effect",
            op.kind()
        ))),
    }
}

/// What a read-back found still to do.
enum Check {
    Done,
    Resend(Resend),
}

/// The part of a command to send again.
enum Resend {
    /// `SetFlags`, `Expunge`, `Copy`: these UIDs only.
    Uids(Vec<u32>),
    /// `Move`: move `again`; flag `\Deleted` and expunge `delete`, which already arrived in
    /// the destination (a fallback move interrupted between copy and expunge).
    Move { again: Vec<u32>, delete: Vec<u32> },
    /// `Append`: the whole message.
    All,
}

/// SELECT `mbox` and check it is still under `uidv`.
async fn select_checked<S: MailServer>(server: &mut S, mbox: &str, uidv: u32) -> Step<()> {
    let m = server
        .select(mbox, false)
        .await
        .step()?;
    match m.uid_validity {
        Some(v) if v != uidv => Err(Fail::Permanent(stale_error(mbox, uidv, v))),
        _ => Ok(()),
    }
}

/// SELECT a destination mailbox (no UIDVALIDITY to check; a missing one is `NO`).
async fn select_dest<S: MailServer>(server: &mut S, mbox: &str) -> Step<()> {
    server
        .select(mbox, false)
        .await
        .step()?;
    Ok(())
}

/// Which of `uids` exist in the selected mailbox, ascending.
async fn present<S: MailServer>(server: &mut S, uids: &[u32]) -> Step<Vec<u32>> {
    if uids.is_empty() {
        return Ok(vec![]);
    }
    let mut found = server
        .search(&format!("UID {}", imap::uid_set(uids)))
        .await
        .step()?;
    found.retain(|u| uids.contains(u));
    found.sort_unstable();
    Ok(found)
}

/// How many messages in the selected mailbox carry Message-ID `id`.
async fn count_id<S: MailServer>(server: &mut S, id: &str) -> Step<u32> {
    let q = imap::quote(&format!("<{id}>")).map_err(|e| Fail::Permanent(format!("{e:#}")))?;
    Ok(server
        .search(&format!("HEADER Message-ID {q}"))
        .await
        .step()?
        .len() as u32)
}

/// Count each distinct Message-ID of `targets` in the selected mailbox.
async fn count_ids<S: MailServer>(
    server: &mut S,
    targets: &[Target],
) -> Step<BTreeMap<String, u32>> {
    let mut counts = BTreeMap::new();
    for t in targets {
        if !counts.contains_key(&t.message_id) {
            let n = count_id(server, &t.message_id).await?;
            counts.insert(
                t.message_id
                    .clone(),
                n,
            );
        }
    }
    Ok(counts)
}

/// Whether every message expected under each Message-ID has arrived: the destination holds
/// at least as many more as there are targets with that id.
fn arrived(targets: &[Target], counts: &BTreeMap<String, u32>) -> HashSet<String> {
    let mut want: BTreeMap<&str, (u32, u32)> = BTreeMap::new();
    for t in targets {
        let e = want
            .entry(&t.message_id)
            .or_insert((t.before, 0));
        e.1 += 1;
    }
    want.into_iter()
        .filter(|(id, (before, n))| {
            counts
                .get(*id)
                .is_some_and(|c| *c >= before + n)
        })
        .map(|(id, _)| id.to_owned())
        .collect()
}

/// The Message-ID of a raw message, without angle brackets.
fn message_id_of(raw: &[u8]) -> Option<String> {
    let m = mail_parser::MessageParser::default().parse(raw)?;
    let id = m
        .message_id()?
        .trim()
        .trim_start_matches('<')
        .trim_end_matches('>');
    (!id.is_empty()).then(|| id.to_owned())
}

/// `remove` minus anything also in `add` (a flag in both ends up set), and `add` minus
/// `\Recent` (which only the server sets).
fn flag_edits(add: &[String], remove: &[String]) -> (Vec<String>, Vec<String>) {
    let add: Vec<String> = add
        .iter()
        .filter(|f| !f.eq_ignore_ascii_case("\\Recent"))
        .cloned()
        .collect();
    let remove = remove
        .iter()
        .filter(|r| {
            !add.iter()
                .any(|a| a.eq_ignore_ascii_case(r))
        })
        .cloned()
        .collect();
    (add, remove)
}

/// Before the first send: what verification will look for. The source mailbox is selected.
async fn prepare<S: MailServer>(
    server: &mut S,
    op: &Op,
    account: &str,
    cache: Option<&dyn CacheTables>,
) -> Step<Prepared> {
    match op {
        Op::SetFlags { .. } | Op::Expunge { .. } => Ok(Prepared::default()),
        Op::Move {
            from,
            uidvalidity,
            uids,
            to,
        }
        | Op::Copy {
            from,
            uidvalidity,
            uids,
            to,
        } => {
            let existing = present(server, uids).await?;
            let mut ids: Vec<(u32, String)> = Vec::new();
            let mut unknown = Vec::new();
            for &uid in &existing {
                let cached = cache.and_then(|c| {
                    c.envelope(account, from, *uidvalidity, uid)
                        .ok()
                        .flatten()
                });
                match cached {
                    Some(env) => {
                        if let Some(id) = env.message_id {
                            ids.push((uid, id));
                        }
                    }
                    None => unknown.push(uid),
                }
            }
            if !unknown.is_empty() {
                for s in server
                    .fetch_summaries(&unknown)
                    .await
                    .step()?
                {
                    if let Some(id) = s
                        .envelope
                        .message_id
                    {
                        ids.push((s.uid, id));
                    }
                }
            }
            ids.sort();
            let mut targets: Vec<Target> = ids
                .into_iter()
                .map(|(uid, message_id)| Target {
                    uid: Some(uid),
                    message_id,
                    before: 0,
                })
                .collect();
            select_dest(server, to).await?;
            let counts = count_ids(server, &targets).await?;
            for t in &mut targets {
                t.before = counts[&t.message_id];
            }
            Ok(Prepared { targets })
        }
        Op::Append { mailbox, raw, .. } => {
            let Some(message_id) = message_id_of(raw) else {
                return Ok(Prepared::default());
            };
            select_dest(server, mailbox).await?;
            let before = count_id(server, &message_id).await?;
            Ok(Prepared {
                targets: vec![Target {
                    uid: None,
                    message_id,
                    before,
                }],
            })
        }
    }
}

/// Read back whether `op` has taken effect. `after_send` is true right after the server
/// answered `OK` to it (which is all an unverifiable `Append` can go by).
async fn verify<S: MailServer>(
    server: &mut S,
    op: &Op,
    prepared: &Prepared,
    after_send: bool,
) -> Step<Check> {
    let targets = &prepared.targets;
    match op {
        Op::SetFlags {
            mailbox,
            uidvalidity,
            uids,
            add,
            remove,
        } => {
            select_checked(server, mailbox, *uidvalidity).await?;
            let (add, remove) = flag_edits(add, remove);
            let mut wrong: Vec<u32> = server
                .fetch_summaries(uids)
                .await
                .step()?
                .into_iter()
                .filter(|s| {
                    !add.iter()
                        .all(|f| {
                            s.flags
                                .has(f)
                        })
                        || remove
                            .iter()
                            .any(|f| {
                                s.flags
                                    .has(f)
                            })
                })
                .map(|s| s.uid)
                .collect();
            wrong.sort_unstable();
            Ok(if wrong.is_empty() {
                Check::Done
            } else {
                Check::Resend(Resend::Uids(wrong))
            })
        }
        Op::Expunge {
            mailbox,
            uidvalidity,
            uids,
        } => {
            select_checked(server, mailbox, *uidvalidity).await?;
            let left = present(server, uids).await?;
            Ok(if left.is_empty() {
                Check::Done
            } else {
                Check::Resend(Resend::Uids(left))
            })
        }
        Op::Move {
            from,
            uidvalidity,
            uids,
            to,
        } => {
            select_checked(server, from, *uidvalidity).await?;
            let left = present(server, uids).await?;
            select_dest(server, to).await?;
            let counts = count_ids(server, targets).await?;
            let arrived = arrived(targets, &counts);
            let has_arrived = |t: &Target| arrived.contains(&t.message_id);
            if left.is_empty() {
                let lost = targets
                    .iter()
                    .filter(|t| !has_arrived(t))
                    .count();
                if lost > 0 {
                    return Err(Fail::Permanent(format!(
                        "{lost} message(s) left {from} but are not in {to}"
                    )));
                }
                return Ok(Check::Done);
            }
            let delete: Vec<u32> = targets
                .iter()
                .filter(|t| has_arrived(t))
                .filter_map(|t| t.uid)
                .filter(|u| left.contains(u))
                .collect();
            let again = left
                .into_iter()
                .filter(|u| !delete.contains(u))
                .collect();
            Ok(Check::Resend(Resend::Move { again, delete }))
        }
        Op::Copy {
            from,
            uidvalidity,
            uids,
            to,
        } => {
            select_checked(server, from, *uidvalidity).await?;
            let still = present(server, uids).await?;
            select_dest(server, to).await?;
            let counts = count_ids(server, targets).await?;
            let arrived = arrived(targets, &counts);
            let mut missing: Vec<u32> = targets
                .iter()
                .filter(|t| !arrived.contains(&t.message_id))
                .filter_map(|t| t.uid)
                .filter(|u| still.contains(u))
                .collect();
            missing.sort_unstable();
            missing.dedup();
            Ok(if missing.is_empty() {
                Check::Done
            } else {
                Check::Resend(Resend::Uids(missing))
            })
        }
        Op::Append { mailbox, .. } => {
            if targets.is_empty() {
                return Ok(if after_send {
                    Check::Done
                } else {
                    Check::Resend(Resend::All)
                });
            }
            select_dest(server, mailbox).await?;
            let counts = count_ids(server, targets).await?;
            Ok(if arrived(targets, &counts).len() == counts.len() {
                Check::Done
            } else {
                Check::Resend(Resend::All)
            })
        }
    }
}

/// Send `op` (all of it, or only `resend`'s part) to the server.
async fn send<S: MailServer>(server: &mut S, op: &Op, resend: Option<Resend>) -> Step<()> {
    let only = |all: &[u32], resend: Option<Resend>| match resend {
        Some(Resend::Uids(u)) => u,
        _ => all.to_vec(),
    };
    match op {
        Op::SetFlags {
            mailbox,
            uidvalidity,
            uids,
            add,
            remove,
        } => {
            select_checked(server, mailbox, *uidvalidity).await?;
            let uids = only(uids, resend);
            let (add, remove) = flag_edits(add, remove);
            server
                .store_flags(&uids, FlagOp::Remove, &remove)
                .await
                .step()?;
            server
                .store_flags(&uids, FlagOp::Add, &add)
                .await
                .step()
        }
        Op::Expunge {
            mailbox,
            uidvalidity,
            uids,
        } => {
            select_checked(server, mailbox, *uidvalidity).await?;
            delete(server, &only(uids, resend)).await
        }
        Op::Move {
            from,
            uidvalidity,
            uids,
            to,
        } => {
            select_checked(server, from, *uidvalidity).await?;
            let (again, gone) = match resend {
                Some(Resend::Move { again, delete }) => (again, delete),
                _ => (uids.clone(), vec![]),
            };
            if !again.is_empty() {
                imap::move_messages(server, &again, to)
                    .await
                    .step()?;
            }
            delete(server, &gone).await
        }
        Op::Copy {
            from,
            uidvalidity,
            uids,
            to,
        } => {
            select_checked(server, from, *uidvalidity).await?;
            let uids = only(uids, resend);
            if uids.is_empty() {
                return Ok(());
            }
            server
                .copy_uids(&uids, to)
                .await
                .step()
        }
        Op::Append {
            mailbox,
            flags,
            raw,
        } => server
            .append(mailbox, flags, raw)
            .await
            .step(),
    }
}

/// Flag `uids` `\Deleted` and expunge exactly them.
async fn delete<S: MailServer>(server: &mut S, uids: &[u32]) -> Step<()> {
    if uids.is_empty() {
        return Ok(());
    }
    server
        .store_flags(uids, FlagOp::Add, &["\\Deleted".into()])
        .await
        .step()?;
    imap::expunge_uids(server, uids)
        .await
        .step()
}

// ---------------------------------------------------------------------------------------------
// The worker task
// ---------------------------------------------------------------------------------------------

/// Opens sessions for the worker, by account id. The worker keeps its own session per account
/// (separate from the tools' pool), so a stalled command never blocks a tool.
pub trait Sessions: Send + Sync + 'static {
    type Server: MailServer;

    fn open(&self, account: &str) -> impl Future<Output = Result<Self::Server>> + Send;
}

/// Sessions on the engine's configured accounts, with their stored credentials.
impl<C: Connector> Sessions for crate::Engine<C> {
    type Server = C::Server;

    async fn open(&self, account: &str) -> Result<C::Server> {
        let acct = self
            .account(Some(account))
            .await?;
        self.connector()
            .connect(&acct, self.credential(&acct))
            .await
    }
}

/// Worker settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerConfig {
    /// Deadline for every IMAP command, and for opening a session.
    pub command_timeout: Duration,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        WorkerConfig {
            command_timeout: COMMAND_TIMEOUT,
        }
    }
}

/// A command's outcome as a tool reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandStatus {
    /// Confirmed by the server and read back. (A command no longer in the queue counts as
    /// done: confirmed commands are deleted.)
    Done,
    /// Permanently failed, with the reason.
    Failed { error: String },
    /// Applied locally, not yet confirmed; the worker keeps retrying.
    Queued,
}

/// One outcome of [`execute_one`] as the worker ran it (not `NotDue` or `Skipped`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    pub seq: u64,
    pub account: String,
    pub outcome: Outcome,
}

/// The tools' side of the worker: wake it after an enqueue, and wait for outcomes. Cheap to
/// clone, and not generic over the session type.
#[derive(Clone)]
pub struct WorkerHandle {
    queue: Arc<Queue>,
    wake: Arc<Notify>,
    events: broadcast::Sender<Event>,
}

impl WorkerHandle {
    /// Wake the worker: a command was enqueued (or re-armed).
    pub fn notify(&self) {
        self.wake
            .notify_one();
    }

    /// Every outcome from now on, as the worker produces it.
    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.events
            .subscribe()
    }

    /// Where command `seq` stands now, from the queue.
    pub fn status(&self, seq: u64) -> Result<CommandStatus> {
        Ok(
            match self
                .queue
                .store()
                .get(seq)?
            {
                None => CommandStatus::Done,
                Some(s) => match s
                    .command
                    .state
                {
                    State::Failed { error } => CommandStatus::Failed { error },
                    State::Pending | State::InFlight { .. } => CommandStatus::Queued,
                },
            },
        )
    }

    /// Wait up to `limit` for command `seq` to be confirmed or to fail; `Queued` if it is
    /// still neither by then.
    pub async fn wait(&self, seq: u64, limit: Duration) -> Result<CommandStatus> {
        // Subscribe before looking, so an outcome between the two is not missed.
        let mut rx = self.subscribe();
        let now = self.status(seq)?;
        if now != CommandStatus::Queued {
            return Ok(now);
        }
        let waited = timeout(limit, async {
            loop {
                match rx
                    .recv()
                    .await
                {
                    Ok(e) if e.seq == seq => match e.outcome {
                        Outcome::Confirmed => return Ok(CommandStatus::Done),
                        Outcome::Failed { error } => return Ok(CommandStatus::Failed { error }),
                        _ => {}
                    },
                    Ok(_) => {}
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        let now = self.status(seq)?;
                        if now != CommandStatus::Queued {
                            return Ok(now);
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => std::future::pending().await,
                }
            }
        })
        .await;
        match waited {
            Ok(r) => r,
            Err(_) => self.status(seq),
        }
    }
}

/// Unix seconds that follow tokio's clock (so tests with paused time see backoff pass).
#[derive(Debug, Clone, Copy)]
struct Clock {
    unix: i64,
    at: Instant,
}

impl Clock {
    fn new() -> Self {
        Clock {
            unix: chrono::Utc::now().timestamp(),
            at: Instant::now(),
        }
    }

    fn now(&self) -> i64 {
        self.unix
            + self
                .at
                .elapsed()
                .as_secs() as i64
    }

    fn instant(&self, t: i64) -> Instant {
        self.at + Duration::from_secs((t - self.unix).max(0) as u64)
    }
}

struct Inner<O: Sessions, H: Hooks> {
    handle: WorkerHandle,
    cache: Option<Arc<dyn CacheTables>>,
    sessions: Arc<O>,
    hooks: H,
    config: WorkerConfig,
    clock: Clock,
}

/// The background worker. Start it with [`Worker::spawn`]; give the tools [`Worker::handle`].
pub struct Worker<O: Sessions, H: Hooks = ()> {
    inner: Arc<Inner<O, H>>,
}

impl<O: Sessions, H: Hooks> Clone for Worker<O, H> {
    fn clone(&self) -> Self {
        Worker {
            inner: self
                .inner
                .clone(),
        }
    }
}

impl<O: Sessions, H: Hooks> Worker<O, H> {
    pub fn new(
        queue: Arc<Queue>,
        cache: Option<Arc<dyn CacheTables>>,
        sessions: Arc<O>,
        hooks: H,
        config: WorkerConfig,
    ) -> Self {
        let (events, _) = broadcast::channel(256);
        Worker {
            inner: Arc::new(Inner {
                handle: WorkerHandle {
                    queue,
                    wake: Arc::new(Notify::new()),
                    events,
                },
                cache,
                sessions,
                hooks,
                config,
                clock: Clock::new(),
            }),
        }
    }

    pub fn handle(&self) -> WorkerHandle {
        self.inner
            .handle
            .clone()
    }

    /// Run the worker on the tokio runtime until the handle is aborted.
    pub fn spawn(&self) -> tokio::task::JoinHandle<()> {
        tokio::spawn(
            self.clone()
                .run(),
        )
    }

    /// The dispatcher: start one task per account whose oldest live command is due, never two
    /// for the same account; sleep until woken, a backoff ends, or a task finishes. Commands
    /// left `InFlight` by a previous process are picked up like any other and verified before
    /// being sent again.
    pub async fn run(self) {
        let inner = self.inner;
        let mut running: JoinSet<std::result::Result<(), ()>> = JoinSet::new();
        let mut tasks: HashMap<tokio::task::Id, String> = HashMap::new();
        // Accounts that could not connect (or hit a store error): failures in a row, and
        // when to try again.
        let mut held: HashMap<String, (u32, i64)> = HashMap::new();
        loop {
            let now = inner
                .clock
                .now();
            let mut wake: Option<i64> = None;
            let busy: HashSet<&String> = tasks
                .values()
                .collect();
            let mut start = Vec::new();
            match inner
                .handle
                .queue
                .list(None)
            {
                Ok(list) => {
                    let mut seen = HashSet::new();
                    for s in &list {
                        let c = &s.command;
                        if !c
                            .state
                            .is_live()
                            || !seen.insert(
                                c.account
                                    .clone(),
                            )
                            || busy.contains(&c.account)
                        {
                            continue;
                        }
                        let mut due = c.not_before;
                        if let Some((_, t)) = held.get(&c.account) {
                            due = due.max(*t);
                        }
                        if due > now {
                            wake = Some(wake.map_or(due, |w| w.min(due)));
                        } else {
                            start.push(
                                c.account
                                    .clone(),
                            );
                        }
                    }
                }
                Err(_) => wake = Some(now + 5),
            }
            for acct in start {
                let h = running.spawn(account_loop(inner.clone(), acct.clone()));
                tasks.insert(h.id(), acct);
            }
            let clock = inner.clock;
            let sleep = async move {
                match wake {
                    Some(t) => tokio::time::sleep_until(clock.instant(t)).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                _ = inner.handle.wake.notified() => {}
                _ = sleep => {}
                Some(done) = running.join_next_with_id(), if !running.is_empty() => {
                    let (id, ok) = match done {
                        Ok((id, r)) => (id, r.is_ok()),
                        Err(e) => (e.id(), false),
                    };
                    if let Some(acct) = tasks.remove(&id) {
                        if ok {
                            held.remove(&acct);
                        } else {
                            let n = held.get(&acct).map_or(1, |(n, _)| n + 1);
                            held.insert(acct, (n, inner.clock.now() + backoff_secs(n)));
                        }
                    }
                }
            }
        }
    }
}

/// Run `acct`'s due commands in order over one session until none is due. `Err` if the
/// session could not be opened or the queue store failed (the dispatcher backs off).
async fn account_loop<O: Sessions, H: Hooks>(
    inner: Arc<Inner<O, H>>,
    acct: String,
) -> std::result::Result<(), ()> {
    let limit = inner
        .config
        .command_timeout;
    let queue = &inner
        .handle
        .queue;
    let mut session: Option<Timed<O::Server>> = None;
    // A head skipped twice in a row (changed under us each time) is left to the next round.
    let mut skipped: Option<u64> = None;
    let result = loop {
        let head = match queue.list(Some(&acct)) {
            Ok(list) => list
                .into_iter()
                .find(|s| {
                    s.command
                        .state
                        .is_live()
                }),
            Err(_) => break Err(()),
        };
        let Some(head) = head else {
            break Ok(());
        };
        let now = inner
            .clock
            .now();
        if head
            .command
            .not_before
            > now
        {
            break Ok(());
        }
        let server = match &mut session {
            Some(s) => s,
            None => match timeout(
                limit,
                inner
                    .sessions
                    .open(&acct),
            )
            .await
            {
                Ok(Ok(s)) => session.insert(Timed::new(s, limit)),
                _ => break Err(()),
            },
        };
        let outcome = execute_one(
            server,
            queue,
            inner
                .cache
                .as_deref(),
            &inner.hooks,
            head.command
                .seq,
            now,
        )
        .await;
        match outcome {
            Ok(o) => {
                if matches!(
                    o,
                    Outcome::Retry {
                        kind: RetryKind::Transient,
                        ..
                    }
                ) {
                    // Unknown state (timed out, dropped): never reuse it.
                    session = None;
                }
                if matches!(o, Outcome::Skipped | Outcome::NotDue { .. }) {
                    let seq = head
                        .command
                        .seq;
                    if skipped == Some(seq) {
                        break Ok(());
                    }
                    skipped = Some(seq);
                } else {
                    skipped = None;
                    let _ = inner
                        .handle
                        .events
                        .send(Event {
                            seq: head
                                .command
                                .seq,
                            account: acct.clone(),
                            outcome: o,
                        });
                }
            }
            Err(_) => {
                session = None;
                break Err(());
            }
        }
    };
    if let Some(s) = session {
        s.logout()
            .await;
    }
    result
}
