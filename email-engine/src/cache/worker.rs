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
//!    many the destination held beforehand, and each source message's INTERNALDATE and size —
//!    then **send** it. A `COPYUID` in the answer (UIDPLUS) is recorded too.
//! 5. **Read back** (the plan's verification table) and settle the [`Outcome`].
//!
//! | Op | Read-back |
//! |---|---|
//! | `SetFlags` | `UID FETCH {uids} (UID FLAGS)`: every UID has every added flag and no removed one; a UID missing from the answer counts only if `UID SEARCH` also finds it gone |
//! | `Expunge` | `UID SEARCH UID {uids}` is empty |
//! | `Move` | `UID SEARCH UID {uids}` in the source is empty, and each recorded message has arrived in the destination |
//! | `Copy` | each recorded message whose source still exists has arrived in the destination |
//! | `Append` | the destination holds the appended Message-ID (one more than before) |
//!
//! **Arrived** means, in order of strength:
//!
//! - the destination UID the server's `COPYUID` named for it exists in the destination;
//! - `UID SEARCH HEADER Message-ID "<id>"` in the destination finds more messages than before
//!   the first send (so a destination that already held a copy does not fake a success);
//! - it is merely **present** (at least one message with the id), which is accepted where a
//!   copy cannot add one: on Gmail (X-GM-EXT-1), where a mailbox is a label and a message that
//!   already has it gets no second copy (archiving to All Mail, copying to a label it has);
//!   after the server answered `OK` to a destination that already held the id; and for a
//!   `Move` whose messages have all left the source.
//!
//! A `Move` without the MOVE capability (copy, `\Deleted`, expunge) interrupted between copy and
//! expunge is finished on retry by expunging only sources with **proof** they were copied: the
//! `COPYUID` recorded before the expunge, or — without one — a destination message with the
//! same Message-ID, INTERNALDATE and size that the copy added (the count grew, or Gmail). If
//! unsure, it is copied again: a duplicate is better than a loss.
//!
//! **Messages without a usable Message-ID** cannot be verified this way: no Message-ID, or one
//! with characters outside printable ASCII, which a quoted SEARCH string cannot carry (servers
//! reject 8-bit text without a CHARSET, and a literal needs a continuation round-trip this
//! code does not do) — so they are left out of verification rather than searched for. A
//! `Copy` or `Move` of one is trusted to the server's `OK` (a `Move` still checks the source
//! is empty) and, after an unknown outcome, a `Copy` does not send it again (a lost extra copy
//! is harmless; a duplicate is not) while a `Move` does if it is still in the source. An
//! `Append` without one is confirmed on `OK` and, after an unknown outcome, **sent again**: it
//! is the Sent copy, and a duplicate is better than losing it.
//!
//! **Refusals** are sorted by response code: `UNAVAILABLE`, `THROTTLED`, `SERVERBUG`, `LIMIT`
//! and `INUSE`, or "temporary" / "try again" in the text, are retried; any other code (such as
//! `NONEXISTENT`, `TRYCREATE`, `NOPERM`, `CANNOT`, `ALREADYEXISTS`, and `OVERQUOTA`, which will
//! not clear on its own soon) fails the command; a `NO` without a code is retried
//! [`PLAIN_NO_ATTEMPTS`] times, then fails; `BAD` always fails. A flag the mailbox's
//! `PERMANENTFLAGS` cannot hold fails a `SetFlags` at once.
//!
//! **Giving up.** A command still not confirmed after [`MAX_ATTEMPTS`] attempts, or
//! [`MAX_AGE_SECS`] after it was enqueued, fails with "gave up after N attempts: <last
//! error>", and its mailboxes are resynced.
//!
//! [`Worker`] runs commands in the background, accounts in parallel, woken by
//! [`WorkerHandle::notify`] and by backoff deadlines. Within an account it keeps **FIFO
//! order**, except that a command may overtake earlier ones that are **waiting out a backoff**
//! when it is independent of each of them (see `independent`): they touch no common mailbox,
//! or both are `SetFlags` on disjoint UIDs of the same mailbox. So one stuck command does not
//! freeze its account, while a later command that could observe or undo its effect (a flag
//! change then a move of the same message, two moves into the same mailbox) still waits. Every
//! IMAP command it issues has a deadline ([`Timed`]); a session that missed one is never
//! reused. [`WorkerHandle::wait`] lets a tool wait a few seconds for a command's outcome.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio::sync::{Notify, broadcast};
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout};

use super::CacheTables;
use super::queue::{CopiedUids, Op, Prepared, Queue, State, Stored, Target, stale_error};
use crate::imap::{self, MailboxInfo, Summary};
use crate::mail_server::{
    Connector, CopyUid, FlagOp, FlagUpdate, MailServer, MailboxStatus, Refusal, SelectedMailbox,
    refused,
};

#[cfg(test)]
mod tests;

/// Default deadline for every IMAP command the worker issues.
pub const COMMAND_TIMEOUT: Duration = Duration::from_secs(30);
/// The longest wait between two attempts of a command.
pub const MAX_BACKOFF_SECS: i64 = 300;
/// Attempts after which a command that is still not confirmed fails.
pub const MAX_ATTEMPTS: u32 = 10;
/// Age (seconds since it was enqueued) after which a command that is still not confirmed
/// fails, whatever its attempts.
pub const MAX_AGE_SECS: i64 = 24 * 3600;
/// Attempts a `NO` without a response code gets before it counts as permanent.
pub const PLAIN_NO_ATTEMPTS: u32 = 3;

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

async fn within<T>(
    limit: Duration,
    expired: &mut bool,
    fut: impl Future<Output = Result<T>>,
) -> Result<T> {
    match timeout(limit, fut).await {
        Ok(r) => r,
        Err(_) => {
            *expired = true;
            Err(anyhow::Error::new(TimedOut { after: limit }))
        }
    }
}

/// A [`MailServer`] whose every command fails with [`TimedOut`] if the server does not answer
/// within `limit`. Composite operations built on the trait ([`imap::move_messages`],
/// [`imap::expunge_uids`]) get a deadline per command. Once a command has timed out the
/// session is in an unknown state: [`Timed::expired`] says so, whatever the caller made of
/// the error.
pub struct Timed<S> {
    inner: S,
    limit: Duration,
    expired: bool,
}

impl<S> Timed<S> {
    pub fn new(inner: S, limit: Duration) -> Self {
        Timed {
            inner,
            limit,
            expired: false,
        }
    }

    /// Whether any command on this session missed its deadline: it must not be reused.
    pub fn expired(&self) -> bool {
        self.expired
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
            &mut self.expired,
            self.inner
                .has_capability(capability),
        )
        .await
    }

    async fn noop(&mut self) -> Result<()> {
        within(
            self.limit,
            &mut self.expired,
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
            &mut self.expired,
            self.inner
                .list_mailboxes(),
        )
        .await
    }

    async fn status(&mut self, mailbox: &str) -> Result<MailboxStatus> {
        within(
            self.limit,
            &mut self.expired,
            self.inner
                .status(mailbox),
        )
        .await
    }

    async fn create_mailbox(&mut self, name: &str) -> Result<()> {
        within(
            self.limit,
            &mut self.expired,
            self.inner
                .create_mailbox(name),
        )
        .await
    }

    async fn delete_mailbox(&mut self, name: &str) -> Result<()> {
        within(
            self.limit,
            &mut self.expired,
            self.inner
                .delete_mailbox(name),
        )
        .await
    }

    async fn rename_mailbox(&mut self, from: &str, to: &str) -> Result<()> {
        within(
            self.limit,
            &mut self.expired,
            self.inner
                .rename_mailbox(from, to),
        )
        .await
    }

    async fn select(&mut self, mailbox: &str, condstore: bool) -> Result<SelectedMailbox> {
        within(
            self.limit,
            &mut self.expired,
            self.inner
                .select(mailbox, condstore),
        )
        .await
    }

    async fn search(&mut self, query: &str) -> Result<Vec<u32>> {
        within(
            self.limit,
            &mut self.expired,
            self.inner
                .search(query),
        )
        .await
    }

    async fn fetch_summaries(&mut self, uids: &[u32]) -> Result<Vec<Summary>> {
        within(
            self.limit,
            &mut self.expired,
            self.inner
                .fetch_summaries(uids),
        )
        .await
    }

    async fn fetch_raw(&mut self, uid: u32) -> Result<(Vec<u8>, Vec<String>)> {
        within(
            self.limit,
            &mut self.expired,
            self.inner
                .fetch_raw(uid),
        )
        .await
    }

    async fn fetch_flags(&mut self, changed_since: Option<u64>) -> Result<Vec<FlagUpdate>> {
        within(
            self.limit,
            &mut self.expired,
            self.inner
                .fetch_flags(changed_since),
        )
        .await
    }

    async fn fetch_flags_of(&mut self, uids: &[u32]) -> Result<Vec<FlagUpdate>> {
        within(
            self.limit,
            &mut self.expired,
            self.inner
                .fetch_flags_of(uids),
        )
        .await
    }

    async fn store_flags(&mut self, uids: &[u32], op: FlagOp, flags: &[String]) -> Result<()> {
        within(
            self.limit,
            &mut self.expired,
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
            &mut self.expired,
            self.inner
                .store_gmail_labels(uids, op, labels),
        )
        .await
    }

    async fn copy_uids(&mut self, uids: &[u32], to: &str) -> Result<()> {
        within(
            self.limit,
            &mut self.expired,
            self.inner
                .copy_uids(uids, to),
        )
        .await
    }

    async fn move_uids(&mut self, uids: &[u32], to: &str) -> Result<()> {
        within(
            self.limit,
            &mut self.expired,
            self.inner
                .move_uids(uids, to),
        )
        .await
    }

    async fn copy_uids_report(&mut self, uids: &[u32], to: &str) -> Result<Option<CopyUid>> {
        within(
            self.limit,
            &mut self.expired,
            self.inner
                .copy_uids_report(uids, to),
        )
        .await
    }

    async fn move_uids_report(&mut self, uids: &[u32], to: &str) -> Result<Option<CopyUid>> {
        within(
            self.limit,
            &mut self.expired,
            self.inner
                .move_uids_report(uids, to),
        )
        .await
    }

    async fn expunge_selected(&mut self, uids: &[u32]) -> Result<()> {
        within(
            self.limit,
            &mut self.expired,
            self.inner
                .expunge_selected(uids),
        )
        .await
    }

    async fn expunge_all(&mut self) -> Result<()> {
        within(
            self.limit,
            &mut self.expired,
            self.inner
                .expunge_all(),
        )
        .await
    }

    async fn append(&mut self, mailbox: &str, flags: &[String], raw: &[u8]) -> Result<()> {
        within(
            self.limit,
            &mut self.expired,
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
    /// The server refused it for now (`NO` with a code such as `[UNAVAILABLE]` or
    /// `[THROTTLED]`, or a `NO` without a code, which gets [`PLAIN_NO_ATTEMPTS`] tries).
    Refused,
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
    /// Permanently failed (a `NO` or `BAD` answer, a UIDVALIDITY change, a missing mailbox,
    /// too many attempts): marked `Failed`, and the [`Hooks::resync`] hook was called for its
    /// mailboxes.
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
    /// Refused with an answer that may change (throttled, busy, or a `NO` without a code).
    /// `then_permanent`: after [`PLAIN_NO_ATTEMPTS`] attempts it counts as permanent.
    Refused {
        error: String,
        then_permanent: bool,
    },
    /// The command changed or disappeared under the worker (discarded, say).
    Gone,
    /// The queue store failed.
    Store(anyhow::Error),
}

type Step<T> = std::result::Result<T, Fail>;

/// Response codes of a `NO` that may clear by itself: retried.
const TRANSIENT_CODES: &[&str] = &["UNAVAILABLE", "THROTTLED", "SERVERBUG", "LIMIT", "INUSE"];

/// How a `NO` with response `code` and `text` is treated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoKind {
    /// Retry with backoff.
    Transient,
    /// Fail the command.
    Permanent,
    /// No code to go by: retry a few times ([`PLAIN_NO_ATTEMPTS`]), then fail.
    Unknown,
}

/// Sort a `NO` by its response code (RFC 5530), or by its text when it has none.
pub fn no_kind(code: Option<&str>, text: &str) -> NoKind {
    match code {
        Some(c) if TRANSIENT_CODES.contains(&c) => NoKind::Transient,
        // ALERT says nothing about the failure itself.
        Some(c) if c != "ALERT" => NoKind::Permanent,
        _ => {
            let t = text.to_ascii_lowercase();
            if ["temporar", "try again", "try later", "throttl"]
                .iter()
                .any(|w| t.contains(w))
            {
                NoKind::Transient
            } else {
                NoKind::Unknown
            }
        }
    }
}

/// Sort a server error: no usable answer (transient), `BAD` (permanent), or a `NO` by its
/// response code ([`no_kind`]).
fn classify(e: anyhow::Error) -> Fail {
    let text = format!("{e:#}");
    match refused(&e) {
        None => Fail::Transient(text),
        Some((Refusal::Bad, _)) => Fail::Permanent(text),
        Some((Refusal::No, code)) => match no_kind(code.as_deref(), &text) {
            NoKind::Transient => Fail::Refused {
                error: text,
                then_permanent: false,
            },
            NoKind::Unknown => Fail::Refused {
                error: text,
                then_permanent: true,
            },
            NoKind::Permanent if code.as_deref() == Some("OVERQUOTA") => Fail::Permanent(format!(
                "the server is over quota (free some space, then retry the command): {text}"
            )),
            NoKind::Permanent => Fail::Permanent(text),
        },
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
    created: i64,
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

    /// Record (durably) what a `COPYUID` reported, merged with what earlier attempts got.
    fn record_copied(&mut self, c: Option<CopyUid>) -> Step<()> {
        let Some(c) = c else {
            return Ok(());
        };
        let mut p = self
            .prepared
            .clone()
            .unwrap_or_default();
        let merged = match p.copied {
            Some(mut old) if old.uid_validity == c.uid_validity => {
                old.uids
                    .retain(|(s, _)| {
                        !c.uids
                            .iter()
                            .any(|(n, _)| n == s)
                    });
                old.uids
                    .extend(c.uids);
                old
            }
            _ => CopiedUids {
                uid_validity: c.uid_validity,
                uids: c.uids,
            },
        };
        p.copied = Some(merged);
        let rec = p.clone();
        self.update(|cmd| cmd.prepared = Some(rec))?;
        self.prepared = Some(p);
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
        created: c.created,
        op: c.op,
        attempts: c.attempts,
        prepared: c.prepared,
    };
    let result = attempt(server, &mut run, cache).await;
    finish(run, result, hooks, now)
}

/// Mark the command `Failed` with `error` and resync its mailboxes.
fn fail(mut run: Run<'_>, error: String, hooks: &dyn Hooks) -> Result<Outcome> {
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
    Ok(Outcome::Failed { error })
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
        Err(Fail::Permanent(error)) => return fail(run, error, hooks),
        Err(Fail::Refused {
            error,
            then_permanent: true,
        }) if run.attempts >= PLAIN_NO_ATTEMPTS => return fail(run, error, hooks),
        Err(Fail::Refused { error, .. }) => (RetryKind::Refused, error),
        Err(Fail::Transient(e)) => (RetryKind::Transient, e),
        Err(Fail::Unverified(e)) => (RetryKind::Unverified, e),
    };
    if run.attempts >= MAX_ATTEMPTS || now - run.created >= MAX_AGE_SECS {
        let error = format!("gave up after {} attempts: {error}", run.attempts);
        return fail(run, error, hooks);
    }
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
    let gmail = match op {
        Op::Move { .. } | Op::Copy { .. } | Op::Append { .. } => server
            .has_capability("X-GM-EXT-1")
            .await
            .step()?,
        Op::SetFlags { .. } | Op::Expunge { .. } => false,
    };
    let resend = match run
        .prepared
        .clone()
    {
        Some(p) => match verify(server, &op, &p, false, gmail).await? {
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
    send(server, run, &op, resend).await?;
    let p = run
        .prepared
        .clone()
        .unwrap_or_default();
    match verify(server, &op, &p, true, gmail).await? {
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
    /// `Move`: move `again`; flag `\Deleted` and expunge `delete`, which are proven to be in
    /// the destination already (a fallback move interrupted between copy and expunge).
    Move { again: Vec<u32>, delete: Vec<u32> },
    /// `Append`: the whole message.
    All,
}

/// SELECT `mbox` and check it is still under `uidv`.
async fn select_checked<S: MailServer>(
    server: &mut S,
    mbox: &str,
    uidv: u32,
) -> Step<SelectedMailbox> {
    let m = server
        .select(mbox, false)
        .await
        .step()?;
    match m.uid_validity {
        Some(v) if v != uidv => Err(Fail::Permanent(stale_error(mbox, uidv, v))),
        _ => Ok(m),
    }
}

/// SELECT a destination mailbox (no UIDVALIDITY to check; a missing one is `NO`).
async fn select_dest<S: MailServer>(server: &mut S, mbox: &str) -> Step<SelectedMailbox> {
    server
        .select(mbox, false)
        .await
        .step()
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

/// Whether Message-ID `id` can be searched for in a quoted string: printable ASCII only. A
/// server rejects 8-bit SEARCH text without a CHARSET, and line breaks cannot be quoted.
fn searchable(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|b| (0x20..0x7f).contains(&b))
}

/// The UIDs of the messages in the selected mailbox that carry Message-ID `id`.
async fn find_id<S: MailServer>(server: &mut S, id: &str) -> Step<Vec<u32>> {
    let q = imap::quote(&format!("<{id}>")).map_err(|e| Fail::Permanent(format!("{e:#}")))?;
    server
        .search(&format!("HEADER Message-ID {q}"))
        .await
        .step()
}

/// For each distinct Message-ID of `targets`, the UIDs carrying it in the selected mailbox.
async fn find_ids<S: MailServer>(
    server: &mut S,
    targets: &[Target],
) -> Step<BTreeMap<String, Vec<u32>>> {
    let mut found = BTreeMap::new();
    for t in targets {
        if !found.contains_key(&t.message_id) {
            let uids = find_id(server, &t.message_id).await?;
            found.insert(
                t.message_id
                    .clone(),
                uids,
            );
        }
    }
    Ok(found)
}

/// The destination of a `Move`, `Copy` or `Append` as verification sees it.
struct Dest {
    /// Source UIDs whose `COPYUID` destination UID exists in the destination.
    copied: HashSet<u32>,
    /// UIDs per Message-ID of the targets.
    found: BTreeMap<String, Vec<u32>>,
}

impl Dest {
    fn count(&self, id: &str) -> u32 {
        self.found
            .get(id)
            .map_or(0, |u| u.len() as u32)
    }

    /// Message-IDs whose expected messages have all arrived: the destination holds as many
    /// more as there are targets with the id — or, where `presence` allows it for the id's
    /// `before` count, merely holds one.
    fn arrived(&self, targets: &[Target], presence: impl Fn(u32) -> bool) -> HashSet<String> {
        let mut want: BTreeMap<&str, (u32, u32)> = BTreeMap::new();
        for t in targets {
            let e = want
                .entry(&t.message_id)
                .or_insert((t.before, 0));
            e.1 += 1;
        }
        want.into_iter()
            .filter(|(id, (before, n))| {
                let c = self.count(id);
                c >= before + n || (c >= 1 && presence(*before))
            })
            .map(|(id, _)| id.to_owned())
            .collect()
    }

    /// Whether target `t` has arrived: its `COPYUID` copy exists, or its Message-ID did.
    fn has(&self, t: &Target, arrived: &HashSet<String>) -> bool {
        t.uid
            .is_some_and(|u| {
                self.copied
                    .contains(&u)
            })
            || arrived.contains(&t.message_id)
    }
}

/// SELECT `to` and look for `targets` (and the recorded `COPYUID` copies) there.
async fn dest_view<S: MailServer>(
    server: &mut S,
    to: &str,
    prepared: &Prepared,
    targets: &[Target],
) -> Step<Dest> {
    let sel = select_dest(server, to).await?;
    let mut copied = HashSet::new();
    if let Some(c) = &prepared.copied
        && sel.uid_validity == Some(c.uid_validity)
    {
        let dest: Vec<u32> = c
            .uids
            .iter()
            .map(|p| p.1)
            .collect();
        let there = present(server, &dest).await?;
        for (src, d) in &c.uids {
            if there.contains(d) {
                copied.insert(*src);
            }
        }
    }
    let found = find_ids(server, targets).await?;
    Ok(Dest { copied, found })
}

/// The targets verification can search for (see [`searchable`]).
fn usable(prepared: &Prepared) -> Vec<Target> {
    prepared
        .targets
        .iter()
        .filter(|t| searchable(&t.message_id))
        .cloned()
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

fn has_flag(flags: &[String], f: &str) -> bool {
    flags
        .iter()
        .any(|x| x.eq_ignore_ascii_case(f))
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
            let mut targets: Vec<Target> = Vec::new();
            let mut unknown = Vec::new();
            let target = |uid: u32, env: crate::envelope::Envelope| {
                env.message_id
                    .filter(|id| searchable(id))
                    .map(|message_id| Target {
                        uid: Some(uid),
                        message_id,
                        before: 0,
                        internal_date: env.internal_date,
                        size: env.size,
                    })
            };
            for &uid in &existing {
                let cached = cache.and_then(|c| {
                    c.envelope(account, from, *uidvalidity, uid)
                        .ok()
                        .flatten()
                });
                match cached {
                    Some(env) => targets.extend(target(uid, env)),
                    None => unknown.push(uid),
                }
            }
            if !unknown.is_empty() {
                for s in server
                    .fetch_summaries(&unknown)
                    .await
                    .step()?
                {
                    targets.extend(target(s.uid, s.envelope));
                }
            }
            targets.sort_by_key(|t| t.uid);
            select_dest(server, to).await?;
            let found = find_ids(server, &targets).await?;
            for t in &mut targets {
                t.before = found[&t.message_id].len() as u32;
            }
            Ok(Prepared {
                targets,
                copied: None,
            })
        }
        Op::Append { mailbox, raw, .. } => {
            let Some(message_id) = message_id_of(raw).filter(|id| searchable(id)) else {
                return Ok(Prepared::default());
            };
            select_dest(server, mailbox).await?;
            let before = find_id(server, &message_id)
                .await?
                .len() as u32;
            Ok(Prepared {
                targets: vec![Target {
                    uid: None,
                    message_id,
                    before,
                    internal_date: 0,
                    size: 0,
                }],
                copied: None,
            })
        }
    }
}

/// Read back whether `op` has taken effect. `after_send` is true right after the server
/// answered `OK` to it (which is all an unverifiable `Append` can go by); `gmail`: the server
/// has X-GM-EXT-1, where a mailbox is a label (see the module documentation).
async fn verify<S: MailServer>(
    server: &mut S,
    op: &Op,
    prepared: &Prepared,
    after_send: bool,
    gmail: bool,
) -> Step<Check> {
    let targets = &usable(prepared);
    // Where mere presence of the Message-ID counts as arrived (`before`: how many the
    // destination held before the first send).
    let presence = |before: u32| gmail || (after_send && before > 0);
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
            let got = server
                .fetch_flags_of(uids)
                .await
                .step()?;
            let mut answered = HashSet::new();
            let mut wrong: Vec<u32> = vec![];
            for f in got {
                if !uids.contains(&f.uid) {
                    continue;
                }
                answered.insert(f.uid);
                let ok = add
                    .iter()
                    .all(|a| has_flag(&f.flags, a))
                    && !remove
                        .iter()
                        .any(|r| has_flag(&f.flags, r));
                if !ok {
                    wrong.push(f.uid);
                }
            }
            // Missing from the answer: gone (fine for flags), unless SEARCH still finds it —
            // then the answer was incomplete and nothing is verified for it.
            let missing: Vec<u32> = uids
                .iter()
                .copied()
                .filter(|u| !answered.contains(u))
                .collect();
            wrong.extend(present(server, &missing).await?);
            wrong.sort_unstable();
            wrong.dedup();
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
            let d = dest_view(server, to, prepared, targets).await?;
            if left.is_empty() {
                // They all left the source: presence in the destination is enough.
                let arrived = d.arrived(targets, |_| true);
                let lost = targets
                    .iter()
                    .filter(|t| !d.has(t, &arrived))
                    .count();
                if lost > 0 {
                    return Err(Fail::Permanent(format!(
                        "{lost} message(s) left {from} but are not in {to}"
                    )));
                }
                return Ok(Check::Done);
            }
            // Some are still in the source. Expunge only those proven to be in the
            // destination already; move the rest (again).
            let grown = d.arrived(targets, |_| false);
            let mut delete: Vec<u32> = vec![];
            let mut check: Vec<&Target> = vec![];
            for t in targets {
                let Some(uid) = t
                    .uid
                    .filter(|u| left.contains(u))
                else {
                    continue;
                };
                if d.copied
                    .contains(&uid)
                {
                    delete.push(uid);
                } else if (gmail || grown.contains(&t.message_id)) && t.size > 0 {
                    check.push(t);
                }
            }
            if !check.is_empty() {
                // Without COPYUID: a destination message with the same Message-ID,
                // INTERNALDATE and size is this one's copy.
                let mut candidates: Vec<u32> = check
                    .iter()
                    .flat_map(|t| {
                        d.found
                            .get(&t.message_id)
                            .cloned()
                            .unwrap_or_default()
                    })
                    .collect();
                candidates.sort_unstable();
                candidates.dedup();
                let summaries = server
                    .fetch_summaries(&candidates)
                    .await
                    .step()?;
                for t in check {
                    let same = summaries
                        .iter()
                        .any(|s| {
                            s.envelope
                                .message_id
                                .as_deref()
                                == Some(&t.message_id)
                                && s.envelope
                                    .internal_date
                                    == t.internal_date
                                && s.envelope
                                    .size
                                    == t.size
                        });
                    if same {
                        delete.extend(t.uid);
                    }
                }
            }
            delete.sort_unstable();
            delete.dedup();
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
            let d = dest_view(server, to, prepared, targets).await?;
            let arrived = d.arrived(targets, presence);
            let mut missing: Vec<u32> = targets
                .iter()
                .filter(|t| !d.has(t, &arrived))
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
            let d = dest_view(server, mailbox, prepared, targets).await?;
            Ok(
                if d.arrived(targets, presence)
                    .len()
                    == d.found
                        .len()
                {
                    Check::Done
                } else {
                    Check::Resend(Resend::All)
                },
            )
        }
    }
}

/// Send `op` (all of it, or only `resend`'s part) to the server.
async fn send<S: MailServer>(
    server: &mut S,
    run: &mut Run<'_>,
    op: &Op,
    resend: Option<Resend>,
) -> Step<()> {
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
            let sel = select_checked(server, mailbox, *uidvalidity).await?;
            let uids = only(uids, resend);
            let (add, remove) = flag_edits(add, remove);
            // A flag the mailbox cannot hold would be dropped silently and never verify.
            let refused: Vec<&str> = add
                .iter()
                .filter(|f| !sel.can_store(f))
                .map(String::as_str)
                .collect();
            if !refused.is_empty() {
                return Err(Fail::Permanent(format!(
                    "{mailbox} cannot store the flag(s) {} (the server's PERMANENTFLAGS are {})",
                    refused.join(" "),
                    sel.permanent_flags
                        .unwrap_or_default()
                        .join(" ")
                )));
            }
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
                if server
                    .has_capability("MOVE")
                    .await
                    .step()?
                {
                    let c = server
                        .move_uids_report(&again, to)
                        .await
                        .step()?;
                    run.record_copied(c)?;
                } else {
                    // Copy, flag, expunge. The COPYUID is recorded before anything is
                    // expunged: a retry after an interruption trusts it.
                    let c = server
                        .copy_uids_report(&again, to)
                        .await
                        .step()?;
                    run.record_copied(c)?;
                    delete(server, &again).await?;
                }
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
            let c = server
                .copy_uids_report(&uids, to)
                .await
                .step()?;
            run.record_copied(c)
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
// Ordering within an account
// ---------------------------------------------------------------------------------------------

fn same_mailbox(a: &str, b: &str) -> bool {
    a == b || (a.eq_ignore_ascii_case("INBOX") && b.eq_ignore_ascii_case("INBOX"))
}

/// Whether `a` and `b` can run in either order: they touch no common mailbox, or both are
/// `SetFlags` on disjoint UIDs of the same mailbox (under the same UIDVALIDITY). Anything else
/// — the same message, or the same mailbox where one adds, removes or moves messages — keeps
/// FIFO order.
pub fn independent(a: &Op, b: &Op) -> bool {
    let (ma, mb) = (a.mailboxes(), b.mailboxes());
    if !ma
        .iter()
        .any(|x| {
            mb.iter()
                .any(|y| same_mailbox(x, y))
        })
    {
        return true;
    }
    match (a, b) {
        (
            Op::SetFlags {
                mailbox: x,
                uidvalidity: vx,
                uids: ux,
                ..
            },
            Op::SetFlags {
                mailbox: y,
                uidvalidity: vy,
                uids: uy,
                ..
            },
        ) => {
            same_mailbox(x, y)
                && vx == vy
                && !ux
                    .iter()
                    .any(|u| uy.contains(u))
        }
        _ => false,
    }
}

/// What an account's queue allows now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Next {
    /// Run this command.
    Run(u64),
    /// Nothing is due before this time (UTC seconds).
    Wait(i64),
    /// No live command.
    Idle,
}

/// The next command of one account's queue (`list`, in seq order) to run at `now`: the first
/// live one that is due and independent of every earlier live one still waiting — a command
/// waits for an earlier one it depends on, and so does everything that depends on it.
pub fn next_command(list: &[Stored], now: i64) -> Next {
    let mut waiting: Vec<&Op> = vec![];
    let mut wake: Option<i64> = None;
    for s in list {
        let c = &s.command;
        if !c
            .state
            .is_live()
        {
            continue;
        }
        let free = waiting
            .iter()
            .all(|w| independent(w, &c.op));
        if free && c.not_before <= now {
            return Next::Run(c.seq);
        }
        if free {
            wake = Some(wake.map_or(c.not_before, |w| w.min(c.not_before)));
        }
        waiting.push(&c.op);
    }
    wake.map_or(Next::Idle, Next::Wait)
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

    /// The dispatcher: start one task per account with a command to run now (see
    /// [`next_command`]), never two for the same account; sleep until woken, a backoff ends,
    /// or a task finishes. Commands left `InFlight` by a previous process are picked up like
    /// any other and verified before being sent again.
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
                    let mut by_account: BTreeMap<String, Vec<Stored>> = BTreeMap::new();
                    for s in list {
                        by_account
                            .entry(
                                s.command
                                    .account
                                    .clone(),
                            )
                            .or_default()
                            .push(s);
                    }
                    for (acct, list) in by_account {
                        if busy.contains(&acct) {
                            continue;
                        }
                        let held_until = held
                            .get(&acct)
                            .map_or(0, |(_, t)| *t);
                        let due = match next_command(&list, now) {
                            Next::Idle => continue,
                            Next::Run(_) => held_until,
                            Next::Wait(t) => t.max(held_until),
                        };
                        if due > now {
                            wake = Some(wake.map_or(due, |w| w.min(due)));
                        } else {
                            start.push(acct);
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

/// Run `acct`'s due commands over one session, in the order [`next_command`] allows, until
/// none is due. `Err` if the session could not be opened or the queue store failed (the
/// dispatcher backs off).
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
    // A command skipped twice in a row (changed under us each time) is left to the next round.
    let mut skipped: Option<u64> = None;
    let result = loop {
        let now = inner
            .clock
            .now();
        let seq = match queue.list(Some(&acct)) {
            Ok(list) => match next_command(&list, now) {
                Next::Run(seq) => seq,
                Next::Wait(_) | Next::Idle => break Ok(()),
            },
            Err(_) => break Err(()),
        };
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
            seq,
            now,
        )
        .await;
        // Unknown state (a command timed out, the connection dropped): never reuse it,
        // whatever the outcome — a timeout can end in `Skipped` or `Failed` too.
        let expired = server.expired();
        match outcome {
            Ok(o) => {
                if expired
                    || matches!(
                        o,
                        Outcome::Retry {
                            kind: RetryKind::Transient,
                            ..
                        }
                    )
                {
                    session = None;
                }
                if matches!(o, Outcome::Skipped | Outcome::NotDue { .. }) {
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
                            seq,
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
