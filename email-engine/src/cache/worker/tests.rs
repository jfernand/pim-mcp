use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::*;
use crate::cache::MemCache;
use crate::cache::queue::{MemQueue, QueueStore};
use crate::fake::{Failure, FakeServer, FakeSession, Op as F, rfc822};
use crate::mail_server::{Refusal, Refused};

const A: &str = "acct";
const NOW: i64 = 1_000;

/// Records hook calls as "resync acct mbox" / "stale acct mbox".
#[derive(Clone, Default)]
struct Rec(Arc<Mutex<Vec<String>>>);

impl Rec {
    fn calls(&self) -> Vec<String> {
        self.0
            .lock()
            .unwrap()
            .clone()
    }

    fn resyncs(&self) -> Vec<String> {
        self.calls()
            .into_iter()
            .filter(|c| c.starts_with("resync"))
            .collect()
    }
}

impl Hooks for Rec {
    fn resync(&self, account: &str, mailbox: &str) {
        self.0
            .lock()
            .unwrap()
            .push(format!("resync {account} {mailbox}"));
    }

    fn stale(&self, account: &str, mailbox: &str) {
        self.0
            .lock()
            .unwrap()
            .push(format!("stale {account} {mailbox}"));
    }
}

/// Fake servers by account id.
struct Servers(HashMap<String, FakeServer>);

impl Sessions for Servers {
    type Server = FakeSession;

    async fn open(&self, account: &str) -> Result<FakeSession> {
        Ok(self
            .0
            .get(account)
            .ok_or_else(|| anyhow::anyhow!("no account {account}"))?
            .session())
    }
}

/// A server with INBOX messages 1..=3 (`m1`..`m3`, all `\Seen`), Archive and Sent.
fn server() -> FakeServer {
    let s = FakeServer::new();
    s.add_mailbox("Archive", None)
        .add_mailbox("Sent", None);
    for i in 1..=3 {
        s.add_message_with(
            "INBOX",
            rfc822("a@example.com", &format!("m{i}"), "hello"),
            &["\\Seen"],
            chrono::Utc::now().fixed_offset(),
        );
    }
    s
}

struct Setup {
    server: FakeServer,
    store: Arc<MemQueue>,
    queue: Arc<Queue>,
    cache: MemCache,
    rec: Rec,
}

fn setup() -> Setup {
    let store = Arc::new(MemQueue::new());
    Setup {
        server: server(),
        queue: Arc::new(Queue::open(store.clone()).unwrap()),
        store,
        cache: MemCache::new(),
        rec: Rec::default(),
    }
}

fn strs(v: &[&str]) -> Vec<String> {
    v.iter()
        .map(|s| s.to_string())
        .collect()
}

impl Setup {
    fn uidv(&self, mbox: &str) -> u32 {
        self.server
            .mailbox(mbox)
            .unwrap()
            .uid_validity
    }

    fn set_flags(&self, uids: &[u32], add: &[&str], remove: &[&str]) -> Op {
        Op::SetFlags {
            mailbox: "INBOX".into(),
            uidvalidity: self.uidv("INBOX"),
            uids: uids.to_vec(),
            add: strs(add),
            remove: strs(remove),
        }
    }

    fn mv(&self, uids: &[u32], to: &str) -> Op {
        Op::Move {
            from: "INBOX".into(),
            uidvalidity: self.uidv("INBOX"),
            uids: uids.to_vec(),
            to: to.into(),
        }
    }

    fn copy(&self, uids: &[u32], to: &str) -> Op {
        Op::Copy {
            from: "INBOX".into(),
            uidvalidity: self.uidv("INBOX"),
            uids: uids.to_vec(),
            to: to.into(),
        }
    }

    fn expunge(&self, uids: &[u32]) -> Op {
        Op::Expunge {
            mailbox: "INBOX".into(),
            uidvalidity: self.uidv("INBOX"),
            uids: uids.to_vec(),
        }
    }

    fn append(&self) -> Op {
        Op::Append {
            mailbox: "Sent".into(),
            flags: strs(&["\\Seen"]),
            raw: rfc822("me@example.com", "sent one", "hi"),
        }
    }

    fn enqueue(&self, op: Op) -> u64 {
        self.queue
            .enqueue(A, op, &self.cache)
            .unwrap()
            .command
            .seq
    }

    fn session(&self) -> Timed<FakeSession> {
        Timed::new(
            self.server
                .session(),
            COMMAND_TIMEOUT,
        )
    }

    async fn exec(&self, s: &mut Timed<FakeSession>, seq: u64, now: i64) -> Outcome {
        execute_one(s, &self.queue, Some(&self.cache), &self.rec, seq, now)
            .await
            .unwrap()
    }

    /// Run `seq` with a fresh session.
    async fn exec_new(&self, seq: u64, now: i64) -> Outcome {
        let mut s = self.session();
        self.exec(&mut s, seq, now)
            .await
    }

    fn command(&self, seq: u64) -> Option<super::super::queue::Command> {
        self.store
            .get(seq)
            .unwrap()
            .map(|s| s.command)
    }

    fn count_subject(&self, mbox: &str, subject: &str) -> usize {
        self.server
            .mailbox(mbox)
            .unwrap()
            .messages
            .values()
            .filter(|m| {
                String::from_utf8_lossy(&m.raw).contains(&format!("Subject: {subject}\r\n"))
            })
            .count()
    }

    fn worker(&self) -> Worker<Servers, Rec> {
        worker_for(&self.queue, [(A, &self.server)], &self.rec)
    }
}

fn worker_for<'a>(
    queue: &Arc<Queue>,
    servers: impl IntoIterator<Item = (&'a str, &'a FakeServer)>,
    rec: &Rec,
) -> Worker<Servers, Rec> {
    let servers = servers
        .into_iter()
        .map(|(a, s)| (a.to_owned(), s.clone()))
        .collect();
    Worker::new(
        queue.clone(),
        None,
        Arc::new(Servers(servers)),
        rec.clone(),
        WorkerConfig::default(),
    )
}

/// A test case per op: its name, how to build it, and the fake call that carries it.
type Case = (&'static str, fn(&Setup) -> Op, F);

fn is_retry(o: &Outcome, want: RetryKind) -> bool {
    matches!(o, Outcome::Retry { kind, .. } if *kind == want)
}

// ---------------------------------------------------------------------------------------------
// Errors and backoff
// ---------------------------------------------------------------------------------------------

#[test]
fn refusals_are_told_from_transport_errors() {
    let no: anyhow::Error = Refused::no("over quota").into();
    assert_eq!(refusal(&no), Some(Refusal::No));
    assert_eq!(no.to_string(), "no response: over quota");
    let wrapped = no.context("moving messages");
    assert_eq!(refusal(&wrapped), Some(Refusal::No));
    let bad: anyhow::Error = Refused::bad("syntax").into();
    assert_eq!(refusal(&bad), Some(Refusal::Bad));
    let imap_no: anyhow::Error = async_imap::error::Error::No("x".into()).into();
    assert_eq!(refusal(&imap_no), Some(Refusal::No));
    let lost: anyhow::Error = async_imap::error::Error::ConnectionLost.into();
    assert_eq!(refusal(&lost), None);
    let timed: anyhow::Error = TimedOut {
        after: COMMAND_TIMEOUT,
    }
    .into();
    assert_eq!(refusal(&timed), None);
    // Text that merely looks like a refusal is not one.
    assert_eq!(refusal(&anyhow::anyhow!("no response: fake")), None);
}

#[test]
fn backoff_doubles_from_one_second_to_five_minutes() {
    let got: Vec<i64> = (1..=12)
        .map(backoff_secs)
        .collect();
    assert_eq!(got, vec![1, 2, 4, 8, 16, 32, 64, 128, 256, 300, 300, 300]);
    assert_eq!(backoff_secs(u32::MAX), 300);
}

#[tokio::test]
async fn transient_failures_back_off_exponentially() {
    let t = setup();
    let seq = t.enqueue(t.set_flags(&[1], &["\\Flagged"], &[]));
    t.server
        .fail_always(F::Store, Failure::Disconnect);
    let mut now = NOW;
    for attempt in 1..=11u32 {
        let o = t
            .exec_new(seq, now)
            .await;
        let Outcome::Retry {
            kind: RetryKind::Transient,
            not_before,
            ..
        } = o
        else {
            panic!("attempt {attempt}: {o:?}");
        };
        assert_eq!(not_before - now, backoff_secs(attempt));
        let c = t
            .command(seq)
            .unwrap();
        assert_eq!(c.attempts, attempt);
        assert_eq!(c.state, State::Pending);
        assert_eq!(c.not_before, not_before);
        // Not before its time.
        assert_eq!(
            t.exec_new(seq, not_before - 1)
                .await,
            Outcome::NotDue { not_before }
        );
        now = not_before;
    }
    t.server
        .clear_faults();
    assert_eq!(
        t.exec_new(seq, now)
            .await,
        Outcome::Confirmed
    );
}

// ---------------------------------------------------------------------------------------------
// Happy paths
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn set_flags_is_confirmed() {
    let t = setup();
    let seq = t.enqueue(t.set_flags(&[1, 2, 99], &["\\Flagged", "$Work"], &["\\Seen"]));
    assert_eq!(
        t.exec_new(seq, NOW)
            .await,
        Outcome::Confirmed
    );
    for uid in [1, 2] {
        assert_eq!(
            t.server
                .flags("INBOX", uid)
                .unwrap(),
            strs(&["$Work", "\\Flagged"])
        );
    }
    assert_eq!(
        t.server
            .flags("INBOX", 3)
            .unwrap(),
        strs(&["\\Seen"])
    );
    assert!(
        t.command(seq)
            .is_none()
    );
    assert!(
        t.rec
            .calls()
            .is_empty()
    );
}

#[tokio::test]
async fn a_flag_both_added_and_removed_ends_up_set() {
    let t = setup();
    let seq = t.enqueue(t.set_flags(&[1], &["\\Flagged"], &["\\Flagged", "\\Seen"]));
    assert_eq!(
        t.exec_new(seq, NOW)
            .await,
        Outcome::Confirmed
    );
    assert_eq!(
        t.server
            .flags("INBOX", 1)
            .unwrap(),
        strs(&["\\Flagged"])
    );
}

#[tokio::test]
async fn move_is_confirmed_with_and_without_the_move_capability() {
    for caps in [&["MOVE", "UIDPLUS"][..], &["UIDPLUS"], &[]] {
        let t = setup();
        t.server
            .set_capabilities(caps);
        let seq = t.enqueue(t.mv(&[1, 2], "Archive"));
        assert_eq!(
            t.exec_new(seq, NOW)
                .await,
            Outcome::Confirmed,
            "{caps:?}"
        );
        assert_eq!(
            t.server
                .uids("INBOX"),
            vec![3]
        );
        assert_eq!(t.count_subject("Archive", "m1"), 1);
        assert_eq!(t.count_subject("Archive", "m2"), 1);
        assert_eq!(
            t.rec
                .calls(),
            vec![format!("stale {A} Archive")]
        );
    }
}

#[tokio::test]
async fn copy_is_confirmed() {
    let t = setup();
    let seq = t.enqueue(t.copy(&[1, 3], "Archive"));
    assert_eq!(
        t.exec_new(seq, NOW)
            .await,
        Outcome::Confirmed
    );
    assert_eq!(
        t.server
            .uids("INBOX"),
        vec![1, 2, 3]
    );
    assert_eq!(
        t.server
            .uids("Archive")
            .len(),
        2
    );
}

#[tokio::test]
async fn copy_into_a_mailbox_that_already_holds_the_message_still_copies() {
    let t = setup();
    // Archive already holds a copy of m1: that must not pass for this command's copy.
    t.server
        .add_message("Archive", rfc822("a@example.com", "m1", "hello"));
    let seq = t.enqueue(t.copy(&[1], "Archive"));
    t.server
        .fail_next(F::Copy, Failure::Ignore);
    assert!(is_retry(
        &t.exec_new(seq, NOW)
            .await,
        RetryKind::Unverified
    ));
    assert_eq!(
        t.exec_new(seq, NOW + 1)
            .await,
        Outcome::Confirmed
    );
    assert_eq!(t.count_subject("Archive", "m1"), 2);
}

#[tokio::test]
async fn expunge_is_confirmed_with_and_without_uidplus() {
    for caps in [&["UIDPLUS"][..], &[]] {
        let t = setup();
        t.server
            .set_capabilities(caps);
        let seq = t.enqueue(t.expunge(&[2]));
        assert_eq!(
            t.exec_new(seq, NOW)
                .await,
            Outcome::Confirmed,
            "{caps:?}"
        );
        assert_eq!(
            t.server
                .uids("INBOX"),
            vec![1, 3]
        );
    }
}

#[tokio::test]
async fn append_is_confirmed() {
    let t = setup();
    let seq = t.enqueue(t.append());
    assert_eq!(
        t.exec_new(seq, NOW)
            .await,
        Outcome::Confirmed
    );
    assert_eq!(t.count_subject("Sent", "sent one"), 1);
    assert_eq!(
        t.rec
            .calls(),
        vec![format!("stale {A} Sent")]
    );
}

#[tokio::test]
async fn append_without_message_id_is_confirmed_on_ok_and_resent_after_unknown_outcome() {
    let t = setup();
    let raw = b"From: me@example.com\r\nSubject: no id\r\n\r\nhi\r\n".to_vec();
    let op = Op::Append {
        mailbox: "Sent".into(),
        flags: vec![],
        raw,
    };
    let seq = t.enqueue(op.clone());
    assert_eq!(
        t.exec_new(seq, NOW)
            .await,
        Outcome::Confirmed
    );
    assert_eq!(t.count_subject("Sent", "no id"), 1);

    // After an unknown outcome it cannot be verified, so it is sent again.
    let seq = t.enqueue(op);
    t.server
        .fail_next(F::Append, Failure::DisconnectAfterApply);
    assert!(is_retry(
        &t.exec_new(seq, NOW)
            .await,
        RetryKind::Transient
    ));
    assert_eq!(
        t.exec_new(seq, NOW + 1)
            .await,
        Outcome::Confirmed
    );
    assert_eq!(t.count_subject("Sent", "no id"), 3);
}

#[tokio::test]
async fn message_ids_come_from_the_cache_when_it_has_them() {
    let t = setup();
    let uidv = t.uidv("INBOX");
    let mut s = t
        .server
        .session();
    s.select("INBOX", false)
        .await
        .unwrap();
    for sum in s
        .fetch_summaries(&[1])
        .await
        .unwrap()
    {
        t.cache
            .put_message(
                A,
                "INBOX",
                uidv,
                &crate::cache::CachedMessage {
                    uid: sum.uid,
                    envelope: sum.envelope,
                    flags: sum.flags,
                },
            )
            .unwrap();
    }
    let seq = t.enqueue(t.copy(&[1], "Archive"));
    t.server
        .clear_calls();
    assert_eq!(
        t.exec_new(seq, NOW)
            .await,
        Outcome::Confirmed
    );
    // The Message-ID was cached: nothing was fetched.
    assert_eq!(
        t.server
            .count(F::FetchSummaries),
        0
    );
    let seq = t.enqueue(t.copy(&[2], "Archive"));
    t.server
        .clear_calls();
    assert_eq!(
        t.exec_new(seq, NOW)
            .await,
        Outcome::Confirmed
    );
    assert_eq!(
        t.server
            .count(F::FetchSummaries),
        1
    );
}

// ---------------------------------------------------------------------------------------------
// OK but ignored: retried, never reported done, confirmed once the server stops ignoring
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn ok_but_ignored_is_retried_until_it_takes_effect() {
    let cases: Vec<Case> = vec![
        (
            "set_flags",
            |t| t.set_flags(&[1], &["\\Flagged"], &["\\Seen"]),
            F::Store,
        ),
        ("move", |t| t.mv(&[1, 2], "Archive"), F::Move),
        ("copy", |t| t.copy(&[1], "Archive"), F::Copy),
        ("expunge", |t| t.expunge(&[1]), F::Expunge),
        ("append", |t| t.append(), F::Append),
    ];
    for (name, op, mutation) in cases {
        let t = setup();
        let seq = t.enqueue(op(&t));
        let handle = t
            .worker()
            .handle();
        t.server
            .fail_always(mutation, Failure::Ignore);
        let mut now = NOW;
        for round in 1..=3u32 {
            let o = t
                .exec_new(seq, now)
                .await;
            assert!(
                is_retry(&o, RetryKind::Unverified),
                "{name} round {round}: {o:?}"
            );
            assert_eq!(
                handle
                    .status(seq)
                    .unwrap(),
                CommandStatus::Queued,
                "{name}"
            );
            let Outcome::Retry { not_before, .. } = o else {
                unreachable!()
            };
            now = not_before;
        }
        t.server
            .clear_faults();
        assert_eq!(
            t.exec_new(seq, now)
                .await,
            Outcome::Confirmed,
            "{name}"
        );
        assert_eq!(
            handle
                .status(seq)
                .unwrap(),
            CommandStatus::Done
        );
        match name {
            "set_flags" => assert_eq!(
                t.server
                    .flags("INBOX", 1)
                    .unwrap(),
                strs(&["\\Flagged"])
            ),
            "move" => {
                assert_eq!(
                    t.server
                        .uids("INBOX"),
                    vec![3]
                );
                assert_eq!(
                    t.server
                        .uids("Archive")
                        .len(),
                    2
                );
            }
            "copy" => assert_eq!(t.count_subject("Archive", "m1"), 1),
            "expunge" => assert_eq!(
                t.server
                    .uids("INBOX"),
                vec![2, 3]
            ),
            "append" => assert_eq!(t.count_subject("Sent", "sent one"), 1),
            _ => unreachable!(),
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Unknown outcome: verify before retrying, never send twice
// ---------------------------------------------------------------------------------------------

/// The command takes effect but its answer is lost (`failure`): the retry must confirm it
/// from the read-back without sending `mutation` again.
async fn applied_but_unanswered(failure: Failure) {
    let cases: Vec<Case> = vec![
        (
            "set_flags",
            |t| t.set_flags(&[1, 2], &["\\Flagged"], &[]),
            F::Store,
        ),
        ("move", |t| t.mv(&[1, 2], "Archive"), F::Move),
        ("copy", |t| t.copy(&[1, 2], "Archive"), F::Copy),
        ("expunge", |t| t.expunge(&[1]), F::Expunge),
        ("append", |t| t.append(), F::Append),
    ];
    for (name, op, mutation) in cases {
        let t = setup();
        let seq = t.enqueue(op(&t));
        t.server
            .fail_next(mutation, failure.clone());
        let o = t
            .exec_new(seq, NOW)
            .await;
        assert!(is_retry(&o, RetryKind::Transient), "{name}: {o:?}");
        let Outcome::Retry { not_before, .. } = o else {
            unreachable!()
        };
        assert_eq!(
            t.exec_new(seq, not_before)
                .await,
            Outcome::Confirmed,
            "{name}"
        );
        assert_eq!(
            t.server
                .count(mutation),
            1,
            "{name}: sent once"
        );
        match name {
            "copy" => {
                assert_eq!(t.count_subject("Archive", "m1"), 1);
                assert_eq!(t.count_subject("Archive", "m2"), 1);
            }
            "move" => {
                assert_eq!(
                    t.server
                        .uids("INBOX"),
                    vec![3]
                );
                assert_eq!(
                    t.server
                        .uids("Archive")
                        .len(),
                    2
                );
            }
            "append" => assert_eq!(t.count_subject("Sent", "sent one"), 1),
            _ => {}
        }
    }
}

#[tokio::test]
async fn disconnect_after_apply_is_confirmed_without_resending() {
    applied_but_unanswered(Failure::DisconnectAfterApply).await;
}

#[tokio::test(start_paused = true)]
async fn hang_after_apply_times_out_then_is_confirmed_without_resending() {
    let started = Instant::now();
    applied_but_unanswered(Failure::HangAfterApply).await;
    // Five stalls of one command deadline each.
    assert!(started.elapsed() >= COMMAND_TIMEOUT * 5);
}

#[tokio::test]
async fn interrupted_fallback_move_finishes_without_copying_again() {
    let t = setup();
    t.server
        .set_capabilities(&["UIDPLUS"]);
    let seq = t.enqueue(t.mv(&[1, 2], "Archive"));
    // The fallback's COPY lands, then the connection drops before the expunge.
    t.server
        .fail_next(F::Copy, Failure::DisconnectAfterApply);
    assert!(is_retry(
        &t.exec_new(seq, NOW)
            .await,
        RetryKind::Transient
    ));
    assert_eq!(
        t.server
            .uids("INBOX"),
        vec![1, 2, 3]
    );
    assert_eq!(
        t.exec_new(seq, NOW + 1)
            .await,
        Outcome::Confirmed
    );
    assert_eq!(
        t.server
            .count(F::Copy),
        1
    );
    assert_eq!(
        t.server
            .uids("INBOX"),
        vec![3]
    );
    assert_eq!(
        t.server
            .uids("Archive")
            .len(),
        2
    );
}

#[tokio::test]
async fn a_lost_reply_and_then_an_ignored_resend_is_still_not_done() {
    let t = setup();
    let seq = t.enqueue(t.copy(&[1], "Archive"));
    // Dropped before it took effect: the retry must send it.
    t.server
        .fail_next(F::Copy, Failure::Disconnect);
    assert!(is_retry(
        &t.exec_new(seq, NOW)
            .await,
        RetryKind::Transient
    ));
    t.server
        .fail_next(F::Copy, Failure::Ignore);
    assert!(is_retry(
        &t.exec_new(seq, NOW + 1)
            .await,
        RetryKind::Unverified
    ));
    assert_eq!(
        t.exec_new(seq, NOW + 3)
            .await,
        Outcome::Confirmed
    );
    assert_eq!(t.count_subject("Archive", "m1"), 1);
    assert_eq!(
        t.server
            .count(F::Copy),
        3
    );
}

// ---------------------------------------------------------------------------------------------
// Permanent failures
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn a_no_answer_fails_the_command_and_resyncs() {
    let t = setup();
    let seq = t.enqueue(t.set_flags(&[1], &["\\Flagged"], &[]));
    t.server
        .fail_next(F::Store, Failure::No("[OVERQUOTA] mailbox full".into()));
    let o = t
        .exec_new(seq, NOW)
        .await;
    let Outcome::Failed { error } = o else {
        panic!("{o:?}")
    };
    assert!(error.contains("OVERQUOTA"), "{error}");
    assert_eq!(
        t.command(seq)
            .unwrap()
            .state,
        State::Failed {
            error: error.clone()
        }
    );
    assert_eq!(
        t.rec
            .resyncs(),
        vec![format!("resync {A} INBOX")]
    );
    // A failed command is not run again.
    assert_eq!(
        t.exec_new(seq, NOW + 100)
            .await,
        Outcome::Skipped
    );
    assert_eq!(
        t.worker()
            .handle()
            .status(seq)
            .unwrap(),
        CommandStatus::Failed { error }
    );
}

#[tokio::test]
async fn a_missing_mailbox_fails_the_command() {
    let t = setup();
    let seq = t.enqueue(t.copy(&[1], "Nowhere"));
    let o = t
        .exec_new(seq, NOW)
        .await;
    assert!(
        matches!(&o, Outcome::Failed { error } if error.contains("Nowhere")),
        "{o:?}"
    );
    assert_eq!(
        t.server
            .count(F::Copy),
        0
    );
    let seq = t.enqueue(Op::Expunge {
        mailbox: "Gone".into(),
        uidvalidity: 1,
        uids: vec![1],
    });
    assert!(matches!(
        t.exec_new(seq, NOW)
            .await,
        Outcome::Failed { .. }
    ));
    assert!(
        t.rec
            .resyncs()
            .contains(&format!("resync {A} Gone"))
    );
}

#[tokio::test]
async fn a_uidvalidity_change_fails_the_command_without_sending_it() {
    let t = setup();
    let seq = t.enqueue(t.set_flags(&[1], &["\\Flagged"], &[]));
    t.server
        .reset_uid_validity("INBOX");
    let o = t
        .exec_new(seq, NOW)
        .await;
    assert!(
        matches!(&o, Outcome::Failed { error } if error.contains("UIDVALIDITY")),
        "{o:?}"
    );
    assert_eq!(
        t.server
            .count(F::Store),
        0
    );
    assert_eq!(
        t.rec
            .resyncs(),
        vec![format!("resync {A} INBOX")]
    );
}

#[tokio::test]
async fn messages_that_left_the_source_but_never_arrived_fail_the_move() {
    let t = setup();
    let seq = t.enqueue(t.mv(&[1], "Archive"));
    // The move's answer is lost; meanwhile another client empties Archive.
    t.server
        .fail_next(F::Move, Failure::DisconnectAfterApply);
    assert!(is_retry(
        &t.exec_new(seq, NOW)
            .await,
        RetryKind::Transient
    ));
    let mut s = t
        .server
        .session();
    s.select("Archive", false)
        .await
        .unwrap();
    let uids = t
        .server
        .uids("Archive");
    s.store_flags(&uids, FlagOp::Add, &strs(&["\\Deleted"]))
        .await
        .unwrap();
    s.expunge_all()
        .await
        .unwrap();
    let o = t
        .exec_new(seq, NOW + 1)
        .await;
    assert!(
        matches!(&o, Outcome::Failed { error } if error.contains("not in Archive")),
        "{o:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// Restart recovery
// ---------------------------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn a_command_in_flight_at_a_crash_is_verified_before_it_is_sent_again() {
    let t = setup();
    let seq = t.enqueue(t.copy(&[1, 2], "Archive"));
    // The copy lands, then the process dies while waiting for the answer.
    t.server
        .fail_next(F::Copy, Failure::HangAfterApply);
    let mut s = t.session();
    let crashed = tokio::time::timeout(
        Duration::from_secs(5),
        execute_one(&mut s, &t.queue, None, &t.rec, seq, NOW),
    )
    .await;
    assert!(crashed.is_err());
    drop(s);
    let c = t
        .command(seq)
        .unwrap();
    assert!(matches!(c.state, State::InFlight { .. }));
    assert!(
        c.prepared
            .is_some()
    );

    // Restart: a new queue over the same store and a new worker.
    let queue = Arc::new(
        Queue::open(
            t.store
                .clone(),
        )
        .unwrap(),
    );
    let w = worker_for(&queue, [(A, &t.server)], &t.rec);
    let task = w.spawn();
    assert_eq!(
        w.handle()
            .wait(seq, Duration::from_secs(5))
            .await
            .unwrap(),
        CommandStatus::Done
    );
    task.abort();
    assert_eq!(
        t.server
            .count(F::Copy),
        1
    );
    assert_eq!(
        t.server
            .uids("Archive")
            .len(),
        2
    );
}

#[tokio::test(start_paused = true)]
async fn a_command_claimed_but_never_sent_runs_normally_after_a_restart() {
    let t = setup();
    let seq = t.enqueue(t.copy(&[1], "Archive"));
    let v = t
        .store
        .get(seq)
        .unwrap()
        .unwrap()
        .version;
    assert!(
        t.queue
            .claim(seq, v, NOW)
            .unwrap()
    );
    let w = t.worker();
    let task = w.spawn();
    assert_eq!(
        w.handle()
            .wait(seq, Duration::from_secs(5))
            .await
            .unwrap(),
        CommandStatus::Done
    );
    task.abort();
    assert_eq!(
        t.server
            .count(F::Copy),
        1
    );
    assert_eq!(t.count_subject("Archive", "m1"), 1);
}

// ---------------------------------------------------------------------------------------------
// The worker task
// ---------------------------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn worker_runs_an_accounts_commands_in_order() {
    let t = setup();
    let w = t.worker();
    let mut events = w
        .handle()
        .subscribe();
    let first = t.enqueue(t.set_flags(&[1], &["\\Flagged"], &[]));
    let second = t.enqueue(t.mv(&[1], "Archive"));
    // The flag change fails once: the move must wait for its retry.
    t.server
        .fail_next(F::Store, Failure::Disconnect);
    let task = w.spawn();
    w.handle()
        .notify();
    assert_eq!(
        w.handle()
            .wait(second, Duration::from_secs(60))
            .await
            .unwrap(),
        CommandStatus::Done
    );
    task.abort();
    let mut seen = vec![];
    while let Ok(e) = events.try_recv() {
        seen.push((
            e.seq,
            match e.outcome {
                Outcome::Confirmed => "confirmed",
                Outcome::Retry { .. } => "retry",
                _ => "other",
            },
        ));
    }
    assert_eq!(
        seen,
        vec![
            (first, "retry"),
            (first, "confirmed"),
            (second, "confirmed")
        ]
    );
    // The moved message carries the flag set before it.
    let archived = t
        .server
        .mailbox("Archive")
        .unwrap();
    let m = archived
        .messages
        .values()
        .next()
        .unwrap();
    assert!(m.has_flag("\\Flagged"));
}

#[tokio::test(start_paused = true)]
async fn worker_runs_accounts_in_parallel() {
    let a = setup();
    let b_server = server();
    let rec = Rec::default();
    let w = worker_for(&a.queue, [(A, &a.server), ("b", &b_server)], &rec);
    let stuck = a.enqueue(a.set_flags(&[1], &["\\Flagged"], &[]));
    let b_seq = a
        .queue
        .enqueue(
            "b",
            Op::SetFlags {
                mailbox: "INBOX".into(),
                uidvalidity: b_server
                    .mailbox("INBOX")
                    .unwrap()
                    .uid_validity,
                uids: vec![2],
                add: strs(&["\\Flagged"]),
                remove: vec![],
            },
            &a.cache,
        )
        .unwrap()
        .command
        .seq;
    // Account A's server stalls on the flag change.
    a.server
        .fail_next(F::Store, Failure::Hang);
    let task = w.spawn();
    let started = Instant::now();
    assert_eq!(
        w.handle()
            .wait(b_seq, Duration::from_secs(10))
            .await
            .unwrap(),
        CommandStatus::Done
    );
    assert!(started.elapsed() < COMMAND_TIMEOUT);
    assert_eq!(
        w.handle()
            .status(stuck)
            .unwrap(),
        CommandStatus::Queued
    );
    // A recovers after its deadline and a backoff.
    assert_eq!(
        w.handle()
            .wait(stuck, Duration::from_secs(120))
            .await
            .unwrap(),
        CommandStatus::Done
    );
    assert!(started.elapsed() >= COMMAND_TIMEOUT);
    task.abort();
    assert!(
        b_server
            .message("INBOX", 2)
            .unwrap()
            .has_flag("\\Flagged")
    );
}

#[tokio::test(start_paused = true)]
async fn worker_wakes_on_notify() {
    let t = setup();
    let w = t.worker();
    let task = w.spawn();
    // Let it go idle with an empty queue.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let seq = t.enqueue(t.expunge(&[3]));
    w.handle()
        .notify();
    assert_eq!(
        w.handle()
            .wait(seq, Duration::from_secs(5))
            .await
            .unwrap(),
        CommandStatus::Done
    );
    task.abort();
    assert_eq!(
        t.server
            .uids("INBOX"),
        vec![1, 2]
    );
}

#[tokio::test(start_paused = true)]
async fn wait_reports_queued_when_the_server_is_unreachable() {
    let t = setup();
    let seq = t.enqueue(t.set_flags(&[1], &["\\Flagged"], &[]));
    t.server
        .fail_always(F::Select, Failure::Disconnect);
    let w = t.worker();
    let task = w.spawn();
    let started = Instant::now();
    assert_eq!(
        w.handle()
            .wait(seq, Duration::from_secs(5))
            .await
            .unwrap(),
        CommandStatus::Queued
    );
    assert!(started.elapsed() >= Duration::from_secs(5));
    // It keeps retrying in the background and gets through once the server is back.
    t.server
        .clear_faults();
    assert_eq!(
        w.handle()
            .wait(seq, Duration::from_secs(600))
            .await
            .unwrap(),
        CommandStatus::Done
    );
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn wait_returns_at_once_for_settled_commands() {
    let t = setup();
    let ok = t.enqueue(t.expunge(&[3]));
    let bad = t.enqueue(t.copy(&[1], "Nowhere"));
    assert_eq!(
        t.exec_new(ok, NOW)
            .await,
        Outcome::Confirmed
    );
    assert!(matches!(
        t.exec_new(bad, NOW)
            .await,
        Outcome::Failed { .. }
    ));
    let h = t
        .worker()
        .handle();
    let started = Instant::now();
    assert_eq!(
        h.wait(ok, Duration::from_secs(5))
            .await
            .unwrap(),
        CommandStatus::Done
    );
    assert!(matches!(
        h.wait(bad, Duration::from_secs(5))
            .await
            .unwrap(),
        CommandStatus::Failed { .. }
    ));
    assert_eq!(started.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn a_failed_command_does_not_block_its_account() {
    let t = setup();
    let failing = t.enqueue(t.copy(&[1], "Nowhere"));
    let next = t.enqueue(t.expunge(&[3]));
    let w = t.worker();
    let task = w.spawn();
    assert_eq!(
        w.handle()
            .wait(next, Duration::from_secs(5))
            .await
            .unwrap(),
        CommandStatus::Done
    );
    assert!(matches!(
        w.handle()
            .status(failing)
            .unwrap(),
        CommandStatus::Failed { .. }
    ));
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn the_worker_backs_off_when_it_cannot_connect() {
    struct Down;
    impl Sessions for Down {
        type Server = FakeSession;
        async fn open(&self, _: &str) -> Result<FakeSession> {
            anyhow::bail!("connection refused")
        }
    }
    let t = setup();
    let seq = t.enqueue(t.expunge(&[3]));
    let w = Worker::new(
        t.queue
            .clone(),
        None,
        Arc::new(Down),
        (),
        WorkerConfig::default(),
    );
    let task = w.spawn();
    assert_eq!(
        w.handle()
            .wait(seq, Duration::from_secs(60))
            .await
            .unwrap(),
        CommandStatus::Queued
    );
    task.abort();
    // Never claimed: no attempt was made without a session.
    let c = t
        .command(seq)
        .unwrap();
    assert_eq!(c.attempts, 0);
    assert_eq!(c.state, State::Pending);
}
