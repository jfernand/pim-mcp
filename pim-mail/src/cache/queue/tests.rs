use std::sync::Arc;

use proptest::prelude::*;

use super::*;
use crate::cache::{CachedMessage, MailboxState, MemCache};
use crate::envelope::{Envelope, FlagState};

const A: &str = "acct";

fn msg(uid: u32, flags: &[&str]) -> CachedMessage {
    CachedMessage {
        uid,
        envelope: Envelope {
            subject: format!("message {uid}"),
            ..Default::default()
        },
        flags: FlagState {
            flags: flags
                .iter()
                .map(|f| f.to_string())
                .collect(),
            ..Default::default()
        },
    }
}

fn state(uidv: u32) -> MailboxState {
    MailboxState {
        uidvalidity: uidv,
        ..Default::default()
    }
}

/// INBOX under UIDVALIDITY 7 with messages 1..=3, each with a body.
fn inbox() -> MemCache {
    let c = MemCache::new();
    c.put_mailbox_state(A, "INBOX", &state(7))
        .unwrap();
    for uid in 1..=3 {
        c.put_message(A, "INBOX", 7, &msg(uid, &["\\Seen"]))
            .unwrap();
        c.put_body(A, "INBOX", 7, uid, b"raw", "text")
            .unwrap();
    }
    c
}

fn queue() -> (Arc<MemQueue>, Queue) {
    let store = Arc::new(MemQueue::new());
    let q = Queue::open(store.clone()).unwrap();
    (store, q)
}

fn strs(v: &[&str]) -> Vec<String> {
    v.iter()
        .map(|s| s.to_string())
        .collect()
}

fn set_flags(uids: &[u32], add: &[&str], remove: &[&str]) -> Op {
    Op::SetFlags {
        mailbox: "INBOX".into(),
        uidvalidity: 7,
        uids: uids.to_vec(),
        add: strs(add),
        remove: strs(remove),
    }
}

fn expunge(uids: &[u32]) -> Op {
    Op::Expunge {
        mailbox: "INBOX".into(),
        uidvalidity: 7,
        uids: uids.to_vec(),
    }
}

fn flags_of(c: &MemCache, uid: u32) -> Vec<String> {
    c.flags(A, "INBOX", 7, uid)
        .unwrap()
        .unwrap()
        .flags
}

fn uids(c: &MemCache) -> Vec<u32> {
    c.uids(A, "INBOX", 7)
        .unwrap()
}

// ---- model ----

#[test]
fn command_json_round_trips() {
    let ops = [
        set_flags(&[1, 2], &["\\Seen"], &["$Junk"]),
        Op::Move {
            from: "INBOX".into(),
            uidvalidity: 7,
            uids: vec![3],
            to: "Archive".into(),
        },
        Op::Copy {
            from: "INBOX".into(),
            uidvalidity: 7,
            uids: vec![3],
            to: "Archive".into(),
        },
        expunge(&[4]),
        Op::Append {
            mailbox: "Sent".into(),
            flags: strs(&["\\Seen"]),
            raw: b"Subject: hi\r\n\r\nbody".to_vec(),
        },
    ];
    let states = [
        State::Pending,
        State::InFlight { since: 5 },
        State::Failed { error: "no".into() },
    ];
    for (i, op) in ops
        .into_iter()
        .enumerate()
    {
        let c = Command {
            seq: i as u64,
            account: A.into(),
            created: 1,
            attempts: 2,
            state: states[i % 3].clone(),
            not_before: 9,
            prepared: (i % 2 == 0).then(|| Prepared {
                targets: vec![Target {
                    uid: Some(3),
                    message_id: "a@b".into(),
                    before: 1,
                    internal_date: 1_700_000_000,
                    size: 42,
                }],
                copied: Some(CopiedUids {
                    uid_validity: 7,
                    uids: vec![(3, 11)],
                }),
            }),
            op,
        };
        let back: Command = serde_json::from_str(&serde_json::to_string(&c).unwrap()).unwrap();
        assert_eq!(back, c);
    }
}

#[test]
fn op_mailboxes() {
    let mv = Op::Move {
        from: "INBOX".into(),
        uidvalidity: 7,
        uids: vec![1],
        to: "Archive".into(),
    };
    assert_eq!(mv.mailboxes(), vec!["INBOX", "Archive"]);
    assert!(mv.affects_locally("INBOX"));
    assert!(!mv.affects_locally("Archive"));
    let append = Op::Append {
        mailbox: "Sent".into(),
        flags: vec![],
        raw: vec![],
    };
    assert_eq!(append.mailboxes(), vec!["Sent"]);
    assert_eq!(append.source(), None);
    assert!(!append.affects_locally("Sent"));
    assert_eq!(expunge(&[1]).mailboxes(), vec!["INBOX"]);
}

// ---- apply_local ----

#[test]
fn local_effects() {
    let c = inbox();
    let before = c.message_count();
    for op in [
        Op::Copy {
            from: "INBOX".into(),
            uidvalidity: 7,
            uids: vec![1],
            to: "Archive".into(),
        },
        Op::Append {
            mailbox: "INBOX".into(),
            flags: vec![],
            raw: b"x".to_vec(),
        },
    ] {
        assert_eq!(apply_local(A, &op, &c).unwrap(), LocalEffect::None);
    }
    assert_eq!(c.message_count(), before);

    let mv = Op::Move {
        from: "INBOX".into(),
        uidvalidity: 7,
        uids: vec![1],
        to: "Archive".into(),
    };
    assert_eq!(apply_local(A, &mv, &c).unwrap(), LocalEffect::Applied);
    assert_eq!(uids(&c), vec![2, 3]);
    assert!(
        c.body(A, "INBOX", 7, 1)
            .unwrap()
            .is_none()
    );
    assert!(
        c.text(A, "INBOX", 7, 1)
            .unwrap()
            .is_none()
    );
    apply_local(A, &expunge(&[2, 99]), &c).unwrap();
    assert_eq!(uids(&c), vec![3]);
}

#[test]
fn set_flags_writes_only_flags() {
    let c = inbox();
    let env = c
        .envelope(A, "INBOX", 7, 1)
        .unwrap();
    let writes = c.writes();
    apply_local(A, &set_flags(&[1, 42], &["\\Flagged"], &["\\Seen"]), &c).unwrap();
    assert_eq!(flags_of(&c, 1), strs(&["\\Flagged"]));
    assert_eq!(
        c.envelope(A, "INBOX", 7, 1)
            .unwrap(),
        env
    );
    assert_eq!(
        c.body(A, "INBOX", 7, 1)
            .unwrap()
            .as_deref(),
        Some(&b"raw"[..])
    );
    // One flags write; the uncached UID 42 is ignored, not created.
    assert_eq!(c.writes(), writes + 1);
    assert!(
        c.flags(A, "INBOX", 7, 42)
            .unwrap()
            .is_none()
    );
    // Re-applying writes nothing.
    apply_local(A, &set_flags(&[1, 42], &["\\Flagged"], &["\\Seen"]), &c).unwrap();
    assert_eq!(c.writes(), writes + 1);
}

#[test]
fn set_flags_order_within_and_across_commands() {
    let c = inbox();
    // Within one command remove runs first, so a flag in both lists ends up set.
    apply_local(A, &set_flags(&[1], &["$X"], &["$x"]), &c).unwrap();
    assert_eq!(flags_of(&c, 1), strs(&["\\Seen", "$X"]));
    // Case-insensitive: removing \seen removes \Seen; adding \SEEN to a set flag is a no-op.
    apply_local(A, &set_flags(&[2], &[], &["\\seen"]), &c).unwrap();
    assert!(flags_of(&c, 2).is_empty());
    apply_local(A, &set_flags(&[3], &["\\SEEN"], &[]), &c).unwrap();
    assert_eq!(flags_of(&c, 3), strs(&["\\Seen"]));

    // Across commands the later one wins, and replay keeps that order.
    let (_, q) = queue();
    q.enqueue(A, set_flags(&[1], &["\\Flagged"], &[]), &c)
        .unwrap();
    q.enqueue(A, set_flags(&[1], &[], &["\\Flagged"]), &c)
        .unwrap();
    assert!(!flags_of(&c, 1).contains(&"\\Flagged".to_string()));
    q.replay_all(&c)
        .unwrap();
    assert!(!flags_of(&c, 1).contains(&"\\Flagged".to_string()));
}

#[test]
fn uidvalidity_mismatch_has_no_local_effect() {
    let c = inbox();
    c.put_mailbox_state(A, "INBOX", &state(8))
        .unwrap();
    let r = apply_local(A, &expunge(&[1]), &c).unwrap();
    assert_eq!(r, LocalEffect::UidvalidityMismatch { cached: 8 });
    assert_eq!(uids(&c), vec![1, 2, 3]);
    let r = apply_local(A, &set_flags(&[1], &["$X"], &["\\Seen"]), &c).unwrap();
    assert_eq!(r, LocalEffect::UidvalidityMismatch { cached: 8 });
    assert_eq!(flags_of(&c, 1), strs(&["\\Seen"]));
}

#[test]
fn unsynced_mailbox_counts_as_matching() {
    let c = MemCache::new();
    c.put_message(A, "INBOX", 7, &msg(1, &[]))
        .unwrap();
    assert_eq!(
        apply_local(A, &expunge(&[1]), &c).unwrap(),
        LocalEffect::Applied
    );
    assert!(uids(&c).is_empty());
}

// ---- enqueue and replay ----

#[test]
fn enqueue_stores_then_applies() {
    let c = inbox();
    let (store, q) = queue();
    let e = q
        .enqueue(A, expunge(&[1]), &c)
        .unwrap();
    assert_eq!(
        e.command
            .seq,
        1
    );
    assert_eq!(
        e.command
            .state,
        State::Pending
    );
    assert_eq!(
        e.local
            .unwrap(),
        LocalEffect::Applied
    );
    assert_eq!(uids(&c), vec![2, 3]);
    assert_eq!(
        store
            .get(1)
            .unwrap()
            .unwrap()
            .command,
        e.command
    );
}

#[test]
fn queue_write_failure_leaves_cache_untouched() {
    let c = inbox();
    let (store, q) = queue();
    store.fail_writes_after(0);
    assert!(
        q.enqueue(A, expunge(&[1]), &c)
            .is_err()
    );
    assert_eq!(uids(&c), vec![1, 2, 3]);
    store.heal();
    assert!(
        q.list(None)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn crash_between_enqueue_and_apply_is_repaired_by_replay() {
    let c = inbox();
    let store = Arc::new(MemQueue::new());
    let q = Queue::open(store.clone()).unwrap();
    c.fail_writes_after(0);
    let e = q
        .enqueue(A, expunge(&[1]), &c)
        .unwrap();
    assert!(
        e.local
            .is_err()
    );
    let e = q
        .enqueue(A, set_flags(&[2], &["$X"], &[]), &c)
        .unwrap();
    assert!(
        e.local
            .is_err()
    );
    assert_eq!(uids(&c), vec![1, 2, 3]);
    assert_eq!(
        q.list(None)
            .unwrap()
            .len(),
        2
    );

    // "Restart": a new Queue over the same store, cache writes working again.
    drop(q);
    c.heal();
    let q = Queue::open(store).unwrap();
    q.replay_all(&c)
        .unwrap();
    assert_eq!(uids(&c), vec![2, 3]);
    assert_eq!(flags_of(&c, 2), strs(&["\\Seen", "$X"]));
}

#[test]
fn seq_continues_after_restart() {
    let c = inbox();
    let (store, q) = queue();
    for _ in 0..3 {
        q.enqueue(A, set_flags(&[1], &["$X"], &[]), &c)
            .unwrap();
    }
    q.remove(1)
        .unwrap();
    let q = Queue::open(store.clone()).unwrap();
    let e = q
        .enqueue(A, expunge(&[1]), &c)
        .unwrap();
    assert_eq!(
        e.command
            .seq,
        4
    );
    let seqs: Vec<u64> = q
        .list(None)
        .unwrap()
        .iter()
        .map(|s| {
            s.command
                .seq
        })
        .collect();
    assert_eq!(seqs, vec![2, 3, 4]);
}

#[test]
fn seq_is_never_reused_after_the_queue_empties_and_restarts() {
    let c = inbox();
    let (store, q) = queue();
    for _ in 0..3 {
        q.enqueue(A, set_flags(&[1], &["$X"], &[]), &c)
            .unwrap();
    }
    for seq in 1..=3 {
        q.remove(seq)
            .unwrap();
    }
    assert_eq!(
        store
            .last_seq()
            .unwrap(),
        None
    );
    assert_eq!(
        store
            .seq_high_water()
            .unwrap(),
        3
    );
    let q = Queue::open(store.clone()).unwrap();
    let e = q
        .enqueue(A, expunge(&[1]), &c)
        .unwrap();
    assert_eq!(
        e.command
            .seq,
        4
    );
    // The mark never goes down.
    store
        .set_seq_high_water(2)
        .unwrap();
    assert_eq!(
        store
            .seq_high_water()
            .unwrap(),
        4
    );
}

#[test]
fn replay_never_resurrects_deleted_mail() {
    let c = inbox();
    let (_, q) = queue();
    q.enqueue(A, expunge(&[2]), &c)
        .unwrap();
    q.enqueue(A, set_flags(&[3], &[], &["\\Seen"]), &c)
        .unwrap();
    // A sync, before the worker ran the commands, writes the server's view back...
    for uid in 1..=3 {
        c.put_message(A, "INBOX", 7, &msg(uid, &["\\Seen"]))
            .unwrap();
    }
    assert_eq!(uids(&c), vec![1, 2, 3]);
    // ...then replays the mailbox before its checkpoint.
    q.replay_mailbox(&c, A, "INBOX", 7)
        .unwrap();
    assert_eq!(uids(&c), vec![1, 3]);
    assert!(flags_of(&c, 3).is_empty());
}

#[test]
fn replay_mailbox_only_touches_that_mailbox_and_account() {
    let c = inbox();
    c.put_message(A, "Archive", 7, &msg(1, &[]))
        .unwrap();
    c.put_message("other", "INBOX", 7, &msg(1, &[]))
        .unwrap();
    let (_, q) = queue();
    let archive = Op::Expunge {
        mailbox: "Archive".into(),
        uidvalidity: 7,
        uids: vec![1],
    };
    c.fail_writes_after(0);
    q.enqueue(A, archive, &c)
        .unwrap();
    q.enqueue("other", expunge(&[1]), &c)
        .unwrap();
    q.enqueue(A, expunge(&[1]), &c)
        .unwrap();
    c.heal();
    q.replay_mailbox(&c, A, "INBOX", 7)
        .unwrap();
    assert_eq!(uids(&c), vec![2, 3]);
    assert_eq!(
        c.uids(A, "Archive", 7)
            .unwrap(),
        vec![1]
    );
    assert_eq!(
        c.uids("other", "INBOX", 7)
            .unwrap(),
        vec![1]
    );
}

#[test]
fn replay_skips_failed_commands_but_not_in_flight() {
    let c = inbox();
    let (_, q) = queue();
    c.fail_writes_after(0);
    let failed = q
        .enqueue(A, expunge(&[1]), &c)
        .unwrap()
        .command;
    let flying = q
        .enqueue(A, expunge(&[2]), &c)
        .unwrap()
        .command;
    c.heal();
    let v = |seq| {
        q.store()
            .get(seq)
            .unwrap()
            .unwrap()
            .version
    };
    assert!(
        q.transition(
            failed.seq,
            v(failed.seq),
            State::Failed { error: "NO".into() }
        )
        .unwrap()
    );
    assert!(
        q.claim(flying.seq, v(flying.seq), 100)
            .unwrap()
    );
    q.replay_all(&c)
        .unwrap();
    assert_eq!(uids(&c), vec![1, 3]);
    q.replay_mailbox(&c, A, "INBOX", 7)
        .unwrap();
    assert_eq!(uids(&c), vec![1, 3]);
}

// ---- store semantics ----

#[test]
fn cas_transitions() {
    let c = inbox();
    let (_, q) = queue();
    let seq = q
        .enqueue(A, expunge(&[1]), &c)
        .unwrap()
        .command
        .seq;
    let v0 = q
        .store()
        .get(seq)
        .unwrap()
        .unwrap()
        .version;
    assert!(
        q.claim(seq, v0, 10)
            .unwrap()
    );
    let s = q
        .store()
        .get(seq)
        .unwrap()
        .unwrap();
    assert_eq!(
        s.command
            .state,
        State::InFlight { since: 10 }
    );
    assert_eq!(
        s.command
            .attempts,
        1
    );
    assert!(s.version > v0);
    // A stale worker holding v0 can neither claim nor overwrite.
    assert!(
        !q.claim(seq, v0, 11)
            .unwrap()
    );
    assert!(
        !q.transition(seq, v0, State::Pending)
            .unwrap()
    );
    // Claiming needs Pending, even at the current version.
    assert!(
        !q.claim(seq, s.version, 12)
            .unwrap()
    );
    assert!(
        q.transition(seq, s.version, State::Pending)
            .unwrap()
    );
    // A missing command never transitions.
    q.remove(seq)
        .unwrap();
    assert!(
        !q.transition(seq, s.version, State::Pending)
            .unwrap()
    );
    assert!(
        !q.store()
            .replace(&s.command, s.version)
            .unwrap()
    );
}

#[test]
fn store_lists_in_seq_order_per_account_and_rejects_duplicates() {
    let c = inbox();
    let (store, q) = queue();
    for acct in ["x", "y", "x"] {
        q.enqueue(acct, expunge(&[9]), &c)
            .unwrap();
    }
    let seqs = |a| {
        store
            .list(a)
            .unwrap()
            .into_iter()
            .map(|s| {
                s.command
                    .seq
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(seqs(None), vec![1, 2, 3]);
    assert_eq!(seqs(Some("x")), vec![1, 3]);
    assert_eq!(
        store
            .last_seq()
            .unwrap(),
        Some(3)
    );
    let dup = store
        .get(2)
        .unwrap()
        .unwrap()
        .command;
    assert!(
        store
            .insert(&dup)
            .is_err()
    );
}

// ---- UIDVALIDITY changes ----

#[test]
fn fail_stale_marks_commands_failed() {
    let c = inbox();
    let (_, q) = queue();
    let ex = q
        .enqueue(A, expunge(&[1]), &c)
        .unwrap()
        .command
        .seq;
    let other = q
        .enqueue(
            A,
            Op::Expunge {
                mailbox: "Archive".into(),
                uidvalidity: 7,
                uids: vec![1],
            },
            &c,
        )
        .unwrap()
        .command
        .seq;
    let append = q
        .enqueue(
            A,
            Op::Append {
                mailbox: "INBOX".into(),
                flags: vec![],
                raw: vec![],
            },
            &c,
        )
        .unwrap()
        .command
        .seq;
    // In flight: a stale worker's later write must not clobber the failure.
    let v = q
        .store()
        .get(ex)
        .unwrap()
        .unwrap()
        .version;
    q.claim(ex, v, 1)
        .unwrap();
    let v_inflight = q
        .store()
        .get(ex)
        .unwrap()
        .unwrap()
        .version;

    assert_eq!(
        q.fail_stale(A, "INBOX", 8)
            .unwrap(),
        vec![ex]
    );
    let state = |seq| {
        q.store()
            .get(seq)
            .unwrap()
            .unwrap()
            .command
            .state
    };
    assert!(matches!(state(ex), State::Failed { .. }));
    assert_eq!(state(other), State::Pending);
    assert_eq!(state(append), State::Pending);
    assert!(
        !q.transition(ex, v_inflight, State::Pending)
            .unwrap()
    );
    // Idempotent: nothing left to fail.
    assert!(
        q.fail_stale(A, "INBOX", 8)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn replay_mailbox_under_new_uidvalidity_fails_old_commands() {
    let c = inbox();
    let (_, q) = queue();
    c.fail_writes_after(0);
    let seq = q
        .enqueue(A, expunge(&[1]), &c)
        .unwrap()
        .command
        .seq;
    c.heal();
    // The server now reports UIDVALIDITY 8; sync wrote UID 1 under it.
    c.put_message(A, "INBOX", 8, &msg(1, &[]))
        .unwrap();
    q.replay_mailbox(&c, A, "INBOX", 8)
        .unwrap();
    assert_eq!(
        c.uids(A, "INBOX", 8)
            .unwrap(),
        vec![1]
    );
    assert!(matches!(
        q.store()
            .get(seq)
            .unwrap()
            .unwrap()
            .command
            .state,
        State::Failed { .. }
    ));
}

// ---- idempotence, property-tested ----

const MBOXES: [&str; 3] = ["INBOX", "Archive", "Trash"];
const FLAGS: [&str; 4] = ["\\Seen", "\\seen", "\\Flagged", "$X"];

fn flag_list() -> impl Strategy<Value = Vec<String>> {
    proptest::collection::vec(proptest::sample::select(&FLAGS[..]), 0..3).prop_map(|v| {
        v.into_iter()
            .map(String::from)
            .collect()
    })
}

fn op_strategy() -> impl Strategy<Value = Op> {
    let mbox = proptest::sample::select(&MBOXES[..]).prop_map(String::from);
    let uids = proptest::collection::vec(1u32..6, 0..4);
    let uidv = 1u32..3;
    prop_oneof![
        (
            mbox.clone(),
            uidv.clone(),
            uids.clone(),
            flag_list(),
            flag_list()
        )
            .prop_map(|(mailbox, uidvalidity, uids, add, remove)| Op::SetFlags {
                mailbox,
                uidvalidity,
                uids,
                add,
                remove
            }),
        (mbox.clone(), uidv.clone(), uids.clone(), mbox.clone()).prop_map(
            |(from, uidvalidity, uids, to)| Op::Move {
                from,
                uidvalidity,
                uids,
                to
            }
        ),
        (mbox.clone(), uidv.clone(), uids.clone(), mbox.clone()).prop_map(
            |(from, uidvalidity, uids, to)| Op::Copy {
                from,
                uidvalidity,
                uids,
                to
            }
        ),
        (mbox.clone(), uidv, uids).prop_map(|(mailbox, uidvalidity, uids)| Op::Expunge {
            mailbox,
            uidvalidity,
            uids
        }),
        (mbox, flag_list()).prop_map(|(mailbox, flags)| Op::Append {
            mailbox,
            flags,
            raw: vec![]
        }),
    ]
}

/// (mailbox index, uidv, uid, flags, has body)
type Seed = (usize, u32, u32, Vec<String>, bool);

fn cache_strategy() -> impl Strategy<Value = (Vec<Option<u32>>, Vec<Seed>)> {
    (
        proptest::collection::vec(proptest::option::of(1u32..3), 3),
        proptest::collection::vec(
            (0usize..3, 1u32..3, 1u32..6, flag_list(), any::<bool>()),
            0..12,
        ),
    )
}

fn build((states, seeds): &(Vec<Option<u32>>, Vec<Seed>)) -> MemCache {
    let c = MemCache::new();
    for (i, s) in states
        .iter()
        .enumerate()
    {
        if let Some(v) = s {
            c.put_mailbox_state(A, MBOXES[i], &state(*v))
                .unwrap();
        }
    }
    for (m, uidv, uid, flags, body) in seeds {
        let mut cm = msg(*uid, &[]);
        cm.flags
            .flags = flags.clone();
        c.put_message(A, MBOXES[*m], *uidv, &cm)
            .unwrap();
        if *body {
            c.put_body(A, MBOXES[*m], *uidv, *uid, b"raw", "text")
                .unwrap();
        }
    }
    c
}

type Snapshot = Vec<(
    String,
    u32,
    u32,
    Option<FlagState>,
    Option<Vec<u8>>,
    Option<String>,
)>;

/// Every record of the account. Flags are a set: with `as_set` their order is normalized.
fn snapshot_with(c: &MemCache, as_set: bool) -> Snapshot {
    let mut out = Vec::new();
    for m in MBOXES {
        for uidv in 1..3 {
            for uid in c
                .uids(A, m, uidv)
                .unwrap()
            {
                out.push((
                    m.to_owned(),
                    uidv,
                    uid,
                    c.flags(A, m, uidv, uid)
                        .unwrap()
                        .map(|mut f| {
                            if as_set {
                                f.flags
                                    .sort();
                            }
                            f
                        }),
                    c.body(A, m, uidv, uid)
                        .unwrap(),
                    c.text(A, m, uidv, uid)
                        .unwrap(),
                ));
            }
        }
    }
    out
}

/// Every record, exactly (flag order included).
fn snapshot(c: &MemCache) -> Snapshot {
    snapshot_with(c, false)
}

proptest! {
    #[test]
    fn applying_an_op_twice_equals_once(seed in cache_strategy(), op in op_strategy()) {
        let once = build(&seed);
        let r1 = apply_local(A, &op, &once).unwrap();
        let twice = build(&seed);
        apply_local(A, &op, &twice).unwrap();
        let r2 = apply_local(A, &op, &twice).unwrap();
        prop_assert_eq!(r1, r2);
        prop_assert_eq!(snapshot(&once), snapshot(&twice));
    }

    #[test]
    fn replaying_a_queue_again_changes_nothing(
        seed in cache_strategy(),
        ops in proptest::collection::vec(op_strategy(), 0..8),
    ) {
        let c = build(&seed);
        let (_, q) = queue();
        for op in ops {
            q.enqueue(A, op, &c).unwrap();
        }
        // Across several commands a flag removed and re-added may change position, so the
        // flags are compared as sets (case and spelling still exact).
        let after_enqueue = snapshot_with(&c, true);
        q.replay_all(&c).unwrap();
        prop_assert_eq!(&snapshot_with(&c, true), &after_enqueue);
        q.replay_all(&c).unwrap();
        prop_assert_eq!(&snapshot_with(&c, true), &after_enqueue);
    }
}
