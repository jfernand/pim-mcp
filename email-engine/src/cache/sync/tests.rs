//! Sync against the fake server and [`MemCache`]: each phase, the checkpoint, crashes at every
//! write, server faults, replay, and a property test of random server changes.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Duration, FixedOffset};
use proptest::prelude::*;

use super::*;
use crate::cache::MemCache;
use crate::cache::memory::Snapshot;
use crate::cache::queue::{MemQueue, Op as QOp, Queue, State};
use crate::fake::{Failure, FakeServer, Fault, Op, rfc822};
use crate::imap::SpecialUse;
use crate::mail_server::FlagOp;

const A: &str = "acct";
const INBOX: &str = "INBOX";
const NOW: i64 = 1_800_000_000;

fn opts() -> SyncOptions {
    SyncOptions {
        clock: || NOW,
        ..SyncOptions::default()
    }
}

fn date(i: u32) -> DateTime<FixedOffset> {
    DateTime::parse_from_rfc3339("2026-01-01T09:00:00+00:00").unwrap() + Duration::days(i.into())
}

fn strings(fs: &[&str]) -> Vec<String> {
    fs.iter()
        .map(|f| (*f).to_owned())
        .collect()
}

/// Add message number `i` to INBOX; returns its UID.
fn add(s: &FakeServer, i: u32, seen: bool) -> u32 {
    let flags: &[&str] = if seen { &["\\Seen"] } else { &[] };
    s.add_message_with(
        INBOX,
        rfc822(
            &format!("Sender {i} <s{i}@example.com>"),
            &format!("Message {i}"),
            "body",
        ),
        flags,
        date(i),
    )
}

/// A server whose INBOX has `n` messages, UIDs 1..=n; every third one is seen.
fn server(n: u32) -> FakeServer {
    let s = FakeServer::new();
    for i in 1..=n {
        add(&s, i, i % 3 == 0);
    }
    s
}

fn no_condstore(s: &FakeServer) {
    s.set_capabilities(&["MOVE", "UIDPLUS"]);
}

async fn sync_with(s: &FakeServer, c: &MemCache, o: &SyncOptions) -> Result<SyncReport> {
    sync_mailbox(&mut s.session(), c, &NoReplay, A, INBOX, o).await
}

async fn sync(s: &FakeServer, c: &MemCache) -> SyncReport {
    sync_with(s, c, &opts())
        .await
        .unwrap()
}

/// The cache a from-scratch sync of the server's current state produces.
async fn reference(s: &FakeServer) -> Snapshot {
    let c = MemCache::new();
    sync(s, &c).await;
    c.snapshot()
}

async fn store(s: &FakeServer, uids: &[u32], op: FlagOp, flags: &[&str]) {
    let mut x = s.session();
    x.select(INBOX, false)
        .await
        .unwrap();
    x.store_flags(uids, op, &strings(flags))
        .await
        .unwrap();
}

async fn expunge(s: &FakeServer, uids: &[u32]) {
    store(s, uids, FlagOp::Add, &["\\Deleted"]).await;
    let mut x = s.session();
    x.select(INBOX, false)
        .await
        .unwrap();
    x.expunge_all()
        .await
        .unwrap();
}

fn state(c: &MemCache) -> Option<MailboxState> {
    c.mailbox_state(A, INBOX)
        .unwrap()
}

/// Checked independently of sync: under the server's UIDVALIDITY the cache holds every server
/// message from `backfill_below` up, and below it only server messages (a crashed windowed
/// sync can leave some there); each with the server's flags and subject; nothing else; and a
/// checkpoint whose counts agree.
fn assert_mirrors(s: &FakeServer, c: &MemCache) {
    assert_mirrors_except(s, c, &BTreeSet::new());
}

/// [`assert_mirrors`], except that `removed` (UIDs live commands removed locally) must be
/// absent.
fn assert_mirrors_except(s: &FakeServer, c: &MemCache, removed: &BTreeSet<u32>) {
    let mb = s
        .mailbox(INBOX)
        .unwrap();
    let st = state(c).expect("a checkpoint");
    assert_eq!(st.uidvalidity, mb.uid_validity);
    let cached = c
        .uids(A, INBOX, st.uidvalidity)
        .unwrap();
    let above: Vec<u32> = mb
        .messages
        .keys()
        .copied()
        .filter(|&u| u >= st.backfill_below && !removed.contains(&u))
        .collect();
    assert!(
        cached
            .iter()
            .all(|u| !removed.contains(u)),
        "a locally removed message was resurrected"
    );
    assert_eq!(
        cached
            .iter()
            .copied()
            .filter(|&u| u >= st.backfill_below)
            .collect::<Vec<_>>(),
        above
    );
    assert_eq!(
        c.message_count(),
        cached.len(),
        "records under another UIDVALIDITY"
    );
    let want = cached;
    let mut unread = 0;
    for uid in &want {
        let m = mb
            .messages
            .get(uid)
            .unwrap_or_else(|| panic!("{uid} is cached but not on the server"));
        let f = c
            .flags(A, INBOX, st.uidvalidity, *uid)
            .unwrap()
            .unwrap();
        assert_eq!(
            f.flags
                .iter()
                .cloned()
                .collect::<BTreeSet<_>>(),
            m.flags,
            "flags of {uid}"
        );
        let e = c
            .envelope(A, INBOX, st.uidvalidity, *uid)
            .unwrap()
            .unwrap();
        assert!(String::from_utf8_lossy(&m.raw).contains(&format!("Subject: {}\r\n", e.subject)));
        if !m.has_flag("\\Seen") {
            unread += 1;
        }
    }
    assert_eq!(st.exists as usize, want.len());
    assert_eq!(st.unread, unread);
    assert_eq!(
        st.server_exists as usize,
        mb.messages
            .len()
    );
    assert!(st.uidnext <= mb.uid_next);
    assert_eq!(st.last_sync, NOW);
}

async fn run(
    s: &FakeServer,
    c: &MemCache,
    replay: &(dyn Replay + Sync),
    o: &SyncOptions,
) -> Result<SyncReport> {
    sync_mailbox(&mut s.session(), c, replay, A, INBOX, o).await
}

/// Run the sync from `base` uninterrupted, then once per write it makes with that write (and
/// every later one) failing: each failed sync must leave the old checkpoint, and a clean sync
/// after it must end with exactly the uninterrupted sync's cache. Returns that cache.
async fn assert_crash_safe(
    s: &FakeServer,
    base: &Snapshot,
    replay: &(dyn Replay + Sync),
    o: &SyncOptions,
) -> Snapshot {
    let c = MemCache::from_snapshot(base.clone());
    run(s, &c, replay, o)
        .await
        .unwrap();
    let expected = c.snapshot();
    let total = c.writes();
    assert!(total > 0);
    let old = base
        .states
        .get(&(A.to_owned(), INBOX.to_owned()))
        .cloned();
    for n in 0..total {
        let c = MemCache::from_snapshot(base.clone());
        c.fail_writes_after(n);
        assert!(
            run(s, &c, replay, o)
                .await
                .is_err(),
            "write {n} of {total} failed but the sync succeeded"
        );
        assert_eq!(
            state(&c),
            old,
            "checkpoint moved by a crash at write {n} of {total}"
        );
        c.heal();
        run(s, &c, replay, o)
            .await
            .unwrap();
        assert_eq!(c.snapshot(), expected, "crash at write {n} of {total}");
    }
    expected
}

// ----- phases -----

#[tokio::test]
async fn first_sync_fetches_everything_and_writes_the_checkpoint() {
    let s = server(5);
    let c = MemCache::new();
    let r = sync(&s, &c).await;
    assert!(r.fresh);
    assert_eq!(r.uidvalidity_changed, None);
    assert_eq!(r.fetched, 5);
    let st = state(&c).unwrap();
    assert_eq!(r.state, st);
    assert_eq!(st.uidnext, 6);
    assert_eq!(st.exists, 5);
    assert_eq!(st.unread, 4, "only message 3 is seen");
    assert_eq!(st.highest_modseq, Some(6));
    assert_eq!(st.backfill_below, 0);
    assert!(!st.backfill_pending());
    assert_mirrors(&s, &c);
    assert_eq!(
        s.count(Op::FetchFlags),
        0,
        "a fresh sync's summaries carry the flags"
    );
}

#[tokio::test]
async fn empty_mailbox() {
    let s = FakeServer::new();
    let c = MemCache::new();
    let r = sync(&s, &c).await;
    assert_eq!(r.fetched, 0);
    assert_eq!(
        r.state
            .uidnext,
        1
    );
    assert_eq!(
        r.state
            .exists,
        0
    );
    assert_mirrors(&s, &c);
    assert_eq!(s.count(Op::FetchSummaries), 0);

    s.clear_calls();
    let r = sync(&s, &c).await;
    assert!(r.unchanged);
    assert_eq!(s.count(Op::Search), 0);
    assert_eq!(
        s.count(Op::FetchFlags),
        0,
        "no flags to fetch in an empty mailbox"
    );

    add(&s, 1, false);
    let r = sync(&s, &c).await;
    assert_eq!(r.fetched, 1);
    assert_mirrors(&s, &c);
}

#[tokio::test]
async fn incremental_sync_fetches_only_new_mail() {
    let s = server(5);
    let c = MemCache::new();
    sync(&s, &c).await;
    add(&s, 6, false);
    add(&s, 7, true);
    s.clear_calls();
    let writes = c.writes();
    let r = sync(&s, &c).await;
    assert!(!r.fresh);
    assert_eq!(r.fetched, 2);
    assert_eq!(r.flags_updated, 0);
    assert_eq!(c.writes() - writes, 3, "two messages and the checkpoint");
    assert_eq!(s.count(Op::FetchSummaries), 1);
    assert_mirrors(&s, &c);
    assert_eq!(c.snapshot(), reference(&s).await);
}

#[tokio::test]
async fn flag_changes_with_condstore_use_changedsince() {
    let s = server(5);
    let c = MemCache::new();
    sync(&s, &c).await;
    store(&s, &[2], FlagOp::Add, &["\\Flagged"]).await;
    store(&s, &[3], FlagOp::Remove, &["\\Seen"]).await;
    let writes = c.writes();
    let r = sync(&s, &c).await;
    assert!(r.unchanged, "no new mail, no expunge: SEARCH skipped");
    assert_eq!(r.flags_updated, 2);
    assert_eq!(
        c.writes() - writes,
        3,
        "two flags records and the checkpoint"
    );
    assert_eq!(
        r.state
            .unread,
        5
    );
    assert_eq!(
        r.state
            .highest_modseq,
        Some(8)
    );
    assert_mirrors(&s, &c);
    assert_eq!(c.snapshot(), reference(&s).await);
}

#[tokio::test]
async fn flag_changes_without_condstore_diff_all_flags() {
    let s = server(5);
    no_condstore(&s);
    let c = MemCache::new();
    sync(&s, &c).await;
    assert_eq!(
        state(&c)
            .unwrap()
            .highest_modseq,
        None
    );
    store(&s, &[2], FlagOp::Add, &["\\Flagged"]).await;
    store(&s, &[3], FlagOp::Remove, &["\\Seen"]).await;
    let writes = c.writes();
    s.clear_calls();
    let r = sync(&s, &c).await;
    assert_eq!(s.count(Op::FetchFlags), 1);
    assert_eq!(r.flags_updated, 2, "only records that differ are rewritten");
    assert_eq!(c.writes() - writes, 3);
    assert_mirrors(&s, &c);
    assert_eq!(c.snapshot(), reference(&s).await);
}

#[tokio::test]
async fn flags_without_condstore_are_read_in_chunks() {
    let n = FLAGS_CHUNK as u32 + 3;
    let s = FakeServer::new();
    no_condstore(&s);
    for i in 1..=n {
        s.add_message_with(
            INBOX,
            format!("Message-ID: <{i}@x>\r\nSubject: {i}\r\n\r\nb\r\n"),
            &["\\Seen"],
            date(1),
        );
    }
    let c = MemCache::new();
    sync(&s, &c).await;
    // One change in each chunk.
    store(&s, &[1], FlagOp::Remove, &["\\Seen"]).await;
    store(&s, &[n], FlagOp::Add, &["\\Flagged"]).await;
    s.clear_calls();
    let r = sync(&s, &c).await;
    assert_eq!(s.count(Op::FetchFlags), 2);
    assert_eq!(r.flags_updated, 2);
    assert_eq!(
        r.state
            .unread,
        1
    );
    assert!(
        c.flags(
            A,
            INBOX,
            r.state
                .uidvalidity,
            n
        )
        .unwrap()
        .unwrap()
        .has("\\Flagged")
    );
    assert_mirrors(&s, &c);
}

#[tokio::test]
async fn condstore_appearing_or_vanishing_between_syncs() {
    let s = server(4);
    no_condstore(&s);
    let c = MemCache::new();
    sync(&s, &c).await;
    s.set_capabilities(&["MOVE", "UIDPLUS", "CONDSTORE"]);
    store(&s, &[1], FlagOp::Add, &["\\Answered"]).await;
    sync(&s, &c).await;
    assert_mirrors(&s, &c);
    assert_eq!(c.snapshot(), reference(&s).await);
    no_condstore(&s);
    sync(&s, &c).await;
    assert_eq!(c.snapshot(), reference(&s).await);
}

#[tokio::test]
async fn unchanged_mailbox_costs_select_only() {
    let s = server(3);
    let c = MemCache::new();
    sync(&s, &c).await;
    s.clear_calls();
    let writes = c.writes();
    let r = sync(&s, &c).await;
    assert!(r.unchanged);
    assert_eq!(s.calls(), vec![Op::Capability, Op::Select]);
    assert_eq!(c.writes() - writes, 1, "the checkpoint only");
}

#[tokio::test]
async fn expunged_messages_are_removed_with_their_bodies() {
    let s = server(5);
    let c = MemCache::new();
    sync(&s, &c).await;
    let uidv = state(&c)
        .unwrap()
        .uidvalidity;
    c.put_body(A, INBOX, uidv, 2, b"raw", "text")
        .unwrap();
    expunge(&s, &[2, 4]).await;
    let r = sync(&s, &c).await;
    assert_eq!(r.expunged, 2);
    assert!(
        c.body(A, INBOX, uidv, 2)
            .unwrap()
            .is_none()
    );
    assert!(
        c.text(A, INBOX, uidv, 2)
            .unwrap()
            .is_none()
    );
    assert_mirrors(&s, &c);
    assert_eq!(c.snapshot(), reference(&s).await);
}

#[tokio::test]
async fn uidvalidity_change_refetches_and_clears_the_old_records() {
    let s = server(3);
    let c = MemCache::new();
    sync(&s, &c).await;
    let old = state(&c)
        .unwrap()
        .uidvalidity;
    c.put_body(A, INBOX, old, 1, b"raw", "text")
        .unwrap();
    let new = s.reset_uid_validity(INBOX);
    add(&s, 4, false);
    let r = sync(&s, &c).await;
    assert!(r.fresh);
    assert_eq!(r.uidvalidity_changed, Some(old));
    assert_eq!(
        r.state
            .uidvalidity,
        new
    );
    assert_eq!(r.fetched, 4);
    assert!(
        c.uids(A, INBOX, old)
            .unwrap()
            .is_empty()
    );
    assert!(
        c.body(A, INBOX, old, 1)
            .unwrap()
            .is_none()
    );
    assert_mirrors(&s, &c);
    assert_eq!(c.snapshot(), reference(&s).await);
}

#[tokio::test]
async fn summaries_are_fetched_in_chunks_newest_first() {
    let s = server(5);
    let o = SyncOptions { chunk: 2, ..opts() };
    let c = MemCache::new();
    sync_with(&s, &c, &o)
        .await
        .unwrap();
    assert_eq!(s.count(Op::FetchSummaries), 3);
    assert_mirrors(&s, &c);

    // A connection lost on the second chunk leaves the newest chunk cached and no checkpoint.
    let c = MemCache::new();
    s.inject(
        Fault::new(Failure::Disconnect)
            .on(Op::FetchSummaries)
            .nth(2),
    );
    assert!(
        sync_with(&s, &c, &o)
            .await
            .is_err()
    );
    let uidv = s
        .mailbox(INBOX)
        .unwrap()
        .uid_validity;
    assert_eq!(
        c.uids(A, INBOX, uidv)
            .unwrap(),
        vec![4, 5]
    );
    assert_eq!(state(&c), None);
    sync_with(&s, &c, &o)
        .await
        .unwrap();
    assert_mirrors(&s, &c);
}

/// `UID SEARCH UID n:*` with `n` above every UID still matches the highest message. Sync
/// finds new mail by `uid >= uidnext`, so when the newest messages are gone nothing is
/// refetched.
#[tokio::test]
async fn uidnext_above_every_uid_fetches_nothing() {
    let s = server(5);
    let c = MemCache::new();
    sync(&s, &c).await;
    expunge(&s, &[4, 5]).await;
    let mut x = s.session();
    x.select(INBOX, false)
        .await
        .unwrap();
    assert_eq!(
        x.search("UID 6:*")
            .await
            .unwrap(),
        vec![3],
        "the quirk"
    );
    s.clear_calls();
    let r = sync(&s, &c).await;
    assert_eq!(r.fetched, 0);
    assert_eq!(s.count(Op::FetchSummaries), 0);
    assert_eq!(r.expunged, 2);
    assert_eq!(
        r.state
            .uidnext,
        6
    );
    assert_mirrors(&s, &c);
}

#[tokio::test]
async fn first_sync_window_then_backfill_newest_first() {
    let s = server(10);
    let o = SyncOptions {
        max_initial: Some(3),
        backfill: Some(4),
        chunk: 2,
        ..opts()
    };
    let c = MemCache::new();
    let r = sync_with(&s, &c, &o)
        .await
        .unwrap();
    assert_eq!(r.fetched, 3);
    assert_eq!(
        r.state
            .backfill_below,
        8
    );
    assert!(
        r.state
            .backfill_pending()
    );
    assert_eq!(
        r.state
            .uidnext,
        11
    );
    assert_mirrors(&s, &c);

    // New mail is fetched in full, plus up to `backfill` older messages.
    add(&s, 11, false);
    add(&s, 12, false);
    expunge(&s, &[9]).await;
    let r = sync_with(&s, &c, &o)
        .await
        .unwrap();
    assert_eq!(r.fetched, 2 + 4);
    assert_eq!(r.expunged, 1);
    assert_eq!(
        r.state
            .backfill_below,
        4
    );
    assert_mirrors(&s, &c);

    // backfill: Some(0) leaves the gap alone. With a backfill pending, SEARCH is not skipped:
    // only it can tell whether a covered message is missing.
    s.clear_calls();
    let r = sync_with(
        &s,
        &c,
        &SyncOptions {
            backfill: Some(0),
            ..o
        },
    )
    .await
    .unwrap();
    assert!(!r.unchanged);
    assert_eq!(r.fetched, 0);
    assert_eq!(
        r.state
            .backfill_below,
        4
    );
    assert_eq!(s.count(Op::Search), 1);

    let r = sync_with(&s, &c, &o)
        .await
        .unwrap();
    assert_eq!(r.fetched, 3);
    assert_eq!(
        r.state
            .backfill_below,
        0
    );
    assert_mirrors(&s, &c);
    assert_eq!(c.snapshot(), reference(&s).await);
}

/// Found by the property test: an interrupted first sync left message 5 cached; the next
/// first sync fetched only the newer window and skips the flags pass, so 5 kept stale flags.
/// A fresh sync now keeps only what it fetched.
#[tokio::test]
async fn interrupted_first_sync_leaves_no_stale_records_below_the_window() {
    let s = server(5);
    let o = SyncOptions {
        max_initial: Some(1),
        ..opts()
    };
    let c = MemCache::new();
    c.fail_writes_after(1);
    assert!(
        sync_with(&s, &c, &o)
            .await
            .is_err()
    );
    c.heal();
    add(&s, 6, false);
    store(&s, &[5], FlagOp::Add, &["\\Seen"]).await;
    let r = sync_with(&s, &c, &o)
        .await
        .unwrap();
    assert_eq!(
        r.state
            .backfill_below,
        6
    );
    assert_eq!(r.expunged, 0, "dropping the leftover is not an expunge");
    assert_mirrors(&s, &c);
    assert_eq!(
        c.uids(
            A,
            INBOX,
            r.state
                .uidvalidity
        )
        .unwrap(),
        vec![6]
    );
}

#[tokio::test]
async fn window_covering_the_whole_mailbox_leaves_no_backfill() {
    let s = server(3);
    let c = MemCache::new();
    let r = sync_with(
        &s,
        &c,
        &SyncOptions {
            max_initial: Some(3),
            ..opts()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        r.state
            .backfill_below,
        0
    );
    assert_eq!(c.snapshot(), reference(&s).await);
}

#[tokio::test]
async fn gmail_labels_survive_flag_updates() {
    let s = server(2);
    s.set_capabilities(&["MOVE", "UIDPLUS", "CONDSTORE", "X-GM-EXT-1"]);
    let mut x = s.session();
    x.select(INBOX, false)
        .await
        .unwrap();
    x.store_gmail_labels(&[1], FlagOp::Add, &strings(&["Work"]))
        .await
        .unwrap();
    let c = MemCache::new();
    sync(&s, &c).await;
    let uidv = state(&c)
        .unwrap()
        .uidvalidity;
    let labels = |c: &MemCache| {
        c.flags(A, INBOX, uidv, 1)
            .unwrap()
            .unwrap()
    };
    assert_eq!(labels(&c).gmail_labels, strings(&["Work"]));
    store(&s, &[1], FlagOp::Add, &["\\Seen"]).await;
    let r = sync(&s, &c).await;
    assert_eq!(r.flags_updated, 1);
    let f = labels(&c);
    assert!(f.has("\\Seen"));
    assert_eq!(f.gmail_labels, strings(&["Work"]));
}

#[tokio::test]
async fn missing_mailbox_is_an_error_and_writes_nothing() {
    let s = server(1);
    let c = MemCache::new();
    assert!(
        sync_mailbox(&mut s.session(), &c, &NoReplay, A, "Nope", &opts())
            .await
            .is_err()
    );
    assert_eq!(c.writes(), 0);
}

#[tokio::test]
async fn mailbox_list_is_cached_and_vanished_mailboxes_dropped() {
    let s = server(1);
    s.add_mailbox("Archive", Some(SpecialUse::Archive));
    s.add_noselect("Folders");
    s.add_message("Archive", rfc822("a@example.com", "Old", "x"));
    let c = MemCache::new();
    let r = sync_mailbox_list(&mut s.session(), &c, A, &opts())
        .await
        .unwrap();
    assert_eq!(
        r.list
            .mailboxes
            .len(),
        3
    );
    assert_eq!(
        r.list
            .fetched,
        NOW
    );
    assert!(
        r.removed
            .is_empty()
    );
    assert_eq!(
        c.mailbox_list(A)
            .unwrap(),
        Some(r.list)
    );
    let archive = c
        .mailbox_list(A)
        .unwrap()
        .unwrap()
        .mailboxes
        .into_iter()
        .find(|m| m.name == "Archive")
        .unwrap();
    assert_eq!(
        archive
            .special_use
            .as_deref(),
        Some("Archive")
    );

    sync(&s, &c).await;
    sync_mailbox(&mut s.session(), &c, &NoReplay, A, "Archive", &opts())
        .await
        .unwrap();
    assert_eq!(c.message_count(), 2);
    s.session()
        .delete_mailbox("Archive")
        .await
        .unwrap();
    let r = sync_mailbox_list(&mut s.session(), &c, A, &opts())
        .await
        .unwrap();
    assert_eq!(r.removed, vec!["Archive".to_owned()]);
    assert_eq!(
        c.mailboxes(A)
            .unwrap(),
        vec![INBOX.to_owned()]
    );
    assert_eq!(c.message_count(), 1);
}

// ----- replay -----

/// A replay that deletes `uid`, as a pending Expunge's apply_local would, recording the
/// checkpoint it sees.
fn deleting(
    uid: u32,
    seen: &Mutex<Vec<Option<MailboxState>>>,
) -> impl Fn(&dyn CacheTables, &str, &str, u32) -> Result<()> {
    move |cache, acct, mbox, uidv| {
        seen.lock()
            .unwrap()
            .push(cache.mailbox_state(acct, mbox)?);
        cache.remove_messages(acct, mbox, uidv, &[uid])
    }
}

#[tokio::test]
async fn replay_runs_before_the_checkpoint_and_nothing_resurrects() {
    let s = server(5);
    let c = MemCache::new();
    let seen = Mutex::new(vec![]);
    let replay = deleting(2, &seen);
    let r = sync_mailbox(&mut s.session(), &c, &replay, A, INBOX, &opts())
        .await
        .unwrap();
    assert_eq!(
        *seen
            .lock()
            .unwrap(),
        vec![None],
        "replay ran once, before the first checkpoint"
    );
    let uidv = r
        .state
        .uidvalidity;
    assert_eq!(
        c.uids(A, INBOX, uidv)
            .unwrap(),
        vec![1, 3, 4, 5]
    );
    assert_eq!(
        r.state
            .exists,
        4,
        "counts are taken after replay"
    );
    assert_eq!(
        s.uids(INBOX),
        vec![1, 2, 3, 4, 5],
        "the server still has it"
    );

    // An incremental sync replays before its checkpoint too: replay sees the previous one.
    add(&s, 6, false);
    let before = state(&c);
    sync_mailbox(&mut s.session(), &c, &replay, A, INBOX, &opts())
        .await
        .unwrap();
    assert_eq!(
        seen.lock()
            .unwrap()
            .last()
            .cloned(),
        Some(before)
    );
    assert_eq!(
        state(&c)
            .unwrap()
            .uidnext,
        7
    );

    // While the command is pending, a mailbox the server left unchanged still does the
    // full pass (the cache is one short of EXISTS), and replay removes the refetched message
    // again: it never shows up in the checkpointed cache.
    s.clear_calls();
    let r = sync_mailbox(&mut s.session(), &c, &replay, A, INBOX, &opts())
        .await
        .unwrap();
    assert!(!r.unchanged);
    assert_eq!(r.fetched, 1);
    assert_eq!(
        c.uids(A, INBOX, uidv)
            .unwrap(),
        vec![1, 3, 4, 5, 6]
    );

    // The command failed or was discarded (no more replay): the next ordinary sync restores
    // the message with the server's current flags.
    store(&s, &[2], FlagOp::Add, &["\\Flagged"]).await;
    let r = sync(&s, &c).await;
    assert_eq!(r.fetched, 1);
    assert_eq!(r.expunged, 0);
    assert_eq!(
        c.uids(A, INBOX, uidv)
            .unwrap(),
        vec![1, 2, 3, 4, 5, 6]
    );
    assert!(
        c.flags(A, INBOX, uidv, 2)
            .unwrap()
            .unwrap()
            .has("\\Flagged")
    );
    assert_mirrors(&s, &c);

    // Healed and consistent again: the shortcut is back.
    let r = sync(&s, &c).await;
    assert!(r.unchanged);
}

/// A local removal with no command behind it (as after a failed Expunge) is restored by the
/// next sync, even though UIDNEXT and EXISTS did not change.
#[tokio::test]
async fn locally_removed_message_without_a_command_is_restored() {
    let s = server(4);
    let c = MemCache::new();
    sync(&s, &c).await;
    let uidv = state(&c)
        .unwrap()
        .uidvalidity;
    c.remove_messages(A, INBOX, uidv, &[1, 3])
        .unwrap();
    let r = sync(&s, &c).await;
    assert!(!r.unchanged);
    assert_eq!(r.fetched, 2);
    assert_mirrors(&s, &c);
    assert_eq!(c.snapshot(), reference(&s).await);
}

/// End to end with the real queue as the replay hook: enqueue an Expunge, sync (the message
/// stays gone though the server has it), fail the command and sync (it is back), discard a
/// pending one and sync (back too), and a UIDVALIDITY reset fails stale commands.
#[tokio::test]
async fn queue_as_replay_hook() {
    let s = server(4);
    let c = MemCache::new();
    let q = Queue::open(Arc::new(MemQueue::new())).unwrap();
    run(&s, &c, &q, &opts())
        .await
        .unwrap();
    let uidv = state(&c)
        .unwrap()
        .uidvalidity;
    let expunge_op = |uid: u32| QOp::Expunge {
        mailbox: INBOX.to_owned(),
        uidvalidity: uidv,
        uids: vec![uid],
    };
    let cached = |c: &MemCache| {
        c.uids(A, INBOX, uidv)
            .unwrap()
    };

    // 1–2: enqueue removes locally; sync keeps it removed although the server has it.
    let e2 = q
        .enqueue(A, expunge_op(2), &c)
        .unwrap();
    let e3 = q
        .enqueue(A, expunge_op(3), &c)
        .unwrap();
    assert_eq!(cached(&c), vec![1, 4]);
    let r = run(&s, &c, &q, &opts())
        .await
        .unwrap();
    assert_eq!(cached(&c), vec![1, 4]);
    assert_eq!(
        r.state
            .exists,
        2
    );
    assert_eq!(s.uids(INBOX), vec![1, 2, 3, 4]);

    // 3: command 2 fails permanently, command 3 is discarded: both messages come back.
    let stored = q
        .store()
        .get(
            e2.command
                .seq,
        )
        .unwrap()
        .unwrap();
    assert!(
        q.transition(
            e2.command
                .seq,
            stored.version,
            State::Failed { error: "NO".into() }
        )
        .unwrap()
    );
    q.remove(
        e3.command
            .seq,
    )
    .unwrap();
    run(&s, &c, &q, &opts())
        .await
        .unwrap();
    assert_eq!(cached(&c), vec![1, 2, 3, 4]);
    assert_mirrors(&s, &c);

    // 4: a pending command under the old UIDVALIDITY fails when the server resets it.
    let e1 = q
        .enqueue(A, expunge_op(1), &c)
        .unwrap();
    s.reset_uid_validity(INBOX);
    let r = run(&s, &c, &q, &opts())
        .await
        .unwrap();
    assert_eq!(r.uidvalidity_changed, Some(uidv));
    let st = q
        .store()
        .get(
            e1.command
                .seq,
        )
        .unwrap()
        .unwrap()
        .command
        .state;
    assert!(matches!(st, State::Failed { .. }), "{st:?}");
    assert_mirrors(&s, &c);
}

#[tokio::test]
async fn replay_sees_the_new_uidvalidity() {
    let s = server(2);
    let c = MemCache::new();
    sync(&s, &c).await;
    let new = s.reset_uid_validity(INBOX);
    let seen = Mutex::new(None);
    let replay = |_: &dyn CacheTables, _: &str, _: &str, uidv: u32| -> Result<()> {
        *seen
            .lock()
            .unwrap() = Some(uidv);
        Ok(())
    };
    sync_mailbox(&mut s.session(), &c, &replay, A, INBOX, &opts())
        .await
        .unwrap();
    assert_eq!(
        *seen
            .lock()
            .unwrap(),
        Some(new)
    );
}

#[tokio::test]
async fn failed_replay_leaves_the_old_checkpoint() {
    let s = server(2);
    let c = MemCache::new();
    sync(&s, &c).await;
    let before = state(&c);
    add(&s, 3, false);
    let replay = |_: &dyn CacheTables, _: &str, _: &str, _: u32| -> Result<()> {
        Err(anyhow!("queue unavailable"))
    };
    assert!(
        sync_mailbox(&mut s.session(), &c, &replay, A, INBOX, &opts())
            .await
            .is_err()
    );
    assert_eq!(state(&c), before);
}

// ----- crashes and faults -----

#[tokio::test]
async fn crash_at_every_write_of_a_first_sync() {
    let s = server(7);
    let o = SyncOptions { chunk: 3, ..opts() };
    let got = assert_crash_safe(&s, &Snapshot::default(), &NoReplay, &o).await;
    assert_eq!(got, reference(&s).await);
}

async fn changed_server(condstore: bool) -> (FakeServer, Snapshot) {
    let s = server(6);
    if !condstore {
        no_condstore(&s);
    }
    let c = MemCache::new();
    sync(&s, &c).await;
    let uidv = state(&c)
        .unwrap()
        .uidvalidity;
    c.put_body(A, INBOX, uidv, 2, b"raw", "text")
        .unwrap();
    add(&s, 7, false);
    add(&s, 8, true);
    add(&s, 9, false);
    store(&s, &[1, 5], FlagOp::Add, &["\\Flagged"]).await;
    store(&s, &[3], FlagOp::Remove, &["\\Seen"]).await;
    expunge(&s, &[2, 4]).await;
    (s, c.snapshot())
}

#[tokio::test]
async fn crash_at_every_write_of_an_incremental_sync() {
    for condstore in [true, false] {
        let (s, base) = changed_server(condstore).await;
        let o = SyncOptions { chunk: 2, ..opts() };
        let got = assert_crash_safe(&s, &base, &NoReplay, &o).await;
        assert_eq!(got, reference(&s).await, "condstore: {condstore}");
    }
}

#[tokio::test]
async fn crash_at_every_write_after_a_uidvalidity_change() {
    let s = server(4);
    let c = MemCache::new();
    sync(&s, &c).await;
    s.reset_uid_validity(INBOX);
    add(&s, 5, false);
    let got = assert_crash_safe(&s, &c.snapshot(), &NoReplay, &opts()).await;
    assert_eq!(got, reference(&s).await);
}

#[tokio::test]
async fn crash_at_every_write_with_replay() {
    let (s, base) = changed_server(true).await;
    let seen = Mutex::new(vec![]);
    let replay = deleting(6, &seen);
    let got = assert_crash_safe(&s, &base, &replay, &opts()).await;
    let uidv = s
        .mailbox(INBOX)
        .unwrap()
        .uid_validity;
    assert!(
        !got.envelopes
            .contains_key(&(A.to_owned(), INBOX.to_owned(), uidv, 6))
    );
}

#[tokio::test]
async fn crash_at_every_write_of_a_windowed_sync_and_backfill() {
    let s = server(9);
    let o = SyncOptions {
        max_initial: Some(4),
        backfill: Some(3),
        chunk: 2,
        ..opts()
    };
    let first = assert_crash_safe(&s, &Snapshot::default(), &NoReplay, &o).await;
    add(&s, 10, false);
    expunge(&s, &[7]).await;
    assert_crash_safe(&s, &first, &NoReplay, &o).await;
}

#[tokio::test]
async fn server_faults_leave_the_old_checkpoint_and_the_next_sync_converges() {
    let ops = [
        Op::Capability,
        Op::Select,
        Op::Search,
        Op::FetchSummaries,
        Op::FetchFlags,
    ];
    let failures = [Failure::Disconnect, Failure::No("server busy".into())];
    for op in ops {
        for failure in &failures {
            let (s, base) = changed_server(true).await;
            let want = reference(&s).await;
            let c = MemCache::from_snapshot(base.clone());
            s.fail_next(op, failure.clone());
            let r = sync_with(&s, &c, &opts()).await;
            assert!(r.is_err(), "{op:?} {failure:?}");
            assert_eq!(
                c.snapshot()
                    .states,
                base.states,
                "{op:?} {failure:?}"
            );
            sync(&s, &c).await;
            assert_eq!(c.snapshot(), want, "{op:?} {failure:?}");
        }
    }
}

// ----- property -----

#[derive(Debug, Clone)]
enum Step {
    Add {
        seen: bool,
    },
    Flag {
        pick: usize,
        flag: usize,
        add: bool,
    },
    Expunge {
        pick: usize,
    },
    ResetUidValidity,
    Condstore(bool),
    Sync,
    /// A sync whose `n`th cache write (and every later one) fails.
    Crash {
        n: usize,
    },
    /// Enqueue an Expunge of a cached message (removed locally, still on the server).
    LocalExpunge {
        pick: usize,
    },
    /// A queued command fails permanently (`fail`) or is discarded.
    Settle {
        pick: usize,
        fail: bool,
    },
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        3 => any::<bool>().prop_map(|seen| Step::Add { seen }),
        3 => (any::<usize>(), 0..3usize, any::<bool>())
            .prop_map(|(pick, flag, add)| Step::Flag { pick, flag, add }),
        2 => any::<usize>().prop_map(|pick| Step::Expunge { pick }),
        1 => Just(Step::ResetUidValidity),
        1 => any::<bool>().prop_map(Step::Condstore),
        3 => Just(Step::Sync),
        2 => (0..12usize).prop_map(|n| Step::Crash { n }),
        2 => any::<usize>().prop_map(|pick| Step::LocalExpunge { pick }),
        1 => (any::<usize>(), any::<bool>()).prop_map(|(pick, fail)| Step::Settle { pick, fail }),
    ]
}

/// UIDs that live Expunge commands under the server's current UIDVALIDITY remove locally.
fn removed_by(q: &Queue, s: &FakeServer) -> BTreeSet<u32> {
    let uidv = s
        .mailbox(INBOX)
        .unwrap()
        .uid_validity;
    q.list(Some(A))
        .unwrap()
        .into_iter()
        .filter(|st| {
            st.command
                .state
                .is_live()
        })
        .filter_map(|st| {
            match st
                .command
                .op
            {
                QOp::Expunge {
                    uidvalidity, uids, ..
                } if uidvalidity == uidv => Some(uids),
                _ => None,
            }
        })
        .flatten()
        .collect()
}

async fn run_steps(initial: u32, steps: Vec<Step>, o: SyncOptions) {
    const FLAGS: [&str; 3] = ["\\Seen", "\\Flagged", "$Work"];
    let s = server(initial);
    let c = MemCache::new();
    let q = Queue::open(Arc::new(MemQueue::new())).unwrap();
    let mut next = initial + 1;
    let mut toggled = false;
    for st in steps {
        let uids = s.uids(INBOX);
        let pick = |p: usize| (!uids.is_empty()).then(|| uids[p % uids.len()]);
        match st {
            Step::Add { seen } => {
                add(&s, next, seen);
                next += 1;
            }
            Step::Flag { pick: p, flag, add } => {
                if let Some(uid) = pick(p) {
                    let op = if add { FlagOp::Add } else { FlagOp::Remove };
                    store(&s, &[uid], op, &[FLAGS[flag]]).await;
                }
            }
            Step::Expunge { pick: p } => {
                if let Some(uid) = pick(p) {
                    expunge(&s, &[uid]).await;
                }
            }
            Step::ResetUidValidity => {
                s.reset_uid_validity(INBOX);
            }
            Step::Condstore(on) => {
                toggled = true;
                if on {
                    s.set_capabilities(&["MOVE", "UIDPLUS", "CONDSTORE"]);
                } else {
                    no_condstore(&s);
                }
            }
            Step::Sync => {
                run(&s, &c, &q, &o)
                    .await
                    .unwrap();
                assert_mirrors_except(&s, &c, &removed_by(&q, &s));
            }
            Step::LocalExpunge { pick: p } => {
                if let Some(st) = state(&c) {
                    let cached = c
                        .uids(A, INBOX, st.uidvalidity)
                        .unwrap();
                    if !cached.is_empty() {
                        let op = QOp::Expunge {
                            mailbox: INBOX.to_owned(),
                            uidvalidity: st.uidvalidity,
                            uids: vec![cached[p % cached.len()]],
                        };
                        q.enqueue(A, op, &c)
                            .unwrap();
                    }
                }
            }
            Step::Settle { pick: p, fail } => {
                let cmds = q
                    .list(Some(A))
                    .unwrap();
                if !cmds.is_empty() {
                    let st = &cmds[p % cmds.len()];
                    if fail {
                        q.transition(
                            st.command
                                .seq,
                            st.version,
                            State::Failed { error: "NO".into() },
                        )
                        .unwrap();
                    } else {
                        q.remove(
                            st.command
                                .seq,
                        )
                        .unwrap();
                    }
                }
            }
            Step::Crash { n } => {
                let before = state(&c);
                c.fail_writes_after(n);
                if run(&s, &c, &q, &o)
                    .await
                    .is_err()
                {
                    assert_eq!(state(&c), before);
                }
                c.heal();
            }
        }
    }
    // Finish any backfill; the cache must then be exactly a from-scratch sync's.
    let o = SyncOptions {
        backfill: None,
        ..o
    };
    for _ in 0..2 {
        run(&s, &c, &q, &o)
            .await
            .unwrap();
    }
    assert!(
        !state(&c)
            .unwrap()
            .backfill_pending()
    );
    assert_mirrors_except(&s, &c, &removed_by(&q, &s));
    // A from-scratch sync with the same queue: server state + every live command.
    let fresh = MemCache::new();
    run(&s, &fresh, &q, &opts())
        .await
        .unwrap();
    let (mut got, mut want) = (c.snapshot(), fresh.snapshot());
    if toggled {
        // A pass without CONDSTORE that crashed after rewriting flags records leaves their
        // MODSEQ unset, and once CONDSTORE is back CHANGEDSINCE does not return them again.
        // Flags stay right; only the informational per-message MODSEQ differs.
        for f in got
            .flags
            .values_mut()
            .chain(
                want.flags
                    .values_mut(),
            )
        {
            f.modseq = None;
        }
    }
    assert_eq!(got, want);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    #[test]
    fn random_server_changes_and_syncs_keep_cache_equal_to_server(
        initial in 0..8u32,
        steps in proptest::collection::vec(step(), 1..30),
        chunk in 1..4usize,
        max_initial in proptest::option::of(0..6usize),
        backfill in proptest::option::of(0..4usize),
    ) {
        let o = SyncOptions { chunk, max_initial, backfill, clock: || NOW };
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(run_steps(initial, steps, o));
    }
}
