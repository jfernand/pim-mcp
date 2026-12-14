//! Conformance suites for the storage traits: every [`CacheTables`] and [`QueueStore`]
//! behaviour the rest of the crate relies on, written once and run against each
//! implementation ([`MemCache`] / [`MemQueue`] and [`DiskCache`] / [`DiskQueue`] on a temporary
//! directory). Names and accounts include NUL, `/`, non-ASCII text, the empty string and
//! prefixes of one another, which the on-disk key encoding must keep apart.

use tempfile::TempDir;

use super::disk::{DiskCache, DiskQueue};
use super::queue::{Command, MemQueue, Op, Prepared, QueueStore, State, Target};
use super::{CacheTables, CachedMailboxInfo, CachedMessage, MailboxList, MailboxState, MemCache};
use crate::envelope::{Addr, Envelope, FlagState, GmailIds};

/// Accounts, each a prefix of, or sharing a prefix with, another.
const ACCTS: &[&str] = &["a", "ab", "a\0", "a\0b", "a/b", "", "ü✉"];
/// Mailboxes, likewise.
const MBOXES: &[&str] = &[
    "INBOX",
    "INBOX/Sub",
    "INBOX\0",
    "INBOX\0Sub",
    "INBOXX",
    "",
    "Archiv/Ü📬",
];

/// A cache to test, and the directory it lives in (dropped after it).
pub(crate) struct CacheFixture {
    cache: Box<dyn CacheTables>,
    _dir: Option<TempDir>,
}

impl CacheFixture {
    fn mem() -> Self {
        CacheFixture {
            cache: Box::new(MemCache::new()),
            _dir: None,
        }
    }

    fn disk() -> Self {
        let dir = tempfile::tempdir().unwrap();
        CacheFixture {
            cache: Box::new(
                DiskCache::open(
                    &dir.path()
                        .join("cache"),
                )
                .unwrap(),
            ),
            _dir: Some(dir),
        }
    }

    fn cache(&self) -> &dyn CacheTables {
        &*self.cache
    }
}

pub(crate) struct QueueFixture {
    store: Box<dyn QueueStore>,
    _dir: Option<TempDir>,
}

impl QueueFixture {
    fn mem() -> Self {
        QueueFixture {
            store: Box::new(MemQueue::new()),
            _dir: None,
        }
    }

    fn disk() -> Self {
        let dir = tempfile::tempdir().unwrap();
        QueueFixture {
            store: Box::new(
                DiskQueue::open(
                    &dir.path()
                        .join("queue"),
                )
                .unwrap(),
            ),
            _dir: Some(dir),
        }
    }

    fn store(&self) -> &dyn QueueStore {
        &*self.store
    }
}

/// One `#[test]` per suite function, per implementation.
macro_rules! suite {
    ($module:ident, $fixture:expr, $get:ident, [$($test:ident),* $(,)?]) => {
        mod $module {
            $(
                #[test]
                fn $test() {
                    let f = $fixture;
                    super::$test(f.$get());
                }
            )*
        }
    };
}

macro_rules! cache_suite {
    ($module:ident, $fixture:expr) => {
        suite!(
            $module,
            $fixture,
            cache,
            [
                states_and_mailboxes,
                mailbox_lists,
                messages_round_trip,
                uidvalidity_isolation,
                page_bounds,
                put_flags_needs_the_envelope,
                bodies_and_texts,
                remove_messages,
                unread_count,
                clear_mailbox_except_keeps_one_uidvalidity,
                clear_mailbox_except_edge_uidvalidities,
                clear_mailbox_entirely,
                clear_account,
                names_never_bleed_into_each_other,
            ]
        );
    };
}

macro_rules! queue_suite {
    ($module:ident, $fixture:expr) => {
        suite!(
            $module,
            $fixture,
            store,
            [
                empty_queue,
                insert_get_list,
                duplicate_insert_fails,
                replace_is_compare_and_set,
                delete_and_reinsert,
                last_seq_is_the_highest,
                seq_high_water_only_rises,
            ]
        );
    };
}

cache_suite!(mem_cache, super::CacheFixture::mem());
cache_suite!(disk_cache, super::CacheFixture::disk());
queue_suite!(mem_queue, super::QueueFixture::mem());
queue_suite!(disk_queue, super::QueueFixture::disk());

// ---------------------------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------------------------

fn strs(v: &[&str]) -> Vec<String> {
    v.iter()
        .map(|s| s.to_string())
        .collect()
}

pub(crate) fn msg(uid: u32, subject: &str) -> CachedMessage {
    CachedMessage {
        uid,
        envelope: Envelope {
            subject: subject.to_owned(),
            ..Default::default()
        },
        flags: FlagState {
            flags: strs(&["\\Seen"]),
            modseq: Some(u64::from(uid) + 100),
            gmail_labels: vec![],
        },
    }
}

/// An envelope with every field set, and a subject long enough for lz4 to pay.
pub(crate) fn rich_envelope(uid: u32) -> Envelope {
    let addr = |n: &str| Addr {
        name: Some(format!("Ñame {n} \"quoted\"")),
        email: format!("{n}@example.com"),
    };
    Envelope {
        message_id: Some(format!("id-{uid}@example.com")),
        date: Some(-5),
        internal_date: 1_800_000_000 + i64::from(uid),
        size: u32::MAX,
        from: vec![addr("from")],
        to: vec![addr("to1"), addr("to2")],
        cc: vec![addr("cc")],
        bcc: vec![],
        reply_to: vec![Addr {
            name: None,
            email: "r@example.com".into(),
        }],
        subject: format!("Re: {} ✉ {uid}", "lorem ipsum ".repeat(60)),
        in_reply_to: Some("parent@example.com".into()),
        references: strs(&["root@example.com", "parent@example.com"]),
        attachments: 3,
        gmail: Some(GmailIds {
            msg_id: u64::MAX,
            thread_id: 42,
        }),
    }
}

fn state(uidv: u32) -> MailboxState {
    MailboxState {
        uidvalidity: uidv,
        uidnext: uidv.wrapping_add(10),
        highest_modseq: Some(u64::MAX),
        exists: 3,
        unread: 1,
        last_sync: -1,
        server_exists: 4,
        backfill_below: 2,
    }
}

fn uids_of(v: &[CachedMessage]) -> Vec<u32> {
    v.iter()
        .map(|m| m.uid)
        .collect()
}

/// Messages `uids` (subject `"{acct}|{mbox}|{uidv}|{uid}"`) with bodies and texts.
fn fill(c: &dyn CacheTables, acct: &str, mbox: &str, uidv: u32, uids: &[u32]) {
    for &uid in uids {
        c.put_message(acct, mbox, uidv, &msg(uid, &tag(acct, mbox, uidv, uid)))
            .unwrap();
        c.put_body(
            acct,
            mbox,
            uidv,
            uid,
            b"raw\0\xff",
            &tag(acct, mbox, uidv, uid),
        )
        .unwrap();
    }
}

fn tag(acct: &str, mbox: &str, uidv: u32, uid: u32) -> String {
    format!("{acct:?}|{mbox:?}|{uidv}|{uid}")
}

/// Exactly `uids` are cached under `uidv`, each with all four records as [`fill`] wrote them.
#[track_caller]
fn assert_filled(c: &dyn CacheTables, acct: &str, mbox: &str, uidv: u32, uids: &[u32]) {
    assert_eq!(
        c.uids(acct, mbox, uidv)
            .unwrap(),
        uids,
        "uids of {acct:?} {mbox:?} {uidv}"
    );
    for &uid in uids {
        let t = tag(acct, mbox, uidv, uid);
        assert_eq!(
            c.envelope(acct, mbox, uidv, uid)
                .unwrap()
                .unwrap()
                .subject,
            t
        );
        assert!(
            c.flags(acct, mbox, uidv, uid)
                .unwrap()
                .is_some()
        );
        assert_eq!(
            c.body(acct, mbox, uidv, uid)
                .unwrap()
                .unwrap(),
            b"raw\0\xff"
        );
        assert_eq!(
            c.text(acct, mbox, uidv, uid)
                .unwrap()
                .unwrap(),
            t
        );
    }
}

/// No record of any kind for `uid` under `uidv`.
#[track_caller]
fn assert_gone(c: &dyn CacheTables, acct: &str, mbox: &str, uidv: u32, uid: u32) {
    assert!(
        c.envelope(acct, mbox, uidv, uid)
            .unwrap()
            .is_none()
    );
    assert!(
        c.flags(acct, mbox, uidv, uid)
            .unwrap()
            .is_none()
    );
    assert!(
        c.body(acct, mbox, uidv, uid)
            .unwrap()
            .is_none()
    );
    assert!(
        c.text(acct, mbox, uidv, uid)
            .unwrap()
            .is_none()
    );
}

// ---------------------------------------------------------------------------------------------
// CacheTables
// ---------------------------------------------------------------------------------------------

fn states_and_mailboxes(c: &dyn CacheTables) {
    for (i, a) in ACCTS
        .iter()
        .enumerate()
    {
        for (j, m) in MBOXES
            .iter()
            .enumerate()
        {
            c.put_mailbox_state(a, m, &state((i * 100 + j) as u32))
                .unwrap();
        }
    }
    let mut sorted = strs(MBOXES);
    sorted.sort();
    for (i, a) in ACCTS
        .iter()
        .enumerate()
    {
        for (j, m) in MBOXES
            .iter()
            .enumerate()
        {
            assert_eq!(
                c.mailbox_state(a, m)
                    .unwrap(),
                Some(state((i * 100 + j) as u32))
            );
        }
        let mut got = c
            .mailboxes(a)
            .unwrap();
        got.sort();
        assert_eq!(got, sorted, "mailboxes of {a:?}");
    }
    assert_eq!(
        c.mailbox_state("zz", "INBOX")
            .unwrap(),
        None
    );
    assert_eq!(
        c.mailbox_state("a", "Nope")
            .unwrap(),
        None
    );
    assert!(
        c.mailboxes("zz")
            .unwrap()
            .is_empty()
    );
    // Overwrite.
    c.put_mailbox_state("a", "INBOX", &MailboxState::default())
        .unwrap();
    assert_eq!(
        c.mailbox_state("a", "INBOX")
            .unwrap(),
        Some(MailboxState::default())
    );
}

fn mailbox_lists(c: &dyn CacheTables) {
    let list = |n: usize| MailboxList {
        mailboxes: (0..n)
            .map(|i| CachedMailboxInfo {
                name: format!("Box {i} ü"),
                special_use: (i == 0).then(|| "Sent".to_owned()),
                selectable: i % 2 == 0,
            })
            .collect(),
        fetched: n as i64,
    };
    for (i, a) in ACCTS
        .iter()
        .enumerate()
    {
        c.put_mailbox_list(a, &list(i))
            .unwrap();
    }
    for (i, a) in ACCTS
        .iter()
        .enumerate()
    {
        assert_eq!(
            c.mailbox_list(a)
                .unwrap(),
            Some(list(i))
        );
    }
    assert_eq!(
        c.mailbox_list("zz")
            .unwrap(),
        None
    );
    c.put_mailbox_list("a", &list(50))
        .unwrap();
    assert_eq!(
        c.mailbox_list("a")
            .unwrap(),
        Some(list(50))
    );
    assert_eq!(
        c.mailbox_list("ab")
            .unwrap(),
        Some(list(1))
    );
}

fn messages_round_trip(c: &dyn CacheTables) {
    let m = CachedMessage {
        uid: 7,
        envelope: rich_envelope(7),
        flags: FlagState {
            flags: strs(&["\\Seen", "\\Flagged", "$Label1", "ünïcode"]),
            modseq: Some(u64::MAX),
            gmail_labels: strs(&["\\Important", "Work/Ü"]),
        },
    };
    c.put_message("a", "INBOX", 1, &m)
        .unwrap();
    assert_eq!(
        c.envelope("a", "INBOX", 1, 7)
            .unwrap(),
        Some(
            m.envelope
                .clone()
        )
    );
    assert_eq!(
        c.flags("a", "INBOX", 1, 7)
            .unwrap(),
        Some(
            m.flags
                .clone()
        )
    );
    assert_eq!(
        c.page("a", "INBOX", 1, None, 10)
            .unwrap(),
        vec![m.clone()]
    );
    // Default (empty) records round-trip too.
    let d = CachedMessage {
        uid: 8,
        envelope: Envelope::default(),
        flags: FlagState::default(),
    };
    c.put_message("a", "INBOX", 1, &d)
        .unwrap();
    assert_eq!(
        c.page("a", "INBOX", 1, None, 10)
            .unwrap(),
        vec![d.clone(), m.clone()]
    );
    // put_message replaces both records.
    let m2 = msg(7, "replaced");
    c.put_message("a", "INBOX", 1, &m2)
        .unwrap();
    assert_eq!(
        c.envelope("a", "INBOX", 1, 7)
            .unwrap(),
        Some(m2.envelope)
    );
    assert_eq!(
        c.flags("a", "INBOX", 1, 7)
            .unwrap(),
        Some(m2.flags)
    );
    assert!(
        c.envelope("a", "INBOX", 1, 9)
            .unwrap()
            .is_none()
    );
    assert!(
        c.flags("a", "INBOX", 1, 9)
            .unwrap()
            .is_none()
    );
}

fn uidvalidity_isolation(c: &dyn CacheTables) {
    fill(c, "a", "INBOX", 1, &[1, 2, 3]);
    fill(c, "a", "INBOX", 2, &[2, 3, 4]);
    fill(c, "a", "INBOX", 0, &[9]);
    fill(c, "a", "INBOX", u32::MAX, &[0, u32::MAX]);
    assert_filled(c, "a", "INBOX", 1, &[1, 2, 3]);
    assert_filled(c, "a", "INBOX", 2, &[2, 3, 4]);
    assert_filled(c, "a", "INBOX", 0, &[9]);
    assert_filled(c, "a", "INBOX", u32::MAX, &[0, u32::MAX]);
    assert!(
        c.uids("a", "INBOX", 3)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        uids_of(
            &c.page("a", "INBOX", 2, None, 10)
                .unwrap()
        ),
        vec![4, 3, 2]
    );
    // Writes under one UIDVALIDITY leave the others alone.
    c.remove_messages("a", "INBOX", 1, &[2, 3])
        .unwrap();
    assert_filled(c, "a", "INBOX", 1, &[1]);
    assert_filled(c, "a", "INBOX", 2, &[2, 3, 4]);
    let f = FlagState {
        flags: strs(&["\\Answered"]),
        ..Default::default()
    };
    c.put_flags("a", "INBOX", 2, 1, &f)
        .unwrap();
    assert!(
        c.flags("a", "INBOX", 2, 1)
            .unwrap()
            .is_none()
    );
    c.put_flags("a", "INBOX", 2, 4, &f)
        .unwrap();
    assert_eq!(
        c.flags("a", "INBOX", 1, 4)
            .unwrap(),
        None
    );
    assert_eq!(
        c.flags("a", "INBOX", 2, 4)
            .unwrap(),
        Some(f)
    );
}

fn page_bounds(c: &dyn CacheTables) {
    let uids = [1, 2, 3, 4, 5, 10, u32::MAX];
    for &u in &uids {
        let mut m = msg(u, &format!("m{u}"));
        m.flags
            .flags = vec![format!("$f{u}")];
        c.put_message("a", "INBOX", 7, &m)
            .unwrap();
    }
    // Neighbours a careless range would pick up.
    for (a, m, v) in [
        ("a", "INBOX", 6),
        ("a", "INBOX", 8),
        ("a", "INBOX/Sub", 7),
        ("a", "INBOX\0", 7),
        ("a", "INBOXX", 7),
        ("ab", "INBOX", 7),
        ("a\0", "INBOX", 7),
    ] {
        fill(c, a, m, v, &[0, 6, 7, 11, u32::MAX]);
    }
    let page = |before, limit| {
        uids_of(
            &c.page("a", "INBOX", 7, before, limit)
                .unwrap(),
        )
    };
    let all_desc = vec![u32::MAX, 10, 5, 4, 3, 2, 1];
    assert_eq!(page(None, usize::MAX), all_desc);
    assert_eq!(page(None, 100), all_desc);
    assert_eq!(page(None, 2), vec![u32::MAX, 10]);
    assert_eq!(page(None, 0), Vec::<u32>::new());
    assert_eq!(page(Some(0), 10), Vec::<u32>::new());
    assert_eq!(page(Some(1), 10), Vec::<u32>::new());
    assert_eq!(page(Some(2), 10), vec![1]);
    assert_eq!(page(Some(5), 10), vec![4, 3, 2, 1]);
    assert_eq!(page(Some(6), 2), vec![5, 4]);
    assert_eq!(page(Some(10), 10), vec![5, 4, 3, 2, 1]);
    assert_eq!(page(Some(11), 1), vec![10]);
    assert_eq!(page(Some(1000), 10), vec![10, 5, 4, 3, 2, 1]);
    assert_eq!(page(Some(u32::MAX), 10), vec![10, 5, 4, 3, 2, 1]);
    assert_eq!(page(Some(5), 0), Vec::<u32>::new());
    // Paging through with the last UID as the next bound visits everything once.
    let mut seen = vec![];
    let mut before = None;
    loop {
        let p = page(before, 3);
        if p.is_empty() {
            break;
        }
        before = p
            .last()
            .copied();
        seen.extend(p);
    }
    assert_eq!(seen, all_desc);
    // Each message comes with its own flags.
    for m in c
        .page("a", "INBOX", 7, None, usize::MAX)
        .unwrap()
    {
        assert_eq!(
            m.flags
                .flags,
            vec![format!("$f{}", m.uid)]
        );
        assert_eq!(
            m.envelope
                .subject,
            format!("m{}", m.uid)
        );
    }
    // Empty mailboxes, other uidvalidities.
    assert!(
        c.page("a", "Empty", 7, None, 10)
            .unwrap()
            .is_empty()
    );
    assert!(
        c.page("a", "INBOX", 9, None, 10)
            .unwrap()
            .is_empty()
    );
}

fn put_flags_needs_the_envelope(c: &dyn CacheTables) {
    let f = FlagState {
        flags: strs(&["\\Seen", "\\Deleted"]),
        modseq: Some(9),
        gmail_labels: strs(&["L"]),
    };
    // Not cached: nothing is written.
    c.put_flags("a", "INBOX", 7, 1, &f)
        .unwrap();
    assert_gone(c, "a", "INBOX", 7, 1);
    assert!(
        c.uids("a", "INBOX", 7)
            .unwrap()
            .is_empty()
    );
    // Cached: only the flags change.
    let m = CachedMessage {
        uid: 1,
        envelope: rich_envelope(1),
        flags: FlagState::default(),
    };
    c.put_message("a", "INBOX", 7, &m)
        .unwrap();
    c.put_flags("a", "INBOX", 7, 1, &f)
        .unwrap();
    assert_eq!(
        c.flags("a", "INBOX", 7, 1)
            .unwrap(),
        Some(f.clone())
    );
    assert_eq!(
        c.envelope("a", "INBOX", 7, 1)
            .unwrap(),
        Some(m.envelope)
    );
    // Removed again: put_flags does not bring it back.
    c.remove_messages("a", "INBOX", 7, &[1])
        .unwrap();
    c.put_flags("a", "INBOX", 7, 1, &f)
        .unwrap();
    assert_gone(c, "a", "INBOX", 7, 1);
    // A body alone does not count as cached.
    c.put_body("a", "INBOX", 7, 2, b"raw", "text")
        .unwrap();
    c.put_flags("a", "INBOX", 7, 2, &f)
        .unwrap();
    assert!(
        c.flags("a", "INBOX", 7, 2)
            .unwrap()
            .is_none()
    );
}

fn bodies_and_texts(c: &dyn CacheTables) {
    let big: Vec<u8> = b"Subject: hello\r\n\r\n"
        .iter()
        .copied()
        .chain(
            "body line ✉\r\n"
                .repeat(5000)
                .into_bytes(),
        )
        .collect();
    let binary: Vec<u8> = (0..=255u8)
        .cycle()
        .take(3000)
        .collect();
    let long_text = "ünïcode text ".repeat(1000);
    let cases: [(&[u8], &str); 4] = [(&big, &long_text), (&binary, ""), (b"", "x"), (b"\0", "\0")];
    for (uid, (raw, text)) in cases
        .iter()
        .enumerate()
    {
        c.put_body("a", "INBOX", 7, uid as u32, raw, text)
            .unwrap();
    }
    for (uid, (raw, text)) in cases
        .iter()
        .enumerate()
    {
        assert_eq!(
            c.body("a", "INBOX", 7, uid as u32)
                .unwrap()
                .as_deref(),
            Some(*raw)
        );
        assert_eq!(
            c.text("a", "INBOX", 7, uid as u32)
                .unwrap()
                .as_deref(),
            Some(*text)
        );
    }
    c.put_body("a", "INBOX", 7, 0, b"new", "new text")
        .unwrap();
    assert_eq!(
        c.body("a", "INBOX", 7, 0)
            .unwrap()
            .unwrap(),
        b"new"
    );
    assert_eq!(
        c.text("a", "INBOX", 7, 0)
            .unwrap()
            .unwrap(),
        "new text"
    );
    assert!(
        c.body("a", "INBOX", 8, 0)
            .unwrap()
            .is_none()
    );
    assert!(
        c.text("a", "INBOX", 7, 99)
            .unwrap()
            .is_none()
    );
}

fn remove_messages(c: &dyn CacheTables) {
    fill(c, "a", "INBOX", 7, &[1, 2, 3, 4]);
    fill(c, "a", "INBOX", 8, &[2, 3]);
    fill(c, "a", "INBOX/Sub", 7, &[2, 3]);
    fill(c, "ab", "INBOX", 7, &[2, 3]);
    c.remove_messages("a", "INBOX", 7, &[2, 3, 99, 3])
        .unwrap();
    assert_filled(c, "a", "INBOX", 7, &[1, 4]);
    assert_gone(c, "a", "INBOX", 7, 2);
    assert_gone(c, "a", "INBOX", 7, 3);
    assert_filled(c, "a", "INBOX", 8, &[2, 3]);
    assert_filled(c, "a", "INBOX/Sub", 7, &[2, 3]);
    assert_filled(c, "ab", "INBOX", 7, &[2, 3]);
    c.remove_messages("a", "INBOX", 7, &[])
        .unwrap();
    assert_filled(c, "a", "INBOX", 7, &[1, 4]);
    c.remove_messages("zz", "INBOX", 7, &[1])
        .unwrap();
    // A message with a body only (no envelope) is removed too.
    c.put_body("a", "INBOX", 7, 50, b"raw", "t")
        .unwrap();
    c.remove_messages("a", "INBOX", 7, &[50])
        .unwrap();
    assert_gone(c, "a", "INBOX", 7, 50);
}

fn unread_count(c: &dyn CacheTables) {
    assert_eq!(
        c.unread_count("a", "INBOX", 7)
            .unwrap(),
        0
    );
    fill(c, "a", "INBOX", 7, &[1, 2, 3, 4]);
    fill(c, "a", "INBOX", 8, &[1]);
    fill(c, "a", "INBOX/Sub", 7, &[1]);
    let unseen = FlagState {
        flags: strs(&["\\Flagged"]),
        modseq: None,
        gmail_labels: vec![],
    };
    for uid in [2, 4] {
        c.put_flags("a", "INBOX", 7, uid, &unseen)
            .unwrap();
    }
    c.put_flags("a", "INBOX", 8, 1, &unseen)
        .unwrap();
    c.put_flags("a", "INBOX/Sub", 7, 1, &unseen)
        .unwrap();
    assert_eq!(
        c.unread_count("a", "INBOX", 7)
            .unwrap(),
        2
    );
    c.remove_messages("a", "INBOX", 7, &[4])
        .unwrap();
    assert_eq!(
        c.unread_count("a", "INBOX", 7)
            .unwrap(),
        1
    );
}

fn neighbours(c: &dyn CacheTables) {
    for (a, m) in [
        ("a", "INBOX/Sub"),
        ("a", "INBOX\0"),
        ("a", "INBOXX"),
        ("a", ""),
        ("ab", "INBOX"),
        ("a\0", "INBOX"),
        ("", "INBOX"),
    ] {
        fill(c, a, m, 5, &[1, 2]);
        c.put_mailbox_state(a, m, &state(5))
            .unwrap();
    }
}

#[track_caller]
fn assert_neighbours(c: &dyn CacheTables) {
    for (a, m) in [
        ("a", "INBOX/Sub"),
        ("a", "INBOX\0"),
        ("a", "INBOXX"),
        ("a", ""),
        ("ab", "INBOX"),
        ("a\0", "INBOX"),
        ("", "INBOX"),
    ] {
        assert_filled(c, a, m, 5, &[1, 2]);
        assert_eq!(
            c.mailbox_state(a, m)
                .unwrap(),
            Some(state(5))
        );
    }
}

fn clear_mailbox_except_keeps_one_uidvalidity(c: &dyn CacheTables) {
    neighbours(c);
    for v in [0, 5, 7, 8, u32::MAX] {
        fill(c, "a", "INBOX", v, &[1, 2, u32::MAX]);
    }
    c.put_mailbox_state("a", "INBOX", &state(7))
        .unwrap();
    c.clear_mailbox_except("a", "INBOX", Some(7))
        .unwrap();
    assert_filled(c, "a", "INBOX", 7, &[1, 2, u32::MAX]);
    for v in [0, 5, 8, u32::MAX] {
        assert_filled(c, "a", "INBOX", v, &[]);
        assert_gone(c, "a", "INBOX", v, 1);
    }
    assert_eq!(
        c.mailbox_state("a", "INBOX")
            .unwrap(),
        Some(state(7))
    );
    assert_neighbours(c);
    // Idempotent.
    c.clear_mailbox_except("a", "INBOX", Some(7))
        .unwrap();
    assert_filled(c, "a", "INBOX", 7, &[1, 2, u32::MAX]);
    // Keeping a UIDVALIDITY with nothing cached clears everything else.
    c.clear_mailbox_except("a", "INBOX", Some(3))
        .unwrap();
    assert_filled(c, "a", "INBOX", 7, &[]);
    assert!(
        c.mailbox_state("a", "INBOX")
            .unwrap()
            .is_some()
    );
    assert_neighbours(c);
}

fn clear_mailbox_except_edge_uidvalidities(c: &dyn CacheTables) {
    let vs = [0, 1, u32::MAX - 1, u32::MAX];
    for keep in vs {
        for v in vs {
            fill(c, "a", "INBOX", v, &[0, 3, u32::MAX]);
        }
        c.clear_mailbox_except("a", "INBOX", Some(keep))
            .unwrap();
        for v in vs {
            let want: &[u32] = if v == keep { &[0, 3, u32::MAX] } else { &[] };
            assert_filled(c, "a", "INBOX", v, want);
        }
    }
}

fn clear_mailbox_entirely(c: &dyn CacheTables) {
    neighbours(c);
    for v in [0, 7, u32::MAX] {
        fill(c, "a", "INBOX", v, &[1, 2]);
    }
    c.put_mailbox_state("a", "INBOX", &state(7))
        .unwrap();
    c.clear_mailbox_except("a", "INBOX", None)
        .unwrap();
    for v in [0, 7, u32::MAX] {
        assert_filled(c, "a", "INBOX", v, &[]);
        assert_gone(c, "a", "INBOX", v, 2);
    }
    assert!(
        c.mailbox_state("a", "INBOX")
            .unwrap()
            .is_none()
    );
    assert!(
        !c.mailboxes("a")
            .unwrap()
            .contains(&"INBOX".to_owned())
    );
    assert_neighbours(c);
    // Clearing a mailbox that was never cached is fine.
    c.clear_mailbox_except("a", "Nope", None)
        .unwrap();
    assert_neighbours(c);
}

fn clear_account(c: &dyn CacheTables) {
    let list = MailboxList {
        mailboxes: vec![],
        fetched: 1,
    };
    for a in ACCTS {
        for m in ["INBOX", "INBOX/Sub", ""] {
            fill(c, a, m, 7, &[1, 2]);
            c.put_mailbox_state(a, m, &state(7))
                .unwrap();
        }
        c.put_mailbox_list(a, &list)
            .unwrap();
    }
    c.clear_account("a")
        .unwrap();
    for a in ACCTS {
        let gone = *a == "a";
        for m in ["INBOX", "INBOX/Sub", ""] {
            assert_filled(c, a, m, 7, if gone { &[] } else { &[1, 2] });
            assert_eq!(
                c.mailbox_state(a, m)
                    .unwrap()
                    .is_none(),
                gone
            );
        }
        assert_eq!(
            c.mailbox_list(a)
                .unwrap()
                .is_none(),
            gone
        );
        assert_eq!(
            c.mailboxes(a)
                .unwrap()
                .is_empty(),
            gone,
            "{a:?}"
        );
    }
    c.clear_account("never")
        .unwrap();
}

fn names_never_bleed_into_each_other(c: &dyn CacheTables) {
    for a in ACCTS {
        for m in MBOXES {
            fill(c, a, m, 7, &[1, 2]);
        }
    }
    for a in ACCTS {
        for m in MBOXES {
            assert_filled(c, a, m, 7, &[1, 2]);
            let p = c
                .page(a, m, 7, None, 10)
                .unwrap();
            assert_eq!(uids_of(&p), vec![2, 1]);
            assert_eq!(
                p[0].envelope
                    .subject,
                tag(a, m, 7, 2)
            );
        }
    }
    c.clear_mailbox_except("a", "INBOX", None)
        .unwrap();
    c.remove_messages("a\0", "INBOX/Sub", 7, &[1])
        .unwrap();
    c.clear_account("ab")
        .unwrap();
    for a in ACCTS {
        for m in MBOXES {
            let want: &[u32] = match (*a, *m) {
                ("a", "INBOX") | ("ab", _) => &[],
                ("a\0", "INBOX/Sub") => &[2],
                _ => &[1, 2],
            };
            assert_filled(c, a, m, 7, want);
        }
    }
}

// ---------------------------------------------------------------------------------------------
// QueueStore
// ---------------------------------------------------------------------------------------------

pub(crate) fn cmd(seq: u64, account: &str) -> Command {
    Command {
        seq,
        account: account.to_owned(),
        created: 1_800_000_000,
        attempts: 0,
        state: State::Pending,
        not_before: 0,
        prepared: None,
        op: Op::SetFlags {
            mailbox: "INBOX/Ü\0".into(),
            uidvalidity: 7,
            uids: vec![1, u32::MAX],
            add: strs(&["\\Seen"]),
            remove: vec![],
        },
    }
}

fn append(seq: u64, account: &str) -> Command {
    Command {
        op: Op::Append {
            mailbox: "Sent".into(),
            flags: strs(&["\\Seen"]),
            raw: "a large message body\r\n"
                .repeat(500)
                .into_bytes(),
        },
        prepared: Some(Prepared {
            targets: vec![Target {
                uid: None,
                message_id: "id@example.com".into(),
                before: 1,
                internal_date: 0,
                size: 0,
            }],
            copied: None,
        }),
        ..cmd(seq, account)
    }
}

fn seqs(v: &[super::queue::Stored]) -> Vec<u64> {
    v.iter()
        .map(|s| {
            s.command
                .seq
        })
        .collect()
}

fn empty_queue(q: &dyn QueueStore) {
    assert_eq!(
        q.last_seq()
            .unwrap(),
        None
    );
    assert!(
        q.list(None)
            .unwrap()
            .is_empty()
    );
    assert!(
        q.get(1)
            .unwrap()
            .is_none()
    );
    assert!(
        !q.replace(&cmd(1, "a"), 1)
            .unwrap()
    );
    q.delete(1)
        .unwrap();
}

fn insert_get_list(q: &dyn QueueStore) {
    let cmds = [
        cmd(5, "a"),
        append(1, "ab"),
        cmd(3, "a"),
        cmd(2, ""),
        cmd(4, "a\0"),
        cmd(u64::MAX, "a"),
    ];
    for c in &cmds {
        q.insert(c)
            .unwrap();
    }
    for c in &cmds {
        assert_eq!(
            &q.get(c.seq)
                .unwrap()
                .unwrap()
                .command,
            c
        );
    }
    let all = q
        .list(None)
        .unwrap();
    assert_eq!(seqs(&all), vec![1, 2, 3, 4, 5, u64::MAX]);
    let mut versions: Vec<u64> = all
        .iter()
        .map(|s| s.version)
        .collect();
    versions.sort();
    versions.dedup();
    assert_eq!(versions.len(), 6, "every record has its own version");
    for s in &all {
        assert_eq!(
            q.get(
                s.command
                    .seq
            )
            .unwrap()
            .unwrap()
            .version,
            s.version
        );
    }
    assert_eq!(
        seqs(
            &q.list(Some("a"))
                .unwrap()
        ),
        vec![3, 5, u64::MAX]
    );
    assert_eq!(
        seqs(
            &q.list(Some("a\0"))
                .unwrap()
        ),
        vec![4]
    );
    assert_eq!(
        seqs(
            &q.list(Some(""))
                .unwrap()
        ),
        vec![2]
    );
    assert!(
        q.list(Some("zz"))
            .unwrap()
            .is_empty()
    );
}

fn duplicate_insert_fails(q: &dyn QueueStore) {
    q.insert(&cmd(1, "a"))
        .unwrap();
    let v = q
        .get(1)
        .unwrap()
        .unwrap()
        .version;
    assert!(
        q.insert(&cmd(1, "other"))
            .is_err()
    );
    let s = q
        .get(1)
        .unwrap()
        .unwrap();
    assert_eq!(s.command, cmd(1, "a"));
    assert_eq!(s.version, v);
}

fn replace_is_compare_and_set(q: &dyn QueueStore) {
    q.insert(&cmd(1, "a"))
        .unwrap();
    q.insert(&cmd(2, "a"))
        .unwrap();
    let v1 = q
        .get(1)
        .unwrap()
        .unwrap()
        .version;
    let mut c = cmd(1, "a");
    c.state = State::InFlight { since: 5 };
    c.attempts = 1;
    assert!(
        q.replace(&c, v1)
            .unwrap()
    );
    let s = q
        .get(1)
        .unwrap()
        .unwrap();
    assert_eq!(s.command, c);
    assert_ne!(s.version, v1);
    // A stale version loses, and changes nothing.
    let mut stale = cmd(1, "a");
    stale.state = State::Failed { error: "x".into() };
    assert!(
        !q.replace(&stale, v1)
            .unwrap()
    );
    assert_eq!(
        q.get(1)
            .unwrap()
            .unwrap(),
        s
    );
    // Another record's version is no good either.
    let v2 = q
        .get(2)
        .unwrap()
        .unwrap()
        .version;
    assert!(
        !q.replace(&stale, v2)
            .unwrap()
    );
    // The current one wins again.
    assert!(
        q.replace(&append(1, "a"), s.version)
            .unwrap()
    );
    assert_eq!(
        q.get(1)
            .unwrap()
            .unwrap()
            .command,
        append(1, "a")
    );
    // A missing command can't be replaced.
    assert!(
        !q.replace(&cmd(3, "a"), s.version)
            .unwrap()
    );
    assert!(
        q.get(3)
            .unwrap()
            .is_none()
    );
}

fn delete_and_reinsert(q: &dyn QueueStore) {
    for seq in 1..=3 {
        q.insert(&cmd(seq, "a"))
            .unwrap();
    }
    let old = q
        .get(2)
        .unwrap()
        .unwrap()
        .version;
    q.delete(2)
        .unwrap();
    q.delete(2)
        .unwrap();
    assert!(
        q.get(2)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        seqs(
            &q.list(None)
                .unwrap()
        ),
        vec![1, 3]
    );
    assert!(
        !q.replace(&cmd(2, "a"), old)
            .unwrap()
    );
    // Re-inserting the same seq gives a new version: the old one no longer matches.
    q.insert(&cmd(2, "b"))
        .unwrap();
    let new = q
        .get(2)
        .unwrap()
        .unwrap()
        .version;
    assert_ne!(new, old);
    assert!(
        !q.replace(&cmd(2, "a"), old)
            .unwrap()
    );
    assert!(
        q.replace(&cmd(2, "c"), new)
            .unwrap()
    );
}

fn last_seq_is_the_highest(q: &dyn QueueStore) {
    q.insert(&cmd(7, "a"))
        .unwrap();
    q.insert(&cmd(3, "a"))
        .unwrap();
    assert_eq!(
        q.last_seq()
            .unwrap(),
        Some(7)
    );
    q.insert(&cmd(256, "a"))
        .unwrap();
    assert_eq!(
        q.last_seq()
            .unwrap(),
        Some(256)
    );
    q.delete(256)
        .unwrap();
    assert_eq!(
        q.last_seq()
            .unwrap(),
        Some(7)
    );
    q.delete(7)
        .unwrap();
    q.delete(3)
        .unwrap();
    assert_eq!(
        q.last_seq()
            .unwrap(),
        None
    );
}

fn seq_high_water_only_rises(q: &dyn QueueStore) {
    assert_eq!(
        q.seq_high_water()
            .unwrap(),
        0
    );
    q.set_seq_high_water(5)
        .unwrap();
    q.set_seq_high_water(3)
        .unwrap();
    assert_eq!(
        q.seq_high_water()
            .unwrap(),
        5
    );
    q.set_seq_high_water(u64::MAX - 1)
        .unwrap();
    assert_eq!(
        q.seq_high_water()
            .unwrap(),
        u64::MAX - 1
    );
    // Independent of the commands stored.
    q.insert(&cmd(1, "a"))
        .unwrap();
    q.delete(1)
        .unwrap();
    assert_eq!(
        q.seq_high_water()
            .unwrap(),
        u64::MAX - 1
    );
    assert_eq!(
        q.last_seq()
            .unwrap(),
        None
    );
}
