//! What only the on-disk stores have: persistence across reopen, the schema check (wipe for
//! the cache, refuse for the queue), the lock, file permissions, and a full sync compared with
//! the in-memory reference. The trait behaviour itself is covered by `cache::conformance`.

use std::sync::Arc;
use std::time::Instant;

use chrono::{DateTime, Duration, FixedOffset};
use tempfile::TempDir;

use super::*;
use crate::cache::MemCache;
use crate::cache::conformance::{cmd, msg, rich_envelope};
use crate::cache::queue::{Op, Queue, State};
use crate::cache::sync::{NoReplay, SyncOptions, sync_mailbox};
use crate::fake::{FakeServer, rfc822};
use crate::mail_server::{FlagOp, MailServer};

fn tmp() -> (TempDir, PathBuf) {
    let t = tempfile::tempdir().unwrap();
    let dir = t
        .path()
        .join("store");
    (t, dir)
}

fn fill(c: &dyn CacheTables) {
    let state = MailboxState {
        uidvalidity: 7,
        ..Default::default()
    };
    c.put_mailbox_state("a", "INBOX", &state)
        .unwrap();
    c.put_mailbox_list(
        "a",
        &MailboxList {
            mailboxes: vec![],
            fetched: 3,
        },
    )
    .unwrap();
    for uid in 1..=50 {
        c.put_message(
            "a",
            "INBOX",
            7,
            &CachedMessage {
                uid,
                envelope: rich_envelope(uid),
                flags: FlagState::default(),
            },
        )
        .unwrap();
        c.put_body("a", "INBOX", 7, uid, b"raw body", "text")
            .unwrap();
    }
}

#[test]
fn cache_survives_reopen() {
    let (_t, dir) = tmp();
    let mem = MemCache::new();
    fill(&mem);
    {
        let c = DiskCache::open(&dir).unwrap();
        assert_eq!(c.rebuilt(), None);
        fill(&c);
        c.sync()
            .unwrap();
    }
    let c = DiskCache::open(&dir).unwrap();
    assert_eq!(c.rebuilt(), None);
    assert_eq!(
        c.snapshot()
            .unwrap(),
        mem.snapshot()
    );
    // Without an explicit sync too: a dropped handle loses nothing short of a power cut.
    c.put_message("a", "INBOX", 7, &msg(99, "late"))
        .unwrap();
    drop(c);
    let c = DiskCache::open(&dir).unwrap();
    assert!(
        c.envelope("a", "INBOX", 7, 99)
            .unwrap()
            .is_some()
    );
}

#[test]
fn cache_wipes_a_store_with_another_schema() {
    let (_t, dir) = tmp();
    {
        let c = DiskCache::open(&dir).unwrap();
        fill(&c);
    }
    // A newer build added a table this one doesn't know.
    const EXTRA: TableDef<u32, Vec<u8>, Raw> =
        TableDef::new(50, "extra", 1, Codec::new(Compress::None));
    {
        let db = Db::open_unchecked(&dir, Options::default()).unwrap();
        db.table(&EXTRA)
            .unwrap()
            .put(&1, &b"x".to_vec())
            .unwrap();
    }
    let c = DiskCache::open(&dir).unwrap();
    assert!(
        c.rebuilt()
            .is_some_and(|r| r.contains("50")),
        "{:?}",
        c.rebuilt()
    );
    assert_eq!(
        c.snapshot()
            .unwrap(),
        Snapshot::default()
    );
    fill(&c);
    drop(c);
    let c = DiskCache::open(&dir).unwrap();
    assert_eq!(c.rebuilt(), None);
    assert_eq!(
        c.uids("a", "INBOX", 7)
            .unwrap()
            .len(),
        50
    );
}

#[test]
fn cache_wipes_a_store_whose_table_changed_format() {
    let (_t, dir) = tmp();
    // An older build stored flags as JSON.
    const FLAGS_JSON: TableDef<MsgKey, FlagState, Json> =
        TableDef::new(4, "flags", 1, Codec::new(Compress::None));
    {
        let db = Db::open(&dir, Options::default(), &Schema::new(&[FLAGS_JSON.info()])).unwrap();
        db.table(&FLAGS_JSON)
            .unwrap()
            .put(&("a".into(), "INBOX".into(), 7, 1), &FlagState::default())
            .unwrap();
    }
    let c = DiskCache::open(&dir).unwrap();
    assert!(
        c.rebuilt()
            .is_some()
    );
    assert!(
        c.flags("a", "INBOX", 7, 1)
            .unwrap()
            .is_none()
    );
}

/// Damaged data files: yabiir's recovery skips records whose checksum fails, so the store
/// opens with those records missing (never a panic, never garbage). Damage at the start takes
/// the schema record too, and the cache starts empty.
#[test]
fn cache_opens_a_damaged_store() {
    for (offset, survivors) in [(0, 0..=0), (3000, 40..=49)] {
        let (_t, dir) = tmp();
        {
            let c = DiskCache::open(&dir).unwrap();
            fill(&c);
            c.sync()
                .unwrap();
        }
        for e in std::fs::read_dir(&dir).unwrap() {
            let p = e
                .unwrap()
                .path();
            if p.to_string_lossy()
                .ends_with(".bitcask.data")
            {
                let mut bytes = std::fs::read(&p).unwrap();
                for b in bytes
                    .iter_mut()
                    .skip(offset)
                    .take(64)
                {
                    *b = 0xA5;
                }
                std::fs::write(&p, bytes).unwrap();
            }
        }
        let c = DiskCache::open(&dir).unwrap();
        let left = c
            .uids("a", "INBOX", 7)
            .unwrap();
        assert!(
            survivors.contains(&left.len()),
            "damage at {offset}: {} left",
            left.len()
        );
        // Every surviving message is whole: envelope and flags were one batch, one record.
        for uid in left {
            assert!(
                c.flags("a", "INBOX", 7, uid)
                    .unwrap()
                    .is_some()
            );
        }
        fill(&c);
        assert_eq!(
            c.uids("a", "INBOX", 7)
                .unwrap()
                .len(),
            50
        );
    }
}

#[test]
fn a_second_open_is_locked() {
    let (_t, dir) = tmp();
    let c = DiskCache::open(&dir).unwrap();
    assert!(matches!(DiskCache::open(&dir), Err(OpenError::Locked(d)) if d == dir));
    drop(c);
    DiskCache::open(&dir).unwrap();

    let (_t, dir) = tmp();
    let q = DiskQueue::open(&dir).unwrap();
    let e = DiskQueue::open(&dir)
        .err()
        .unwrap();
    assert!(matches!(e, OpenError::Locked(_)));
    assert!(
        e.to_string()
            .contains("another process")
    );
    drop(q);
    DiskQueue::open(&dir).unwrap();
}

#[cfg(unix)]
fn mode(p: &Path) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(p)
        .unwrap()
        .permissions()
        .mode()
        & 0o777
}

#[cfg(unix)]
#[test]
fn directories_are_0700_and_files_0600() {
    use std::os::unix::fs::PermissionsExt;
    let (_t, dir) = tmp();
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    let check = |dir: &Path| {
        assert_eq!(mode(dir), 0o700);
        let mut files = 0;
        for e in std::fs::read_dir(dir).unwrap() {
            let p = e
                .unwrap()
                .path();
            assert_eq!(mode(&p), 0o600, "{}", p.display());
            files += 1;
        }
        assert!(files > 0);
    };
    let c = DiskCache::open(&dir).unwrap();
    check(&dir);
    fill(&c);
    c.merge()
        .unwrap();
    c.sync()
        .unwrap();
    check(&dir);

    let (_t, qdir) = tmp();
    let q = DiskQueue::open(&qdir).unwrap();
    q.insert(&cmd(1, "a"))
        .unwrap();
    drop(q);
    let q = DiskQueue::open(&qdir).unwrap();
    check(&qdir);
    drop(q);
}

#[cfg(unix)]
#[test]
fn files_that_are_not_the_stores_keep_their_mode() {
    use std::os::unix::fs::PermissionsExt;
    let (_t, dir) = tmp();
    std::fs::create_dir_all(&dir).unwrap();
    let foreign = dir.join("notes.txt");
    std::fs::write(&foreign, "mine").unwrap();
    std::fs::set_permissions(&foreign, std::fs::Permissions::from_mode(0o644)).unwrap();
    let c = DiskCache::open(&dir).unwrap();
    fill(&c);
    c.sync()
        .unwrap();
    assert_eq!(mode(&foreign), 0o644);
    assert_eq!(mode(&dir.join(".bitcask.lock")), 0o600);
}

#[test]
fn queue_survives_reopen_with_its_versions() {
    let (_t, dir) = tmp();
    let v = {
        let q = DiskQueue::open(&dir).unwrap();
        q.insert(&cmd(1, "a"))
            .unwrap();
        q.insert(&cmd(2, "b"))
            .unwrap();
        q.get(1)
            .unwrap()
            .unwrap()
            .version
    };
    let q = DiskQueue::open(&dir).unwrap();
    assert_eq!(
        q.last_seq()
            .unwrap(),
        Some(2)
    );
    let s = q
        .get(1)
        .unwrap()
        .unwrap();
    assert_eq!(s.version, v);
    assert_eq!(s.command, cmd(1, "a"));
    let mut c = cmd(1, "a");
    c.state = State::InFlight { since: 1 };
    assert!(
        q.replace(&c, v)
            .unwrap()
    );
    assert!(
        !q.replace(&c, v)
            .unwrap()
    );
    // Versions keep growing across a restart, so an old one never matches again.
    q.delete(2)
        .unwrap();
    drop(q);
    let q = DiskQueue::open(&dir).unwrap();
    q.insert(&cmd(2, "b"))
        .unwrap();
    let v2 = q
        .get(2)
        .unwrap()
        .unwrap()
        .version;
    assert!(v2 > v);
}

#[test]
fn seq_high_water_survives_reopen_and_concurrent_raises() {
    let (_t, dir) = tmp();
    {
        let q = Arc::new(DiskQueue::open(&dir).unwrap());
        let threads: Vec<_> = (1..=8u64)
            .map(|t| {
                let q = q.clone();
                std::thread::spawn(move || {
                    for i in 0..50 {
                        q.set_seq_high_water(t * 1000 + i)
                            .unwrap();
                    }
                })
            })
            .collect();
        for t in threads {
            t.join()
                .unwrap();
        }
        assert_eq!(
            q.seq_high_water()
                .unwrap(),
            8049
        );
    }
    let q = Arc::new(DiskQueue::open(&dir).unwrap());
    assert_eq!(
        q.seq_high_water()
            .unwrap(),
        8049
    );
    // The queue numbers after it, though no command is stored.
    let queue = Queue::open(q).unwrap();
    let e = queue
        .enqueue(
            "a",
            Op::Expunge {
                mailbox: "INBOX".into(),
                uidvalidity: 7,
                uids: vec![1],
            },
            &MemCache::new(),
        )
        .unwrap();
    assert_eq!(
        e.command
            .seq,
        8050
    );
}

#[test]
fn a_queue_written_before_the_meta_table_opens() {
    let (_t, dir) = tmp();
    const OLD: Schema<'static> = Schema::new(&[COMMANDS.info()]);
    {
        let db = Db::open(&dir, Options::default(), &OLD).unwrap();
        db.table(&COMMANDS)
            .unwrap()
            .put(&3, &cmd(3, "a"))
            .unwrap();
    }
    let q = DiskQueue::open(&dir).unwrap();
    assert_eq!(
        q.seq_high_water()
            .unwrap(),
        0
    );
    assert_eq!(
        q.last_seq()
            .unwrap(),
        Some(3)
    );
}

#[test]
fn queue_refuses_another_schema_and_keeps_its_data() {
    let (_t, dir) = tmp();
    const COMMANDS_V0: TableDef<u64, Vec<u8>, Raw> =
        TableDef::new(1, "commands", 0, Codec::new(Compress::None));
    const SCHEMA_V0: Schema<'static> = Schema::new(&[COMMANDS_V0.info()]);
    let schema = SCHEMA_V0;
    {
        let db = Db::open(&dir, Options::default(), &schema).unwrap();
        db.table(&COMMANDS_V0)
            .unwrap()
            .put(&1, &b"old format".to_vec())
            .unwrap();
    }
    match DiskQueue::open(&dir) {
        Err(OpenError::SchemaMismatch { dir: d, detail }) => {
            assert_eq!(d, dir);
            assert!(detail.contains("commands"), "{detail}");
        }
        Err(e) => panic!("unexpected error: {e}"),
        Ok(_) => panic!("opened a queue with another schema"),
    }
    let db = Db::open(&dir, Options::default(), &schema).unwrap();
    assert_eq!(
        db.table(&COMMANDS_V0)
            .unwrap()
            .get(&1)
            .unwrap(),
        Some(b"old format".to_vec())
    );
}

#[test]
fn queue_and_cache_on_disk_survive_a_restart_between_enqueue_and_replay() {
    let (_t, cdir) = tmp();
    let (_t2, qdir) = tmp();
    {
        let cache = DiskCache::open(&cdir).unwrap();
        fill(&cache);
        let q = Queue::open(Arc::new(DiskQueue::open(&qdir).unwrap())).unwrap();
        let e = q
            .enqueue(
                "a",
                Op::Expunge {
                    mailbox: "INBOX".into(),
                    uidvalidity: 7,
                    uids: vec![1, 2],
                },
                &MemCache::new(), // the local apply "crashed": the disk cache never saw it
            )
            .unwrap();
        assert_eq!(
            e.command
                .seq,
            1
        );
    }
    let cache = DiskCache::open(&cdir).unwrap();
    let q = Queue::open(Arc::new(DiskQueue::open(&qdir).unwrap())).unwrap();
    q.replay_all(&cache)
        .unwrap();
    assert_eq!(
        cache
            .uids("a", "INBOX", 7)
            .unwrap(),
        (3..=50).collect::<Vec<_>>()
    );
    let next = q
        .enqueue(
            "a",
            Op::Expunge {
                mailbox: "INBOX".into(),
                uidvalidity: 7,
                uids: vec![3],
            },
            &cache,
        )
        .unwrap();
    assert_eq!(
        next.command
            .seq,
        2
    );
}

#[test]
fn put_flags_never_outlives_a_concurrent_remove() {
    let (_t, dir) = tmp();
    let c = Arc::new(DiskCache::open(&dir).unwrap());
    let f = FlagState {
        flags: vec!["\\Seen".into()],
        ..Default::default()
    };
    for round in 0..200u32 {
        c.put_message("a", "INBOX", 7, &msg(round, "x"))
            .unwrap();
        let c2 = c.clone();
        let f2 = f.clone();
        let t = std::thread::spawn(move || {
            c2.put_flags("a", "INBOX", 7, round, &f2)
                .unwrap()
        });
        c.remove_messages("a", "INBOX", 7, &[round])
            .unwrap();
        t.join()
            .unwrap();
        assert!(
            c.flags("a", "INBOX", 7, round)
                .unwrap()
                .is_none(),
            "round {round}"
        );
    }
}

// ---- a full sync into both stores ----

const A: &str = "acct";
const INBOX: &str = "INBOX";

fn date(i: u32) -> DateTime<FixedOffset> {
    DateTime::parse_from_rfc3339("2026-01-01T09:00:00+00:00").unwrap() + Duration::days(i.into())
}

fn add(s: &FakeServer, i: u32) -> u32 {
    let flags: &[&str] = if i.is_multiple_of(3) {
        &["\\Seen"]
    } else {
        &[]
    };
    s.add_message_with(
        INBOX,
        rfc822(
            &format!("Sender {i} <s{i}@example.com>"),
            &format!("Message {i} — ✉"),
            "body",
        ),
        flags,
        date(i),
    )
}

async fn sync_both(s: &FakeServer, mem: &MemCache, disk: &DiskCache, opts: &SyncOptions) {
    let rm = sync_mailbox(&mut s.session(), mem, &NoReplay, A, INBOX, opts)
        .await
        .unwrap();
    let rd = sync_mailbox(&mut s.session(), disk, &NoReplay, A, INBOX, opts)
        .await
        .unwrap();
    assert_eq!(rm.fetched, rd.fetched);
    assert_eq!(
        disk.snapshot()
            .unwrap(),
        mem.snapshot()
    );
}

#[tokio::test]
async fn a_sync_into_the_disk_cache_matches_the_reference() {
    let (_t, dir) = tmp();
    let disk = DiskCache::open(&dir).unwrap();
    let mem = MemCache::new();
    let s = FakeServer::new();
    for i in 1..=30 {
        add(&s, i);
    }
    let windowed = SyncOptions {
        clock: || 1_800_000_000,
        chunk: 7,
        max_initial: Some(10),
        backfill: Some(8),
    };
    // First sync: the newest window; then backfills.
    sync_both(&s, &mem, &disk, &windowed).await;
    sync_both(&s, &mem, &disk, &windowed).await;
    // New mail, flag changes, expunges.
    for i in 31..=35 {
        add(&s, i);
    }
    let mut x = s.session();
    x.select(INBOX, false)
        .await
        .unwrap();
    x.store_flags(&[2, 31], FlagOp::Add, &["\\Flagged".to_owned()])
        .await
        .unwrap();
    x.store_flags(&[3], FlagOp::Remove, &["\\Seen".to_owned()])
        .await
        .unwrap();
    x.store_flags(&[4, 5, 33], FlagOp::Add, &["\\Deleted".to_owned()])
        .await
        .unwrap();
    x.expunge_all()
        .await
        .unwrap();
    let full = SyncOptions {
        clock: || 1_800_000_000,
        ..SyncOptions::default()
    };
    sync_both(&s, &mem, &disk, &full).await;
    // Bodies read in between, then a UIDVALIDITY change clears them with everything else.
    let uidv = mem
        .mailbox_state(A, INBOX)
        .unwrap()
        .unwrap()
        .uidvalidity;
    for c in [&mem as &dyn CacheTables, &disk] {
        c.put_body(A, INBOX, uidv, 1, b"raw", "text")
            .unwrap();
    }
    s.reset_uid_validity(INBOX);
    add(&s, 36);
    sync_both(&s, &mem, &disk, &full).await;
    assert!(
        disk.body(A, INBOX, uidv, 1)
            .unwrap()
            .is_none()
    );
    // And the result survives a reopen.
    let snap = disk
        .snapshot()
        .unwrap();
    drop(disk);
    let disk = DiskCache::open(&dir).unwrap();
    assert_eq!(
        disk.snapshot()
            .unwrap(),
        snap
    );
}

// ---- micro-benchmark ----

/// `cargo test --release -p email-engine disk_cache_timings -- --ignored --nocapture`
#[test]
#[ignore = "a timing run, not a test"]
fn disk_cache_timings() {
    const N: u32 = 16_384;
    let (_t, dir) = tmp();
    let c = DiskCache::open(&dir).unwrap();
    let msgs: Vec<CachedMessage> = (1..=N)
        .map(|uid| {
            let mut e = rich_envelope(uid);
            e.subject = format!("Subject of message {uid}: quarterly report draft");
            CachedMessage {
                uid,
                envelope: e,
                flags: FlagState {
                    flags: vec!["\\Seen".into()],
                    modseq: Some(u64::from(uid)),
                    gmail_labels: vec![],
                },
            }
        })
        .collect();
    let t = Instant::now();
    for m in &msgs {
        c.put_message("a", "INBOX", 7, m)
            .unwrap();
    }
    let put = t.elapsed();
    let t = Instant::now();
    c.sync()
        .unwrap();
    let sync = t.elapsed();
    let t = Instant::now();
    let rounds = 1000;
    for _ in 0..rounds {
        assert_eq!(
            c.page("a", "INBOX", 7, None, 20)
                .unwrap()
                .len(),
            20
        );
    }
    let page = t.elapsed() / rounds;
    let t = Instant::now();
    let mid = c
        .page("a", "INBOX", 7, Some(N / 2), 20)
        .unwrap();
    let page_mid = t.elapsed();
    assert_eq!(mid.len(), 20);
    let t = Instant::now();
    let all = c
        .page("a", "INBOX", 7, None, usize::MAX)
        .unwrap();
    let scan = t.elapsed();
    assert_eq!(all.len(), N as usize);
    let t = Instant::now();
    let uids = c
        .uids("a", "INBOX", 7)
        .unwrap();
    let keys = t.elapsed();
    assert_eq!(uids.len(), N as usize);
    let t = Instant::now();
    c.clear_mailbox_except("a", "INBOX", Some(8))
        .unwrap();
    let clear = t.elapsed();
    let size: u64 = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| {
            e.unwrap()
                .metadata()
                .unwrap()
                .len()
        })
        .sum();
    println!(
        "put_message x{N}: {put:?} ({:?}/msg), sync {sync:?}, store {} KiB\n\
         page newest 20: {page:?}; page of 20 mid-mailbox: {page_mid:?}\n\
         full page scan of {N}: {scan:?}; uids (keys only): {keys:?}; clear {N}: {clear:?}",
        put / N,
        size / 1024
    );
}

#[test]
fn stores_report_their_size() {
    let tmp = tempfile::tempdir().unwrap();
    let cache = DiskCache::open(
        &tmp.path()
            .join("c"),
    )
    .unwrap();
    let queue = DiskQueue::open(
        &tmp.path()
            .join("q"),
    )
    .unwrap();
    assert!(
        CacheTables::size_bytes(&cache).unwrap() > 0,
        "the schema record"
    );
    assert!(QueueStore::size_bytes(&queue).unwrap() > 0);
}
