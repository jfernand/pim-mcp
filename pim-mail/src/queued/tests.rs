//! Mutations through the queue, end to end: a real [`Worker`] over the fake server, the
//! engine's [`EngineHooks`], [`MemCache`] and [`MemQueue`].

use std::cell::Cell;
use std::sync::Mutex;

use super::*;
use crate::accounts::NewAccount;
use crate::cache::queue::{MemQueue, Queue, QueueStore, Stored};
use crate::cache::sync::SyncOptions;
use crate::cache::{CacheTables, MemCache};
use crate::config::{Config, Provider};
use crate::fake::{Failure, FakeConnector, FakeServer, Fault, Op as F, rfc822};
use crate::imap::SpecialUse;
use crate::messages::MessagePage;

thread_local! {
    static NOW: Cell<i64> = const { Cell::new(1_000_000) };
}

fn now() -> i64 {
    NOW.with(Cell::get)
}

fn account() -> Account {
    NewAccount {
        email: "me@example.com".into(),
        provider: Some(Provider::Custom),
        imap_host: Some("imap.example.com".into()),
        smtp_host: Some("smtp.example.com".into()),
        ..Default::default()
    }
    .resolve()
    .unwrap()
}

/// INBOX with three unread messages (UIDs 1–3), Archive, a special-use Trash called
/// "Deleted Messages", and a plain "Trash".
fn server() -> FakeServer {
    let s = FakeServer::new();
    s.add_mailbox("Archive", Some(SpecialUse::Archive))
        .add_mailbox("Deleted Messages", Some(SpecialUse::Trash))
        .add_mailbox("Trash", None)
        .add_mailbox("Sent", Some(SpecialUse::Sent));
    for (from, subject) in [
        ("Alice <alice@example.com>", "Lunch"),
        ("Bob <bob@example.com>", "Report"),
        ("Carol <carol@example.com>", "Party"),
    ] {
        s.add_message("INBOX", rfc822(from, subject, "hello"));
    }
    s
}

struct Setup {
    server: FakeServer,
    engine: Arc<Engine<FakeConnector>>,
    account: Account,
    cache: Arc<MemCache>,
    queue: Arc<Queue>,
}

fn handle(cache: &Arc<MemCache>, queue: &Arc<Queue>) -> CacheHandle {
    let mut h = CacheHandle::new(cache.clone(), queue.clone());
    h.sync = SyncOptions {
        clock: now,
        ..Default::default()
    };
    h
}

fn setup_with(account: Account, store: Arc<dyn QueueStore>, worker: bool) -> Setup {
    let server = server();
    let cache = Arc::new(MemCache::new());
    let queue = Arc::new(Queue::open(store).unwrap());
    let engine = Arc::new(
        Engine::with_connector(
            Config {
                accounts: vec![account.clone()],
                ..Default::default()
            },
            server.connector(),
        )
        .with_cache(handle(&cache, &queue)),
    );
    if worker {
        engine
            .start_worker(WorkerConfig::default())
            .unwrap();
    }
    Setup {
        server,
        engine,
        account,
        cache,
        queue,
    }
}

fn setup() -> Setup {
    setup_with(account(), Arc::new(MemQueue::new()), true)
}

impl Setup {
    async fn list(&self, mbox: &str) -> MessagePage {
        self.engine
            .list_messages(&self.account, mbox, false, 0, 50)
            .await
            .unwrap()
    }

    async fn uids(&self, mbox: &str) -> Vec<u32> {
        self.list(mbox)
            .await
            .messages
            .iter()
            .map(|m| m.uid)
            .collect()
    }

    /// The cached flags of INBOX `uid`.
    fn cached_flags(&self, uid: u32) -> Vec<String> {
        let uidv = self
            .cache
            .mailbox_state(
                &self
                    .account
                    .id,
                "INBOX",
            )
            .unwrap()
            .unwrap()
            .uidvalidity;
        self.cache
            .flags(
                &self
                    .account
                    .id,
                "INBOX",
                uidv,
                uid,
            )
            .unwrap()
            .map(|f| f.flags)
            .unwrap_or_default()
    }

    fn cached_uids(&self, mbox: &str) -> Vec<u32> {
        let uidv = self
            .cache
            .mailbox_state(
                &self
                    .account
                    .id,
                mbox,
            )
            .unwrap()
            .unwrap()
            .uidvalidity;
        self.cache
            .uids(
                &self
                    .account
                    .id,
                mbox,
                uidv,
            )
            .unwrap()
    }

    fn worker(&self) -> &crate::cache::worker::WorkerHandle {
        self.engine
            .cache_handle()
            .unwrap()
            .worker()
            .unwrap()
    }
}

fn strings(v: &[&str]) -> Vec<String> {
    v.iter()
        .map(|s| (*s).to_owned())
        .collect()
}

fn has(flags: &[String], f: &str) -> bool {
    flags
        .iter()
        .any(|x| x.eq_ignore_ascii_case(f))
}

/// Poll `f` (yielding to background tasks) until it holds; panic after a while.
async fn eventually(what: &str, mut f: impl FnMut() -> bool) {
    for _ in 0..500 {
        if f() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for: {what}");
}

// ---------- done ----------

#[tokio::test]
async fn flags_are_done_visible_at_once_and_on_the_server() {
    let t = setup();
    t.list("INBOX")
        .await;
    let (added, _, m) = t
        .engine
        .update_flags(&t.account, "INBOX", &[2], &strings(&["starred"]), &[])
        .await
        .unwrap();
    assert_eq!(added, strings(&["\\Flagged"]));
    assert_eq!(m.status, CommandStatus::Done);
    assert_eq!(
        m.commands
            .len(),
        1
    );
    assert!(has(
        &t.server
            .flags("INBOX", 2)
            .unwrap(),
        "\\Flagged"
    ));
    t.server
        .clear_calls();
    let page = t
        .list("INBOX")
        .await;
    assert!(page.messages[1].flagged, "uid 2, from the cache");
    assert_eq!(
        t.server
            .count(F::FetchSummaries),
        0
    );
    assert!(
        t.engine
            .pending_commands(None)
            .unwrap()
            .is_empty(),
        "a confirmed command leaves the queue"
    );
}

#[tokio::test]
async fn inbox_in_any_case_queues_against_inbox() {
    let t = setup();
    t.list("inbox")
        .await;
    let (_, _, m) = t
        .engine
        .update_flags(&t.account, "Inbox", &[2], &strings(&["starred"]), &[])
        .await
        .unwrap();
    assert_eq!(m.status, CommandStatus::Done);
    assert!(has(
        &t.server
            .flags("INBOX", 2)
            .unwrap(),
        "\\Flagged"
    ));
    assert!(has(&t.cached_flags(2), "\\Flagged"));
    assert_eq!(
        t.cache
            .mailboxes(
                &t.account
                    .id
            )
            .unwrap(),
        strings(&["INBOX"])
    );
}

#[tokio::test]
async fn move_is_done_gone_from_the_source_and_shown_in_the_destination() {
    let t = setup();
    t.list("Archive")
        .await;
    let (dest, m) = t
        .engine
        .move_messages(&t.account, "INBOX", &[1], "archive")
        .await
        .unwrap();
    assert_eq!(dest, "Archive");
    assert_eq!(m.status, CommandStatus::Done);
    assert_eq!(t.cached_uids("INBOX"), vec![2, 3]);
    assert_eq!(
        t.server
            .uids("INBOX"),
        vec![2, 3]
    );
    assert_eq!(
        t.server
            .uids("Archive"),
        vec![1]
    );
    // The confirmed move marked Archive stale, so the next read syncs it.
    assert_eq!(
        t.uids("Archive")
            .await,
        vec![1]
    );
}

#[tokio::test]
async fn copy_is_done_and_leaves_the_source() {
    let t = setup();
    let (_, m) = t
        .engine
        .copy_messages(&t.account, "INBOX", &[2, 3], "Archive")
        .await
        .unwrap();
    assert_eq!(m.status, CommandStatus::Done);
    assert_eq!(
        t.uids("INBOX")
            .await,
        vec![3, 2, 1]
    );
    assert_eq!(
        t.server
            .uids("Archive")
            .len(),
        2
    );
}

#[tokio::test]
async fn delete_is_an_expunge_done_at_once() {
    let t = setup();
    let m = t
        .engine
        .delete_messages(&t.account, "INBOX", &[3])
        .await
        .unwrap();
    assert_eq!(m.status, CommandStatus::Done);
    assert_eq!(t.cached_uids("INBOX"), vec![1, 2]);
    assert_eq!(
        t.server
            .uids("INBOX"),
        vec![1, 2]
    );
    assert!(
        t.server
            .uids("Deleted Messages")
            .is_empty(),
        "permanent: nothing in the trash"
    );
}

#[tokio::test]
async fn move_to_trash_honours_the_accounts_trash_mailbox() {
    let mut a = account();
    a.trash_mailbox = Some("Trash".into());
    let t = setup_with(a, Arc::new(MemQueue::new()), true);
    let (dest, m) = t
        .engine
        .move_messages(&t.account, "INBOX", &[2], "trash")
        .await
        .unwrap();
    assert_eq!(dest, "Trash");
    assert_eq!(m.status, CommandStatus::Done);
    assert_eq!(
        t.server
            .uids("Trash"),
        vec![1]
    );
    assert!(
        t.server
            .uids("Deleted Messages")
            .is_empty()
    );
    assert_eq!(t.cached_uids("INBOX"), vec![1, 3]);
}

#[tokio::test]
async fn move_to_trash_uses_the_servers_trash_folder_by_default() {
    let t = setup();
    let (dest, m) = t
        .engine
        .move_messages(&t.account, "INBOX", &[2], "trash")
        .await
        .unwrap();
    assert_eq!(dest, "Deleted Messages");
    assert_eq!(m.status, CommandStatus::Done);
    assert_eq!(
        t.server
            .uids("Deleted Messages"),
        vec![1]
    );
}

// ---------- queued ----------

#[tokio::test(start_paused = true)]
async fn an_ignored_change_is_queued_applied_locally_and_done_later() {
    let t = setup();
    t.list("INBOX")
        .await;
    t.server
        .inject(
            Fault::new(Failure::Ignore)
                .on(F::Store)
                .always(),
        );
    let (_, _, m) = t
        .engine
        .update_flags(&t.account, "INBOX", &[1], &strings(&["seen"]), &[])
        .await
        .unwrap();
    assert_eq!(m.status, CommandStatus::Queued);
    let seq = m.commands[0];
    assert!(has(&t.cached_flags(1), "\\Seen"), "applied locally");
    assert!(!has(
        &t.server
            .flags("INBOX", 1)
            .unwrap(),
        "\\Seen"
    ));
    let pending = t
        .engine
        .pending_commands(Some(
            &t.account
                .id,
        ))
        .unwrap();
    assert_eq!(
        pending
            .iter()
            .map(|c| c.seq)
            .collect::<Vec<_>>(),
        vec![seq]
    );
    assert!(
        t.list("INBOX")
            .await
            .messages[2]
            .flags
            .contains(&"\\Seen".to_string()),
        "the listing shows it"
    );

    t.server
        .clear_faults();
    assert_eq!(
        t.worker()
            .wait(seq, Duration::from_secs(600))
            .await
            .unwrap(),
        CommandStatus::Done
    );
    assert!(has(
        &t.server
            .flags("INBOX", 1)
            .unwrap(),
        "\\Seen"
    ));
}

#[tokio::test(start_paused = true)]
async fn reading_a_message_keeps_its_queued_flag_change() {
    let t = setup();
    t.list("INBOX")
        .await;
    t.server
        .inject(
            Fault::new(Failure::Ignore)
                .on(F::Store)
                .always(),
        );
    let (_, _, m) = t
        .engine
        .update_flags(&t.account, "INBOX", &[1], &strings(&["starred"]), &[])
        .await
        .unwrap();
    assert_eq!(m.status, CommandStatus::Queued);
    // The body is not cached yet: the read fetches it with the server's (older) flags.
    let fetched = t
        .engine
        .fetch_message(&t.account, "INBOX", 1, false)
        .await
        .unwrap();
    assert!(!has(&fetched.flags, "\\Flagged"), "the server's flags");
    assert!(
        has(&t.cached_flags(1), "\\Flagged"),
        "the queued change is still shown"
    );
}

#[tokio::test(start_paused = true)]
async fn offline_changes_are_queued_against_the_cached_mailbox() {
    let t = setup();
    t.list("INBOX")
        .await;
    t.server
        .fail_always(F::Connect, Failure::Disconnect);
    t.server
        .fail_always(F::Noop, Failure::Disconnect);
    let m = t
        .engine
        .delete_messages(&t.account, "INBOX", &[2])
        .await
        .unwrap();
    assert_eq!(m.status, CommandStatus::Queued);
    assert_eq!(t.cached_uids("INBOX"), vec![1, 3]);

    t.server
        .clear_faults();
    t.worker()
        .notify();
    assert_eq!(
        t.worker()
            .wait(m.commands[0], Duration::from_secs(600))
            .await
            .unwrap(),
        CommandStatus::Done
    );
    assert_eq!(
        t.server
            .uids("INBOX"),
        vec![1, 3]
    );
}

#[tokio::test]
async fn a_never_synced_unreachable_mailbox_takes_the_direct_path() {
    let t = setup();
    t.server
        .fail_always(F::Connect, Failure::Disconnect);
    assert!(
        t.engine
            .update_flags(&t.account, "INBOX", &[1], &strings(&["seen"]), &[])
            .await
            .is_err()
    );
    assert!(
        t.engine
            .pending_commands(None)
            .unwrap()
            .is_empty(),
        "nothing queued"
    );
}

// ---------- failed, retry, discard ----------

#[tokio::test]
async fn a_refused_change_fails_and_the_cache_is_restored() {
    let t = setup();
    t.list("INBOX")
        .await;
    t.server
        .fail_always(F::Move, Failure::No("[NOPERM] mailbox is read-only".into()));
    let (_, m) = t
        .engine
        .move_messages(&t.account, "INBOX", &[1], "Archive")
        .await
        .unwrap();
    let CommandStatus::Failed { error } = &m.status else {
        panic!("{m:?}");
    };
    assert!(error.contains("read-only"), "{error}");
    // The resync hook brings uid 1 back into the cached INBOX.
    eventually("uid 1 restored in the cache", || {
        t.cached_uids("INBOX") == vec![1, 2, 3]
    })
    .await;
    let pending = t
        .engine
        .pending_commands(None)
        .unwrap();
    assert!(matches!(pending[0].state, State::Failed { .. }));

    // Retry once the server accepts it.
    t.server
        .clear_faults();
    let r = t
        .engine
        .retry_command(m.commands[0])
        .await
        .unwrap();
    assert_eq!(r.status, CommandStatus::Done);
    assert_eq!(
        t.server
            .uids("Archive"),
        vec![1]
    );
    assert_eq!(t.cached_uids("INBOX"), vec![2, 3]);
    assert!(
        t.engine
            .pending_commands(None)
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn retrying_a_failed_flag_change_reapplies_it_locally() {
    let t = setup();
    t.list("INBOX")
        .await;
    t.server
        .fail_next(F::Store, Failure::No("[CANNOT] no".into()));
    let (_, _, m) = t
        .engine
        .update_flags(&t.account, "INBOX", &[3], &strings(&["flagged"]), &[])
        .await
        .unwrap();
    assert!(matches!(m.status, CommandStatus::Failed { .. }));
    eventually("flag reverted", || !has(&t.cached_flags(3), "\\Flagged")).await;

    let r = t
        .engine
        .retry_command(m.commands[0])
        .await
        .unwrap();
    assert_eq!(r.status, CommandStatus::Done);
    assert!(has(&t.cached_flags(3), "\\Flagged"));
    assert!(has(
        &t.server
            .flags("INBOX", 3)
            .unwrap(),
        "\\Flagged"
    ));
}

#[tokio::test(start_paused = true)]
async fn discarding_a_queued_delete_restores_the_message() {
    let t = setup();
    t.list("INBOX")
        .await;
    t.server
        .inject(
            Fault::new(Failure::Ignore)
                .on(F::Expunge)
                .always(),
        );
    let m = t
        .engine
        .delete_messages(&t.account, "INBOX", &[2])
        .await
        .unwrap();
    assert_eq!(m.status, CommandStatus::Queued);
    assert_eq!(t.cached_uids("INBOX"), vec![1, 3]);

    let d = t
        .engine
        .discard_command(m.commands[0])
        .await
        .unwrap();
    assert_eq!(
        d.command
            .seq,
        m.commands[0]
    );
    assert_eq!(d.resynced, vec!["INBOX".to_string()]);
    assert!(
        d.errors
            .is_empty()
    );
    assert_eq!(t.cached_uids("INBOX"), vec![1, 2, 3], "sync restored it");
    assert!(
        t.engine
            .pending_commands(None)
            .unwrap()
            .is_empty()
    );
    assert!(
        t.engine
            .discard_command(m.commands[0])
            .await
            .is_err(),
        "already gone"
    );
}

// ---------- listing, status, refresh ----------

#[tokio::test]
async fn pending_commands_lists_by_account_in_order() {
    // No worker: commands stay queued.
    let t = setup_with(account(), Arc::new(MemQueue::new()), false);
    t.list("INBOX")
        .await;
    let uidv = t
        .cache
        .mailbox_state(
            &t.account
                .id,
            "INBOX",
        )
        .unwrap()
        .unwrap()
        .uidvalidity;
    for (acct, uid) in [
        (
            &*t.account
                .id,
            1,
        ),
        ("other", 2),
        (
            &*t.account
                .id,
            3,
        ),
    ] {
        t.queue
            .enqueue(
                acct,
                Op::Expunge {
                    mailbox: "INBOX".into(),
                    uidvalidity: uidv,
                    uids: vec![uid],
                },
                &*t.cache,
            )
            .unwrap();
    }
    let mine: Vec<u64> = t
        .engine
        .pending_commands(Some(
            &t.account
                .id,
        ))
        .unwrap()
        .iter()
        .map(|c| c.seq)
        .collect();
    assert_eq!(mine, vec![1, 3]);
    assert_eq!(
        t.engine
            .pending_commands(None)
            .unwrap()
            .len(),
        3
    );
    assert!(
        !t.engine
            .queued_mode()
    );
}

#[tokio::test]
async fn cache_status_reports_mailboxes_and_queue_depth() {
    let t = setup_with(account(), Arc::new(MemQueue::new()), false);
    t.list("INBOX")
        .await;
    let uidv = t
        .cache
        .mailbox_state(
            &t.account
                .id,
            "INBOX",
        )
        .unwrap()
        .unwrap()
        .uidvalidity;
    let op = Op::Expunge {
        mailbox: "INBOX".into(),
        uidvalidity: uidv,
        uids: vec![1],
    };
    t.queue
        .enqueue(
            &t.account
                .id,
            op.clone(),
            &*t.cache,
        )
        .unwrap();
    let failed = t
        .queue
        .enqueue(
            &t.account
                .id,
            op,
            &*t.cache,
        )
        .unwrap()
        .command
        .seq;
    let v = t
        .queue
        .store()
        .get(failed)
        .unwrap()
        .unwrap()
        .version;
    t.queue
        .transition(failed, v, State::Failed { error: "x".into() })
        .unwrap();

    let st = t
        .engine
        .cache_status(None)
        .await
        .unwrap();
    assert!(!st.worker);
    assert_eq!(
        st.cache_bytes, None,
        "the in-memory store does not report a size"
    );
    assert_eq!(
        st.queue,
        QueueDepth {
            pending: 1,
            in_flight: 0,
            failed: 1
        }
    );
    let a = &st.accounts[0];
    assert_eq!(
        a.account,
        t.account
            .id
    );
    assert_eq!(a.mailboxes[0].0, "INBOX");
    let inbox = &a.mailboxes[0].1;
    // The queued expunge of UID 1 already shows: the counts are the cache's, not the sync's.
    assert_eq!(inbox.exists, 2);
    assert_eq!(inbox.unread, 2);
    assert_eq!(inbox.last_sync, now());
    assert!(!inbox.backfill_pending());
}

#[tokio::test]
async fn sync_mailbox_forces_a_sync_within_the_freshness_interval() {
    let t = setup();
    t.list("INBOX")
        .await;
    t.server
        .add_message("INBOX", rfc822("Dan <dan@example.com>", "New", "hi"));
    assert_eq!(
        t.uids("INBOX")
            .await,
        vec![3, 2, 1],
        "fresh: served from the cache"
    );
    let s = t
        .engine
        .sync_mailbox(&t.account, "INBOX")
        .await
        .unwrap();
    assert!(
        s.stale
            .is_none()
    );
    assert_eq!(
        t.uids("INBOX")
            .await,
        vec![4, 3, 2, 1]
    );
}

#[tokio::test]
async fn without_a_cache_the_queue_tools_say_it_is_disabled() {
    let server = server();
    let a = account();
    let e = Engine::with_connector(
        Config {
            accounts: vec![a.clone()],
            ..Default::default()
        },
        server.connector(),
    );
    let err = e
        .pending_commands(None)
        .unwrap_err()
        .to_string();
    assert!(err.contains("cache is disabled"), "{err}");
    assert!(
        e.sync_mailbox(&a, "INBOX")
            .await
            .is_err()
    );
    assert!(
        e.cache_status(None)
            .await
            .is_err()
    );
    assert!(
        e.retry_command(1)
            .await
            .is_err()
    );
    let m = e
        .delete_messages(&a, "INBOX", &[1])
        .await
        .unwrap();
    assert_eq!(m, Mutation::direct());
}

#[tokio::test]
async fn a_second_worker_is_refused() {
    let t = setup();
    assert!(
        t.engine
            .start_worker(WorkerConfig::default())
            .is_err()
    );
}

// ---------- update_account ----------

#[test]
fn only_a_new_mail_store_counts_as_a_change() {
    let old = account();
    let mut new = old.clone();
    new.display_name = Some("Me".into());
    new.smtp_host = "smtp2.example.com".into();
    assert_eq!(mail_store_changed(&old, &new), None);
    new.imap_host = "IMAP.example.com".into();
    assert_eq!(
        mail_store_changed(&old, &new),
        None,
        "hosts are case-insensitive"
    );
    new.username = Some("someone-else".into());
    assert!(
        mail_store_changed(&old, &new)
            .unwrap()
            .contains("username")
    );
    let mut new = old.clone();
    new.imap_host = "imap.elsewhere.example".into();
    assert!(
        mail_store_changed(&old, &new)
            .unwrap()
            .contains("imap.elsewhere.example")
    );
}

#[tokio::test]
async fn a_new_mail_store_fails_queued_commands_and_clears_the_cache() {
    let t = setup_with(account(), Arc::new(MemQueue::new()), false);
    t.list("INBOX")
        .await;
    let uidv = t
        .cache
        .mailbox_state("me", "INBOX")
        .unwrap()
        .unwrap()
        .uidvalidity;
    for acct in ["me", "other"] {
        t.queue
            .enqueue(
                acct,
                Op::Expunge {
                    mailbox: "INBOX".into(),
                    uidvalidity: uidv,
                    uids: vec![1],
                },
                &*t.cache,
            )
            .unwrap();
    }
    assert_eq!(
        t.engine
            .retarget_account("me", "IMAP server a -> b")
            .unwrap(),
        1
    );
    let commands = t
        .engine
        .pending_commands(None)
        .unwrap();
    assert_eq!(commands.len(), 2, "nothing is dropped");
    for c in commands {
        match (
            c.account
                .as_str(),
            &c.state,
        ) {
            ("me", State::Failed { error }) => {
                assert!(error.contains("IMAP server a -> b"), "{error}")
            }
            ("other", State::Pending) => {}
            other => panic!("unexpected {other:?}"),
        }
    }
    assert!(
        t.cache
            .mailboxes("me")
            .unwrap()
            .is_empty()
    );
}

// ---------- remove_account ----------

/// A queue store that records, on every delete, whether the account still had cached
/// mailboxes — to check the queue is cleared before the cache.
struct Watch {
    inner: MemQueue,
    cache: Arc<MemCache>,
    cache_present_at_delete: Mutex<Vec<bool>>,
}

impl QueueStore for Watch {
    fn last_seq(&self) -> Result<Option<u64>> {
        self.inner
            .last_seq()
    }

    fn seq_high_water(&self) -> Result<u64> {
        self.inner
            .seq_high_water()
    }

    fn set_seq_high_water(&self, seq: u64) -> Result<()> {
        self.inner
            .set_seq_high_water(seq)
    }

    fn insert(&self, cmd: &Command) -> Result<()> {
        self.inner
            .insert(cmd)
    }

    fn get(&self, seq: u64) -> Result<Option<Stored>> {
        self.inner
            .get(seq)
    }

    fn list(&self, account: Option<&str>) -> Result<Vec<Stored>> {
        self.inner
            .list(account)
    }

    fn replace(&self, cmd: &Command, expected: u64) -> Result<bool> {
        self.inner
            .replace(cmd, expected)
    }

    fn delete(&self, seq: u64) -> Result<()> {
        let present = !self
            .cache
            .mailboxes("me")
            .unwrap()
            .is_empty();
        self.cache_present_at_delete
            .lock()
            .unwrap()
            .push(present);
        self.inner
            .delete(seq)
    }
}

#[tokio::test]
async fn removing_an_account_clears_its_queue_then_its_cache() {
    let a = account();
    assert_eq!(a.id, "me");
    let server = server();
    let cache = Arc::new(MemCache::new());
    let watch = Arc::new(Watch {
        inner: MemQueue::new(),
        cache: cache.clone(),
        cache_present_at_delete: Mutex::default(),
    });
    let queue = Arc::new(Queue::open(watch.clone()).unwrap());
    let engine = Engine::with_connector(
        Config {
            accounts: vec![a.clone()],
            ..Default::default()
        },
        server.connector(),
    )
    .with_cache(handle(&cache, &queue));
    engine
        .list_messages(&a, "INBOX", false, 0, 10)
        .await
        .unwrap();
    let uidv = cache
        .mailbox_state("me", "INBOX")
        .unwrap()
        .unwrap()
        .uidvalidity;
    for acct in ["me", "me", "other"] {
        queue
            .enqueue(
                acct,
                Op::Expunge {
                    mailbox: "INBOX".into(),
                    uidvalidity: uidv,
                    uids: vec![1],
                },
                &*cache,
            )
            .unwrap();
    }

    engine
        .drop_cached_account("me")
        .unwrap();
    assert_eq!(
        *watch
            .cache_present_at_delete
            .lock()
            .unwrap(),
        vec![true, true],
        "both commands deleted while the cache was still there"
    );
    assert!(
        cache
            .mailboxes("me")
            .unwrap()
            .is_empty()
    );
    assert!(
        cache
            .mailbox_state("me", "INBOX")
            .unwrap()
            .is_none()
    );
    let left: Vec<String> = queue
        .list(None)
        .unwrap()
        .into_iter()
        .map(|s| {
            s.command
                .account
        })
        .collect();
    assert_eq!(left, vec!["other".to_string()]);
}
