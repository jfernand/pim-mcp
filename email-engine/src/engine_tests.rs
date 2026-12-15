//! Engine operations against the in-memory fake server: what they do to the mailbox, the
//! errors they report, and how they survive dropped and stalled connections.

use chrono::{DateTime, FixedOffset};

use crate::Engine;
use crate::accounts::{AccountUpdate, NewAccount};
use crate::compose::Compose;
use crate::config::{Account, Config, Provider};
use crate::fake::{Failure, FakeConnector, FakeServer, Fault, Op, rfc822};
use crate::imap::SpecialUse;
use crate::messages::SearchCriteria;

fn date(s: &str) -> DateTime<FixedOffset> {
    DateTime::parse_from_rfc3339(s).unwrap()
}

fn strings(fs: &[&str]) -> Vec<String> {
    fs.iter()
        .map(|f| (*f).to_owned())
        .collect()
}

fn account(provider: Provider) -> Account {
    NewAccount {
        email: "me@example.com".into(),
        provider: Some(provider),
        imap_host: Some("imap.example.com".into()),
        smtp_host: Some("smtp.example.com".into()),
        ..Default::default()
    }
    .resolve()
    .unwrap()
}

/// INBOX with five messages (UIDs 1–5; 1 and 4 read, 2 flagged), plus Trash, Archive and Drafts.
fn server() -> FakeServer {
    let s = FakeServer::new();
    s.add_mailbox("Deleted Messages", Some(SpecialUse::Trash))
        .add_mailbox("Archive", Some(SpecialUse::Archive))
        .add_mailbox("Drafts", Some(SpecialUse::Drafts));
    let msgs: [(&str, &str, &[&str], &str); 5] = [
        (
            "Alice <alice@example.com>",
            "Lunch",
            &["\\Seen"],
            "2026-10-01",
        ),
        (
            "Bob <bob@example.com>",
            "Report",
            &["\\Flagged"],
            "2026-10-05",
        ),
        ("Carol <carol@example.com>", "Party", &[], "2026-10-10"),
        (
            "Alice <alice@example.com>",
            "Re: Report",
            &["\\Seen"],
            "2026-10-15",
        ),
        ("Dave <dave@example.com>", "Invoice", &[], "2026-10-20"),
    ];
    for (from, subject, flags, day) in msgs {
        s.add_message_with(
            "INBOX",
            rfc822(from, subject, &format!("About {subject}")),
            flags,
            date(&format!("{day}T09:00:00+00:00")),
        );
    }
    s
}

fn engine_for(s: &FakeServer, account: &Account) -> Engine<FakeConnector> {
    let config = Config {
        accounts: vec![account.clone()],
        ..Default::default()
    };
    Engine::with_connector(config, s.connector())
}

fn setup() -> (FakeServer, Engine<FakeConnector>, Account) {
    let s = server();
    let a = account(Provider::Custom);
    let e = engine_for(&s, &a);
    (s, e, a)
}

fn uids(page: &crate::messages::MessagePage) -> Vec<u32> {
    page.messages
        .iter()
        .map(|m| m.uid)
        .collect()
}

// ---------- listing, searching, reading ----------

#[tokio::test]
async fn list_messages_pages_newest_first() {
    let (_s, e, a) = setup();
    let page = e
        .list_messages(&a, "INBOX", false, 0, 2)
        .await
        .unwrap();
    assert_eq!(page.total, 5);
    assert_eq!(uids(&page), vec![5, 4]);
    let m = &page.messages[0];
    assert_eq!(m.from, vec!["\"Dave\" <dave@example.com>"]);
    assert_eq!(m.to, vec!["me@example.com"]);
    assert_eq!(m.subject, "Invoice");
    assert_eq!(
        m.date
            .as_deref(),
        Some("2026-10-21T10:00:00+00:00"),
        "the Date header wins over the arrival time, shown in UTC"
    );
    assert!(m.unread);
    assert!(!m.flagged);
    assert!(m.size > Some(0));

    let next = e
        .list_messages(&a, "INBOX", false, 2, 2)
        .await
        .unwrap();
    assert_eq!(uids(&next), vec![3, 2]);
    assert!(next.messages[1].flagged);

    let unread = e
        .list_messages(&a, "INBOX", true, 0, 10)
        .await
        .unwrap();
    assert_eq!(unread.total, 3);
    assert_eq!(uids(&unread), vec![5, 3, 2]);

    let past_end = e
        .list_messages(&a, "INBOX", false, 10, 10)
        .await
        .unwrap();
    assert_eq!(past_end.total, 5);
    assert!(
        past_end
            .messages
            .is_empty()
    );
}

#[tokio::test]
async fn listing_falls_back_to_the_arrival_time() {
    let (s, e, a) = setup();
    s.add_message_with(
        "Archive",
        "Subject: no date\r\n\r\nhi",
        &[],
        date("2026-11-02T08:30:00+01:00"),
    );
    let page = e
        .list_messages(&a, "Archive", false, 0, 10)
        .await
        .unwrap();
    assert_eq!(
        page.messages[0]
            .date
            .as_deref(),
        Some("2026-11-02T07:30:00+00:00")
    );
    assert!(
        page.messages[0]
            .from
            .is_empty()
    );
}

#[tokio::test]
async fn search_combines_criteria() {
    let (_s, e, a) = setup();
    let c = SearchCriteria {
        from: Some("alice".into()),
        unread: Some(false),
        since: Some("2026-10-02".into()),
        ..Default::default()
    };
    let (query, page) = e
        .search(&a, "INBOX", &c, 10)
        .await
        .unwrap();
    assert_eq!(query, r#"FROM "alice" SINCE 02-Oct-2026 SEEN"#);
    assert_eq!(uids(&page), vec![4]);

    let c = SearchCriteria {
        subject: Some("report".into()),
        ..Default::default()
    };
    let (_, page) = e
        .search(&a, "INBOX", &c, 1)
        .await
        .unwrap();
    assert_eq!(page.total, 2);
    assert_eq!(uids(&page), vec![4], "limited");
}

#[tokio::test]
async fn invalid_search_criteria_fail_before_connecting() {
    let (s, e, a) = setup();
    let c = SearchCriteria {
        gmail_query: Some("has:attachment".into()),
        ..Default::default()
    };
    let err = e
        .search(&a, "INBOX", &c, 10)
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "gmail_query only works on Gmail accounts");
    assert_eq!(s.count(Op::Connect), 0);
}

#[tokio::test]
async fn fetch_message_marks_read_only_when_asked() {
    let (s, e, a) = setup();
    let m = e
        .fetch_message(&a, "INBOX", 5, false)
        .await
        .unwrap();
    assert!(
        String::from_utf8(m.raw)
            .unwrap()
            .contains("About Invoice")
    );
    assert!(
        m.flags
            .is_empty()
    );
    assert_eq!(s.flags("INBOX", 5), Some(vec![]));

    e.fetch_message(&a, "INBOX", 5, true)
        .await
        .unwrap();
    assert_eq!(s.flags("INBOX", 5), Some(strings(&["\\Seen"])));

    let err = e
        .fetch_message(&a, "INBOX", 42, false)
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "no message with UID 42 in the selected mailbox"
    );
}

#[tokio::test]
async fn save_attachments_writes_unique_files() {
    let (s, e, a) = setup();
    let raw = b"From: a@example.com\r\n\
Subject: files\r\n\
MIME-Version: 1.0\r\n\
Content-Type: multipart/mixed; boundary=\"b\"\r\n\
\r\n\
--b\r\n\
Content-Type: text/plain\r\n\
\r\n\
see attached\r\n\
--b\r\n\
Content-Type: text/csv; name=\"data.csv\"\r\n\
Content-Disposition: attachment; filename=\"../data.csv\"\r\n\
\r\n\
a,b\r\n\
--b--\r\n";
    let uid = s.add_message("INBOX", raw.to_vec());
    let dir = tempfile::tempdir().unwrap();
    let saved = e
        .save_attachments(
            &a,
            "INBOX",
            uid,
            Some(1),
            Some(
                dir.path()
                    .to_path_buf(),
            ),
        )
        .await
        .unwrap();
    assert_eq!(saved.len(), 1);
    assert_eq!(
        saved[0].path,
        dir.path()
            .join("_data.csv")
    );
    assert_eq!(std::fs::read(&saved[0].path).unwrap(), b"a,b");
    let again = e
        .save_attachments(
            &a,
            "INBOX",
            uid,
            None,
            Some(
                dir.path()
                    .to_path_buf(),
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        again[0].path,
        dir.path()
            .join("_data (1).csv")
    );

    let err = e
        .save_attachments(
            &a,
            "INBOX",
            uid,
            Some(2),
            Some(
                dir.path()
                    .to_path_buf(),
            ),
        )
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "no attachment #2 (message has 1)");
    let err = e
        .save_attachments(
            &a,
            "INBOX",
            1,
            None,
            Some(
                dir.path()
                    .to_path_buf(),
            ),
        )
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "message has no attachments");
}

#[tokio::test]
async fn reply_and_forward_quote_the_original() {
    let (_s, e, a) = setup();
    let r = e
        .reply_to(&a, "INBOX", 2, "Thanks", None, false)
        .await
        .unwrap();
    assert_eq!(r.to, strings(&["\"Bob\" <bob@example.com>"]));
    assert_eq!(r.subject, "Re: Report");
    assert!(
        r.text
            .as_deref()
            .unwrap()
            .starts_with("Thanks")
    );
    let f = e
        .forward(&a, "INBOX", 2, strings(&["x@example.com"]), "FYI", false)
        .await
        .unwrap();
    assert_eq!(f.subject, "Fwd: Report");
    assert!(
        f.text
            .as_deref()
            .unwrap()
            .contains("About Report")
    );
}

// ---------- flags, moving, copying, deleting ----------

#[tokio::test]
async fn update_flags_adds_and_removes() {
    let (s, e, a) = setup();
    let (added, removed, outcome) = e
        .update_flags(
            &a,
            "INBOX",
            &[2, 3],
            &strings(&["read", "$Later"]),
            &strings(&["starred"]),
        )
        .await
        .unwrap();
    assert_eq!(added, strings(&["\\Seen", "$Later"]));
    assert_eq!(removed, strings(&["\\Flagged"]));
    assert_eq!(
        outcome,
        crate::queued::Mutation::direct(),
        "without a cache: direct, done"
    );
    assert_eq!(s.flags("INBOX", 2), Some(strings(&["$Later", "\\Seen"])));
    assert_eq!(s.flags("INBOX", 3), Some(strings(&["$Later", "\\Seen"])));
    assert_eq!(s.flags("INBOX", 1), Some(strings(&["\\Seen"])), "untouched");
}

#[tokio::test]
async fn invalid_flags_fail_before_connecting() {
    let (s, e, a) = setup();
    let err = e
        .update_flags(&a, "INBOX", &[1], &strings(&["two words"]), &[])
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "invalid flag/keyword 'two words'");
    assert!(
        s.calls()
            .is_empty()
    );
}

#[tokio::test]
async fn move_resolves_well_known_names() {
    let (s, e, a) = setup();
    let (dest, _) = e
        .move_messages(&a, "INBOX", &[1, 2], "trash")
        .await
        .unwrap();
    assert_eq!(dest, "Deleted Messages");
    assert_eq!(s.uids("INBOX"), vec![3, 4, 5]);
    assert_eq!(s.uids("Deleted Messages"), vec![1, 2]);
    assert_eq!(s.count(Op::Move), 1);

    let (dest, _) = e
        .move_messages(&a, "INBOX", &[3], "Archive")
        .await
        .unwrap();
    assert_eq!(
        dest, "Archive",
        "an exact name wins over the special-use lookup"
    );
    assert_eq!(s.uids("Archive"), vec![1]);
}

#[tokio::test]
async fn move_honours_the_accounts_trash_mailbox() {
    let s = server();
    s.add_mailbox("Trash", None);
    let mut a = account(Provider::Icloud);
    a.trash_mailbox = Some("Trash".into());
    let e = engine_for(&s, &a);
    let (dest, _) = e
        .move_messages(&a, "INBOX", &[5], "TRASH")
        .await
        .unwrap();
    assert_eq!(dest, "Trash");
    assert_eq!(s.uids("Trash"), vec![1]);
    assert_eq!(s.count(Op::List), 0, "no lookup needed");
}

#[tokio::test]
async fn move_without_move_capability_keeps_other_deleted_mail() {
    let (s, e, a) = setup();
    s.set_capabilities(&[]);
    e.update_flags(&a, "INBOX", &[4], &strings(&["deleted"]), &[])
        .await
        .unwrap();
    e.move_messages(&a, "INBOX", &[1, 3], "junk")
        .await
        .unwrap_err();
    // No Junk mailbox: nothing moved, and the error names what is missing.
    assert_eq!(s.uids("INBOX"), vec![1, 2, 3, 4, 5]);

    e.move_messages(&a, "INBOX", &[1, 3], "Archive")
        .await
        .unwrap();
    assert_eq!(s.uids("INBOX"), vec![2, 4, 5]);
    assert_eq!(s.uids("Archive"), vec![1, 2]);
    assert!(
        s.message("INBOX", 4)
            .unwrap()
            .has_flag("\\Deleted"),
        "another client's deletion is left pending"
    );
    assert_eq!(s.count(Op::Move), 0);
    assert_eq!(s.count(Op::Copy), 1);
    assert_eq!(s.count(Op::ExpungeAll), 1);
}

#[tokio::test]
async fn resolve_mailbox_errors_name_the_missing_kind() {
    let (_s, e, a) = setup();
    let err = e
        .resolve_mailbox(&a, "spam")
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "could not find a Junk mailbox on this account"
    );
    assert_eq!(
        e.resolve_mailbox(&a, "Some/Folder")
            .await
            .unwrap(),
        "Some/Folder"
    );
    assert_eq!(
        e.resolve_mailbox(&a, "drafts")
            .await
            .unwrap(),
        "Drafts"
    );
}

#[tokio::test]
async fn copy_leaves_the_source_alone() {
    let (s, e, a) = setup();
    let (dest, _) = e
        .copy_messages(&a, "INBOX", &[2, 5], "archive")
        .await
        .unwrap();
    assert_eq!(dest, "Archive");
    assert_eq!(s.uids("INBOX"), vec![1, 2, 3, 4, 5]);
    assert_eq!(s.uids("Archive"), vec![1, 2]);
    assert_eq!(s.flags("Archive", 1), Some(strings(&["\\Flagged"])));

    let err = e
        .copy_messages(&a, "INBOX", &[1], "Nowhere")
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "no response: [TRYCREATE] Mailbox doesn't exist: Nowhere"
    );
}

#[tokio::test]
async fn delete_expunges_exactly_the_given_uids() {
    let (s, e, a) = setup();
    e.update_flags(&a, "INBOX", &[1], &strings(&["deleted"]), &[])
        .await
        .unwrap();
    e.delete_messages(&a, "INBOX", &[2, 3])
        .await
        .unwrap();
    assert_eq!(s.uids("INBOX"), vec![1, 4, 5]);
    assert_eq!(s.count(Op::Expunge), 1);

    s.set_capabilities(&["MOVE"]);
    e.delete_messages(&a, "INBOX", &[5])
        .await
        .unwrap();
    assert_eq!(s.uids("INBOX"), vec![1, 4]);
    assert!(
        s.message("INBOX", 1)
            .unwrap()
            .has_flag("\\Deleted")
    );
}

#[tokio::test]
async fn delete_reports_a_failed_reflag() {
    let (s, e, a) = setup();
    s.set_capabilities(&[]);
    e.update_flags(&a, "INBOX", &[1], &strings(&["deleted"]), &[])
        .await
        .unwrap();
    // Stores in delete_messages: flag 5, unflag 1, re-flag 1 — the last one fails.
    s.inject(
        Fault::new(Failure::No("over quota".into()))
            .on(Op::Store)
            .nth(3),
    );
    let err = e
        .delete_messages(&a, "INBOX", &[5])
        .await
        .unwrap_err();
    assert_eq!(
        format!("{err:#}"),
        "expunged, but could not re-flag 1 other message(s) as \\Deleted: 1: no response: over quota"
    );
    assert_eq!(s.uids("INBOX"), vec![1, 2, 3, 4]);
}

#[tokio::test]
async fn gmail_labels_are_gmail_only() {
    let (s, e, a) = setup();
    let err = e
        .gmail_labels(&a, "INBOX", &[1], &strings(&["Work"]), &[])
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "account 'me' is not a Gmail account");
    assert!(
        s.calls()
            .is_empty()
    );

    let g = account(Provider::Gmail);
    s.set_capabilities(&["MOVE", "UIDPLUS", "X-GM-EXT-1"]);
    let e = engine_for(&s, &g);
    e.gmail_labels(&g, "INBOX", &[1, 2], &strings(&["Work", "To do"]), &[])
        .await
        .unwrap();
    e.gmail_labels(&g, "INBOX", &[2], &[], &strings(&["Work"]))
        .await
        .unwrap();
    let labels = |uid| {
        s.message("INBOX", uid)
            .unwrap()
            .labels
            .into_iter()
            .collect::<Vec<_>>()
    };
    assert_eq!(labels(1), strings(&["To do", "Work"]));
    assert_eq!(labels(2), strings(&["To do"]));
    assert_eq!(s.count(Op::StoreLabels), 2, "empty lists send nothing");

    let err = e
        .gmail_labels(&g, "INBOX", &[1], &strings(&["a\r\nb"]), &[])
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "search terms cannot contain line breaks");
}

// ---------- mailboxes ----------

#[tokio::test]
async fn list_mailboxes_with_counts() {
    let (s, e, a) = setup();
    s.add_noselect("Folders");
    let boxes = e
        .list_mailboxes(&a, true)
        .await
        .unwrap();
    let names: Vec<_> = boxes
        .iter()
        .map(|b| {
            b.name
                .as_str()
        })
        .collect();
    assert_eq!(
        names,
        vec!["INBOX", "Deleted Messages", "Archive", "Drafts", "Folders"]
    );
    let inbox = boxes[0]
        .counts
        .unwrap();
    assert_eq!((inbox.messages, inbox.unread), (5, Some(3)));
    assert_eq!(boxes[1].special_use, Some(SpecialUse::Trash));
    assert!(!boxes[4].selectable);
    assert!(
        boxes[4]
            .counts
            .is_none()
    );

    // A failing STATUS leaves that mailbox without counts rather than failing the listing.
    s.fail_next(Op::Status, Failure::No("busy".into()));
    let boxes = e
        .list_mailboxes(&a, true)
        .await
        .unwrap();
    assert!(
        boxes[0]
            .counts
            .is_none()
    );
    assert!(
        boxes[1]
            .counts
            .is_some()
    );

    let plain = e
        .list_mailboxes(&a, false)
        .await
        .unwrap();
    assert!(
        plain
            .iter()
            .all(|b| b
                .counts
                .is_none())
    );
}

#[tokio::test]
async fn create_rename_and_delete_mailboxes() {
    let (s, e, a) = setup();
    e.create_mailbox(&a, "Projects")
        .await
        .unwrap();
    let err = e
        .create_mailbox(&a, "Projects")
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "no response: Mailbox already exists: Projects"
    );
    e.rename_mailbox(&a, "Projects", "Work")
        .await
        .unwrap();
    assert!(
        s.mailbox("Work")
            .is_some()
    );
    e.delete_mailbox(&a, "Work")
        .await
        .unwrap();
    assert!(
        s.mailbox("Work")
            .is_none()
    );

    let calls = s
        .calls()
        .len();
    let err = e
        .delete_mailbox(&a, "inbox")
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "refusing to delete INBOX");
    assert_eq!(
        s.calls()
            .len(),
        calls,
        "refused without asking the server"
    );
}

#[tokio::test]
async fn update_account_checks_the_trash_mailbox_exists() {
    let (s, e, a) = setup();
    s.add_noselect("Folders");
    for bad in ["Nope", "Folders"] {
        let err = e
            .update_account(
                &a.id,
                AccountUpdate {
                    trash_mailbox: Some(bad.into()),
                    ..Default::default()
                },
            )
            .await
            .err()
            .unwrap();
        assert_eq!(
            err.to_string(),
            format!("no mailbox named '{bad}' on account 'me'")
        );
    }
}

#[tokio::test]
async fn save_draft_files_and_replaces_drafts() {
    let (s, e, a) = setup();
    let c = Compose {
        to: strings(&["bob@example.com"]),
        subject: "Plan".into(),
        text: Some("first try".into()),
        ..Default::default()
    };
    let drafts = e
        .save_draft(&a, &c, None)
        .await
        .unwrap();
    assert_eq!(drafts, "Drafts");
    assert_eq!(s.uids("Drafts"), vec![1]);
    assert_eq!(s.flags("Drafts", 1), Some(strings(&["\\Draft", "\\Seen"])));

    let c2 = Compose {
        text: Some("second try".into()),
        ..c
    };
    e.save_draft(&a, &c2, Some(1))
        .await
        .unwrap();
    assert_eq!(s.uids("Drafts"), vec![2]);
    let raw = s
        .message("Drafts", 2)
        .unwrap()
        .raw;
    assert!(
        String::from_utf8_lossy(&raw).contains("second try"),
        "the new draft replaced the old"
    );
}

// ---------- sessions and failures ----------

#[tokio::test]
async fn a_session_is_reused_and_checked_with_noop() {
    let (s, e, a) = setup();
    for _ in 0..3 {
        e.list_messages(&a, "INBOX", false, 0, 1)
            .await
            .unwrap();
    }
    assert_eq!(s.count(Op::Connect), 1);
    assert_eq!(s.count(Op::Noop), 2, "before each reuse");
    assert_eq!(s.count(Op::Select), 3);
}

#[tokio::test]
async fn a_dead_cached_session_is_replaced() {
    let (s, e, a) = setup();
    e.list_messages(&a, "INBOX", false, 0, 1)
        .await
        .unwrap();
    s.fail_next(Op::Noop, Failure::Disconnect);
    e.list_messages(&a, "INBOX", false, 0, 1)
        .await
        .unwrap();
    assert_eq!(s.count(Op::Connect), 2);
}

#[tokio::test]
async fn an_error_discards_the_session() {
    let (s, e, a) = setup();
    s.fail_next(Op::Search, Failure::Disconnect);
    let err = e
        .list_messages(&a, "INBOX", false, 0, 10)
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "connection lost");
    assert_eq!(s.count(Op::Logout), 1, "logged out after the error");

    // The next call starts afresh and succeeds.
    let page = e
        .list_messages(&a, "INBOX", false, 0, 10)
        .await
        .unwrap();
    assert_eq!(page.total, 5);
    assert_eq!(s.count(Op::Connect), 2);
}

#[tokio::test]
async fn a_listing_gets_past_a_response_the_parser_rejects() {
    let (s, e, a) = setup();
    s.fail_next(Op::FetchSummaries, Failure::Unparsable(3));
    let page = e
        .list_messages(&a, "INBOX", false, 0, 10)
        .await
        .unwrap();
    assert_eq!(page.total, 5);
    assert_eq!(s.count(Op::Connect), 2, "retried on a new session");
}

#[tokio::test]
async fn a_response_that_names_no_message_is_not_retried() {
    let (s, e, a) = setup();
    s.fail_next(Op::FetchSummaries, Failure::Disconnect);
    e.list_messages(&a, "INBOX", false, 0, 10)
        .await
        .unwrap_err();
    assert_eq!(s.count(Op::Connect), 1);
}

#[tokio::test]
async fn a_server_no_is_reported_as_is() {
    let (s, e, a) = setup();
    s.fail_next(Op::Move, Failure::No("[OVERQUOTA] mailbox full".into()));
    let err = e
        .move_messages(&a, "INBOX", &[1], "Archive")
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "no response: [OVERQUOTA] mailbox full");
    assert_eq!(s.uids("INBOX"), vec![1, 2, 3, 4, 5]);
}

#[tokio::test]
async fn opening_a_missing_mailbox_names_it() {
    let (_s, e, a) = setup();
    let err = e
        .list_messages(&a, "Nope", false, 0, 10)
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "could not open mailbox 'Nope': no response: [NONEXISTENT] Mailbox doesn't exist: Nope"
    );
}

#[tokio::test]
async fn connect_failures_are_reported() {
    let (s, e, a) = setup();
    s.fail_next(
        Op::Connect,
        Failure::No("[AUTHENTICATIONFAILED] invalid".into()),
    );
    let err = e
        .list_mailboxes(&a, false)
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "IMAP login failed: no response: [AUTHENTICATIONFAILED] invalid"
    );
    e.list_mailboxes(&a, false)
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_stalled_select_resets_the_connection() {
    let (s, e, a) = setup();
    s.fail_next(Op::Select, Failure::Hang);
    let err = e
        .list_messages(&a, "INBOX", false, 0, 10)
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "the server did not respond within 30s while opening mailbox 'INBOX'; the connection was reset"
    );
    e.list_messages(&a, "INBOX", false, 0, 10)
        .await
        .unwrap();
    assert_eq!(s.count(Op::Connect), 2);
    assert_eq!(
        s.count(Op::Logout),
        0,
        "a stalled session is dropped, not logged out"
    );
}

#[tokio::test(start_paused = true)]
async fn a_stalled_call_may_still_have_taken_effect() {
    let (s, e, a) = setup();
    s.fail_next(Op::Move, Failure::HangAfterApply);
    let err = e
        .move_messages(&a, "INBOX", &[1], "Archive")
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "the server did not respond within 180s and the connection was reset; \
         the operation may or may not have taken effect, so check before retrying"
    );
    assert_eq!(s.uids("Archive"), vec![1], "it did take effect");
    assert_eq!(s.uids("INBOX"), vec![2, 3, 4, 5]);
}

#[tokio::test(start_paused = true)]
async fn a_stalled_connect_times_out() {
    let (s, e, a) = setup();
    s.fail_next(Op::Connect, Failure::Hang);
    let err = e
        .list_mailboxes(&a, false)
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "timed out after 30s connecting to imap.example.com"
    );
}

#[tokio::test]
async fn an_ignored_change_is_reported_as_done() {
    // Without read-back verification (the command worker's job), an OK that silently
    // drops the change looks like success. This pins today's behaviour.
    let (s, e, a) = setup();
    s.fail_next(Op::Store, Failure::Ignore);
    e.update_flags(&a, "INBOX", &[3], &strings(&["read"]), &[])
        .await
        .unwrap();
    assert_eq!(s.flags("INBOX", 3), Some(vec![]));
}

#[tokio::test]
async fn sessions_are_per_account() {
    let s = server();
    let a = account(Provider::Custom);
    let mut b = account(Provider::Custom);
    b.id = "other".into();
    let config = Config {
        accounts: vec![a.clone(), b.clone()],
        ..Default::default()
    };
    let e = Engine::with_connector(config, s.connector());
    e.list_mailboxes(&a, false)
        .await
        .unwrap();
    e.list_mailboxes(&b, false)
        .await
        .unwrap();
    assert_eq!(s.count(Op::Connect), 2);
    assert!(
        e.connector()
            .server()
            .count(Op::List)
            == 2
    );
}
