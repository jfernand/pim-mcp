//! The fake server's own semantics, through the [`MailServer`] trait, and the generic
//! composite operations in [`crate::imap`] run against it.

use chrono::{DateTime, FixedOffset};

use super::*;
use crate::imap;

fn date(s: &str) -> DateTime<FixedOffset> {
    DateTime::parse_from_rfc3339(s).unwrap()
}

fn flags(fs: &[&str]) -> Vec<String> {
    fs.iter()
        .map(|f| (*f).to_owned())
        .collect()
}

/// A server with INBOX holding three messages (UIDs 1–3) and a Trash mailbox.
fn server() -> FakeServer {
    let s = FakeServer::new();
    s.add_mailbox("Trash", Some(SpecialUse::Trash));
    s.add_message_with(
        "INBOX",
        rfc822("Alice <alice@example.com>", "Lunch", "Pizza at noon?"),
        &["\\Seen"],
        date("2026-10-01T09:00:00+00:00"),
    );
    s.add_message_with(
        "INBOX",
        rfc822("Bob <bob@example.com>", "Report", "Numbers attached"),
        &["\\Flagged"],
        date("2026-10-10T09:00:00+00:00"),
    );
    s.add_message_with(
        "INBOX",
        rfc822("Alice <alice@example.com>", "Re: Report", "Looks good"),
        &[],
        date("2026-10-20T09:00:00+00:00"),
    );
    s
}

async fn selected(s: &FakeServer, mailbox: &str) -> FakeSession {
    let mut session = s.session();
    session
        .select(mailbox, false)
        .await
        .unwrap();
    session
}

#[tokio::test]
async fn select_reports_uidvalidity_uidnext_and_modseq() {
    let s = server();
    let mut session = s.session();
    let plain = session
        .select("INBOX", false)
        .await
        .unwrap();
    assert_eq!(plain.exists, 3);
    assert_eq!(plain.uid_next, Some(4));
    assert!(
        plain
            .uid_validity
            .is_some()
    );
    assert_eq!(plain.highest_modseq, None);
    assert_eq!(session.selected(), Some("INBOX"));

    let cs = session
        .select("inbox", true)
        .await
        .unwrap();
    assert_eq!(cs.uid_validity, plain.uid_validity);
    assert_eq!(
        cs.highest_modseq,
        Some(4),
        "1 + one change per appended message"
    );

    let trash = session
        .select("Trash", false)
        .await
        .unwrap();
    assert_ne!(trash.uid_validity, plain.uid_validity);
    assert_eq!(trash.uid_next, Some(1));
}

#[tokio::test]
async fn select_failures_leave_nothing_selected() {
    let s = server();
    s.add_noselect("Folders");
    let mut session = selected(&s, "INBOX").await;
    let e = session
        .select("Nope", false)
        .await
        .unwrap_err();
    assert_eq!(
        e.to_string(),
        "no response: [NONEXISTENT] Mailbox doesn't exist: Nope"
    );
    assert_eq!(session.selected(), None);
    assert!(
        session
            .search("ALL")
            .await
            .unwrap_err()
            .to_string()
            .contains("no mailbox selected")
    );
    assert!(
        session
            .select("Folders", false)
            .await
            .is_err()
    );

    s.set_capabilities(&["MOVE"]);
    assert_eq!(
        session
            .select("INBOX", true)
            .await
            .unwrap_err()
            .to_string(),
        "bad response: CONDSTORE is not supported"
    );
}

#[tokio::test]
async fn uids_are_never_reused() {
    let s = server();
    let mut session = selected(&s, "INBOX").await;
    session
        .store_flags(&[3], FlagOp::Add, &flags(&["\\Deleted"]))
        .await
        .unwrap();
    session
        .expunge_all()
        .await
        .unwrap();
    let uid = s.add_message("INBOX", rfc822("c@example.com", "New", "hi"));
    assert_eq!(uid, 4);
    assert_eq!(s.uids("INBOX"), vec![1, 2, 4]);
}

#[tokio::test]
async fn store_changes_flags_and_raises_modseq() {
    let s = server();
    let mut session = selected(&s, "INBOX").await;
    let before = s
        .mailbox("INBOX")
        .unwrap()
        .highest_modseq;
    session
        .store_flags(&[1, 2], FlagOp::Add, &flags(&["\\Answered", "$Work"]))
        .await
        .unwrap();
    assert_eq!(
        s.flags("INBOX", 1),
        Some(flags(&["$Work", "\\Answered", "\\Seen"]))
    );
    session
        .store_flags(&[1], FlagOp::Remove, &flags(&["\\seen"]))
        .await
        .unwrap();
    assert_eq!(s.flags("INBOX", 1), Some(flags(&["$Work", "\\Answered"])));
    session
        .store_flags(&[2], FlagOp::Replace, &flags(&["\\Draft", "\\Recent"]))
        .await
        .unwrap();
    assert_eq!(s.flags("INBOX", 2), Some(flags(&["\\Draft"])));
    let after = s
        .mailbox("INBOX")
        .unwrap();
    assert_eq!(after.highest_modseq, before + 4);
    assert_eq!(after.messages[&3].modseq, 4, "untouched");

    // A store that changes nothing leaves MODSEQ alone; empty sets send no command.
    let calls = s.count(Op::Store);
    session
        .store_flags(&[2], FlagOp::Add, &flags(&["\\Draft"]))
        .await
        .unwrap();
    session
        .store_flags(&[], FlagOp::Add, &flags(&["\\Draft"]))
        .await
        .unwrap();
    session
        .store_flags(&[2], FlagOp::Add, &[])
        .await
        .unwrap();
    assert_eq!(s.count(Op::Store), calls + 1);
    assert_eq!(
        s.mailbox("INBOX")
            .unwrap()
            .highest_modseq,
        after.highest_modseq
    );
}

#[tokio::test]
async fn fetch_flags_changed_since_returns_only_changes() {
    let s = server();
    let mut session = s.session();
    let modseq = session
        .select("INBOX", true)
        .await
        .unwrap()
        .highest_modseq
        .unwrap();
    session
        .store_flags(&[2], FlagOp::Add, &flags(&["\\Seen"]))
        .await
        .unwrap();
    let all = session
        .fetch_flags(None)
        .await
        .unwrap();
    assert_eq!(
        all.iter()
            .map(|f| f.uid)
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    let changed = session
        .fetch_flags(Some(modseq))
        .await
        .unwrap();
    assert_eq!(
        changed,
        vec![FlagUpdate {
            uid: 2,
            flags: flags(&["\\Flagged", "\\Seen"]),
            modseq: Some(modseq + 1),
        }]
    );

    s.set_capabilities(&[]);
    assert!(
        session
            .fetch_flags(Some(modseq))
            .await
            .is_err()
    );
    let plain = session
        .fetch_flags(None)
        .await
        .unwrap();
    assert!(
        plain
            .iter()
            .all(|f| f
                .modseq
                .is_none())
    );
}

#[tokio::test]
async fn copy_assigns_new_uids_and_keeps_flags() {
    let s = server();
    s.add_message("Trash", rfc822("x@example.com", "Old", "old"));
    let mut session = selected(&s, "INBOX").await;
    session
        .copy_uids(&[2, 1, 99], "Trash")
        .await
        .unwrap();
    assert_eq!(s.uids("INBOX"), vec![1, 2, 3], "source untouched");
    assert_eq!(s.uids("Trash"), vec![1, 2, 3]);
    assert_eq!(
        s.flags("Trash", 2),
        Some(flags(&["\\Seen"])),
        "UID order kept"
    );
    assert_eq!(s.flags("Trash", 3), Some(flags(&["\\Flagged"])));

    let e = session
        .copy_uids(&[1], "Nope")
        .await
        .unwrap_err();
    assert!(
        e.to_string()
            .contains("TRYCREATE")
    );
    assert!(
        session
            .copy_uids(&[], "Trash")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn move_needs_the_capability() {
    let s = server();
    let mut session = selected(&s, "INBOX").await;
    session
        .move_uids(&[1, 3], "Trash")
        .await
        .unwrap();
    assert_eq!(s.uids("INBOX"), vec![2]);
    assert_eq!(s.uids("Trash"), vec![1, 2]);

    s.set_capabilities(&["UIDPLUS"]);
    assert_eq!(
        session
            .move_uids(&[2], "Trash")
            .await
            .unwrap_err()
            .to_string(),
        "bad response: MOVE is not supported"
    );
}

#[tokio::test]
async fn expunge_removes_only_deleted_messages() {
    let s = server();
    let mut session = selected(&s, "INBOX").await;
    session
        .store_flags(&[1, 2], FlagOp::Add, &flags(&["\\Deleted"]))
        .await
        .unwrap();
    session
        .expunge_selected(&[2, 3])
        .await
        .unwrap();
    assert_eq!(s.uids("INBOX"), vec![1, 3], "1 not listed, 3 not deleted");
    session
        .expunge_all()
        .await
        .unwrap();
    assert_eq!(s.uids("INBOX"), vec![3]);

    s.set_capabilities(&[]);
    assert!(
        session
            .expunge_selected(&[3])
            .await
            .is_err()
    );
}

#[tokio::test]
async fn search_supports_the_keys_the_engine_uses() {
    let s = server();
    let mut session = selected(&s, "INBOX").await;
    let mut q = async |q: &str| {
        session
            .search(q)
            .await
            .unwrap()
    };
    assert_eq!(q("ALL").await, vec![3, 2, 1], "newest first");
    assert_eq!(q("UNSEEN").await, vec![3, 2]);
    assert_eq!(q("SEEN").await, vec![1]);
    assert_eq!(q("FLAGGED").await, vec![2]);
    assert_eq!(q("UNFLAGGED UNSEEN").await, vec![3]);
    assert_eq!(q(r#"FROM "alice""#).await, vec![3, 1]);
    assert_eq!(q(r#"SUBJECT "report" FROM "ALICE""#).await, vec![3]);
    assert_eq!(q(r#"BODY "pizza""#).await, vec![1]);
    assert_eq!(
        q(r#"BODY "Report""#).await,
        Vec::<u32>::new(),
        "only in headers"
    );
    assert_eq!(q(r#"TEXT "report""#).await, vec![3, 2]);
    assert_eq!(
        q(r#"HEADER Message-ID "<Lunch@fake.example>""#).await,
        vec![1]
    );
    assert_eq!(q("SINCE 10-Oct-2026").await, vec![3, 2]);
    assert_eq!(q("BEFORE 10-Oct-2026").await, vec![1]);
    assert_eq!(q("ON 20-Oct-2026").await, vec![3]);
    assert_eq!(q("UID 2:*").await, vec![3, 2]);
    assert_eq!(q("UID 1,3").await, vec![3, 1]);
    assert_eq!(q("UID 9:*").await, vec![3], "* is the highest UID");
    assert_eq!(q("NOT SEEN").await, vec![3, 2]);
    assert_eq!(q("OR FLAGGED SEEN").await, vec![2, 1]);
    assert_eq!(q("(OR FLAGGED SEEN) NOT UID 1").await, vec![2]);
    assert_eq!(q("CHARSET UTF-8 SUBJECT \"lunch\"").await, vec![1]);
    assert_eq!(q("LARGER 1 SMALLER 100000").await, vec![3, 2, 1]);
    assert_eq!(q("KEYWORD $Work").await, Vec::<u32>::new());
    assert_eq!(q("UNKEYWORD $Work DELETED").await, Vec::<u32>::new());
    for bad in [
        "X-GM-RAW \"x\"",
        "NEW",
        "SUBJECT",
        "UID x",
        "SINCE 2026-10-01",
        "\"x",
    ] {
        assert!(
            session
                .search(bad)
                .await
                .is_err(),
            "{bad:?} should be rejected"
        );
    }
    s.set_capabilities(&["X-GM-EXT-1"]);
    assert_eq!(
        session
            .search("X-GM-RAW \"pizza\"")
            .await
            .unwrap(),
        vec![1]
    );
}

#[tokio::test]
async fn summaries_and_raw_bodies() {
    let s = server();
    let mut session = selected(&s, "INBOX").await;
    let sums = session
        .fetch_summaries(&[1, 3, 3, 42])
        .await
        .unwrap();
    assert_eq!(
        sums.iter()
            .map(|s| s.uid)
            .collect::<Vec<_>>(),
        vec![3, 1]
    );
    // The fake writes a real FETCH response and parses it with the real parser.
    let env = &sums[1].envelope;
    assert_eq!(env.subject, "Lunch");
    assert_eq!(
        env.from
            .iter()
            .map(|a| a
                .email
                .as_str())
            .collect::<Vec<_>>(),
        vec!["alice@example.com"]
    );
    assert_eq!(
        env.message_id
            .as_deref(),
        Some("Lunch@fake.example")
    );
    assert_eq!(
        sums[1]
            .flags
            .flags,
        flags(&["\\Seen"])
    );
    assert_eq!(
        sums[1]
            .flags
            .modseq,
        Some(2),
        "MODSEQ is fetched on a CONDSTORE server"
    );
    assert_eq!(
        env.internal_date,
        chrono::DateTime::parse_from_rfc3339("2026-10-01T09:00:00+00:00")
            .unwrap()
            .timestamp()
    );
    assert!(env.size > 0);

    assert!(
        session
            .fetch_summaries(&[])
            .await
            .unwrap()
            .is_empty()
    );
    let (raw, fl) = session
        .fetch_raw(2)
        .await
        .unwrap();
    assert!(
        String::from_utf8(raw)
            .unwrap()
            .contains("Numbers attached")
    );
    assert_eq!(fl, flags(&["\\Flagged"]));
    assert_eq!(
        s.flags("INBOX", 2),
        Some(flags(&["\\Flagged"])),
        "peek does not set \\Seen"
    );
    assert_eq!(
        session
            .fetch_raw(9)
            .await
            .unwrap_err()
            .to_string(),
        "no message with UID 9 in the selected mailbox"
    );
}

#[test]
fn header_fields_keep_folded_lines() {
    let raw = b"Received: x\r\nSubject: a long\r\n  subject\r\nX-Other: y\r\nFrom: a@b\r\n\r\nbody";
    assert_eq!(
        header_fields(raw, &["subject", "FROM"]),
        b"Subject: a long\r\n  subject\r\nFrom: a@b\r\n\r\n"
    );
    assert_eq!(
        header_fields(b"Subject: x\n\nbody", &["Subject"]),
        b"Subject: x\n\r\n"
    );
}

#[tokio::test]
async fn mailbox_management() {
    let s = server();
    let mut session = selected(&s, "Trash").await;
    session
        .create_mailbox("Projects")
        .await
        .unwrap();
    assert!(
        session
            .create_mailbox("Projects")
            .await
            .is_err()
    );
    session
        .rename_mailbox("Trash", "Bin")
        .await
        .unwrap();
    assert_eq!(
        session.selected(),
        Some("Bin"),
        "the selection follows a rename"
    );
    assert!(
        session
            .rename_mailbox("Nope", "X")
            .await
            .is_err()
    );
    assert!(
        session
            .rename_mailbox("Bin", "INBOX")
            .await
            .is_err()
    );
    session
        .delete_mailbox("Bin")
        .await
        .unwrap();
    assert_eq!(session.selected(), None);
    assert!(
        session
            .delete_mailbox("inbox")
            .await
            .is_err()
    );
    assert!(
        session
            .delete_mailbox("Nope")
            .await
            .is_err()
    );
    assert_eq!(s.mailbox_names(), vec!["INBOX", "Projects"]);
    let boxes = session
        .list_mailboxes()
        .await
        .unwrap();
    assert_eq!(boxes.len(), 2);
    let st = session
        .status("INBOX")
        .await
        .unwrap();
    assert_eq!(
        st,
        MailboxStatus {
            messages: 3,
            unseen: Some(2)
        }
    );
    assert!(
        session
            .status("Nope")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn append_files_a_new_message() {
    let s = server();
    let mut session = s.session();
    session
        .append(
            "Trash",
            &flags(&["\\Seen", "\\Draft"]),
            b"Subject: x\r\n\r\nhi",
        )
        .await
        .unwrap();
    assert_eq!(s.flags("Trash", 1), Some(flags(&["\\Draft", "\\Seen"])));
    assert!(
        session
            .append("Nope", &[], b"x")
            .await
            .unwrap_err()
            .to_string()
            .contains("TRYCREATE")
    );
}

#[tokio::test]
async fn gmail_labels_need_the_gmail_extension() {
    let s = server();
    let mut session = selected(&s, "INBOX").await;
    assert!(
        session
            .store_gmail_labels(&[1], FlagOp::Add, &flags(&["Work"]))
            .await
            .is_err()
    );
    s.set_capabilities(&["X-GM-EXT-1"]);
    session
        .store_gmail_labels(&[1, 2], FlagOp::Add, &flags(&["Work", "Later"]))
        .await
        .unwrap();
    session
        .store_gmail_labels(&[2], FlagOp::Remove, &flags(&["later"]))
        .await
        .unwrap();
    let labels = |uid| {
        s.message("INBOX", uid)
            .unwrap()
            .labels
            .into_iter()
            .collect::<Vec<_>>()
    };
    assert_eq!(labels(1), flags(&["Later", "Work"]));
    assert_eq!(labels(2), flags(&["Work"]));
}

#[test]
fn reset_uid_validity_renumbers() {
    let s = server();
    let old = s
        .mailbox("INBOX")
        .unwrap();
    let v = s.reset_uid_validity("INBOX");
    let new = s
        .mailbox("INBOX")
        .unwrap();
    assert_ne!(v, old.uid_validity);
    assert_eq!(new.uid_validity, v);
    assert_eq!(s.uids("INBOX"), vec![1, 2, 3]);
    assert_eq!(new.uid_next, 4);
    assert_eq!(s.flags("INBOX", 2), Some(flags(&["\\Flagged"])));
}

// ---------- faults ----------

#[tokio::test]
async fn a_fault_hits_the_nth_matching_call_only() {
    let s = server();
    let mut session = selected(&s, "INBOX").await;
    s.inject(
        Fault::new(Failure::No("busy".into()))
            .on(Op::Search)
            .nth(2),
    );
    session
        .noop()
        .await
        .unwrap();
    session
        .search("ALL")
        .await
        .unwrap();
    assert_eq!(
        session
            .search("ALL")
            .await
            .unwrap_err()
            .to_string(),
        "no response: busy"
    );
    session
        .search("ALL")
        .await
        .unwrap();
    assert!(!session.is_broken(), "NO keeps the session");
}

#[tokio::test]
async fn faults_can_repeat_or_persist() {
    let s = server();
    let mut session = selected(&s, "INBOX").await;
    s.inject(
        Fault::new(Failure::No("x".into()))
            .on(Op::Noop)
            .times(2),
    );
    assert!(
        session
            .noop()
            .await
            .is_err()
    );
    assert!(
        session
            .noop()
            .await
            .is_err()
    );
    assert!(
        session
            .noop()
            .await
            .is_ok()
    );

    s.fail_always(Op::Noop, Failure::No("down".into()));
    for _ in 0..3 {
        assert!(
            session
                .noop()
                .await
                .is_err()
        );
    }
    s.clear_faults();
    assert!(
        session
            .noop()
            .await
            .is_ok()
    );

    // Without an op, a fault hits the next call of any kind.
    s.inject(Fault::new(Failure::No("any".into())));
    assert!(
        session
            .search("ALL")
            .await
            .is_err()
    );
    assert!(
        session
            .search("ALL")
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn disconnect_kills_the_session_without_applying() {
    let s = server();
    let mut session = selected(&s, "INBOX").await;
    s.fail_next(Op::Move, Failure::Disconnect);
    assert_eq!(
        session
            .move_uids(&[1], "Trash")
            .await
            .unwrap_err()
            .to_string(),
        "connection lost"
    );
    assert!(session.is_broken());
    assert_eq!(s.uids("INBOX"), vec![1, 2, 3]);
    let calls = s
        .calls()
        .len();
    assert!(
        session
            .noop()
            .await
            .is_err()
    );
    assert_eq!(
        s.calls()
            .len(),
        calls,
        "a dead session reaches nothing"
    );
}

#[tokio::test]
async fn disconnect_after_apply_changes_the_server() {
    let s = server();
    let mut session = selected(&s, "INBOX").await;
    s.fail_next(Op::Move, Failure::DisconnectAfterApply);
    assert!(
        session
            .move_uids(&[1], "Trash")
            .await
            .is_err()
    );
    assert!(session.is_broken());
    assert_eq!(s.uids("INBOX"), vec![2, 3]);
    assert_eq!(s.uids("Trash"), vec![1]);
}

#[tokio::test]
async fn ignore_answers_ok_but_changes_nothing() {
    let s = server();
    let mut session = selected(&s, "INBOX").await;
    s.fail_next(Op::Store, Failure::Ignore);
    session
        .store_flags(&[3], FlagOp::Add, &flags(&["\\Seen"]))
        .await
        .unwrap();
    assert_eq!(s.flags("INBOX", 3), Some(vec![]));
    s.fail_next(Op::Search, Failure::Ignore);
    assert_eq!(
        session
            .search("ALL")
            .await
            .unwrap(),
        vec![3, 2, 1],
        "reads still answer"
    );
}

#[tokio::test(start_paused = true)]
async fn hang_never_answers() {
    let s = server();
    let mut session = selected(&s, "INBOX").await;
    s.fail_next(Op::Copy, Failure::HangAfterApply);
    let r = tokio::time::timeout(Duration::from_secs(5), session.copy_uids(&[1], "Trash")).await;
    assert!(r.is_err(), "timed out");
    assert!(session.is_broken());
    assert_eq!(s.uids("Trash"), vec![1], "applied before hanging");

    let mut fresh = selected(&s, "INBOX").await;
    s.fail_next(Op::Copy, Failure::Hang);
    let r = tokio::time::timeout(Duration::from_secs(5), fresh.copy_uids(&[2], "Trash")).await;
    assert!(r.is_err());
    assert_eq!(s.uids("Trash"), vec![1], "not applied");
}

#[tokio::test(start_paused = true)]
async fn connector_faults() {
    let s = server();
    let c = s.connector();
    let account = crate::accounts::NewAccount {
        email: "me@example.com".into(),
        imap_host: Some("imap.example.com".into()),
        smtp_host: Some("smtp.example.com".into()),
        provider: Some(crate::config::Provider::Custom),
        ..Default::default()
    }
    .resolve()
    .unwrap();
    let cred = async || -> Result<Credential> { Err(anyhow!("no credential needed")) };
    assert!(
        c.connect(&account, cred())
            .await
            .is_ok()
    );
    s.fail_next(
        Op::Connect,
        Failure::No("[AUTHENTICATIONFAILED] bad password".into()),
    );
    assert_eq!(
        c.connect(&account, cred())
            .await
            .err()
            .unwrap()
            .to_string(),
        "IMAP login failed: no response: [AUTHENTICATIONFAILED] bad password"
    );
    s.fail_next(Op::Connect, Failure::Disconnect);
    assert!(
        c.connect(&account, cred())
            .await
            .is_err()
    );
    s.fail_next(Op::Connect, Failure::Hang);
    assert_eq!(
        c.connect(&account, cred())
            .await
            .err()
            .unwrap()
            .to_string(),
        "timed out after 30s connecting to imap.example.com"
    );
    assert_eq!(s.count(Op::Connect), 4);
    assert!(
        c.server()
            .count(Op::Logout)
            == 0
    );
}

// ---------- the generic fallbacks in imap.rs ----------

#[tokio::test]
async fn move_uses_move_when_available() {
    let s = server();
    let mut session = selected(&s, "INBOX").await;
    imap::move_messages(&mut session, &[1, 2], "Trash")
        .await
        .unwrap();
    assert_eq!(s.uids("INBOX"), vec![3]);
    assert_eq!(s.count(Op::Move), 1);
    assert_eq!(s.count(Op::Copy), 0);
}

#[tokio::test]
async fn move_without_move_copies_and_expunges_exactly_those() {
    let s = server();
    s.set_capabilities(&["UIDPLUS"]);
    let mut session = selected(&s, "INBOX").await;
    // Another client's pending deletion must survive.
    session
        .store_flags(&[3], FlagOp::Add, &flags(&["\\Deleted"]))
        .await
        .unwrap();
    imap::move_messages(&mut session, &[1], "Trash")
        .await
        .unwrap();
    assert_eq!(s.uids("INBOX"), vec![2, 3]);
    assert_eq!(s.uids("Trash"), vec![1]);
    assert_eq!(
        s.flags("Trash", 1),
        Some(flags(&["\\Seen"])),
        "copied before being flagged"
    );
    assert_eq!(s.count(Op::Expunge), 1);
    assert_eq!(s.count(Op::ExpungeAll), 0);
}

#[tokio::test]
async fn expunge_without_uidplus_spares_other_deleted_messages() {
    let s = server();
    s.set_capabilities(&["MOVE"]);
    let mut session = selected(&s, "INBOX").await;
    session
        .store_flags(&[1, 2, 3], FlagOp::Add, &flags(&["\\Deleted"]))
        .await
        .unwrap();
    imap::expunge_uids(&mut session, &[2])
        .await
        .unwrap();
    assert_eq!(s.uids("INBOX"), vec![1, 3]);
    assert!(
        s.message("INBOX", 1)
            .unwrap()
            .has_flag("\\Deleted"),
        "re-flagged afterwards"
    );
    assert!(
        s.message("INBOX", 3)
            .unwrap()
            .has_flag("\\Deleted")
    );
    assert_eq!(s.count(Op::ExpungeAll), 1);

    // Nothing to do, nothing sent.
    let calls = s
        .calls()
        .len();
    imap::expunge_uids(&mut session, &[])
        .await
        .unwrap();
    assert_eq!(
        s.calls()
            .len(),
        calls
    );
}

#[tokio::test]
async fn expunge_fallback_reports_a_failed_reflag() {
    let s = server();
    s.set_capabilities(&[]);
    let mut session = selected(&s, "INBOX").await;
    session
        .store_flags(&[1, 3], FlagOp::Add, &flags(&["\\Deleted"]))
        .await
        .unwrap();
    // Stores: unflag the others, then re-flag them — the second fails.
    s.inject(
        Fault::new(Failure::No("try later".into()))
            .on(Op::Store)
            .nth(2),
    );
    let e = imap::expunge_uids(&mut session, &[3])
        .await
        .unwrap_err();
    assert_eq!(
        format!("{e:#}"),
        "expunged, but could not re-flag 1 other message(s) as \\Deleted: 1: no response: try later"
    );
    assert_eq!(s.uids("INBOX"), vec![1, 2], "kept, merely unflagged");
    assert!(
        !s.message("INBOX", 1)
            .unwrap()
            .has_flag("\\Deleted")
    );
}

#[tokio::test]
async fn expunge_fallback_still_reflags_when_the_expunge_fails() {
    let s = server();
    s.set_capabilities(&[]);
    let mut session = selected(&s, "INBOX").await;
    session
        .store_flags(&[1, 3], FlagOp::Add, &flags(&["\\Deleted"]))
        .await
        .unwrap();
    s.fail_next(Op::ExpungeAll, Failure::No("nope".into()));
    assert!(
        imap::expunge_uids(&mut session, &[3])
            .await
            .is_err()
    );
    assert_eq!(s.uids("INBOX"), vec![1, 2, 3]);
    assert!(
        s.message("INBOX", 1)
            .unwrap()
            .has_flag("\\Deleted")
    );
}

#[tokio::test]
async fn find_special_prefers_attributes_then_common_names() {
    let s = server();
    s.add_mailbox("Sent Messages", None);
    s.add_mailbox("[Gmail]/Spam", None);
    let mut session = s.session();
    assert_eq!(
        imap::find_special(&mut session, SpecialUse::Trash)
            .await
            .unwrap(),
        "Trash"
    );
    assert_eq!(
        imap::find_special(&mut session, SpecialUse::Sent)
            .await
            .unwrap(),
        "Sent Messages"
    );
    assert_eq!(
        imap::find_special(&mut session, SpecialUse::Junk)
            .await
            .unwrap(),
        "[Gmail]/Spam"
    );
    assert_eq!(
        imap::find_special(&mut session, SpecialUse::Archive)
            .await
            .unwrap_err()
            .to_string(),
        "could not find a Archive mailbox on this account"
    );
}
