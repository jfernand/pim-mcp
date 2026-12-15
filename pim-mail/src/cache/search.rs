//! Local search over the cache (cache plan step 4.3).
//!
//! Header, flag and date criteria are answered from the `envelopes` and `flags` tables.
//! Body-text criteria (`body`, and `text` where the headers do not already match) need the
//! `text` table, which only holds messages that have been read, so the answer can be
//! incomplete. A `text` criterion the headers do not match is decided locally only by a hit
//! in the extracted text: IMAP `TEXT` also covers every header and the raw body (HTML,
//! attachment names), so a local miss leaves the message undecided and the search goes to
//! the server (or is partial offline). [`search_mailbox`] reports how complete it is and the caller applies the
//! plan's rule:
//!
//! | Situation | Behaviour |
//! |---|---|
//! | [`LocalSearch::complete`] | use the local answer |
//! | incomplete, server reachable | search on the server, as without a cache |
//! | incomplete, server unreachable | return the local answer marked partial: `searched` of `candidates` |
//!
//! Matching follows IMAP SEARCH: case-insensitive substrings; `from` / `to` match the display
//! name or the address; `since` / `before` compare the arrival (internal) date's calendar day,
//! in UTC: the server compares it in INTERNALDATE's own zone, which the cache does not keep,
//! so a message arriving near midnight can fall on the neighbouring day. Accepted.

use anyhow::Result;
use chrono::NaiveDate;

use super::{CacheTables, CachedMessage};
use crate::envelope::Addr;
use crate::messages::SearchCriteria;

/// Criteria prepared for local matching.
#[derive(Debug, Clone)]
pub struct LocalCriteria {
    from: Option<String>,
    to: Option<String>,
    subject: Option<String>,
    text: Option<String>,
    body: Option<String>,
    since: Option<NaiveDate>,
    before: Option<NaiveDate>,
    unread: Option<bool>,
    flagged: Option<bool>,
}

impl LocalCriteria {
    /// Prepare `c` for local matching. `Ok(None)` when it can only run on the server
    /// (`gmail_query`, `raw`); an error for an invalid date, as the server path gives.
    pub fn new(c: &SearchCriteria) -> Result<Option<Self>> {
        if c.gmail_query
            .is_some()
            || c.raw
                .is_some()
        {
            return Ok(None);
        }
        let date = |s: &Option<String>| -> Result<Option<NaiveDate>> {
            s.as_deref()
                .map(|d| {
                    NaiveDate::parse_from_str(d, "%Y-%m-%d")
                        .map_err(|_| anyhow::anyhow!("invalid date '{d}', expected YYYY-MM-DD"))
                })
                .transpose()
        };
        let lower = |s: &Option<String>| {
            s.as_deref()
                .map(str::to_lowercase)
        };
        Ok(Some(LocalCriteria {
            from: lower(&c.from),
            to: lower(&c.to),
            subject: lower(&c.subject),
            text: lower(&c.text),
            body: lower(&c.body),
            since: date(&c.since)?,
            before: date(&c.before)?,
            unread: c.unread,
            flagged: c.flagged,
        }))
    }

    /// Whether any criterion can need the body text.
    pub fn needs_text(&self) -> bool {
        self.body
            .is_some()
            || self
                .text
                .is_some()
    }

    /// Everything that can be decided from the envelope and flags alone. `text` is not
    /// checked here (see [`Self::text_matches_headers`]).
    pub fn matches_headers(&self, m: &CachedMessage) -> bool {
        let e = &m.envelope;
        if let Some(n) = &self.from
            && !addrs_contain(&e.from, n)
        {
            return false;
        }
        if let Some(n) = &self.to
            && !addrs_contain(&e.to, n)
        {
            return false;
        }
        if let Some(n) = &self.subject
            && !e
                .subject
                .to_lowercase()
                .contains(n.as_str())
        {
            return false;
        }
        let day = chrono::DateTime::from_timestamp(e.internal_date, 0).map(|d| d.date_naive());
        if let Some(since) = self.since
            && day.is_none_or(|d| d < since)
        {
            return false;
        }
        if let Some(before) = self.before
            && day.is_none_or(|d| d >= before)
        {
            return false;
        }
        if let Some(unread) = self.unread
            && m.flags
                .has("\\Seen")
                == unread
        {
            return false;
        }
        if let Some(flagged) = self.flagged
            && m.flags
                .has("\\Flagged")
                != flagged
        {
            return false;
        }
        true
    }

    /// Whether the `text` criterion (headers or body) is already satisfied by the headers.
    pub fn text_matches_headers(&self, m: &CachedMessage) -> bool {
        let Some(n) = &self.text else {
            return true;
        };
        let e = &m.envelope;
        e.subject
            .to_lowercase()
            .contains(n.as_str())
            || [&e.from, &e.to, &e.cc, &e.bcc, &e.reply_to]
                .into_iter()
                .any(|a| addrs_contain(a, n))
            || e.message_id
                .as_deref()
                .is_some_and(|id| {
                    id.to_lowercase()
                        .contains(n.as_str())
                })
    }

    /// Whether the body-text criteria hold for `text` (the message's extracted plain text),
    /// given whether `text` already matched in the headers; `None` when the cache cannot
    /// decide. A `body` miss is a definite no. A `text` miss is not: IMAP `TEXT` also covers
    /// headers the envelope does not keep and the raw body (HTML markup, attachment names),
    /// none of which the extracted text holds, so only a hit is conclusive.
    fn decide_body(&self, text: &str, text_in_headers: bool) -> Option<bool> {
        let lower = text.to_lowercase();
        if !self
            .body
            .as_ref()
            .is_none_or(|n| lower.contains(n.as_str()))
        {
            return Some(false);
        }
        if text_in_headers
            || self
                .text
                .as_ref()
                .is_none_or(|n| lower.contains(n.as_str()))
        {
            Some(true)
        } else {
            None
        }
    }
}

fn addrs_contain(addrs: &[Addr], needle: &str) -> bool {
    addrs
        .iter()
        .any(|a| {
            a.email
                .contains(needle)
                || a.name
                    .as_deref()
                    .is_some_and(|n| {
                        n.to_lowercase()
                            .contains(needle)
                    })
        })
}

/// The answer of a local search of one mailbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalSearch {
    /// Matching UIDs, newest (highest) first.
    pub uids: Vec<u32>,
    /// Messages that passed the header, flag and date criteria.
    pub candidates: usize,
    /// Candidates fully decided: every one, unless body text was needed and missing.
    pub searched: usize,
}

impl LocalSearch {
    /// True when every candidate could be decided, so the answer equals the server's.
    pub fn complete(&self) -> bool {
        self.searched == self.candidates
    }
}

/// Search one mailbox's cached messages under UIDVALIDITY `uidv`.
pub fn search_mailbox(
    cache: &dyn CacheTables,
    acct: &str,
    mbox: &str,
    uidv: u32,
    criteria: &LocalCriteria,
) -> Result<LocalSearch> {
    let messages = cache.page(acct, mbox, uidv, None, usize::MAX)?;
    let mut out = LocalSearch {
        uids: vec![],
        candidates: 0,
        searched: 0,
    };
    for m in messages
        .iter()
        .filter(|m| criteria.matches_headers(m))
    {
        out.candidates += 1;
        let in_headers = criteria.text_matches_headers(m);
        if criteria
            .body
            .is_none()
            && in_headers
        {
            out.searched += 1;
            out.uids
                .push(m.uid);
            continue;
        }
        let Some(text) = cache.text(acct, mbox, uidv, m.uid)? else {
            continue;
        };
        match criteria.decide_body(&text, in_headers) {
            Some(true) => {
                out.searched += 1;
                out.uids
                    .push(m.uid);
            }
            Some(false) => out.searched += 1,
            // Undecided: only the server can tell.
            None => {}
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::MemCache;
    use crate::envelope::{Envelope, FlagState};

    fn addr(name: Option<&str>, email: &str) -> Addr {
        Addr::new(name, email).unwrap()
    }

    fn put(c: &MemCache, uid: u32, from: Addr, subject: &str, day: &str, flags: &[&str]) {
        let internal_date = NaiveDate::parse_from_str(day, "%Y-%m-%d")
            .unwrap()
            .and_hms_opt(12, 0, 0)
            .unwrap()
            .and_utc()
            .timestamp();
        c.put_message(
            "a",
            "INBOX",
            1,
            &CachedMessage {
                uid,
                envelope: Envelope {
                    from: vec![from],
                    to: vec![addr(None, "me@example.com")],
                    subject: subject.into(),
                    internal_date,
                    ..Default::default()
                },
                flags: FlagState {
                    flags: flags
                        .iter()
                        .map(|f| f.to_string())
                        .collect(),
                    ..Default::default()
                },
            },
        )
        .unwrap();
    }

    fn cache() -> MemCache {
        let c = MemCache::new();
        put(
            &c,
            1,
            addr(Some("Alice Smith"), "alice@example.com"),
            "Lunch on Friday",
            "2026-10-01",
            &["\\Seen"],
        );
        put(
            &c,
            2,
            addr(Some("Bob"), "bob@work.example"),
            "Invoice 42",
            "2026-10-15",
            &[],
        );
        put(
            &c,
            3,
            addr(None, "carol@example.com"),
            "Re: lunch",
            "2026-11-02",
            &["\\Flagged"],
        );
        c
    }

    fn run(c: &MemCache, crit: SearchCriteria) -> LocalSearch {
        let lc = LocalCriteria::new(&crit)
            .unwrap()
            .expect("runs locally");
        search_mailbox(c, "a", "INBOX", 1, &lc).unwrap()
    }

    #[test]
    fn header_criteria_are_case_insensitive_substrings() {
        let c = cache();
        let r = run(
            &c,
            SearchCriteria {
                subject: Some("LUNCH".into()),
                ..Default::default()
            },
        );
        assert_eq!(r.uids, vec![3, 1]);
        assert!(r.complete());
        let r = run(
            &c,
            SearchCriteria {
                from: Some("smith".into()),
                ..Default::default()
            },
        );
        assert_eq!(r.uids, vec![1], "display names match");
        let r = run(
            &c,
            SearchCriteria {
                from: Some("@EXAMPLE.com".into()),
                ..Default::default()
            },
        );
        assert_eq!(r.uids, vec![3, 1], "addresses match");
    }

    #[test]
    fn dates_and_flags() {
        let c = cache();
        let r = run(
            &c,
            SearchCriteria {
                since: Some("2026-10-15".into()),
                before: Some("2026-11-02".into()),
                ..Default::default()
            },
        );
        assert_eq!(r.uids, vec![2], "SINCE is inclusive, BEFORE exclusive");
        let r = run(
            &c,
            SearchCriteria {
                unread: Some(true),
                flagged: Some(false),
                ..Default::default()
            },
        );
        assert_eq!(r.uids, vec![2]);
        assert_eq!(
            run(&c, SearchCriteria::default()).uids,
            vec![3, 2, 1],
            "no criteria match everything"
        );
    }

    #[test]
    fn body_search_is_complete_only_when_every_candidate_has_text() {
        let c = cache();
        c.put_body("a", "INBOX", 1, 1, b"raw", "See you at the PIZZA place")
            .unwrap();
        let crit = || SearchCriteria {
            body: Some("pizza".into()),
            ..Default::default()
        };
        let r = run(&c, crit());
        assert_eq!(r.uids, vec![1]);
        assert_eq!((r.searched, r.candidates), (1, 3));
        assert!(!r.complete());

        c.put_body("a", "INBOX", 1, 2, b"raw", "amount due")
            .unwrap();
        c.put_body("a", "INBOX", 1, 3, b"raw", "pizza again")
            .unwrap();
        let r = run(&c, crit());
        assert_eq!(r.uids, vec![3, 1]);
        assert!(r.complete());
    }

    #[test]
    fn header_criteria_narrow_the_text_scan() {
        let c = cache();
        let r = run(
            &c,
            SearchCriteria {
                from: Some("bob".into()),
                body: Some("anything".into()),
                ..Default::default()
            },
        );
        assert_eq!((r.searched, r.candidates), (0, 1));
    }

    #[test]
    fn text_matches_headers_without_a_body() {
        let c = cache();
        let r = run(
            &c,
            SearchCriteria {
                text: Some("invoice".into()),
                ..Default::default()
            },
        );
        assert_eq!(r.uids, vec![2]);
        assert_eq!(
            (r.searched, r.candidates),
            (1, 3),
            "the others need their body to be decided"
        );
        c.put_body("a", "INBOX", 1, 1, b"raw", "the invoice is attached")
            .unwrap();
        c.put_body("a", "INBOX", 1, 3, b"raw", "nothing")
            .unwrap();
        let r = run(
            &c,
            SearchCriteria {
                text: Some("invoice".into()),
                ..Default::default()
            },
        );
        assert_eq!(r.uids, vec![2, 1]);
        assert_eq!(
            (r.searched, r.candidates),
            (2, 3),
            "a miss in the extracted text is not conclusive for TEXT"
        );
        assert!(!r.complete());
        let r = run(
            &c,
            SearchCriteria {
                text: Some("invoice".into()),
                body: Some("absent".into()),
                ..Default::default()
            },
        );
        assert!(
            r.uids
                .is_empty()
        );
        assert_eq!(
            (r.searched, r.candidates),
            (2, 3),
            "a body miss is conclusive"
        );
    }

    #[test]
    fn server_only_criteria_and_bad_dates() {
        for crit in [
            SearchCriteria {
                gmail_query: Some("has:attachment".into()),
                ..Default::default()
            },
            SearchCriteria {
                raw: Some("LARGER 100".into()),
                ..Default::default()
            },
        ] {
            assert!(
                LocalCriteria::new(&crit)
                    .unwrap()
                    .is_none()
            );
        }
        assert!(
            LocalCriteria::new(&SearchCriteria {
                since: Some("yesterday".into()),
                ..Default::default()
            })
            .is_err()
        );
    }

    #[test]
    fn other_uidvalidities_are_invisible() {
        let c = cache();
        let lc = LocalCriteria::new(&SearchCriteria::default())
            .unwrap()
            .unwrap();
        assert!(
            search_mailbox(&c, "a", "INBOX", 2, &lc)
                .unwrap()
                .uids
                .is_empty()
        );
    }
}
