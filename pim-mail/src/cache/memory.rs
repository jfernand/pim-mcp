//! [`MemCache`]: an in-memory [`CacheTables`], for tests and as the reference the on-disk
//! store is checked against. It can fail writes on demand, to simulate a crash part-way
//! through a sync.

use std::collections::BTreeMap;
use std::sync::Mutex;

use anyhow::{Result, bail};

use super::{CacheTables, CachedMessage, MailboxList, MailboxState};
use crate::envelope::{Envelope, FlagState};

/// `(account, mailbox, uidvalidity, uid)`.
pub type MsgKey = (String, String, u32, u32);

#[derive(Default)]
struct Tables {
    states: BTreeMap<(String, String), MailboxState>,
    lists: BTreeMap<String, MailboxList>,
    envelopes: BTreeMap<MsgKey, Envelope>,
    flags: BTreeMap<MsgKey, FlagState>,
    bodies: BTreeMap<MsgKey, Vec<u8>>,
    texts: BTreeMap<MsgKey, String>,
    /// Writes left before every write fails (`None`: never fail).
    writes_left: Option<usize>,
    writes: usize,
}

/// Everything a [`MemCache`] stores, for comparing whole caches in tests (e.g. that a sync
/// interrupted by a crash and then rerun ends exactly where an uninterrupted one does).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Snapshot {
    pub states: BTreeMap<(String, String), MailboxState>,
    pub lists: BTreeMap<String, MailboxList>,
    pub envelopes: BTreeMap<MsgKey, Envelope>,
    pub flags: BTreeMap<MsgKey, FlagState>,
    pub bodies: BTreeMap<MsgKey, Vec<u8>>,
    pub texts: BTreeMap<MsgKey, String>,
}

/// An in-memory cache. Cheap to create; clone-free (share it behind an `Arc`).
#[derive(Default)]
pub struct MemCache {
    t: Mutex<Tables>,
}

fn key(acct: &str, mbox: &str, uidv: u32, uid: u32) -> MsgKey {
    (acct.to_owned(), mbox.to_owned(), uidv, uid)
}

fn in_mailbox(k: &MsgKey, acct: &str, mbox: &str) -> bool {
    k.0 == acct && k.1 == mbox
}

impl MemCache {
    pub fn new() -> Self {
        Self::default()
    }

    /// Let `n` more writes succeed, then fail every write after them (a simulated crash: the
    /// caller sees an error and the cache keeps exactly the writes made before it).
    pub fn fail_writes_after(&self, n: usize) {
        self.lock()
            .writes_left = Some(n);
    }

    /// Stop failing writes.
    pub fn heal(&self) {
        self.lock()
            .writes_left = None;
    }

    /// Number of successful writes so far.
    pub fn writes(&self) -> usize {
        self.lock()
            .writes
    }

    /// Number of message records (envelopes) stored, across every account and UIDVALIDITY.
    pub fn message_count(&self) -> usize {
        self.lock()
            .envelopes
            .len()
    }

    /// A copy of everything stored.
    pub fn snapshot(&self) -> Snapshot {
        let t = self.lock();
        Snapshot {
            states: t
                .states
                .clone(),
            lists: t
                .lists
                .clone(),
            envelopes: t
                .envelopes
                .clone(),
            flags: t
                .flags
                .clone(),
            bodies: t
                .bodies
                .clone(),
            texts: t
                .texts
                .clone(),
        }
    }

    /// A cache holding exactly `snap`, with no write failures scheduled.
    pub fn from_snapshot(snap: Snapshot) -> Self {
        Self {
            t: Mutex::new(Tables {
                states: snap.states,
                lists: snap.lists,
                envelopes: snap.envelopes,
                flags: snap.flags,
                bodies: snap.bodies,
                texts: snap.texts,
                writes_left: None,
                writes: 0,
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Tables> {
        self.t
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// Run a write, counting it against the failure budget.
    fn write<R>(&self, f: impl FnOnce(&mut Tables) -> R) -> Result<R> {
        let mut t = self.lock();
        if let Some(left) = t.writes_left {
            if left == 0 {
                bail!("simulated cache write failure");
            }
            t.writes_left = Some(left - 1);
        }
        t.writes += 1;
        Ok(f(&mut t))
    }
}

impl CacheTables for MemCache {
    fn mailbox_state(&self, acct: &str, mbox: &str) -> Result<Option<MailboxState>> {
        Ok(self
            .lock()
            .states
            .get(&(acct.to_owned(), mbox.to_owned()))
            .cloned())
    }

    fn put_mailbox_state(&self, acct: &str, mbox: &str, state: &MailboxState) -> Result<()> {
        self.write(|t| {
            t.states
                .insert((acct.to_owned(), mbox.to_owned()), state.clone());
        })
    }

    fn mailboxes(&self, acct: &str) -> Result<Vec<String>> {
        Ok(self
            .lock()
            .states
            .keys()
            .filter(|(a, _)| a == acct)
            .map(|(_, m)| m.clone())
            .collect())
    }

    fn mailbox_list(&self, acct: &str) -> Result<Option<MailboxList>> {
        Ok(self
            .lock()
            .lists
            .get(acct)
            .cloned())
    }

    fn put_mailbox_list(&self, acct: &str, list: &MailboxList) -> Result<()> {
        self.write(|t| {
            t.lists
                .insert(acct.to_owned(), list.clone());
        })
    }

    fn put_message(&self, acct: &str, mbox: &str, uidv: u32, msg: &CachedMessage) -> Result<()> {
        self.write(|t| {
            let k = key(acct, mbox, uidv, msg.uid);
            t.envelopes
                .insert(
                    k.clone(),
                    msg.envelope
                        .clone(),
                );
            t.flags
                .insert(
                    k,
                    msg.flags
                        .clone(),
                );
        })
    }

    fn envelope(&self, acct: &str, mbox: &str, uidv: u32, uid: u32) -> Result<Option<Envelope>> {
        Ok(self
            .lock()
            .envelopes
            .get(&key(acct, mbox, uidv, uid))
            .cloned())
    }

    fn flags(&self, acct: &str, mbox: &str, uidv: u32, uid: u32) -> Result<Option<FlagState>> {
        Ok(self
            .lock()
            .flags
            .get(&key(acct, mbox, uidv, uid))
            .cloned())
    }

    fn put_flags(
        &self,
        acct: &str,
        mbox: &str,
        uidv: u32,
        uid: u32,
        flags: &FlagState,
    ) -> Result<()> {
        self.write(|t| {
            let k = key(acct, mbox, uidv, uid);
            if t.envelopes
                .contains_key(&k)
            {
                t.flags
                    .insert(k, flags.clone());
            }
        })
    }

    fn body(&self, acct: &str, mbox: &str, uidv: u32, uid: u32) -> Result<Option<Vec<u8>>> {
        Ok(self
            .lock()
            .bodies
            .get(&key(acct, mbox, uidv, uid))
            .cloned())
    }

    fn put_body(
        &self,
        acct: &str,
        mbox: &str,
        uidv: u32,
        uid: u32,
        raw: &[u8],
        text: &str,
    ) -> Result<()> {
        self.write(|t| {
            let k = key(acct, mbox, uidv, uid);
            t.bodies
                .insert(k.clone(), raw.to_vec());
            t.texts
                .insert(k, text.to_owned());
        })
    }

    fn text(&self, acct: &str, mbox: &str, uidv: u32, uid: u32) -> Result<Option<String>> {
        Ok(self
            .lock()
            .texts
            .get(&key(acct, mbox, uidv, uid))
            .cloned())
    }

    fn remove_messages(&self, acct: &str, mbox: &str, uidv: u32, uids: &[u32]) -> Result<()> {
        self.write(|t| {
            for &uid in uids {
                let k = key(acct, mbox, uidv, uid);
                t.envelopes
                    .remove(&k);
                t.flags
                    .remove(&k);
                t.bodies
                    .remove(&k);
                t.texts
                    .remove(&k);
            }
        })
    }

    fn uids(&self, acct: &str, mbox: &str, uidv: u32) -> Result<Vec<u32>> {
        Ok(self
            .lock()
            .envelopes
            .range(key(acct, mbox, uidv, 0)..=key(acct, mbox, uidv, u32::MAX))
            .map(|(k, _)| k.3)
            .collect())
    }

    fn unread_count(&self, acct: &str, mbox: &str, uidv: u32) -> Result<u32> {
        let t = self.lock();
        Ok(t.envelopes
            .range(key(acct, mbox, uidv, 0)..=key(acct, mbox, uidv, u32::MAX))
            .filter(|(k, _)| {
                !t.flags
                    .get(*k)
                    .is_some_and(|f| f.has("\\Seen"))
            })
            .count() as u32)
    }

    fn page(
        &self,
        acct: &str,
        mbox: &str,
        uidv: u32,
        before: Option<u32>,
        limit: usize,
    ) -> Result<Vec<CachedMessage>> {
        let t = self.lock();
        let end = match before {
            Some(0) => return Ok(vec![]),
            Some(b) => key(acct, mbox, uidv, b - 1),
            None => key(acct, mbox, uidv, u32::MAX),
        };
        Ok(t.envelopes
            .range(key(acct, mbox, uidv, 0)..=end)
            .rev()
            .take(limit)
            .map(|(k, e)| CachedMessage {
                uid: k.3,
                envelope: e.clone(),
                flags: t
                    .flags
                    .get(k)
                    .cloned()
                    .unwrap_or_default(),
            })
            .collect())
    }

    fn clear_mailbox_except(&self, acct: &str, mbox: &str, keep: Option<u32>) -> Result<()> {
        self.write(|t| {
            let gone = |k: &MsgKey| in_mailbox(k, acct, mbox) && Some(k.2) != keep;
            t.envelopes
                .retain(|k, _| !gone(k));
            t.flags
                .retain(|k, _| !gone(k));
            t.bodies
                .retain(|k, _| !gone(k));
            t.texts
                .retain(|k, _| !gone(k));
            if keep.is_none() {
                t.states
                    .remove(&(acct.to_owned(), mbox.to_owned()));
            }
        })
    }

    fn clear_account(&self, acct: &str) -> Result<()> {
        self.write(|t| {
            t.envelopes
                .retain(|k, _| k.0 != acct);
            t.flags
                .retain(|k, _| k.0 != acct);
            t.bodies
                .retain(|k, _| k.0 != acct);
            t.texts
                .retain(|k, _| k.0 != acct);
            t.states
                .retain(|(a, _), _| a != acct);
            t.lists
                .remove(acct);
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn msg(uid: u32, subject: &str) -> CachedMessage {
        CachedMessage {
            uid,
            envelope: Envelope {
                subject: subject.to_owned(),
                ..Default::default()
            },
            flags: FlagState::default(),
        }
    }

    #[test]
    fn pages_newest_first_within_one_uidvalidity() {
        let c = MemCache::new();
        for uid in 1..=5 {
            c.put_message("a", "INBOX", 7, &msg(uid, "x"))
                .unwrap();
        }
        c.put_message("a", "INBOX", 8, &msg(99, "other uidv"))
            .unwrap();
        c.put_message("a", "Archive", 7, &msg(50, "other mailbox"))
            .unwrap();
        let uids = |v: Vec<CachedMessage>| {
            v.into_iter()
                .map(|m| m.uid)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            uids(
                c.page("a", "INBOX", 7, None, 2)
                    .unwrap()
            ),
            vec![5, 4]
        );
        assert_eq!(
            uids(
                c.page("a", "INBOX", 7, Some(4), 10)
                    .unwrap()
            ),
            vec![3, 2, 1]
        );
        assert!(
            c.page("a", "INBOX", 7, Some(0), 10)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            c.uids("a", "INBOX", 7)
                .unwrap(),
            vec![1, 2, 3, 4, 5]
        );
    }

    #[test]
    fn remove_and_clear() {
        let c = MemCache::new();
        c.put_message("a", "INBOX", 7, &msg(1, "x"))
            .unwrap();
        c.put_body("a", "INBOX", 7, 1, b"raw", "text")
            .unwrap();
        c.put_message("a", "INBOX", 6, &msg(1, "old"))
            .unwrap();
        c.remove_messages("a", "INBOX", 7, &[1, 2])
            .unwrap();
        assert!(
            c.body("a", "INBOX", 7, 1)
                .unwrap()
                .is_none()
        );
        assert!(
            c.text("a", "INBOX", 7, 1)
                .unwrap()
                .is_none()
        );
        c.clear_mailbox_except("a", "INBOX", Some(7))
            .unwrap();
        assert_eq!(c.message_count(), 0);
    }

    #[test]
    fn put_flags_ignores_uncached_messages() {
        let c = MemCache::new();
        let f = FlagState {
            flags: vec!["\\Seen".into()],
            ..Default::default()
        };
        c.put_flags("a", "INBOX", 7, 1, &f)
            .unwrap();
        assert!(
            c.flags("a", "INBOX", 7, 1)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn simulated_crash_keeps_earlier_writes() {
        let c = MemCache::new();
        c.fail_writes_after(1);
        c.put_message("a", "INBOX", 7, &msg(1, "x"))
            .unwrap();
        assert!(
            c.put_message("a", "INBOX", 7, &msg(2, "y"))
                .is_err()
        );
        c.heal();
        assert_eq!(
            c.uids("a", "INBOX", 7)
                .unwrap(),
            vec![1]
        );
    }
}
