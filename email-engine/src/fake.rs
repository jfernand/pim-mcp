//! An in-memory IMAP server for tests, behind the [`MailServer`] trait.
//!
//! A [`FakeServer`] holds mailboxes and messages and follows IMAP's numbering rules: UIDs are
//! assigned from each mailbox's UIDNEXT and never reused, every mailbox has a UIDVALIDITY, and
//! every change to a message raises the mailbox's HIGHESTMODSEQ (CONDSTORE). Capabilities can be
//! taken away (`MOVE`, `UIDPLUS`, `CONDSTORE`) to exercise the engine's fallbacks.
//!
//! Sessions come from a [`FakeConnector`] (for an [`Engine`](crate::Engine), see
//! [`Engine::with_connector`](crate::Engine::with_connector)) or [`FakeServer::session`]; they
//! share the server's state, as real connections share a mailbox store.
//!
//! [`Fault`]s make chosen calls fail: the connection drops, the server never answers, or answers
//! `NO`; before or after the command takes effect, once, several times or always. Every call
//! that reaches the server is recorded ([`FakeServer::calls`]).
//!
//! Available in this crate's tests and, for other crates, with the `test-util` feature.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use chrono::{DateTime, FixedOffset, Utc};

use crate::config::Account;
use crate::envelope;
use crate::imap::{Credential, MailboxInfo, SpecialUse, Summary};
use crate::mail_server::{
    Connector, CopyUid, FlagOp, FlagUpdate, MailServer, MailboxStatus, Refused, SelectedMailbox,
};

mod search;
#[cfg(test)]
mod tests;

/// A kind of call, for fault injection and the call log.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Op {
    /// Opening a session ([`Connector::connect`]).
    Connect,
    Capability,
    Noop,
    Logout,
    List,
    Status,
    Create,
    Delete,
    Rename,
    Select,
    Search,
    FetchSummaries,
    FetchRaw,
    FetchFlags,
    Store,
    StoreLabels,
    Copy,
    Move,
    /// UID EXPUNGE.
    Expunge,
    /// Plain EXPUNGE.
    ExpungeAll,
    Append,
}

/// How a faulty call fails.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Failure {
    /// The connection drops before the command takes effect. The session is dead afterwards.
    Disconnect,
    /// The server never answers and the command does not take effect. The session is dead.
    Hang,
    /// The server answers `NO` with this text; nothing changes and the session stays usable.
    No(String),
    /// The command takes effect, then the connection drops before the answer arrives.
    DisconnectAfterApply,
    /// The command takes effect, then the server never answers.
    HangAfterApply,
    /// The server answers `OK` but silently does nothing.
    Ignore,
    /// The server answers `OK` with no data: nothing changes, and a query (SEARCH, FETCH)
    /// returns nothing, as if its untagged responses were lost.
    Empty,
    /// The server describes message `uid` in a form the parser rejects: the session is dead
    /// afterwards, and the error is an [`crate::imap::UnparsableResponse`] naming the UID.
    Unparsable(u32),
}

/// A failure to inject: which calls it hits and how often. By default it hits the next call
/// of any kind, once.
#[derive(Debug, Clone)]
pub struct Fault {
    op: Option<Op>,
    skip: usize,
    /// `None` = every matching call from then on.
    times: Option<usize>,
    failure: Failure,
}

impl Fault {
    pub fn new(failure: Failure) -> Self {
        Self {
            op: None,
            skip: 0,
            times: Some(1),
            failure,
        }
    }

    /// Only calls of this kind.
    pub fn on(mut self, op: Op) -> Self {
        self.op = Some(op);
        self
    }

    /// Start at the `n`th matching call (1-based) after the fault is injected.
    pub fn nth(mut self, n: usize) -> Self {
        self.skip = n.saturating_sub(1);
        self
    }

    /// Hit `n` matching calls in a row.
    pub fn times(mut self, n: usize) -> Self {
        self.times = Some(n);
        self
    }

    /// Hit every matching call from then on.
    pub fn always(mut self) -> Self {
        self.times = None;
        self
    }
}

/// A message stored on the fake server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FakeMessage {
    pub uid: u32,
    pub flags: BTreeSet<String>,
    /// Gmail labels (X-GM-LABELS).
    pub labels: BTreeSet<String>,
    pub raw: Vec<u8>,
    pub internal_date: DateTime<FixedOffset>,
    pub modseq: u64,
}

impl FakeMessage {
    pub fn has_flag(&self, flag: &str) -> bool {
        self.flags
            .iter()
            .any(|f| f.eq_ignore_ascii_case(flag))
    }
}

/// A mailbox on the fake server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FakeMailbox {
    pub name: String,
    pub special: Option<SpecialUse>,
    pub selectable: bool,
    pub uid_validity: u32,
    pub uid_next: u32,
    pub highest_modseq: u64,
    pub messages: BTreeMap<u32, FakeMessage>,
}

impl FakeMailbox {
    fn new(name: &str, special: Option<SpecialUse>, selectable: bool, uid_validity: u32) -> Self {
        Self {
            name: name.to_owned(),
            special,
            selectable,
            uid_validity,
            uid_next: 1,
            highest_modseq: 1,
            messages: BTreeMap::new(),
        }
    }

    fn bump_modseq(&mut self) -> u64 {
        self.highest_modseq += 1;
        self.highest_modseq
    }

    fn insert(
        &mut self,
        raw: Vec<u8>,
        flags: BTreeSet<String>,
        labels: BTreeSet<String>,
        internal_date: DateTime<FixedOffset>,
    ) -> u32 {
        let uid = self.uid_next;
        self.uid_next += 1;
        let modseq = self.bump_modseq();
        self.messages
            .insert(
                uid,
                FakeMessage {
                    uid,
                    flags,
                    labels,
                    raw,
                    internal_date,
                    modseq,
                },
            );
        uid
    }

    fn unseen(&self) -> u32 {
        self.messages
            .values()
            .filter(|m| !m.has_flag("\\Seen"))
            .count() as u32
    }
}

#[derive(Debug, Clone)]
struct State {
    mailboxes: Vec<FakeMailbox>,
    /// Upper-case.
    capabilities: BTreeSet<String>,
    next_uid_validity: u32,
    /// Gmail-like: a message whose Message-ID the destination already holds is not copied.
    gmail: bool,
    /// `PERMANENTFLAGS`; `None` = not reported, everything is stored.
    permanent_flags: Option<Vec<String>>,
}

impl State {
    fn find(&self, name: &str) -> Option<usize> {
        self.mailboxes
            .iter()
            .position(|m| same_mailbox(&m.name, name))
    }

    fn mailbox(&mut self, name: &str) -> Result<&mut FakeMailbox> {
        let i = self
            .find(name)
            .ok_or_else(|| no(format!("[TRYCREATE] Mailbox doesn't exist: {name}")))?;
        Ok(&mut self.mailboxes[i])
    }

    fn selected(&mut self, selected: &Option<String>) -> Result<&mut FakeMailbox> {
        let name = selected
            .as_deref()
            .ok_or_else(|| bad("no mailbox selected"))?;
        let i = self
            .find(name)
            .ok_or_else(|| bad(format!("selected mailbox {name} no longer exists")))?;
        Ok(&mut self.mailboxes[i])
    }

    fn has(&self, capability: &str) -> bool {
        self.capabilities
            .contains(&capability.to_ascii_uppercase())
    }

    fn require(&self, capability: &str) -> Result<()> {
        if self.has(capability) {
            Ok(())
        } else {
            Err(bad(format!("{capability} is not supported")))
        }
    }

    fn new_uid_validity(&mut self) -> u32 {
        let v = self.next_uid_validity;
        self.next_uid_validity += 1;
        v
    }
}

struct Shared {
    state: State,
    faults: Vec<Fault>,
    calls: Vec<Op>,
}

/// IMAP mailbox names: INBOX is case-insensitive, everything else exact.
fn same_mailbox(a: &str, b: &str) -> bool {
    a == b || (a.eq_ignore_ascii_case("INBOX") && b.eq_ignore_ascii_case("INBOX"))
}

/// An error worded like async-imap's `NO` response.
fn no(msg: impl std::fmt::Display) -> anyhow::Error {
    Refused::no(msg).into()
}

/// An error worded like async-imap's `BAD` response.
fn bad(msg: impl std::fmt::Display) -> anyhow::Error {
    Refused::bad(msg).into()
}

/// Worded like async-imap's `ConnectionLost`.
fn connection_lost() -> anyhow::Error {
    anyhow!("connection lost")
}

/// The same deadline the real connector has (see [`crate::imap::connect`]).
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// The fake server. Cloning gives another handle to the same server.
#[derive(Clone)]
pub struct FakeServer {
    shared: Arc<Mutex<Shared>>,
}

impl Default for FakeServer {
    fn default() -> Self {
        Self::new()
    }
}

impl FakeServer {
    /// A server with an empty INBOX and the capabilities IMAP4rev1, MOVE, UIDPLUS, CONDSTORE.
    pub fn new() -> Self {
        let mut state = State {
            mailboxes: vec![],
            capabilities: ["IMAP4REV1", "MOVE", "UIDPLUS", "CONDSTORE"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
            next_uid_validity: 1000,
            gmail: false,
            permanent_flags: None,
        };
        let v = state.new_uid_validity();
        state
            .mailboxes
            .push(FakeMailbox::new("INBOX", None, true, v));
        Self {
            shared: Arc::new(Mutex::new(Shared {
                state,
                faults: vec![],
                calls: vec![],
            })),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Shared> {
        self.shared
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    fn with_state<T>(&self, f: impl FnOnce(&mut State) -> T) -> T {
        f(&mut self
            .lock()
            .state)
    }

    /// A connector whose sessions talk to this server.
    pub fn connector(&self) -> FakeConnector {
        FakeConnector {
            server: self.clone(),
        }
    }

    /// A session on this server, opened without a [`Op::Connect`] call.
    pub fn session(&self) -> FakeSession {
        FakeSession {
            server: self.clone(),
            selected: None,
            broken: false,
        }
    }

    // ----- setup -----

    /// Add a selectable mailbox, with a special-use attribute if `special`.
    pub fn add_mailbox(&self, name: &str, special: Option<SpecialUse>) -> &Self {
        self.add(name, special, true)
    }

    /// Add a `\Noselect` mailbox (a folder that only holds other folders).
    pub fn add_noselect(&self, name: &str) -> &Self {
        self.add(name, None, false)
    }

    fn add(&self, name: &str, special: Option<SpecialUse>, selectable: bool) -> &Self {
        self.with_state(|st| {
            assert!(
                st.find(name)
                    .is_none(),
                "mailbox {name} already exists"
            );
            let v = st.new_uid_validity();
            st.mailboxes
                .push(FakeMailbox::new(name, special, selectable, v));
        });
        self
    }

    /// Replace the advertised capabilities (`IMAP4rev1` is implied).
    pub fn set_capabilities(&self, capabilities: &[&str]) -> &Self {
        self.with_state(|st| {
            st.capabilities = std::iter::once("IMAP4REV1")
                .chain(
                    capabilities
                        .iter()
                        .copied(),
                )
                .map(str::to_ascii_uppercase)
                .collect();
        });
        self
    }

    /// Behave like Gmail: advertise X-GM-EXT-1, and treat mailboxes as labels — a COPY or MOVE
    /// of a message into a mailbox that already holds its Message-ID adds nothing (COPYUID
    /// names the existing message).
    pub fn set_gmail(&self) -> &Self {
        self.with_state(|st| {
            st.gmail = true;
            st.capabilities
                .insert("X-GM-EXT-1".into());
        });
        self
    }

    /// Report `PERMANENTFLAGS` (`\*` allows any new keyword) on SELECT and silently drop
    /// flags outside them on STORE and APPEND; `None` (the default) stores everything.
    pub fn set_permanent_flags(&self, flags: Option<&[&str]>) -> &Self {
        self.with_state(|st| {
            st.permanent_flags = flags.map(|f| {
                f.iter()
                    .map(|s| (*s).to_owned())
                    .collect()
            });
        });
        self
    }

    /// Store a message with no flags, arriving now. Returns its UID.
    pub fn add_message(&self, mailbox: &str, raw: impl Into<Vec<u8>>) -> u32 {
        self.add_message_with(mailbox, raw, &[], Utc::now().fixed_offset())
    }

    /// Store a message with `flags` and arrival time `internal_date`. Returns its UID.
    pub fn add_message_with(
        &self,
        mailbox: &str,
        raw: impl Into<Vec<u8>>,
        flags: &[&str],
        internal_date: DateTime<FixedOffset>,
    ) -> u32 {
        let raw = raw.into();
        let flags = flags
            .iter()
            .map(|f| (*f).to_owned())
            .collect();
        self.with_state(|st| {
            st.mailbox(mailbox)
                .unwrap_or_else(|e| panic!("{e}"))
                .insert(raw, flags, BTreeSet::new(), internal_date)
        })
    }

    /// Give `mailbox` a new UIDVALIDITY and renumber its messages from 1, as a server does
    /// when it rebuilds its index.
    pub fn reset_uid_validity(&self, mailbox: &str) -> u32 {
        self.with_state(|st| {
            let v = st.new_uid_validity();
            let mb = st
                .mailbox(mailbox)
                .unwrap_or_else(|e| panic!("{e}"));
            let old = std::mem::take(&mut mb.messages);
            mb.uid_validity = v;
            mb.uid_next = 1;
            for (_, m) in old {
                mb.insert(m.raw, m.flags, m.labels, m.internal_date);
            }
            v
        })
    }

    // ----- inspection -----

    /// A snapshot of `mailbox`, if it exists.
    pub fn mailbox(&self, name: &str) -> Option<FakeMailbox> {
        self.with_state(|st| {
            st.find(name)
                .map(|i| st.mailboxes[i].clone())
        })
    }

    pub fn mailbox_names(&self) -> Vec<String> {
        self.with_state(|st| {
            st.mailboxes
                .iter()
                .map(|m| {
                    m.name
                        .clone()
                })
                .collect()
        })
    }

    /// UIDs in `mailbox`, ascending; empty if it doesn't exist.
    pub fn uids(&self, mailbox: &str) -> Vec<u32> {
        self.mailbox(mailbox)
            .map(|m| {
                m.messages
                    .into_keys()
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn message(&self, mailbox: &str, uid: u32) -> Option<FakeMessage> {
        self.mailbox(mailbox)?
            .messages
            .remove(&uid)
    }

    /// Flags of message `uid` in `mailbox`, sorted; `None` if there is no such message.
    pub fn flags(&self, mailbox: &str, uid: u32) -> Option<Vec<String>> {
        self.message(mailbox, uid)
            .map(|m| {
                m.flags
                    .into_iter()
                    .collect()
            })
    }

    // ----- faults and the call log -----

    /// Inject a fault. Faults are checked in the order they were injected; every matching
    /// fault counts the call, and the first one due fires.
    pub fn inject(&self, fault: Fault) -> &Self {
        self.lock()
            .faults
            .push(fault);
        self
    }

    /// Make the next call of kind `op` fail.
    pub fn fail_next(&self, op: Op, failure: Failure) -> &Self {
        self.inject(Fault::new(failure).on(op))
    }

    /// Make every call of kind `op` fail from now on.
    pub fn fail_always(&self, op: Op, failure: Failure) -> &Self {
        self.inject(
            Fault::new(failure)
                .on(op)
                .always(),
        )
    }

    /// Remove all pending faults.
    pub fn clear_faults(&self) -> &Self {
        self.lock()
            .faults
            .clear();
        self
    }

    /// Every call that reached the server, in order.
    pub fn calls(&self) -> Vec<Op> {
        self.lock()
            .calls
            .clone()
    }

    /// How many calls of kind `op` reached the server.
    pub fn count(&self, op: Op) -> usize {
        self.lock()
            .calls
            .iter()
            .filter(|c| **c == op)
            .count()
    }

    pub fn clear_calls(&self) -> &Self {
        self.lock()
            .calls
            .clear();
        self
    }

    /// Record a call and return the failure due for it, if any.
    fn begin(&self, op: Op) -> Option<Failure> {
        let mut shared = self.lock();
        shared
            .calls
            .push(op);
        let mut fired = None;
        for f in &mut shared.faults {
            if f.op
                .is_some_and(|o| o != op)
            {
                continue;
            }
            if f.skip > 0 {
                f.skip -= 1;
            } else if fired.is_none() {
                fired = Some(
                    f.failure
                        .clone(),
                );
                if let Some(n) = &mut f.times {
                    *n -= 1;
                }
            }
        }
        shared
            .faults
            .retain(|f| f.times != Some(0));
        fired
    }
}

/// Opens [`FakeSession`]s on a [`FakeServer`]. Needs no credential.
#[derive(Clone)]
pub struct FakeConnector {
    server: FakeServer,
}

impl FakeConnector {
    pub fn server(&self) -> &FakeServer {
        &self.server
    }
}

impl Connector for FakeConnector {
    type Server = FakeSession;

    async fn connect(
        &self,
        account: &Account,
        credential: impl Future<Output = Result<Credential>> + Send,
    ) -> Result<FakeSession> {
        drop(credential);
        match self
            .server
            .begin(Op::Connect)
        {
            None | Some(Failure::Ignore | Failure::Empty) => Ok(self
                .server
                .session()),
            Some(Failure::No(msg)) => {
                Err(crate::error::LoginRejected(format!("IMAP login failed: {}", no(msg))).into())
            }
            Some(Failure::Disconnect | Failure::DisconnectAfterApply | Failure::Unparsable(_)) => {
                Err(connection_lost())
            }
            Some(Failure::Hang | Failure::HangAfterApply) => {
                tokio::time::sleep(CONNECT_TIMEOUT).await;
                bail!(
                    "timed out after {}s connecting to {}",
                    CONNECT_TIMEOUT.as_secs(),
                    account.imap_host
                )
            }
        }
    }
}

/// One session on a [`FakeServer`]: its own selected mailbox, and dead once a fault has
/// dropped or stalled it.
pub struct FakeSession {
    server: FakeServer,
    selected: Option<String>,
    broken: bool,
}

impl FakeSession {
    /// The selected mailbox, if any.
    pub fn selected(&self) -> Option<&str> {
        self.selected
            .as_deref()
    }

    /// Whether a fault has killed this session.
    pub fn is_broken(&self) -> bool {
        self.broken
    }

    /// Run one command: record it, apply any fault due, and otherwise apply `f` to the server.
    async fn run<T: Default>(
        &mut self,
        op: Op,
        f: impl FnOnce(&mut State, &mut Option<String>) -> Result<T> + Send,
    ) -> Result<T> {
        if self.broken {
            return Err(connection_lost());
        }
        match self
            .server
            .begin(op)
        {
            None => self.apply(f),
            Some(Failure::No(msg)) => Err(no(msg)),
            Some(Failure::Disconnect) => {
                self.broken = true;
                Err(connection_lost())
            }
            Some(Failure::Unparsable(uid)) => {
                self.broken = true;
                Err(crate::imap::UnparsableResponse { uid: Some(uid) }.into())
            }
            Some(Failure::Hang) => {
                self.broken = true;
                std::future::pending().await
            }
            Some(Failure::Ignore) => {
                let mut state = self
                    .server
                    .lock()
                    .state
                    .clone();
                let mut selected = self
                    .selected
                    .clone();
                f(&mut state, &mut selected)
            }
            Some(Failure::Empty) => Ok(T::default()),
            Some(Failure::DisconnectAfterApply) => {
                let _ = self.apply(f);
                self.broken = true;
                Err(connection_lost())
            }
            Some(Failure::HangAfterApply) => {
                let _ = self.apply(f);
                self.broken = true;
                std::future::pending().await
            }
        }
    }

    fn apply<T>(
        &mut self,
        f: impl FnOnce(&mut State, &mut Option<String>) -> Result<T>,
    ) -> Result<T> {
        f(
            &mut self
                .server
                .lock()
                .state,
            &mut self.selected,
        )
    }
}

fn require_uids(uids: &[u32]) -> Result<()> {
    if uids.is_empty() {
        Err(bad("empty UID set"))
    } else {
        Ok(())
    }
}

/// The header fields `names` of `raw`, folded lines included, ended by a blank line — what
/// `BODY.PEEK[HEADER.FIELDS (…)]` returns.
fn header_fields(raw: &[u8], names: &[&str]) -> Vec<u8> {
    let header = &raw[..search::header_end(raw)];
    let mut out = Vec::new();
    let mut keep = false;
    for line in header.split_inclusive(|b| *b == b'\n') {
        if line == b"\r\n" || line == b"\n" {
            break;
        }
        if !line.starts_with(b" ") && !line.starts_with(b"\t") {
            keep = line
                .iter()
                .position(|b| *b == b':')
                .is_some_and(|i| {
                    names
                        .iter()
                        .any(|n| line[..i].eq_ignore_ascii_case(n.as_bytes()))
                });
        }
        if keep {
            out.extend_from_slice(line);
        }
    }
    out.extend_from_slice(b"\r\n");
    out
}

/// The summary a real server's FETCH would produce for `m`: the fake writes the untagged
/// FETCH response a server would send for [`envelope::summary_query`] and parses it with the
/// real parser, so listings through the fake exercise it end to end. BODYSTRUCTURE is left
/// out; the attachment count comes from mail-parser instead.
fn summary(m: &FakeMessage, gmail: bool, condstore: bool) -> Summary {
    let mut items = format!("UID {} FLAGS (", m.uid);
    let flags: Vec<&str> = m
        .flags
        .iter()
        .map(String::as_str)
        .collect();
    items.push_str(&flags.join(" "));
    items.push(')');
    if condstore {
        items.push_str(&format!(" MODSEQ ({})", m.modseq));
    }
    items.push_str(&format!(
        " RFC822.SIZE {} INTERNALDATE \"{}\"",
        m.raw
            .len(),
        m.internal_date
            .format("%d-%b-%Y %H:%M:%S %z")
    ));
    if gmail {
        let labels: Vec<String> = m
            .labels
            .iter()
            .map(|l| {
                format!(
                    "\"{}\"",
                    l.replace('\\', "\\\\")
                        .replace('"', "\\\"")
                )
            })
            .collect();
        items.push_str(&format!(" X-GM-LABELS ({})", labels.join(" ")));
    }
    let header = header_fields(
        &m.raw,
        &envelope::HEADER_FIELDS
            .split(' ')
            .collect::<Vec<_>>(),
    );
    let mut wire = format!(
        "* 1 FETCH ({items} BODY[HEADER.FIELDS ({})] {{{}}}\r\n",
        envelope::HEADER_FIELDS,
        header.len()
    )
    .into_bytes();
    wire.extend_from_slice(&header);
    wire.extend_from_slice(b")\r\n");
    let mut summary =
        envelope::parse_fetch_response(&wire).expect("the fake writes valid FETCH responses");
    summary
        .envelope
        .attachments = mail_parser::MessageParser::default()
        .parse(&m.raw)
        .map_or(0, |p| p.attachment_count() as u16);
    summary
}

fn change_set(set: &mut BTreeSet<String>, op: FlagOp, items: &[String]) {
    // \Recent is set by the server only.
    let items = items
        .iter()
        .filter(|f| !f.eq_ignore_ascii_case("\\Recent"));
    match op {
        FlagOp::Add => {
            for f in items {
                if !set
                    .iter()
                    .any(|x| x.eq_ignore_ascii_case(f))
                {
                    set.insert(f.clone());
                }
            }
        }
        FlagOp::Remove => {
            for f in items {
                set.retain(|x| !x.eq_ignore_ascii_case(f));
            }
        }
        FlagOp::Replace => {
            *set = items
                .cloned()
                .collect();
        }
    }
}

/// Apply `change` to each of `uids` present in `mb`, raising the MODSEQ of those it changed.
fn store(mb: &mut FakeMailbox, uids: &[u32], change: impl Fn(&mut FakeMessage) -> bool) {
    for uid in uids {
        let changed = mb
            .messages
            .get_mut(uid)
            .is_some_and(&change);
        if changed {
            let modseq = mb.bump_modseq();
            if let Some(m) = mb
                .messages
                .get_mut(uid)
            {
                m.modseq = modseq;
            }
        }
    }
}

/// The Message-ID header of `raw`, as written.
fn message_id(raw: &[u8]) -> Option<String> {
    mail_parser::MessageParser::default()
        .parse(raw)?
        .message_id()
        .map(str::to_owned)
}

/// What a COPY did: the source UIDs it copied (in UID order) and, for each, the destination
/// UID that holds it (on a Gmail-like server, possibly a message that was already there).
struct Copied {
    dest_uid_validity: u32,
    pairs: Vec<(u32, u32)>,
}

/// Copy `uids` from the selected mailbox to `to`, in UID order.
fn copy(state: &mut State, selected: &Option<String>, uids: &[u32], to: &str) -> Result<Copied> {
    require_uids(uids)?;
    let dest = state
        .find(to)
        .ok_or_else(|| no(format!("[TRYCREATE] Mailbox doesn't exist: {to}")))?;
    let gmail = state.gmail;
    let src = state.selected(selected)?;
    let wanted: BTreeSet<u32> = uids
        .iter()
        .copied()
        .collect();
    let copies: Vec<FakeMessage> = src
        .messages
        .values()
        .filter(|m| wanted.contains(&m.uid))
        .cloned()
        .collect();
    let dest = &mut state.mailboxes[dest];
    let mut pairs = vec![];
    for m in &copies {
        let existing = gmail
            .then(|| message_id(&m.raw))
            .flatten()
            .and_then(|id| {
                dest.messages
                    .values()
                    .find(|d| message_id(&d.raw).as_deref() == Some(id.as_str()))
                    .map(|d| d.uid)
            });
        let uid = match existing {
            Some(u) => u,
            None => dest.insert(
                m.raw
                    .clone(),
                m.flags
                    .clone(),
                m.labels
                    .clone(),
                m.internal_date,
            ),
        };
        pairs.push((m.uid, uid));
    }
    Ok(Copied {
        dest_uid_validity: dest.uid_validity,
        pairs,
    })
}

/// A move: copy, then remove the copied messages from the source.
fn move_(state: &mut State, selected: &Option<String>, uids: &[u32], to: &str) -> Result<Copied> {
    state.require("MOVE")?;
    let moved = copy(state, selected, uids, to)?;
    let src = state.selected(selected)?;
    for (uid, _) in &moved.pairs {
        src.messages
            .remove(uid);
    }
    src.bump_modseq();
    Ok(moved)
}

/// COPYUID for `c`, on a server with UIDPLUS.
fn copy_uid(state: &State, c: Copied) -> Option<CopyUid> {
    (state.has("UIDPLUS")
        && !c
            .pairs
            .is_empty())
    .then_some(CopyUid {
        uid_validity: c.dest_uid_validity,
        uids: c.pairs,
    })
}

/// `flags` without those the server cannot store permanently.
fn storable(state: &State, flags: &[String]) -> Vec<String> {
    let sel = SelectedMailbox {
        permanent_flags: state
            .permanent_flags
            .clone(),
        ..SelectedMailbox::default()
    };
    flags
        .iter()
        .filter(|f| sel.can_store(f))
        .cloned()
        .collect()
}

impl MailServer for FakeSession {
    async fn has_capability(&mut self, capability: &str) -> Result<bool> {
        self.run(Op::Capability, |st, _| Ok(st.has(capability)))
            .await
    }

    async fn noop(&mut self) -> Result<()> {
        self.run(Op::Noop, |_, _| Ok(()))
            .await
    }

    async fn logout(self) {
        self.server
            .lock()
            .calls
            .push(Op::Logout);
    }

    async fn list_mailboxes(&mut self) -> Result<Vec<MailboxInfo>> {
        self.run(Op::List, |st, _| {
            Ok(st
                .mailboxes
                .iter()
                .map(|m| MailboxInfo {
                    name: m
                        .name
                        .clone(),
                    special: m.special,
                    selectable: m.selectable,
                })
                .collect())
        })
        .await
    }

    async fn status(&mut self, mailbox: &str) -> Result<MailboxStatus> {
        self.run(Op::Status, |st, _| {
            let i = st
                .find(mailbox)
                .ok_or_else(|| no(format!("Mailbox doesn't exist: {mailbox}")))?;
            let mb = &st.mailboxes[i];
            if !mb.selectable {
                return Err(no(format!("Mailbox is not selectable: {mailbox}")));
            }
            Ok(MailboxStatus {
                messages: mb
                    .messages
                    .len() as u32,
                unseen: Some(mb.unseen()),
            })
        })
        .await
    }

    async fn create_mailbox(&mut self, name: &str) -> Result<()> {
        self.run(Op::Create, |st, _| {
            if st
                .find(name)
                .is_some()
            {
                return Err(no(format!("Mailbox already exists: {name}")));
            }
            let v = st.new_uid_validity();
            st.mailboxes
                .push(FakeMailbox::new(name, None, true, v));
            Ok(())
        })
        .await
    }

    async fn delete_mailbox(&mut self, name: &str) -> Result<()> {
        self.run(Op::Delete, |st, selected| {
            if name.eq_ignore_ascii_case("INBOX") {
                return Err(no("INBOX cannot be deleted"));
            }
            let i = st
                .find(name)
                .ok_or_else(|| no(format!("Mailbox doesn't exist: {name}")))?;
            st.mailboxes
                .remove(i);
            if selected
                .as_deref()
                .is_some_and(|s| same_mailbox(s, name))
            {
                *selected = None;
            }
            Ok(())
        })
        .await
    }

    async fn rename_mailbox(&mut self, from: &str, to: &str) -> Result<()> {
        self.run(Op::Rename, |st, selected| {
            let i = st
                .find(from)
                .ok_or_else(|| no(format!("Mailbox doesn't exist: {from}")))?;
            if st
                .find(to)
                .is_some()
            {
                return Err(no(format!("Mailbox already exists: {to}")));
            }
            st.mailboxes[i].name = to.to_owned();
            if selected
                .as_deref()
                .is_some_and(|s| same_mailbox(s, from))
            {
                *selected = Some(to.to_owned());
            }
            Ok(())
        })
        .await
    }

    async fn select(&mut self, mailbox: &str, condstore: bool) -> Result<SelectedMailbox> {
        self.run(Op::Select, |st, selected| {
            // A failed SELECT leaves no mailbox selected.
            *selected = None;
            if condstore {
                st.require("CONDSTORE")?;
            }
            let i = st
                .find(mailbox)
                .ok_or_else(|| no(format!("[NONEXISTENT] Mailbox doesn't exist: {mailbox}")))?;
            let mb = &st.mailboxes[i];
            if !mb.selectable {
                return Err(no(format!("[CANNOT] Mailbox is not selectable: {mailbox}")));
            }
            *selected = Some(
                mb.name
                    .clone(),
            );
            Ok(SelectedMailbox {
                exists: mb
                    .messages
                    .len() as u32,
                uid_validity: Some(mb.uid_validity),
                uid_next: Some(mb.uid_next),
                highest_modseq: condstore.then_some(mb.highest_modseq),
                permanent_flags: st
                    .permanent_flags
                    .clone(),
            })
        })
        .await
    }

    async fn search(&mut self, query: &str) -> Result<Vec<u32>> {
        self.run(Op::Search, |st, selected| {
            // Like real servers: 8-bit search text needs a CHARSET.
            if !query.is_ascii()
                && !query
                    .trim_start()
                    .to_ascii_uppercase()
                    .starts_with("CHARSET")
            {
                return Err(bad("[BADCHARSET] 8-bit text in SEARCH without CHARSET"));
            }
            let gmail = st.has("X-GM-EXT-1");
            search::search(query, st.selected(selected)?, gmail)
        })
        .await
    }

    async fn fetch_summaries(&mut self, uids: &[u32]) -> Result<Vec<Summary>> {
        if uids.is_empty() {
            return Ok(vec![]);
        }
        self.run(Op::FetchSummaries, |st, selected| {
            let (gmail, condstore) = (st.has("X-GM-EXT-1"), st.has("CONDSTORE"));
            let mb = st.selected(selected)?;
            Ok(uids
                .iter()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .rev()
                .filter_map(|u| {
                    mb.messages
                        .get(u)
                })
                .map(|m| summary(m, gmail, condstore))
                .collect())
        })
        .await
    }

    async fn fetch_raw(&mut self, uid: u32) -> Result<(Vec<u8>, Vec<String>)> {
        self.run(Op::FetchRaw, |st, selected| {
            let m = st
                .selected(selected)?
                .messages
                .get(&uid)
                .ok_or_else(|| anyhow!("no message with UID {uid} in the selected mailbox"))?;
            Ok((
                m.raw
                    .clone(),
                m.flags
                    .iter()
                    .cloned()
                    .collect(),
            ))
        })
        .await
    }

    async fn fetch_flags(&mut self, changed_since: Option<u64>) -> Result<Vec<FlagUpdate>> {
        self.run(Op::FetchFlags, |st, selected| {
            if changed_since.is_some() {
                st.require("CONDSTORE")?;
            }
            let condstore = st.has("CONDSTORE");
            let mb = st.selected(selected)?;
            Ok(mb
                .messages
                .values()
                .filter(|m| changed_since.is_none_or(|c| m.modseq > c))
                .map(|m| FlagUpdate {
                    uid: m.uid,
                    flags: m
                        .flags
                        .iter()
                        .cloned()
                        .collect(),
                    modseq: condstore.then_some(m.modseq),
                })
                .collect())
        })
        .await
    }

    async fn fetch_flags_of(&mut self, uids: &[u32]) -> Result<Vec<FlagUpdate>> {
        if uids.is_empty() {
            return Ok(vec![]);
        }
        self.run(Op::FetchFlags, |st, selected| {
            let condstore = st.has("CONDSTORE");
            let mb = st.selected(selected)?;
            Ok(uids
                .iter()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .filter_map(|u| {
                    mb.messages
                        .get(u)
                })
                .map(|m| FlagUpdate {
                    uid: m.uid,
                    flags: m
                        .flags
                        .iter()
                        .cloned()
                        .collect(),
                    modseq: condstore.then_some(m.modseq),
                })
                .collect())
        })
        .await
    }

    async fn store_flags(&mut self, uids: &[u32], op: FlagOp, flags: &[String]) -> Result<()> {
        if uids.is_empty() || flags.is_empty() {
            return Ok(());
        }
        self.run(Op::Store, |st, selected| {
            // Flags the server cannot keep are dropped from additions, silently.
            let flags = match op {
                FlagOp::Remove => flags.to_vec(),
                FlagOp::Add | FlagOp::Replace => storable(st, flags),
            };
            let flags = &flags;
            store(st.selected(selected)?, uids, |m| {
                let before = m
                    .flags
                    .clone();
                change_set(&mut m.flags, op, flags);
                m.flags != before
            });
            Ok(())
        })
        .await
    }

    async fn store_gmail_labels(
        &mut self,
        uids: &[u32],
        op: FlagOp,
        labels: &[String],
    ) -> Result<()> {
        if uids.is_empty() || labels.is_empty() {
            return Ok(());
        }
        self.run(Op::StoreLabels, |st, selected| {
            st.require("X-GM-EXT-1")?;
            store(st.selected(selected)?, uids, |m| {
                let before = m
                    .labels
                    .clone();
                change_set(&mut m.labels, op, labels);
                m.labels != before
            });
            Ok(())
        })
        .await
    }

    async fn copy_uids(&mut self, uids: &[u32], to: &str) -> Result<()> {
        self.run(Op::Copy, |st, selected| {
            copy(st, selected, uids, to)?;
            Ok(())
        })
        .await
    }

    async fn move_uids(&mut self, uids: &[u32], to: &str) -> Result<()> {
        self.run(Op::Move, |st, selected| {
            move_(st, selected, uids, to)?;
            Ok(())
        })
        .await
    }

    async fn copy_uids_report(&mut self, uids: &[u32], to: &str) -> Result<Option<CopyUid>> {
        self.run(Op::Copy, |st, selected| {
            let c = copy(st, selected, uids, to)?;
            Ok(copy_uid(st, c))
        })
        .await
    }

    async fn move_uids_report(&mut self, uids: &[u32], to: &str) -> Result<Option<CopyUid>> {
        self.run(Op::Move, |st, selected| {
            let c = move_(st, selected, uids, to)?;
            Ok(copy_uid(st, c))
        })
        .await
    }

    async fn expunge_selected(&mut self, uids: &[u32]) -> Result<()> {
        self.run(Op::Expunge, |st, selected| {
            st.require("UIDPLUS")?;
            require_uids(uids)?;
            let mb = st.selected(selected)?;
            mb.messages
                .retain(|uid, m| !(uids.contains(uid) && m.has_flag("\\Deleted")));
            mb.bump_modseq();
            Ok(())
        })
        .await
    }

    async fn expunge_all(&mut self) -> Result<()> {
        self.run(Op::ExpungeAll, |st, selected| {
            let mb = st.selected(selected)?;
            mb.messages
                .retain(|_, m| !m.has_flag("\\Deleted"));
            mb.bump_modseq();
            Ok(())
        })
        .await
    }

    async fn append(&mut self, mailbox: &str, flags: &[String], raw: &[u8]) -> Result<()> {
        self.run(Op::Append, |st, _| {
            let mut set = BTreeSet::new();
            change_set(&mut set, FlagOp::Add, &storable(st, flags));
            st.mailbox(mailbox)?
                .insert(
                    raw.to_vec(),
                    set,
                    BTreeSet::new(),
                    Utc::now().fixed_offset(),
                );
            Ok(())
        })
        .await
    }
}

/// A minimal RFC 5322 message for tests, with a Message-ID derived from `subject`.
pub fn rfc822(from: &str, subject: &str, body: &str) -> Vec<u8> {
    let id: String = subject
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    format!(
        "From: {from}\r\n\
         To: me@example.com\r\n\
         Subject: {subject}\r\n\
         Date: Wed, 21 Oct 2026 10:00:00 +0000\r\n\
         Message-ID: <{id}@fake.example>\r\n\
         \r\n\
         {body}\r\n"
    )
    .into_bytes()
}
