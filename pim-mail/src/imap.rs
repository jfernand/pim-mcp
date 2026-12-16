use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use async_imap::imap_proto::rfc4315::UidSetMember;
use async_imap::imap_proto::{Outcome, Response, ResponseCode, Status};
use async_imap::types::{Fetch, Flag, NameAttribute};
use futures::TryStreamExt;
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;
use tokio_rustls::rustls::pki_types::ServerName;

use crate::config::Account;
use crate::envelope;
use crate::error::LoginRejected;
use crate::mail_server::{CopyUid, FlagOp, FlagUpdate, MailServer, Refused};
use crate::oauth::xoauth2_string;

/// An async-imap session over TLS.
pub type RawSession = async_imap::Session<TlsStream<TcpStream>>;

/// An IMAP session, with what is needed to recognise a mailbox across sessions: the server
/// and login it belongs to, and the mailbox last selected. Derefs to the async-imap session.
pub struct Session {
    inner: RawSession,
    /// `user@host:port`.
    identity: String,
    /// The mailbox of the last successful SELECT.
    pub(crate) selected: Option<String>,
}

impl std::ops::Deref for Session {
    type Target = RawSession;
    fn deref(&self) -> &RawSession {
        &self.inner
    }
}

impl std::ops::DerefMut for Session {
    fn deref_mut(&mut self) -> &mut RawSession {
        &mut self.inner
    }
}

/// Messages (server and login, mailbox, UID) whose BODYSTRUCTURE the server sends in a form
/// the parser rejects. Such a response leaves async-imap unable to read anything further on
/// that connection, so the session is dropped, and these messages are fetched without
/// BODYSTRUCTURE from then on. Kept for the life of the process.
static NO_STRUCTURE: std::sync::Mutex<std::collections::BTreeSet<(String, String, u32)>> =
    std::sync::Mutex::new(std::collections::BTreeSet::new());

/// A FETCH response the parser rejected. The connection can't be used after it; retrying on
/// a new one fetches the message without the part that failed (see [`NO_STRUCTURE`]).
#[derive(Debug)]
pub struct UnparsableResponse {
    pub uid: Option<u32>,
}

impl std::fmt::Display for UnparsableResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.uid {
            Some(uid) => write!(
                f,
                "the server described message UID {uid} in a form that could not be parsed; \
                 it is fetched without its MIME structure from now on"
            ),
            None => write!(
                f,
                "the server sent a FETCH response that could not be parsed"
            ),
        }
    }
}

impl std::error::Error for UnparsableResponse {}

/// Whether `e` is an [`UnparsableResponse`] that named its message, so a retry on a new
/// session can get past it.
pub fn retry_after_unparsable(e: &anyhow::Error) -> bool {
    e.downcast_ref::<UnparsableResponse>()
        .is_some_and(|u| {
            u.uid
                .is_some()
        })
}

/// The UID of the FETCH response at the start of an async-imap parse error's text
/// (`... during parsing of "* 12 FETCH (UID 345 ...`).
fn unparsable_uid(msg: &str) -> Option<u32> {
    let rest = &msg[msg.find("during parsing of")?..];
    let rest = &rest[rest.find(" FETCH (")?..];
    let rest = &rest[rest.find("UID ")? + 4..];
    let digits: String = rest
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    digits
        .parse()
        .ok()
}

/// Deadline for opening a session: TCP connect, TLS handshake, greeting and login together.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
/// Deadline for a single short command (NOOP, SELECT) issued outside a tool's own work.
pub const COMMAND_TIMEOUT: Duration = Duration::from_secs(30);
/// Deadline for everything one tool call does with a session. Generous, because a call may
/// fetch large bodies or append a message with attachments: 180 s, or
/// `PIM_MCP_CALL_TIMEOUT_SECS` seconds when that is set (for large messages on slow links).
pub fn call_timeout() -> Duration {
    static T: std::sync::LazyLock<Duration> = std::sync::LazyLock::new(|| {
        std::env::var("PIM_MCP_CALL_TIMEOUT_SECS")
            .ok()
            .and_then(|s| {
                s.parse()
                    .ok()
            })
            .map_or(Duration::from_secs(180), Duration::from_secs)
    });
    *T
}
/// Deadline for LOGOUT; a session being discarded is not worth waiting on.
const LOGOUT_TIMEOUT: Duration = Duration::from_secs(5);

pub enum Credential {
    Password(String),
    OauthToken(String),
}

struct XOauth2(String);

impl async_imap::Authenticator for &XOauth2 {
    type Response = String;
    fn process(&mut self, _challenge: &[u8]) -> Self::Response {
        self.0
            .clone()
    }
}

pub async fn connect(account: &Account, cred: &Credential) -> Result<Session> {
    tokio::time::timeout(CONNECT_TIMEOUT, open_session(account, cred))
        .await
        .map_err(|_| {
            anyhow!(
                "timed out after {}s connecting to {}",
                CONNECT_TIMEOUT.as_secs(),
                account.imap_host
            )
        })?
}

/// Log out, but don't wait long: the session is being discarded either way.
pub async fn logout(mut s: Session) {
    let _ = tokio::time::timeout(LOGOUT_TIMEOUT, async_imap::Session::logout(&mut s.inner)).await;
}

async fn open_session(account: &Account, cred: &Credential) -> Result<Session> {
    let host = account
        .imap_host
        .as_str();
    let tcp = TcpStream::connect((host, account.imap_port))
        .await
        .with_context(|| format!("connecting to {host}:{}", account.imap_port))?;
    let tls = TlsConnector::from(crate::tls::client_config())
        .connect(ServerName::try_from(host.to_owned())?, tcp)
        .await
        .with_context(|| format!("TLS handshake with {host}"))?;

    let mut client = async_imap::Client::new(tls);
    client
        .read_response()
        .await?
        .ok_or_else(|| anyhow!("{host} closed the connection before greeting"))?;

    let session = match cred {
        Credential::Password(pw) => client
            .login(account.username(), pw)
            .await
            .map_err(|(e, _)| login_error(anyhow!("IMAP login failed: {e}"), &e))?,
        Credential::OauthToken(token) => {
            let auth = XOauth2(xoauth2_string(account.username(), token));
            client
                .authenticate("XOAUTH2", &auth)
                .await
                .map_err(|(e, _)| {
                    login_error(anyhow!("IMAP XOAUTH2 authentication failed: {e}"), &e)
                })?
        }
    };
    Ok(Session {
        inner: session,
        identity: format!("{}@{host}:{}", account.username(), account.imap_port),
        selected: None,
    })
}

/// `err`, as a [`LoginRejected`] when the server answered LOGIN / AUTHENTICATE with `NO` or
/// `BAD` (a refusal, not a connection problem).
fn login_error(err: anyhow::Error, e: &async_imap::error::Error) -> anyhow::Error {
    match e {
        async_imap::error::Error::No(_) | async_imap::error::Error::Bad(_) => {
            LoginRejected(err.to_string()).into()
        }
        _ => err,
    }
}

/// One cached IMAP session per account. Sessions are checked with NOOP before
/// reuse and reopened if the server dropped them.
pub struct Pool<S = Session> {
    sessions: Mutex<HashMap<String, Arc<Mutex<Option<S>>>>>,
}

impl<S> Default for Pool<S> {
    fn default() -> Self {
        Self {
            sessions: Mutex::default(),
        }
    }
}

impl<S: MailServer> Pool<S> {
    pub async fn slot(&self, account_id: &str) -> Arc<Mutex<Option<S>>> {
        self.sessions
            .lock()
            .await
            .entry(account_id.to_owned())
            .or_default()
            .clone()
    }

    pub async fn drop_session(&self, account_id: &str) {
        if let Some(slot) = self
            .sessions
            .lock()
            .await
            .remove(account_id)
            && let Some(s) = slot
                .lock()
                .await
                .take()
        {
            s.logout()
                .await;
        }
    }
}

// ---------- mailboxes ----------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpecialUse {
    Sent,
    Drafts,
    Trash,
    Junk,
    Archive,
    All,
}

pub struct MailboxInfo {
    pub name: String,
    pub special: Option<SpecialUse>,
    pub selectable: bool,
}

pub async fn list_mailboxes(s: &mut Session) -> Result<Vec<MailboxInfo>> {
    let names: Vec<_> = s
        .list(Some(""), Some("*"))
        .await?
        .try_collect()
        .await?;
    Ok(names
        .iter()
        .map(|n| {
            let mut special = None;
            let mut selectable = true;
            for attr in n.attributes() {
                match attr {
                    NameAttribute::Sent => special = Some(SpecialUse::Sent),
                    NameAttribute::Drafts => special = Some(SpecialUse::Drafts),
                    NameAttribute::Junk => special = Some(SpecialUse::Junk),
                    NameAttribute::Archive => special = Some(SpecialUse::Archive),
                    NameAttribute::All => special = Some(SpecialUse::All),
                    NameAttribute::Trash => special = Some(SpecialUse::Trash),
                    NameAttribute::NoSelect => selectable = false,
                    _ => {}
                }
            }
            MailboxInfo {
                name: n
                    .name()
                    .to_owned(),
                special,
                selectable,
            }
        })
        .collect())
}

/// Find a special-use mailbox, falling back to common names for servers
/// that don't advertise SPECIAL-USE attributes.
pub async fn find_special<S: MailServer>(s: &mut S, kind: SpecialUse) -> Result<String> {
    let boxes = s
        .list_mailboxes()
        .await?;
    if let Some(b) = boxes
        .iter()
        .find(|b| b.special == Some(kind))
    {
        return Ok(b
            .name
            .clone());
    }
    let candidates: &[&str] = match kind {
        SpecialUse::Sent => &["Sent Messages", "Sent", "[Gmail]/Sent Mail", "Sent Items"],
        SpecialUse::Drafts => &["Drafts", "[Gmail]/Drafts"],
        SpecialUse::Trash => &[
            "Deleted Messages",
            "Trash",
            "[Gmail]/Trash",
            "Deleted Items",
        ],
        SpecialUse::Junk => &["Junk", "Spam", "[Gmail]/Spam"],
        SpecialUse::Archive => &["Archive"],
        SpecialUse::All => &["[Gmail]/All Mail"],
    };
    candidates
        .iter()
        .find_map(|c| {
            boxes
                .iter()
                .find(|b| {
                    b.name
                        .eq_ignore_ascii_case(c)
                })
        })
        .map(|b| {
            b.name
                .clone()
        })
        .ok_or_else(|| anyhow!("could not find a {kind:?} mailbox on this account"))
}

// ---------- messages ----------

pub use crate::envelope::Summary;

pub fn flag_name(f: &Flag) -> String {
    match f {
        Flag::Seen => "\\Seen".into(),
        Flag::Answered => "\\Answered".into(),
        Flag::Flagged => "\\Flagged".into(),
        Flag::Deleted => "\\Deleted".into(),
        Flag::Draft => "\\Draft".into(),
        Flag::Recent => "\\Recent".into(),
        Flag::MayCreate => "\\*".into(),
        Flag::Custom(c) => c.to_string(),
    }
}

/// Fetch summaries for the given UIDs, newest (highest UID) first.
///
/// Asks for the Gmail ids and labels where the server has X-GM-EXT-1, and for MODSEQ where it
/// has CONDSTORE. The responses are read raw, because async-imap's `Fetch` has no accessor for
/// X-GM-THRID, and parsed by [`crate::envelope::parse_fetch`].
pub async fn fetch_summaries(s: &mut Session, uids: &[u32]) -> Result<Vec<Summary>> {
    if uids.is_empty() {
        return Ok(vec![]);
    }
    let caps = s
        .capabilities()
        .await?;
    let (gmail, condstore) = (caps.has_str("X-GM-EXT-1"), caps.has_str("CONDSTORE"));
    let mailbox = s
        .selected
        .clone()
        .unwrap_or_default();
    let (bare, full): (Vec<u32>, Vec<u32>) = {
        let bad = NO_STRUCTURE
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        uids.iter()
            .partition(|&&u| {
                bad.contains(&(
                    s.identity
                        .clone(),
                    mailbox.clone(),
                    u,
                ))
            })
    };
    let mut out = Vec::new();
    for (set, structure) in [(full, true), (bare, false)] {
        if set.is_empty() {
            continue;
        }
        let query = envelope::summary_query_with(gmail, condstore, structure);
        match fetch_summary_set(s, &set, &query, &mut out).await {
            Err(e) if structure => {
                if let Some(u) = e.downcast_ref::<UnparsableResponse>()
                    && let Some(uid) = u.uid
                {
                    NO_STRUCTURE
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .insert((
                            s.identity
                                .clone(),
                            mailbox.clone(),
                            uid,
                        ));
                }
                return Err(e);
            }
            r => r?,
        }
    }
    out.sort_by_key(|s| std::cmp::Reverse(s.uid));
    Ok(out)
}

/// One `UID FETCH` of summaries for `uids` with `query`, appended to `out`.
async fn fetch_summary_set(
    s: &mut Session,
    uids: &[u32],
    query: &str,
    out: &mut Vec<Summary>,
) -> Result<()> {
    let tag = s
        .run_command(format!("UID FETCH {} {query}", uid_set(uids)))
        .await?;
    let mut wanted: HashSet<u32> = uids
        .iter()
        .copied()
        .collect();
    loop {
        let resp = match s
            .read_response()
            .await
        {
            Ok(r) => r,
            // async-imap reports a response it can't parse as an I/O error carrying the text.
            Err(e)
                if e.to_string()
                    .contains("during parsing of") =>
            {
                return Err(UnparsableResponse {
                    uid: unparsable_uid(&e.to_string()),
                }
                .into());
            }
            Err(e) => return Err(e.into()),
        }
        .ok_or_else(|| anyhow!("the server closed the connection during UID FETCH"))?;
        match resp.parsed() {
            Response::Fetch(_, attrs) if envelope::is_summary(attrs) => {
                // Skip what can't be identified, wasn't asked for, or came twice.
                if let Ok(summary) = envelope::parse_fetch(attrs)
                    && wanted.remove(&summary.uid)
                {
                    out.push(summary);
                }
            }
            Response::Done {
                tag: done,
                status,
                outcome,
            } if *done == tag => {
                if *status != Status::Ok {
                    return Err(refused_error("UID FETCH", status, outcome));
                }
                return Ok(());
            }
            // Unsolicited responses (EXISTS, flag updates of other messages) are not ours.
            _ => {}
        }
    }
}

/// The error for a tagged answer other than `OK` to `command`: a [`Refused`] for `NO` / `BAD`,
/// carrying the response code (known codes from the parser, others from a leading `[CODE]` in
/// the text).
fn refused_error(command: &str, status: &Status, outcome: &Outcome<'_>) -> anyhow::Error {
    let info = outcome
        .information
        .as_deref()
        .unwrap_or("no reason given");
    let code = outcome
        .code
        .as_ref()
        .map(code_name);
    let text = match &code {
        Some(c) if !info.starts_with('[') => format!("{command} failed: [{c}] {info}"),
        _ => format!("{command} failed: {info}"),
    };
    let mut r = match status {
        Status::No => Refused::no(text),
        Status::Bad => Refused::bad(text),
        _ => return anyhow!(text),
    };
    if code.is_some() {
        r.code = code;
    }
    r.into()
}

/// A response code's name as servers write it.
fn code_name(code: &ResponseCode<'_>) -> String {
    match code {
        ResponseCode::TryCreate => "TRYCREATE".into(),
        ResponseCode::ReadOnly => "READ-ONLY".into(),
        ResponseCode::ReadWrite => "READ-WRITE".into(),
        ResponseCode::Alert => "ALERT".into(),
        ResponseCode::Parse => "PARSE".into(),
        ResponseCode::UidNotSticky => "UIDNOTSTICKY".into(),
        ResponseCode::BadCharset(_) => "BADCHARSET".into(),
        other => format!("{other:?}")
            .split(['(', ' '])
            .next()
            .unwrap_or_default()
            .to_ascii_uppercase(),
    }
}

/// The UIDs of a UIDPLUS uid-set, in the order given.
fn expand(set: &[UidSetMember]) -> Vec<u32> {
    set.iter()
        .flat_map(|m| match m {
            UidSetMember::Uid(u) => *u..=*u,
            UidSetMember::UidRange(r) => r.clone(),
        })
        .collect()
}

/// A `COPYUID` response code as source → destination UID pairs.
fn copy_uid(code: Option<&ResponseCode<'_>>) -> Option<CopyUid> {
    let Some(ResponseCode::CopyUid(v, src, dst)) = code else {
        return None;
    };
    let (src, dst) = (expand(src), expand(dst));
    (src.len() == dst.len()).then(|| CopyUid {
        uid_validity: *v,
        uids: src
            .into_iter()
            .zip(dst)
            .collect(),
    })
}

/// `UID COPY` or `UID MOVE` (`verb`) of `uids` to `to`, returning the `COPYUID` the server
/// reported, if any: in the tagged `OK` (COPY) or an untagged `OK` before the expunges (MOVE,
/// RFC 6851). Read raw because async-imap drops response codes.
pub async fn copy_or_move(
    s: &mut Session,
    verb: &str,
    uids: &[u32],
    to: &str,
) -> Result<Option<CopyUid>> {
    if uids.is_empty() {
        return Err(Refused::bad("empty UID set").into());
    }
    let mailbox = quote(to).map_err(|e| anyhow::Error::new(Refused::bad(format!("{e:#}"))))?;
    let command = format!("UID {verb}");
    let tag = s
        .run_command(format!("{command} {} {mailbox}", uid_set(uids)))
        .await?;
    let mut copied = None;
    loop {
        let resp = s
            .read_response()
            .await?
            .ok_or_else(|| anyhow!("the server closed the connection during {command}"))?;
        match resp.parsed() {
            Response::Data {
                status: Status::Ok,
                outcome,
            } => {
                if let Some(c) = copy_uid(
                    outcome
                        .code
                        .as_ref(),
                ) {
                    copied = Some(c);
                }
            }
            Response::Done {
                tag: done,
                status,
                outcome,
            } if *done == tag => {
                if *status != Status::Ok {
                    return Err(refused_error(&command, status, outcome));
                }
                if let Some(c) = copy_uid(
                    outcome
                        .code
                        .as_ref(),
                ) {
                    copied = Some(c);
                }
                break;
            }
            _ => {}
        }
    }
    Ok(copied)
}

/// Longest UID set [`MailServer::fetch_flags_of`] sends as is; past it, the covering range.
pub const MAX_UID_SET_LEN: usize = 2000;

/// `UID FETCH {set} {query}` for flags, ascending by UID. With `only`, keeps just those UIDs.
/// A FETCH without a UID (an unsolicited update of another message) is skipped; one async-imap
/// cannot parse fails the whole call.
pub async fn fetch_flags(
    s: &mut Session,
    set: &str,
    query: &str,
    only: Option<&[u32]>,
) -> Result<Vec<FlagUpdate>> {
    let wanted: Option<HashSet<u32>> = only.map(|u| {
        u.iter()
            .copied()
            .collect()
    });
    let mut stream = s
        .uid_fetch(set, query)
        .await?;
    let mut out = Vec::new();
    while let Some(f) = stream
        .try_next()
        .await?
    {
        let Some(uid) = f.uid else {
            continue;
        };
        if wanted
            .as_ref()
            .is_some_and(|w| !w.contains(&uid))
        {
            continue;
        }
        out.push(FlagUpdate {
            uid,
            flags: f
                .flags()
                .map(|fl| flag_name(&fl))
                .collect(),
            modseq: f.modseq,
        });
    }
    drop(stream);
    out.sort_by_key(|f| f.uid);
    out.dedup_by_key(|f| f.uid);
    Ok(out)
}

/// UIDs matching `query` in the currently selected mailbox, newest first.
pub async fn search(s: &mut Session, query: &str) -> Result<Vec<u32>> {
    let mut uids: Vec<u32> = s
        .uid_search(query)
        .await?
        .into_iter()
        .collect();
    uids.sort_unstable_by(|a, b| b.cmp(a));
    Ok(uids)
}

pub async fn fetch_raw(s: &mut Session, uid: u32) -> Result<(Vec<u8>, Vec<String>)> {
    fetch_raw_over(&mut s.inner, uid).await
}

/// Any connection an async-imap session can run over: TLS in production, an in-memory pipe
/// in tests.
trait Stream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + std::fmt::Debug + Send {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + std::fmt::Debug + Send> Stream
    for T
{
}

async fn fetch_raw_over<T: Stream>(
    s: &mut async_imap::Session<T>,
    uid: u32,
) -> Result<(Vec<u8>, Vec<String>)> {
    let fetches: Vec<Fetch> = s
        .uid_fetch(uid.to_string(), "(UID FLAGS RFC822.SIZE)")
        .await?
        .try_collect()
        .await?;
    let f = fetches
        .iter()
        .find(|f| f.uid == Some(uid))
        .ok_or_else(|| anyhow!("no message with UID {uid} in the selected mailbox"))?;
    let flags = f
        .flags()
        .map(|fl| flag_name(&fl))
        .collect();
    let size = f
        .size
        .unwrap_or(0) as usize;
    let body = if size > RAW_CHUNK {
        fetch_raw_in_chunks(s, uid, size).await?
    } else {
        fetch_body_section(s, uid, "BODY.PEEK[]")
            .await?
            .ok_or_else(|| anyhow!("server returned no body for UID {uid}"))?
    };
    Ok((body, flags))
}

/// Messages larger than this are fetched in pieces of this size. A single multi-megabyte
/// FETCH response can stall the connection (seen with a 27 MB message on iCloud, which did
/// not arrive in 30 minutes), while 1 MiB pieces arrive steadily.
const RAW_CHUNK: usize = 1 << 20;

async fn fetch_raw_in_chunks<T: Stream>(
    s: &mut async_imap::Session<T>,
    uid: u32,
    size: usize,
) -> Result<Vec<u8>> {
    let mut body = Vec::with_capacity(size);
    loop {
        let item = format!("BODY.PEEK[]<{}.{RAW_CHUNK}>", body.len());
        // A partial fetch past the end returns an empty section, which some servers send as NIL.
        let piece = fetch_body_section(s, uid, &item)
            .await?
            .unwrap_or_default();
        tracing::debug!(
            "UID {uid}: fetched {} of {size} bytes",
            body.len() + piece.len()
        );
        let last = piece.len() < RAW_CHUNK;
        body.extend_from_slice(&piece);
        // RFC822.SIZE is only a hint for where to stop: a short (or empty) piece is the end.
        if last {
            return Ok(body);
        }
    }
}

/// The body section `item` (e.g. `BODY.PEEK[]` or `BODY.PEEK[]<0.1024>`) of message `uid`,
/// or `None` if the server sent none (or NIL).
async fn fetch_body_section<T: Stream>(
    s: &mut async_imap::Session<T>,
    uid: u32,
    item: &str,
) -> Result<Option<Vec<u8>>> {
    let fetches: Vec<Fetch> = s
        .uid_fetch(uid.to_string(), format!("(UID {item})"))
        .await?
        .try_collect()
        .await?;
    let f = fetches
        .iter()
        .find(|f| f.uid == Some(uid))
        .ok_or_else(|| anyhow!("no message with UID {uid} in the selected mailbox"))?;
    Ok(f.body()
        .map(<[u8]>::to_vec))
}

/// An IMAP sequence set for `uids`, with consecutive runs collapsed into ranges
/// (`[1, 2, 3, 7]` → `1:3,7`) so large selections stay within servers' line limits.
pub fn uid_set(uids: &[u32]) -> String {
    let mut sorted = uids.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    let mut parts = Vec::new();
    let mut i = 0;
    while i < sorted.len() {
        let start = sorted[i];
        let mut end = start;
        while i + 1 < sorted.len() && sorted[i + 1] == end + 1 {
            end += 1;
            i += 1;
        }
        parts.push(if start == end {
            start.to_string()
        } else {
            format!("{start}:{end}")
        });
        i += 1;
    }
    parts.join(",")
}

pub async fn store_flags(s: &mut Session, uids: &[u32], op: &str, flags: &[String]) -> Result<()> {
    if flags.is_empty() || uids.is_empty() {
        return Ok(());
    }
    let q = format!("{op}FLAGS.SILENT ({})", flags.join(" "));
    let _: Vec<Fetch> = s
        .uid_store(uid_set(uids), q)
        .await?
        .try_collect()
        .await?;
    Ok(())
}

/// Move `uids` from the selected mailbox to `to`: UID MOVE where the server has MOVE,
/// otherwise copy, flag `\Deleted` and expunge exactly those UIDs.
pub async fn move_messages<S: MailServer>(s: &mut S, uids: &[u32], to: &str) -> Result<()> {
    if s.has_capability("MOVE")
        .await?
    {
        s.move_uids(uids, to)
            .await?;
    } else {
        s.copy_uids(uids, to)
            .await?;
        s.store_flags(uids, FlagOp::Add, &["\\Deleted".into()])
            .await?;
        expunge_uids(s, uids).await?;
    }
    Ok(())
}

/// Permanently remove exactly `uids` (already flagged `\Deleted`) from the selected mailbox.
///
/// With UIDPLUS this is `UID EXPUNGE`. Without it, a plain `EXPUNGE` would also remove every
/// other message flagged `\Deleted` (by another client, say), so those are unflagged around
/// the expunge and flagged again afterwards. If that last step fails, they keep their content
/// and only lose the flag, which errs on the side of keeping mail.
pub async fn expunge_uids<S: MailServer>(s: &mut S, uids: &[u32]) -> Result<()> {
    if uids.is_empty() {
        return Ok(());
    }
    if s.has_capability("UIDPLUS")
        .await?
    {
        return s
            .expunge_selected(uids)
            .await;
    }
    let mut others: Vec<u32> = s
        .search("DELETED")
        .await?
        .into_iter()
        .filter(|u| !uids.contains(u))
        .collect();
    others.sort_unstable();
    let deleted = [String::from("\\Deleted")];
    s.store_flags(&others, FlagOp::Remove, &deleted)
        .await?;
    let expunged = s
        .expunge_all()
        .await;
    let restored = s
        .store_flags(&others, FlagOp::Add, &deleted)
        .await;
    expunged?;
    restored.with_context(|| {
        format!(
            "expunged, but could not re-flag {} other message(s) as \\Deleted: {}",
            others.len(),
            uid_set(&others)
        )
    })
}

/// Quote a string for use as an IMAP astring in SEARCH etc.
pub fn quote(s: &str) -> Result<String> {
    if s.contains(['\r', '\n']) {
        bail!("search terms cannot contain line breaks");
    }
    Ok(format!(
        "\"{}\"",
        s.replace('\\', "\\\\")
            .replace('"', "\\\"")
    ))
}

#[cfg(test)]
mod unparsable_tests {
    use super::*;

    #[test]
    fn the_uid_comes_from_the_rejected_response() {
        let msg = r#"Error(Error { input: [42], code: TakeWhile1 }) during parsing of "* 3940 FETCH (UID 34458 MODSEQ (4011) FLAGS (\\Seen) BODYSTRUCTURE ((\"text\" ... 5084  NIL"#;
        assert_eq!(unparsable_uid(msg), Some(34458));
        assert_eq!(unparsable_uid("during parsing of \"* OK hi\""), None);
        assert_eq!(unparsable_uid("something else"), None);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A scripted IMAP server holding one message (UID 7), on the far end of an in-memory
    /// pipe. It answers LOGIN and UID FETCH, serving `BODY[]<off.len>` pieces the way real
    /// servers do, and returns the FETCH items it was asked for.
    async fn serve_one_message(stream: tokio::io::DuplexStream, message: Vec<u8>) -> Vec<String> {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        let (read, mut write) = tokio::io::split(stream);
        let mut lines = BufReader::new(read).lines();
        let mut asked = Vec::new();
        write
            .write_all(b"* OK scripted server ready\r\n")
            .await
            .unwrap();
        while let Ok(Some(line)) = lines
            .next_line()
            .await
        {
            let (tag, command) = line
                .split_once(' ')
                .unwrap();
            let mut reply = Vec::new();
            if command.starts_with("LOGIN") {
            } else if let Some(items) = command.strip_prefix("UID FETCH 7 ") {
                asked.push(items.to_owned());
                if items.contains("RFC822.SIZE") {
                    reply.extend(
                        format!(
                            "* 1 FETCH (UID 7 FLAGS (\\Seen) RFC822.SIZE {})\r\n",
                            message.len()
                        )
                        .bytes(),
                    );
                } else {
                    let (origin, piece) = match items
                        .split_once('<')
                        .and_then(|(_, r)| {
                            r.trim_end_matches(">)")
                                .split_once('.')
                        }) {
                        Some((off, len)) => {
                            let off: usize = off
                                .parse()
                                .unwrap();
                            let len: usize = len
                                .parse()
                                .unwrap();
                            let start = off.min(message.len());
                            let end = (off + len).min(message.len());
                            (format!("<{off}>"), &message[start..end])
                        }
                        None => (String::new(), &message[..]),
                    };
                    reply.extend(
                        format!("* 1 FETCH (UID 7 BODY[]{origin} {{{}}}\r\n", piece.len()).bytes(),
                    );
                    reply.extend_from_slice(piece);
                    reply.extend(b")\r\n");
                }
            } else if command.starts_with("LOGOUT") {
                break;
            } else {
                reply.extend(format!("{tag} BAD unexpected\r\n").bytes());
                write
                    .write_all(&reply)
                    .await
                    .unwrap();
                continue;
            }
            reply.extend(format!("{tag} OK done\r\n").bytes());
            write
                .write_all(&reply)
                .await
                .unwrap();
        }
        asked
    }

    /// Fetches UID 7 of `message` from the scripted server, returning the body and flags
    /// fetched and the FETCH items the server was asked for.
    async fn fetch_from_script(message: Vec<u8>) -> (Vec<u8>, Vec<String>, Vec<String>) {
        let (client_end, server_end) = tokio::io::duplex(64 * 1024);
        let server = tokio::spawn(serve_one_message(server_end, message));
        let mut session = async_imap::Client::new(client_end)
            .login("user", "secret")
            .await
            .map_err(|(e, _)| e)
            .unwrap();
        let (body, flags) = fetch_raw_over(&mut session, 7)
            .await
            .unwrap();
        session
            .logout()
            .await
            .ok();
        drop(session);
        (
            body,
            flags,
            server
                .await
                .unwrap(),
        )
    }

    /// A message of `len` bytes that differs at every offset a misplaced piece could land on.
    fn message_of(len: usize) -> Vec<u8> {
        (0..len)
            .map(|i| (i % 251) as u8)
            .collect()
    }

    #[tokio::test]
    async fn a_small_message_is_fetched_whole() {
        let message = message_of(5000);
        let (body, flags, asked) = fetch_from_script(message.clone()).await;
        assert_eq!(body, message);
        assert_eq!(flags, ["\\Seen"]);
        assert_eq!(asked, ["(UID FLAGS RFC822.SIZE)", "(UID BODY.PEEK[])"]);
    }

    #[tokio::test]
    async fn a_large_message_is_fetched_in_pieces() {
        let message = message_of(2 * RAW_CHUNK + 12_345);
        let (body, flags, asked) = fetch_from_script(message.clone()).await;
        assert_eq!(body.len(), message.len());
        assert!(body == message, "the pieces were reassembled out of order");
        assert_eq!(flags, ["\\Seen"]);
        assert_eq!(
            asked,
            [
                "(UID FLAGS RFC822.SIZE)".to_owned(),
                format!("(UID BODY.PEEK[]<0.{RAW_CHUNK}>)"),
                format!("(UID BODY.PEEK[]<{RAW_CHUNK}.{RAW_CHUNK}>)"),
                format!("(UID BODY.PEEK[]<{}.{RAW_CHUNK}>)", 2 * RAW_CHUNK),
            ]
        );
    }

    #[tokio::test]
    async fn a_message_of_whole_pieces_ends_on_an_empty_one() {
        let message = message_of(2 * RAW_CHUNK);
        let (body, _, asked) = fetch_from_script(message.clone()).await;
        assert!(body == message);
        // Two full pieces, then an empty one past the end says there is no more.
        assert_eq!(asked.len(), 4);
    }

    #[test]
    fn uid_set_collapses_runs_into_ranges() {
        assert_eq!(uid_set(&[1, 2, 3, 7]), "1:3,7");
        assert_eq!(uid_set(&[9, 3, 4, 8, 3]), "3:4,8:9");
        assert_eq!(uid_set(&[42]), "42");
        assert_eq!(uid_set(&[]), "");
    }

    #[test]
    fn uid_set_keeps_large_selections_short() {
        let uids: Vec<u32> = (1..=20_000).collect();
        assert_eq!(uid_set(&uids), "1:20000");
    }

    #[test]
    fn uid_set_handles_the_top_of_the_range() {
        assert_eq!(
            uid_set(&[u32::MAX - 1, u32::MAX]),
            format!("{}:{}", u32::MAX - 1, u32::MAX)
        );
    }

    #[test]
    fn quote_escapes_quotes_and_backslashes() {
        assert_eq!(quote("plain").unwrap(), "\"plain\"");
        assert_eq!(quote(r#"say "hi""#).unwrap(), r#""say \"hi\"""#);
        assert_eq!(quote(r"a\b").unwrap(), r#""a\\b""#);
    }

    #[test]
    fn quote_rejects_line_breaks() {
        assert!(quote("a\r\nDELETE INBOX").is_err());
        assert!(quote("a\nb").is_err());
    }
}
