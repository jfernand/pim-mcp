//! A ManageSieve (RFC 5804) client, for the server-side Sieve filters of an account.
//!
//! [`SieveClient::open`] connects, reads the capabilities, upgrades with STARTTLS (and reads
//! the capabilities again, as the RFC requires), and authenticates with SASL PLAIN. It
//! refuses to send credentials over a connection without TLS. Each command runs under a
//! deadline; a connection that missed one is not used again.
//!
//! The engine operations built on this client are in [`crate::filters`].

use std::fmt;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use base64::Engine as _;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::pki_types::ServerName;

use crate::error::LoginRejected;

/// The port ManageSieve servers listen on (RFC 5804).
pub const DEFAULT_PORT: u16 = 4190;

/// Deadline for opening a session: TCP connect, greeting, STARTTLS and login together.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
/// Deadline for a command without a script (LISTSCRIPTS, SETACTIVE, ...).
const COMMAND_TIMEOUT: Duration = Duration::from_secs(30);
/// Deadline for a command that carries a script (GETSCRIPT, CHECKSCRIPT, PUTSCRIPT).
const SCRIPT_TIMEOUT: Duration = Duration::from_secs(60);
/// Deadline for LOGOUT; the connection is being discarded either way.
const LOGOUT_TIMEOUT: Duration = Duration::from_secs(5);
/// How long to wait, after the OK to STARTTLS, for a server that sends its capabilities
/// before the handshake instead of after it (see [`Session::handshake`]).
const EARLY_CAPABILITIES_WAIT: Duration = Duration::from_millis(750);
/// The largest literal accepted from the server. Servers cap scripts far lower.
const MAX_LITERAL: usize = 16 << 20;
/// The most bytes buffered for one response line, literals included.
const MAX_BUFFER: usize = MAX_LITERAL + (64 << 10);

// ---------- response parsing ----------

/// One token of a ManageSieve line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Token {
    /// A bare word: OK, NO, BYE, ACTIVE, a response code name, ...
    Atom(String),
    /// A quoted string or a literal (`{n}` / `{n+}`), unescaped.
    Str(String),
    Open,
    Close,
}

fn utf8(bytes: Vec<u8>) -> Result<String> {
    String::from_utf8(bytes).map_err(|_| anyhow!("the server sent a string that is not UTF-8"))
}

/// Parse one line (up to and including its line break, literals included) from the start of
/// `buf`. Returns the tokens and the number of bytes used, or `None` if `buf` does not yet
/// hold the whole line.
pub fn parse_line(buf: &[u8]) -> Result<Option<(Vec<Token>, usize)>> {
    let mut i = 0;
    let mut toks = vec![];
    loop {
        let Some(&b) = buf.get(i) else {
            return Ok(None);
        };
        match b {
            b' ' | b'\t' => i += 1,
            b'\r' => {
                return match buf.get(i + 1) {
                    None => Ok(None),
                    Some(b'\n') => Ok(Some((toks, i + 2))),
                    Some(_) => bail!("malformed response: CR without LF"),
                };
            }
            b'\n' => return Ok(Some((toks, i + 1))),
            b'(' => {
                toks.push(Token::Open);
                i += 1;
            }
            b')' => {
                toks.push(Token::Close);
                i += 1;
            }
            b'"' => {
                let mut s = vec![];
                i += 1;
                loop {
                    match buf.get(i) {
                        None => return Ok(None),
                        Some(b'\\') => match buf.get(i + 1) {
                            None => return Ok(None),
                            Some(&c) => {
                                s.push(c);
                                i += 2;
                            }
                        },
                        Some(b'"') => {
                            i += 1;
                            break;
                        }
                        // RFC 5804 forbids line breaks in quoted strings, but servers use
                        // them in multi-line error messages (Purelymail's do); a quoted
                        // string ends only at its closing quote, so they are kept as text.
                        Some(&c) => {
                            s.push(c);
                            i += 1;
                        }
                    }
                }
                toks.push(Token::Str(utf8(s)?));
            }
            b'{' => {
                let Some(len) = buf[i..]
                    .iter()
                    .position(|&c| c == b'}')
                else {
                    if buf.len() - i > 24 {
                        bail!("malformed response: unterminated literal length");
                    }
                    return Ok(None);
                };
                let close = i + len;
                let spec = &buf[i + 1..close];
                let digits = spec
                    .strip_suffix(b"+")
                    .unwrap_or(spec);
                if digits.is_empty()
                    || !digits
                        .iter()
                        .all(u8::is_ascii_digit)
                    || digits.len() > 10
                {
                    bail!("malformed response: bad literal length");
                }
                let n: usize = std::str::from_utf8(digits)?.parse()?;
                if n > MAX_LITERAL {
                    bail!(
                        "the server sent a literal of {n} bytes, more than the {MAX_LITERAL} accepted"
                    );
                }
                let mut j = close + 1;
                match buf.get(j) {
                    None => return Ok(None),
                    Some(b'\n') => j += 1,
                    Some(b'\r') => match buf.get(j + 1) {
                        None => return Ok(None),
                        Some(b'\n') => j += 2,
                        Some(_) => bail!("malformed response: CR without LF"),
                    },
                    Some(_) => {
                        bail!("malformed response: literal length not followed by a line break")
                    }
                }
                if buf.len() < j + n {
                    return Ok(None);
                }
                toks.push(Token::Str(utf8(buf[j..j + n].to_vec())?));
                i = j + n;
            }
            _ => {
                let start = i;
                while let Some(&c) = buf.get(i)
                    && !matches!(c, b' ' | b'\t' | b'\r' | b'\n' | b'(' | b')' | b'"' | b'{')
                {
                    i += 1;
                }
                if i == buf.len() {
                    return Ok(None);
                }
                toks.push(Token::Atom(utf8(buf[start..i].to_vec())?));
            }
        }
    }
}

/// How a command ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Ok,
    No,
    /// The server is closing the connection.
    Bye,
}

/// A response code, e.g. `(WARNINGS)`, `(NONEXISTENT)`, `(TAG "x")`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Code {
    /// Upper-cased, e.g. `ACTIVE`, `QUOTA/MAXSIZE`.
    pub name: String,
    pub args: Vec<Token>,
}

impl Code {
    pub fn is(&self, name: &str) -> bool {
        self.name
            .eq_ignore_ascii_case(name)
    }
}

/// A whole response: the data lines, then the OK / NO / BYE line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Response {
    pub data: Vec<Vec<Token>>,
    pub status: Status,
    pub code: Option<Code>,
    /// The human-readable text, verbatim.
    pub text: Option<String>,
}

/// The parts of an OK / NO / BYE line: status, response code and text.
pub type StatusLine = (Status, Option<Code>, Option<String>);

/// If `toks` is an OK / NO / BYE line, its status, response code and text.
pub fn status_line(toks: &[Token]) -> Result<Option<StatusLine>> {
    let Some(Token::Atom(word)) = toks.first() else {
        return Ok(None);
    };
    let status = match word
        .to_ascii_uppercase()
        .as_str()
    {
        "OK" => Status::Ok,
        "NO" => Status::No,
        "BYE" => Status::Bye,
        _ => return Ok(None),
    };
    let mut rest = &toks[1..];
    let mut code = None;
    if rest.first() == Some(&Token::Open) {
        let mut depth = 0usize;
        let end = rest
            .iter()
            .position(|t| {
                match t {
                    Token::Open => depth += 1,
                    Token::Close => depth -= 1,
                    _ => {}
                }
                depth == 0
            })
            .ok_or_else(|| anyhow!("malformed response: unclosed response code"))?;
        let inner = &rest[1..end];
        let Some(Token::Atom(name)) = inner.first() else {
            bail!("malformed response: response code without a name");
        };
        code = Some(Code {
            name: name.to_ascii_uppercase(),
            args: inner[1..].to_vec(),
        });
        rest = &rest[end + 1..];
    }
    // RFC 5804 allows one quoted string here; some servers send bare words instead
    // (`OK Authenticated`). Either way it is human-readable text, kept as it came.
    let text = match rest {
        [] => None,
        [Token::Str(s)] => Some(s.clone()),
        words => Some(
            words
                .iter()
                .map(|t| match t {
                    Token::Atom(a) | Token::Str(a) => a.as_str(),
                    Token::Open => "(",
                    Token::Close => ")",
                })
                .collect::<Vec<_>>()
                .join(" "),
        ),
    };
    Ok(Some((status, code, text)))
}

/// The server answered a command with NO or BYE. Its code and text are kept verbatim: for
/// CHECKSCRIPT and PUTSCRIPT they are the server's validation messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SieveRefused {
    pub command: String,
    pub status: Status,
    pub code: Option<Code>,
    pub text: Option<String>,
}

impl SieveRefused {
    pub fn has_code(&self, name: &str) -> bool {
        self.code
            .as_ref()
            .is_some_and(|c| c.is(name))
    }
}

impl fmt::Display for SieveRefused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let word = match self.status {
            Status::Ok => "OK",
            Status::No => "NO",
            Status::Bye => "BYE",
        };
        write!(
            f,
            "the ManageSieve server answered {} with {word}",
            self.command
        )?;
        if let Some(c) = &self.code {
            write!(f, " ({}", c.name)?;
            for a in &c.args {
                match a {
                    Token::Atom(s) => write!(f, " {s}")?,
                    Token::Str(s) => write!(f, " {s:?}")?,
                    Token::Open => f.write_str(" (")?,
                    Token::Close => f.write_str(")")?,
                }
            }
            f.write_str(")")?;
        }
        if let Some(t) = &self.text {
            write!(f, ": {t}")?;
        }
        Ok(())
    }
}

impl std::error::Error for SieveRefused {}

impl Response {
    /// `self`, or a [`SieveRefused`] error if the server did not answer OK.
    pub fn ok(self, command: &str) -> Result<Response> {
        if self.status == Status::Ok {
            return Ok(self);
        }
        Err(SieveRefused {
            command: command.to_owned(),
            status: self.status,
            code: self.code,
            text: self.text,
        }
        .into())
    }

    /// The text of a `(WARNINGS)` OK, if any.
    pub fn warnings(&self) -> Option<String> {
        self.code
            .as_ref()
            .filter(|c| c.is("WARNINGS"))
            .map(|_| {
                self.text
                    .clone()
                    .unwrap_or_default()
            })
    }
}

// ---------- connection ----------

/// A byte stream: plain TCP, TLS, or a test stream.
pub trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}

/// A line-oriented ManageSieve connection, for either side.
pub(crate) struct Conn {
    io: Box<dyn Io>,
    buf: Vec<u8>,
}

impl Conn {
    pub(crate) fn new(io: Box<dyn Io>) -> Self {
        Self { io, buf: vec![] }
    }

    /// The next line's tokens and its raw bytes.
    pub(crate) async fn read_raw_line(&mut self) -> Result<(Vec<Token>, Vec<u8>)> {
        loop {
            if let Some((toks, used)) = parse_line(&self.buf)? {
                let raw = self
                    .buf
                    .drain(..used)
                    .collect();
                return Ok((toks, raw));
            }
            if self
                .buf
                .len()
                > MAX_BUFFER
            {
                bail!("the ManageSieve server sent an over-long response");
            }
            let mut chunk = [0u8; 16 << 10];
            let n = self
                .io
                .read(&mut chunk)
                .await
                .context("reading from the ManageSieve server")?;
            if n == 0 {
                bail!("the ManageSieve server closed the connection");
            }
            self.buf
                .extend_from_slice(&chunk[..n]);
        }
    }

    /// Read whatever arrives within `wait` into the buffer. Whether anything did.
    async fn fill_within(&mut self, wait: Duration) -> Result<bool> {
        let mut chunk = [0u8; 16 << 10];
        // A read on a socket is cancel-safe: on timeout nothing has been consumed.
        match tokio::time::timeout(
            wait,
            self.io
                .read(&mut chunk),
        )
        .await
        {
            Err(_) => Ok(false),
            Ok(r) => {
                let n = r.context("reading from the ManageSieve server")?;
                if n == 0 {
                    bail!("the ManageSieve server closed the connection");
                }
                self.buf
                    .extend_from_slice(&chunk[..n]);
                Ok(true)
            }
        }
    }

    async fn read_line(&mut self) -> Result<Vec<Token>> {
        Ok(self
            .read_raw_line()
            .await?
            .0)
    }

    /// Data lines up to and including the OK / NO / BYE line.
    async fn read_response(&mut self) -> Result<Response> {
        let mut data = vec![];
        loop {
            let toks = self
                .read_line()
                .await?;
            if let Some((status, code, text)) = status_line(&toks)? {
                return Ok(Response {
                    data,
                    status,
                    code,
                    text,
                });
            }
            data.push(toks);
        }
    }

    pub(crate) async fn write(&mut self, bytes: &[u8]) -> Result<()> {
        self.io
            .write_all(bytes)
            .await
            .context("writing to the ManageSieve server")?;
        self.io
            .flush()
            .await
            .context("writing to the ManageSieve server")
    }
}

/// Append `s` to a command as a string: quoted when it can be, else a non-synchronizing
/// literal. Lengths are in UTF-8 bytes.
pub(crate) fn push_string(cmd: &mut Vec<u8>, s: &str) {
    if s.len() <= 1024
        && !s
            .bytes()
            .any(|b| matches!(b, b'\r' | b'\n' | 0))
    {
        cmd.push(b'"');
        for b in s.bytes() {
            if matches!(b, b'"' | b'\\') {
                cmd.push(b'\\');
            }
            cmd.push(b);
        }
        cmd.push(b'"');
    } else {
        push_literal(cmd, s);
    }
}

/// Append `s` as a non-synchronizing literal `{n+}`, which RFC 5804 servers must accept.
pub(crate) fn push_literal(cmd: &mut Vec<u8>, s: &str) {
    cmd.extend_from_slice(format!("{{{}+}}\r\n", s.len()).as_bytes());
    cmd.extend_from_slice(s.as_bytes());
}

// ---------- capabilities ----------

/// What the server announced in its greeting (re-read after STARTTLS).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Capabilities {
    pub implementation: Option<String>,
    /// Sieve extensions the server supports (`fileinto`, `vacation`, ...).
    pub sieve_extensions: Vec<String>,
    /// SASL mechanisms, upper-cased.
    pub sasl: Vec<String>,
    pub starttls: bool,
    /// The protocol version, "1.0" for RFC 5804 servers. Servers without one implement an
    /// older draft, without CHECKSCRIPT or RENAMESCRIPT.
    pub version: Option<String>,
    pub max_redirects: Option<u32>,
    pub notify: Vec<String>,
    pub owner: Option<String>,
    pub language: Option<String>,
    /// Any other capability, upper-cased, with its value.
    pub other: Vec<(String, Option<String>)>,
}

impl Capabilities {
    pub fn parse(lines: &[Vec<Token>]) -> Result<Self> {
        let mut c = Self::default();
        for line in lines {
            let (key, value) = match line.as_slice() {
                [Token::Str(k)] => (k, None),
                [Token::Str(k), Token::Str(v)] => (k, Some(v.clone())),
                _ => bail!("malformed capability line: {line:?}"),
            };
            let words = |v: &Option<String>| -> Vec<String> {
                v.as_deref()
                    .unwrap_or("")
                    .split_ascii_whitespace()
                    .map(str::to_owned)
                    .collect()
            };
            match key
                .to_ascii_uppercase()
                .as_str()
            {
                "IMPLEMENTATION" => c.implementation = value,
                "SIEVE" => c.sieve_extensions = words(&value),
                "SASL" => {
                    c.sasl = words(&value)
                        .into_iter()
                        .map(|m| m.to_ascii_uppercase())
                        .collect()
                }
                "STARTTLS" => c.starttls = true,
                "VERSION" => c.version = value,
                "MAXREDIRECTS" => {
                    c.max_redirects = value
                        .as_deref()
                        .and_then(|v| {
                            v.trim()
                                .parse()
                                .ok()
                        })
                }
                "NOTIFY" => c.notify = words(&value),
                "OWNER" => c.owner = value,
                "LANGUAGE" => c.language = value,
                other => c
                    .other
                    .push((other.to_owned(), value)),
            }
        }
        Ok(c)
    }

    /// Whether the server implements RFC 5804 (VERSION announced): CHECKSCRIPT,
    /// RENAMESCRIPT and NOOP.
    pub fn is_rfc5804(&self) -> bool {
        self.version
            .is_some()
    }
}

// ---------- client ----------

/// How to secure the connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Security {
    /// Upgrade with STARTTLS; refuse to authenticate if the server does not offer it.
    StartTls,
    /// No TLS at all, for tests against a local fake server.
    #[cfg(any(test, feature = "test-util"))]
    InsecurePlaintext,
}

/// A script on the server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScriptInfo {
    pub name: String,
    /// Whether this is the one script the server runs on incoming mail.
    pub active: bool,
}

/// An authenticated ManageSieve session.
pub struct SieveClient {
    conn: Conn,
    caps: Capabilities,
    /// Set when a command failed midway or the server said BYE: the connection's state is
    /// unknown, so it is not used again.
    broken: bool,
}

impl SieveClient {
    /// Connect to `host:port`, secure the connection and authenticate as `user`.
    pub async fn open(
        host: &str,
        port: u16,
        security: Security,
        user: &str,
        password: &str,
    ) -> Result<Self> {
        tokio::time::timeout(CONNECT_TIMEOUT, async {
            let tcp = TcpStream::connect((host, port))
                .await
                .with_context(|| format!("connecting to ManageSieve server {host}:{port}"))?;
            let mut client = Self::handshake(Box::new(tcp), host, port, security).await?;
            client
                .authenticate_plain(user, password)
                .await?;
            Ok(client)
        })
        .await
        .map_err(|_| {
            anyhow!(
                "timed out after {}s connecting to ManageSieve server {host}:{port}",
                CONNECT_TIMEOUT.as_secs()
            )
        })?
    }

    /// Read the greeting and, for [`Security::StartTls`], upgrade the connection. The result
    /// is not yet authenticated.
    pub async fn handshake(
        io: Box<dyn Io>,
        host: &str,
        port: u16,
        security: Security,
    ) -> Result<Self> {
        let mut conn = Conn::new(io);
        let greeting = conn
            .read_response()
            .await?
            .ok("the greeting")?;
        let mut caps = Capabilities::parse(&greeting.data)?;
        match security {
            Security::StartTls => {
                if !caps.starttls {
                    bail!(
                        "the ManageSieve server {host}:{port} does not offer STARTTLS; \
                         refusing to send the password unencrypted"
                    );
                }
                conn.write(b"STARTTLS\r\n")
                    .await?;
                conn.read_response()
                    .await?
                    .ok("STARTTLS")?;
                // RFC 5804 2.2 has the server re-issue its capabilities after the handshake.
                // Some servers (Purelymail's Apache ManageSieve) send them in plaintext right
                // after this OK instead, and nothing once TLS is up. Such early data is
                // unauthenticated, so it is read past and discarded, and the capabilities
                // are asked for over TLS.
                let early = !conn
                    .buf
                    .is_empty()
                    || conn
                        .fill_within(EARLY_CAPABILITIES_WAIT)
                        .await?;
                if early {
                    tokio::time::timeout(COMMAND_TIMEOUT, conn.read_response())
                        .await
                        .map_err(|_| {
                            anyhow!("timed out reading the ManageSieve server's early capabilities")
                        })??
                        .ok("STARTTLS")?;
                    if !conn
                        .buf
                        .is_empty()
                    {
                        bail!("the ManageSieve server sent data ahead of the TLS handshake");
                    }
                }
                let tls = TlsConnector::from(crate::tls::client_config())
                    .connect(ServerName::try_from(host.to_owned())?, conn.io)
                    .await
                    .with_context(|| format!("TLS handshake with {host}:{port}"))?;
                conn = Conn::new(Box::new(tls));
                if early {
                    conn.write(b"CAPABILITY\r\n")
                        .await?;
                }
                let again = tokio::time::timeout(COMMAND_TIMEOUT, conn.read_response())
                    .await
                    .map_err(|_| {
                        anyhow!(
                            "timed out waiting for the ManageSieve server's capabilities over TLS"
                        )
                    })??
                    .ok("STARTTLS")?;
                caps = Capabilities::parse(&again.data)?;
            }
            #[cfg(any(test, feature = "test-util"))]
            Security::InsecurePlaintext => {}
        }
        Ok(Self {
            conn,
            caps,
            broken: false,
        })
    }

    /// The server's capabilities (as announced over TLS, when TLS is used).
    pub fn capabilities(&self) -> &Capabilities {
        &self.caps
    }

    /// AUTHENTICATE "PLAIN" with an initial response.
    pub async fn authenticate_plain(&mut self, user: &str, password: &str) -> Result<()> {
        if !self
            .caps
            .sasl
            .iter()
            .any(|m| m == "PLAIN")
        {
            bail!(
                "the ManageSieve server does not offer SASL PLAIN (it offers: {})",
                self.caps
                    .sasl
                    .join(", ")
            );
        }
        let initial =
            base64::engine::general_purpose::STANDARD.encode(format!("\0{user}\0{password}"));
        let mut cmd = b"AUTHENTICATE \"PLAIN\" ".to_vec();
        push_string(&mut cmd, &initial);
        cmd.extend_from_slice(b"\r\n");
        let toks = self
            .guard(COMMAND_TIMEOUT, async |c: &mut Conn| {
                c.write(&cmd)
                    .await?;
                c.read_line()
                    .await
            })
            .await?;
        match status_line(&toks)? {
            Some((Status::Ok, ..)) => Ok(()),
            Some((status, code, text)) => {
                if status == Status::Bye {
                    self.broken = true;
                }
                let refused = SieveRefused {
                    command: "AUTHENTICATE".into(),
                    status,
                    code,
                    text,
                };
                Err(LoginRejected(format!("ManageSieve login failed: {refused}")).into())
            }
            None => {
                // A challenge, though PLAIN with an initial response needs none: cancel.
                let r = self
                    .guard(COMMAND_TIMEOUT, async |c: &mut Conn| {
                        c.write(b"\"*\"\r\n")
                            .await?;
                        c.read_response()
                            .await
                    })
                    .await?;
                bail!(
                    "the ManageSieve server sent an unexpected SASL challenge; authentication cancelled ({:?})",
                    r.text
                )
            }
        }
    }

    /// Run `f` on the connection under `limit`. A timeout or I/O error marks the session
    /// broken.
    async fn guard<T>(
        &mut self,
        limit: Duration,
        f: impl AsyncFnOnce(&mut Conn) -> Result<T>,
    ) -> Result<T> {
        if self.broken {
            bail!("the ManageSieve connection was lost; reconnect");
        }
        match tokio::time::timeout(limit, f(&mut self.conn)).await {
            Ok(Ok(v)) => Ok(v),
            Ok(Err(e)) => {
                self.broken = true;
                Err(e)
            }
            Err(_) => {
                self.broken = true;
                bail!(
                    "the ManageSieve server did not respond within {}s",
                    limit.as_secs()
                )
            }
        }
    }

    /// Send `cmd` (without its line break) and return the response if it is OK.
    async fn command(&mut self, name: &str, mut cmd: Vec<u8>, limit: Duration) -> Result<Response> {
        cmd.extend_from_slice(b"\r\n");
        let r = self
            .guard(limit, async |c: &mut Conn| {
                c.write(&cmd)
                    .await?;
                c.read_response()
                    .await
            })
            .await?;
        if r.status == Status::Bye {
            self.broken = true;
        }
        r.ok(name)
    }

    fn with_name(verb: &str, name: &str) -> Vec<u8> {
        let mut cmd = format!("{verb} ").into_bytes();
        push_string(&mut cmd, name);
        cmd
    }

    /// LISTSCRIPTS.
    pub async fn list_scripts(&mut self) -> Result<Vec<ScriptInfo>> {
        let r = self
            .command("LISTSCRIPTS", b"LISTSCRIPTS".to_vec(), COMMAND_TIMEOUT)
            .await?;
        r.data
            .iter()
            .map(|line| match line.as_slice() {
                [Token::Str(name)] => Ok(ScriptInfo {
                    name: name.clone(),
                    active: false,
                }),
                [Token::Str(name), Token::Atom(a)] if a.eq_ignore_ascii_case("ACTIVE") => {
                    Ok(ScriptInfo {
                        name: name.clone(),
                        active: true,
                    })
                }
                _ => bail!("malformed LISTSCRIPTS line: {line:?}"),
            })
            .collect()
    }

    /// GETSCRIPT: the script's text.
    pub async fn get_script(&mut self, name: &str) -> Result<String> {
        let r = self
            .command(
                "GETSCRIPT",
                Self::with_name("GETSCRIPT", name),
                SCRIPT_TIMEOUT,
            )
            .await
            .map_err(|e| nonexistent(e, name))?;
        match r
            .data
            .as_slice()
        {
            [line] => match line.as_slice() {
                [Token::Str(s)] => Ok(s.clone()),
                _ => bail!("malformed GETSCRIPT response"),
            },
            _ => bail!("malformed GETSCRIPT response"),
        }
    }

    /// CHECKSCRIPT: validate without storing. Returns the server's warnings, if any.
    pub async fn check_script(&mut self, script: &str) -> Result<Option<String>> {
        if !self
            .caps
            .is_rfc5804()
        {
            bail!("the ManageSieve server does not support CHECKSCRIPT (it predates RFC 5804)");
        }
        let mut cmd = b"CHECKSCRIPT ".to_vec();
        push_literal(&mut cmd, script);
        let r = self
            .command("CHECKSCRIPT", cmd, SCRIPT_TIMEOUT)
            .await
            .context("the server rejected the script")?;
        Ok(r.warnings())
    }

    /// PUTSCRIPT: store (replacing any script of that name). Returns the server's warnings.
    pub async fn put_script(&mut self, name: &str, script: &str) -> Result<Option<String>> {
        let mut cmd = Self::with_name("PUTSCRIPT", name);
        cmd.push(b' ');
        push_literal(&mut cmd, script);
        let r = self
            .command("PUTSCRIPT", cmd, SCRIPT_TIMEOUT)
            .await
            .with_context(|| format!("the server did not store script '{name}'"))?;
        Ok(r.warnings())
    }

    /// SETACTIVE: make `name` the active script; an empty name deactivates all scripts.
    pub async fn set_active(&mut self, name: &str) -> Result<()> {
        self.command(
            "SETACTIVE",
            Self::with_name("SETACTIVE", name),
            COMMAND_TIMEOUT,
        )
        .await
        .map_err(|e| nonexistent(e, name))?;
        Ok(())
    }

    /// DELETESCRIPT. Servers refuse to delete the active script.
    pub async fn delete_script(&mut self, name: &str) -> Result<()> {
        self.command(
            "DELETESCRIPT",
            Self::with_name("DELETESCRIPT", name),
            COMMAND_TIMEOUT,
        )
        .await
        .map_err(|e| {
            if refused(&e).is_some_and(|r| r.has_code("ACTIVE")) {
                e.context(format!(
                    "'{name}' is the active script, which the server will not delete; \
                     deactivate it (or activate another script) first"
                ))
            } else {
                nonexistent(e, name)
            }
        })?;
        Ok(())
    }

    /// RENAMESCRIPT (RFC 5804 servers only).
    pub async fn rename_script(&mut self, old: &str, new: &str) -> Result<()> {
        if !self
            .caps
            .is_rfc5804()
        {
            bail!("the ManageSieve server does not support RENAMESCRIPT (it predates RFC 5804)");
        }
        let mut cmd = Self::with_name("RENAMESCRIPT", old);
        cmd.push(b' ');
        push_string(&mut cmd, new);
        self.command("RENAMESCRIPT", cmd, COMMAND_TIMEOUT)
            .await
            .map_err(|e| {
                if refused(&e).is_some_and(|r| r.has_code("ALREADYEXISTS")) {
                    e.context(format!("a script named '{new}' already exists"))
                } else {
                    nonexistent(e, old)
                }
            })?;
        Ok(())
    }

    /// LOGOUT, without waiting long: the session is being discarded either way.
    pub async fn logout(mut self) {
        if self.broken {
            return;
        }
        let _ = tokio::time::timeout(LOGOUT_TIMEOUT, async {
            self.conn
                .write(b"LOGOUT\r\n")
                .await?;
            self.conn
                .read_response()
                .await
        })
        .await;
    }
}

fn refused(e: &anyhow::Error) -> Option<&SieveRefused> {
    e.downcast_ref::<SieveRefused>()
}

/// `e`, with a plain explanation if the server said the script does not exist.
fn nonexistent(e: anyhow::Error, name: &str) -> anyhow::Error {
    if refused(&e).is_some_and(|r| r.has_code("NONEXISTENT")) {
        e.context(format!("no script named '{name}' on the server"))
    } else {
        e
    }
}

#[cfg(test)]
mod tests;
