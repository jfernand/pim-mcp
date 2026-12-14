//! UID SEARCH for the fake server: the subset of RFC 3501 search keys the engine, sync and
//! worker use. Anything else is answered `BAD`, so a test notices instead of silently
//! matching nothing.
//!
//! Header and text keys match a case-insensitive substring of the raw (undecoded) message.

use anyhow::Result;
use chrono::NaiveDate;

use super::{FakeMailbox, FakeMessage, bad};

/// UIDs in `mb` matching `query`, newest first. `gmail` allows `X-GM-RAW`, treated as `TEXT`.
pub(super) fn search(query: &str, mb: &FakeMailbox, gmail: bool) -> Result<Vec<u32>> {
    let mut p = Parser {
        toks: tokenize(query)?,
        pos: 0,
        gmail,
    };
    if p.peek_atom("CHARSET") {
        p.pos += 1;
        p.string()?;
    }
    let mut keys = vec![];
    while p.pos
        < p.toks
            .len()
    {
        keys.push(p.key()?);
    }
    if keys.is_empty() {
        return Err(bad("empty search"));
    }
    let key = Key::And(keys);
    let max = mb
        .messages
        .keys()
        .next_back()
        .copied()
        .unwrap_or(0);
    let mut out: Vec<u32> = mb
        .messages
        .values()
        .filter(|m| key.matches(m, max))
        .map(|m| m.uid)
        .collect();
    out.reverse();
    Ok(out)
}

/// Where the header ends and the body starts.
pub(super) fn header_end(raw: &[u8]) -> usize {
    let crlf = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|i| i + 4);
    let lf = raw
        .windows(2)
        .position(|w| w == b"\n\n")
        .map(|i| i + 2);
    match (crlf, lf) {
        (Some(a), Some(b)) => a.min(b),
        (a, b) => a
            .or(b)
            .unwrap_or(raw.len()),
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Atom(String),
    Str(String),
    Open,
    Close,
}

fn tokenize(q: &str) -> Result<Vec<Tok>> {
    let mut toks = vec![];
    let mut chars = q
        .chars()
        .peekable();
    while let Some(&c) = chars.peek() {
        match c {
            ' ' => {
                chars.next();
            }
            '(' => {
                chars.next();
                toks.push(Tok::Open);
            }
            ')' => {
                chars.next();
                toks.push(Tok::Close);
            }
            '"' => {
                chars.next();
                let mut s = String::new();
                loop {
                    match chars.next() {
                        Some('"') => break,
                        Some('\\') => s.push(
                            chars
                                .next()
                                .ok_or_else(|| bad("unterminated string"))?,
                        ),
                        Some(c) => s.push(c),
                        None => return Err(bad("unterminated string")),
                    }
                }
                toks.push(Tok::Str(s));
            }
            _ => {
                let mut s = String::new();
                while let Some(&c) = chars.peek() {
                    if matches!(c, ' ' | '(' | ')' | '"') {
                        break;
                    }
                    s.push(c);
                    chars.next();
                }
                toks.push(Tok::Atom(s));
            }
        }
    }
    Ok(toks)
}

/// A UID set bound: a number or `*` (the highest UID in the mailbox).
#[derive(Debug, Clone, Copy)]
enum Bound {
    Num(u32),
    Star,
}

#[derive(Debug)]
enum Key {
    All,
    /// The message has (`true`) or lacks (`false`) this flag.
    Flag(String, bool),
    Header(String, String),
    Body(String),
    Text(String),
    Since(NaiveDate),
    Before(NaiveDate),
    On(NaiveDate),
    Larger(usize),
    Smaller(usize),
    Uid(Vec<(Bound, Bound)>),
    Not(Box<Key>),
    Or(Box<Key>, Box<Key>),
    And(Vec<Key>),
}

struct Parser {
    toks: Vec<Tok>,
    pos: usize,
    gmail: bool,
}

impl Parser {
    fn next(&mut self) -> Result<Tok> {
        let t = self
            .toks
            .get(self.pos)
            .cloned()
            .ok_or_else(|| bad("search ended early"))?;
        self.pos += 1;
        Ok(t)
    }

    fn peek_atom(&self, want: &str) -> bool {
        matches!(self.toks.get(self.pos), Some(Tok::Atom(a)) if a.eq_ignore_ascii_case(want))
    }

    /// An astring argument.
    fn string(&mut self) -> Result<String> {
        match self.next()? {
            Tok::Atom(s) | Tok::Str(s) => Ok(s),
            t => Err(bad(format!("expected a string, got {t:?}"))),
        }
    }

    fn number(&mut self) -> Result<usize> {
        let s = self.string()?;
        s.parse()
            .map_err(|_| bad(format!("expected a number, got {s}")))
    }

    fn date(&mut self) -> Result<NaiveDate> {
        let s = self.string()?;
        NaiveDate::parse_from_str(&s, "%d-%b-%Y").map_err(|_| bad(format!("invalid date {s}")))
    }

    fn key(&mut self) -> Result<Key> {
        let atom = match self.next()? {
            Tok::Open => {
                let mut keys = vec![];
                while !matches!(
                    self.toks
                        .get(self.pos),
                    Some(Tok::Close)
                ) {
                    keys.push(self.key()?);
                }
                self.pos += 1;
                return Ok(Key::And(keys));
            }
            Tok::Atom(a) => a.to_ascii_uppercase(),
            t => return Err(bad(format!("unexpected {t:?} in search"))),
        };
        let flag = |f: &str, set: bool| Ok(Key::Flag(f.to_owned(), set));
        match atom.as_str() {
            "ALL" => Ok(Key::All),
            "ANSWERED" => flag("\\Answered", true),
            "UNANSWERED" => flag("\\Answered", false),
            "DELETED" => flag("\\Deleted", true),
            "UNDELETED" => flag("\\Deleted", false),
            "DRAFT" => flag("\\Draft", true),
            "UNDRAFT" => flag("\\Draft", false),
            "FLAGGED" => flag("\\Flagged", true),
            "UNFLAGGED" => flag("\\Flagged", false),
            "SEEN" => flag("\\Seen", true),
            "UNSEEN" => flag("\\Seen", false),
            "KEYWORD" => Ok(Key::Flag(self.string()?, true)),
            "UNKEYWORD" => Ok(Key::Flag(self.string()?, false)),
            "FROM" | "TO" | "CC" | "BCC" | "SUBJECT" => Ok(Key::Header(atom, self.string()?)),
            "HEADER" => Ok(Key::Header(self.string()?, self.string()?)),
            "BODY" => Ok(Key::Body(self.string()?)),
            "TEXT" => Ok(Key::Text(self.string()?)),
            "X-GM-RAW" if self.gmail => Ok(Key::Text(self.string()?)),
            "SINCE" => Ok(Key::Since(self.date()?)),
            "BEFORE" => Ok(Key::Before(self.date()?)),
            "ON" => Ok(Key::On(self.date()?)),
            "LARGER" => Ok(Key::Larger(self.number()?)),
            "SMALLER" => Ok(Key::Smaller(self.number()?)),
            "UID" => Ok(Key::Uid(uid_set(&self.string()?)?)),
            "NOT" => Ok(Key::Not(Box::new(self.key()?))),
            "OR" => Ok(Key::Or(Box::new(self.key()?), Box::new(self.key()?))),
            other => Err(bad(format!("unsupported search key {other}"))),
        }
    }
}

fn uid_set(s: &str) -> Result<Vec<(Bound, Bound)>> {
    let bound = |b: &str| -> Result<Bound> {
        if b == "*" {
            Ok(Bound::Star)
        } else {
            b.parse()
                .map(Bound::Num)
                .map_err(|_| bad(format!("invalid UID set {s}")))
        }
    };
    s.split(',')
        .map(|part| match part.split_once(':') {
            Some((a, b)) => Ok((bound(a)?, bound(b)?)),
            None => {
                let b = bound(part)?;
                Ok((b, b))
            }
        })
        .collect()
}

fn contains(haystack: &[u8], needle: &str) -> bool {
    String::from_utf8_lossy(haystack)
        .to_lowercase()
        .contains(&needle.to_lowercase())
}

/// The unfolded values of every `name` header field.
fn header_values(raw: &[u8], name: &str) -> Vec<u8> {
    let header = &raw[..header_end(raw)];
    let mut out = vec![];
    let mut keep = false;
    for line in header.split_inclusive(|b| *b == b'\n') {
        if line.starts_with(b" ") || line.starts_with(b"\t") {
            if keep {
                out.extend_from_slice(line);
            }
            continue;
        }
        keep = false;
        if let Some(i) = line
            .iter()
            .position(|b| *b == b':')
            && line[..i].eq_ignore_ascii_case(name.as_bytes())
        {
            keep = true;
            out.extend_from_slice(&line[i + 1..]);
        }
    }
    out
}

impl Key {
    fn matches(&self, m: &FakeMessage, max_uid: u32) -> bool {
        let day = m
            .internal_date
            .date_naive();
        match self {
            Key::All => true,
            Key::Flag(f, set) => m.has_flag(f) == *set,
            Key::Header(name, s) => contains(&header_values(&m.raw, name), s),
            Key::Body(s) => contains(&m.raw[header_end(&m.raw)..], s),
            Key::Text(s) => contains(&m.raw, s),
            Key::Since(d) => day >= *d,
            Key::Before(d) => day < *d,
            Key::On(d) => day == *d,
            Key::Larger(n) => {
                m.raw
                    .len()
                    > *n
            }
            Key::Smaller(n) => {
                m.raw
                    .len()
                    < *n
            }
            Key::Uid(ranges) => {
                let v = |b: &Bound| match b {
                    Bound::Num(n) => *n,
                    Bound::Star => max_uid,
                };
                ranges
                    .iter()
                    .any(|(a, b)| {
                        let (lo, hi) = (v(a).min(v(b)), v(a).max(v(b)));
                        (lo..=hi).contains(&m.uid)
                    })
            }
            Key::Not(k) => !k.matches(m, max_uid),
            Key::Or(a, b) => a.matches(m, max_uid) || b.matches(m, max_uid),
            Key::And(keys) => keys
                .iter()
                .all(|k| k.matches(m, max_uid)),
        }
    }
}
