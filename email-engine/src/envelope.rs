//! Message metadata from an IMAP summary FETCH: the immutable [`Envelope`] and the mutable
//! [`FlagState`] of one message, as listings and searches show them and as the local cache
//! will store them (one record each per message; see `docs/cache-plan.typ` § 4.3).
//!
//! Everything here is pure. It works on FETCH attributes as `imap-proto` parses them
//! ([`parse_fetch`]) or on the raw response bytes ([`parse_fetch_response`]), so it is tested
//! without a server. Malformed input never panics: a FETCH without a UID is an error, and any
//! other missing or unreadable item leaves its field at the default.

use std::borrow::Cow;
use std::fmt;

use anyhow::{Result, anyhow, bail};
use async_imap::imap_proto::{
    self, AttributeValue, BodyContentCommon, BodyStructure, MessageSection, Response, SectionPath,
};
use base64::Engine as _;
use base64::alphabet;
use base64::engine::DecodePaddingMode;
use base64::engine::general_purpose::{GeneralPurpose, GeneralPurposeConfig};
use mail_parser::{HeaderValue, MessageParser};
use serde::{Deserialize, Serialize};

/// The header fields the summary fetch asks for.
pub const HEADER_FIELDS: &str =
    "FROM TO CC BCC REPLY-TO SUBJECT DATE MESSAGE-ID IN-REPLY-TO REFERENCES";

/// The immutable, parsed part of a message: written once, never changes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Envelope {
    /// Message-ID without angle brackets.
    pub message_id: Option<String>,
    /// The Date header, UTC seconds since the epoch.
    pub date: Option<i64>,
    /// The server's arrival time (INTERNALDATE), UTC seconds; 0 if the server sent none.
    pub internal_date: i64,
    /// RFC822.SIZE in bytes; 0 if the server sent none.
    pub size: u32,
    pub from: Vec<Addr>,
    pub to: Vec<Addr>,
    pub cc: Vec<Addr>,
    pub bcc: Vec<Addr>,
    pub reply_to: Vec<Addr>,
    /// RFC 2047-decoded; empty if the message has none.
    pub subject: String,
    /// The first In-Reply-To id, without angle brackets.
    pub in_reply_to: Option<String>,
    /// References ids, oldest first, without angle brackets.
    pub references: Vec<String>,
    /// Attachments counted from BODYSTRUCTURE (see [`count_attachments`]).
    pub attachments: u16,
    /// Gmail's ids (X-GM-MSGID, X-GM-THRID), on servers with X-GM-EXT-1.
    pub gmail: Option<GmailIds>,
}

impl Envelope {
    /// The Date header, falling back to the arrival time; `None` if neither is known.
    pub fn best_date(&self) -> Option<i64> {
        self.date
            .or((self.internal_date != 0).then_some(self.internal_date))
    }
}

/// One mailbox address. `email` is lower-cased, so addresses compare with `==`;
/// `name` is the RFC 2047-decoded display name.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Addr {
    pub name: Option<String>,
    pub email: String,
}

impl Addr {
    /// An address from a display name and an email, both as they appear in a header or an
    /// IMAP ENVELOPE. Encoded words in the name are decoded, blank names dropped and the email
    /// lower-cased. `None` if the email is blank.
    pub fn new(name: Option<&str>, email: &str) -> Option<Addr> {
        let email = email
            .trim()
            .trim_start_matches('<')
            .trim_end_matches('>')
            .trim();
        if email.is_empty() {
            return None;
        }
        let name = name
            .map(|n| {
                decode_rfc2047(n)
                    .trim()
                    .to_owned()
            })
            .filter(|n| !n.is_empty());
        Some(Addr {
            name,
            email: email.to_lowercase(),
        })
    }
}

impl fmt::Display for Addr {
    /// `"Name" <email>`, or the bare email when there is no name.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.name {
            Some(n) => write!(f, "\"{}\" <{}>", n.replace('"', ""), self.email),
            None => f.write_str(&self.email),
        }
    }
}

/// Gmail's permanent message id and thread id (decimal in IMAP, as in `X-GM-THRID` searches).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GmailIds {
    pub msg_id: u64,
    pub thread_id: u64,
}

/// The mutable part of a message: rewritten whenever its flags or labels change.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlagState {
    /// IMAP flags and keywords; system flags in canonical case (`\Seen`).
    pub flags: Vec<String>,
    /// The message's MODSEQ, on servers with CONDSTORE.
    pub modseq: Option<u64>,
    /// Gmail labels (X-GM-LABELS), as the server sent them.
    pub gmail_labels: Vec<String>,
}

impl FlagState {
    pub fn has(&self, flag: &str) -> bool {
        self.flags
            .iter()
            .any(|f| f.eq_ignore_ascii_case(flag))
    }
}

/// One message from a summary fetch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Summary {
    pub uid: u32,
    pub envelope: Envelope,
    pub flags: FlagState,
}

/// The summary FETCH query. `gmail` adds the X-GM-EXT-1 items, `condstore` adds MODSEQ;
/// servers without those extensions reject them.
pub fn summary_query(gmail: bool, condstore: bool) -> String {
    summary_query_with(gmail, condstore, true)
}

/// [`summary_query`], leaving out BODYSTRUCTURE when `structure` is false: for messages whose
/// structure the server describes in a form the parser rejects. Their attachment count is 0.
pub fn summary_query_with(gmail: bool, condstore: bool, structure: bool) -> String {
    let mut q = String::from("(UID FLAGS");
    if condstore {
        q.push_str(" MODSEQ");
    }
    q.push_str(" RFC822.SIZE INTERNALDATE");
    if structure {
        q.push_str(" BODYSTRUCTURE");
    }
    if gmail {
        q.push_str(" X-GM-MSGID X-GM-THRID X-GM-LABELS");
    }
    q.push_str(" BODY.PEEK[HEADER.FIELDS (");
    q.push_str(HEADER_FIELDS);
    q.push_str(")])");
    q
}

/// Whether a FETCH response carries summary data (headers, ENVELOPE or BODYSTRUCTURE), as
/// opposed to an unsolicited flag update the server slipped in.
pub fn is_summary(attrs: &[AttributeValue<'_>]) -> bool {
    attrs
        .iter()
        .any(|a| {
            header_bytes(a).is_some()
                || matches!(
                    a,
                    AttributeValue::Envelope(_) | AttributeValue::BodyStructure(_)
                )
        })
}

/// Parse one raw untagged FETCH response (`* 12 FETCH (...)\r\n`, literals included).
pub fn parse_fetch_response(raw: &[u8]) -> Result<Summary> {
    match Response::parse(raw) {
        Ok((_, Response::Fetch(_, attrs))) => parse_fetch(&attrs),
        Ok(_) => bail!("not a FETCH response"),
        Err(e) => bail!("unparseable IMAP response: {e}"),
    }
}

/// Build a [`Summary`] from the attributes of one FETCH response.
///
/// Header fields come from the fetched header section, or from ENVELOPE when the response has
/// no header section. Only a missing UID is an error; anything else missing or malformed
/// leaves its field at the default.
pub fn parse_fetch(attrs: &[AttributeValue<'_>]) -> Result<Summary> {
    let mut uid = None;
    let mut envelope = Envelope::default();
    let mut flags = FlagState::default();
    let mut header = None;
    let mut imap_envelope = None;
    let (mut msg_id, mut thread_id) = (None, None);
    for a in attrs {
        if let Some(h) = header_bytes(a) {
            header.get_or_insert(h);
            continue;
        }
        match a {
            AttributeValue::Uid(u) => uid = Some(*u),
            AttributeValue::Flags(f) => {
                flags.flags = f
                    .iter()
                    .map(|f| canonical_flag(f))
                    .collect()
            }
            AttributeValue::ModSeq(m) => flags.modseq = Some(*m),
            AttributeValue::GmailLabels(l) => {
                flags.gmail_labels = l
                    .iter()
                    .map(|l| l.to_string())
                    .collect()
            }
            AttributeValue::GmailMsgId(id) => msg_id = Some(*id),
            AttributeValue::GmailThrId(id) => thread_id = Some(*id),
            AttributeValue::Rfc822Size(s) => envelope.size = *s,
            AttributeValue::InternalDate(d) => {
                envelope.internal_date = parse_internal_date(d).unwrap_or_default()
            }
            AttributeValue::BodyStructure(b) => envelope.attachments = count_attachments(b),
            AttributeValue::Envelope(e) => imap_envelope = Some(e.as_ref()),
            _ => {}
        }
    }
    let uid = uid.ok_or_else(|| anyhow!("FETCH response without a UID"))?;
    let from_headers = header.is_some_and(|h| apply_headers(&mut envelope, h));
    if !from_headers && let Some(e) = imap_envelope {
        apply_imap_envelope(&mut envelope, e);
    }
    envelope.gmail = msg_id
        .zip(thread_id)
        .map(|(msg_id, thread_id)| GmailIds { msg_id, thread_id });
    Ok(Summary {
        uid,
        envelope,
        flags,
    })
}

fn header_bytes<'a>(a: &'a AttributeValue<'_>) -> Option<&'a [u8]> {
    match a {
        AttributeValue::BodySection {
            section: Some(SectionPath::Full(MessageSection::Header)),
            data: Some(h),
            ..
        }
        | AttributeValue::Rfc822Header(Some(h)) => Some(h.as_ref()),
        _ => None,
    }
}

/// System flags in their canonical case (some servers send `\seen`); keywords unchanged.
fn canonical_flag(f: &str) -> String {
    const SYSTEM: [&str; 6] = [
        "\\Seen",
        "\\Answered",
        "\\Flagged",
        "\\Deleted",
        "\\Draft",
        "\\Recent",
    ];
    SYSTEM
        .iter()
        .find(|s| s.eq_ignore_ascii_case(f))
        .map_or_else(|| f.to_owned(), |s| (*s).to_owned())
}

/// INTERNALDATE (`17-Jul-1996 02:44:25 -0700`, day possibly space-padded) as UTC seconds.
pub fn parse_internal_date(s: &str) -> Option<i64> {
    chrono::DateTime::parse_from_str(s.trim(), "%d-%b-%Y %H:%M:%S %z")
        .ok()
        .map(|d| d.timestamp())
}

/// Fill the header-derived fields from a raw header section. False if it has no headers.
fn apply_headers(env: &mut Envelope, raw: &[u8]) -> bool {
    let Some(m) = MessageParser::default().parse_headers(raw) else {
        return false;
    };
    if m.headers()
        .is_empty()
    {
        return false;
    }
    let addrs = |a: Option<&mail_parser::Address>| -> Vec<Addr> {
        a.map(|a| {
            a.iter()
                .filter_map(|x| {
                    Addr::new(
                        x.name
                            .as_deref(),
                        x.address
                            .as_deref()?,
                    )
                })
                .collect()
        })
        .unwrap_or_default()
    };
    env.message_id = m
        .message_id()
        .and_then(clean_id);
    env.date = m
        .date()
        .map(|d| d.to_timestamp());
    env.from = addrs(m.from());
    env.to = addrs(m.to());
    env.cc = addrs(m.cc());
    env.bcc = addrs(m.bcc());
    env.reply_to = addrs(m.reply_to());
    // The subject is decoded from the raw header, so that a character split across two
    // encoded words survives; mail-parser decodes each word on its own. Raw 8-bit subjects
    // that are not UTF-8 are left to mail-parser.
    env.subject = m
        .header_raw("Subject")
        .map(|raw| {
            decode_rfc2047(&unfold(raw))
                .trim()
                .to_owned()
        })
        .or_else(|| {
            m.subject()
                .map(decode_rfc2047)
        })
        .unwrap_or_default();
    env.in_reply_to = ids(m.in_reply_to())
        .into_iter()
        .next();
    env.references = ids(m.references());
    true
}

/// Undo header folding: a line break followed by whitespace is just the whitespace.
fn unfold(raw: &str) -> String {
    raw.replace("\r\n", "")
        .replace('\n', "")
}

fn ids(v: &HeaderValue) -> Vec<String> {
    match v {
        HeaderValue::Text(t) => clean_id(t)
            .into_iter()
            .collect(),
        HeaderValue::TextList(l) => l
            .iter()
            .filter_map(|t| clean_id(t))
            .collect(),
        _ => vec![],
    }
}

fn clean_id(s: &str) -> Option<String> {
    let s = s
        .trim()
        .trim_start_matches('<')
        .trim_end_matches('>')
        .trim();
    (!s.is_empty()).then(|| s.to_owned())
}

/// Fill the header-derived fields from an IMAP ENVELOPE (which has no References).
fn apply_imap_envelope(env: &mut Envelope, e: &imap_proto::Envelope<'_>) {
    let text = |b: &Option<Cow<'_, [u8]>>| {
        b.as_deref()
            .map(|b| decode_rfc2047(&String::from_utf8_lossy(b)))
    };
    let addrs = |list: &Option<Vec<imap_proto::Address<'_>>>| -> Vec<Addr> {
        list.iter()
            .flatten()
            .filter_map(|a| {
                // A NIL host marks the start or end of a group, not an address.
                let mailbox = String::from_utf8_lossy(
                    a.mailbox
                        .as_deref()?,
                );
                let host = String::from_utf8_lossy(
                    a.host
                        .as_deref()?,
                );
                let email = if host.is_empty() {
                    mailbox.into_owned()
                } else {
                    format!("{mailbox}@{host}")
                };
                let name = a
                    .name
                    .as_deref()
                    .map(String::from_utf8_lossy);
                Addr::new(name.as_deref(), &email)
            })
            .collect()
    };
    env.message_id = text(&e.message_id).and_then(|s| clean_id(&s));
    env.date = text(&e.date)
        .and_then(|d| mail_parser::DateTime::parse_rfc822(&d))
        .map(|d| d.to_timestamp());
    env.from = addrs(&e.from);
    env.to = addrs(&e.to);
    env.cc = addrs(&e.cc);
    env.bcc = addrs(&e.bcc);
    env.reply_to = addrs(&e.reply_to);
    env.subject = text(&e.subject).unwrap_or_default();
    env.in_reply_to = text(&e.in_reply_to).and_then(|s| {
        s.split_whitespace()
            .find_map(clean_id)
    });
}

// ---------- attachments ----------

/// Count the attachments in a BODYSTRUCTURE, the way mail clients show them:
///
/// - a part with `Content-Disposition: attachment` always counts;
/// - parts of a `multipart/related` (images an HTML body refers to) do not, otherwise;
/// - an `inline` part counts if it has a file name (a photo or a text file shown inline);
/// - a part without a disposition counts if it has a file name or is not text
///   (an untitled PDF, say);
/// - an attached message (`message/rfc822`) counts once; its own attachments do not;
/// - signatures and encryption control parts (PGP, S/MIME) never count.
pub fn count_attachments(b: &BodyStructure<'_>) -> u16 {
    u16::try_from(count_parts(b, false, 0)).unwrap_or(u16::MAX)
}

/// Deeper nesting than this is not a real message; stop counting rather than recurse on.
const MAX_DEPTH: usize = 64;

fn count_parts(b: &BodyStructure<'_>, in_related: bool, depth: usize) -> usize {
    if depth > MAX_DEPTH {
        return 0;
    }
    match b {
        BodyStructure::Multipart { common, bodies, .. } => {
            let related = in_related
                || common
                    .ty
                    .subtype
                    .eq_ignore_ascii_case("related");
            bodies
                .iter()
                .map(|p| count_parts(p, related, depth + 1))
                .sum()
        }
        BodyStructure::Message { common, .. } => {
            usize::from(disposition_is(common, "attachment") || !in_related)
        }
        BodyStructure::Basic { common, .. } | BodyStructure::Text { common, .. } => {
            usize::from(is_attachment(common, in_related))
        }
    }
}

fn is_attachment(c: &BodyContentCommon<'_>, in_related: bool) -> bool {
    let ty =
        c.ty.ty
            .to_ascii_lowercase();
    let sub =
        c.ty.subtype
            .to_ascii_lowercase();
    let control = ty == "application"
        && matches!(
            sub.as_str(),
            "pgp-signature" | "pgp-encrypted" | "pkcs7-signature" | "x-pkcs7-signature"
        );
    if control {
        return false;
    }
    if disposition_is(c, "attachment") {
        return true;
    }
    if in_related {
        return false;
    }
    match &c.disposition {
        Some(_) => has_file_name(c),
        None => has_file_name(c) || ty != "text",
    }
}

fn disposition_is(c: &BodyContentCommon<'_>, kind: &str) -> bool {
    c.disposition
        .as_ref()
        .is_some_and(|d| {
            d.ty.eq_ignore_ascii_case(kind)
        })
}

fn has_file_name(c: &BodyContentCommon<'_>) -> bool {
    let named = |params: &Option<Vec<(Cow<'_, str>, Cow<'_, str>)>>, key: &str| {
        params
            .iter()
            .flatten()
            .any(|(k, _)| {
                // `name`, or RFC 2231 `name*` / `name*0` / `name*0*`.
                // Compared as bytes: a server-sent key may not split at a char boundary.
                let k = k.as_bytes();
                k.len() >= key.len()
                    && k[..key.len()].eq_ignore_ascii_case(key.as_bytes())
                    && k.get(key.len())
                        .is_none_or(|&b| b == b'*')
            })
    };
    named(
        &c.ty
            .params,
        "name",
    ) || c
        .disposition
        .as_ref()
        .is_some_and(|d| named(&d.params, "filename"))
}

// ---------- RFC 2047 ----------

/// Decode RFC 2047 encoded words (`=?charset?Q|B?text?=`) in a header value.
///
/// Q and B encodings, any charset `mail-parser` knows (UTF-8 and unknown charsets decode as
/// lossy UTF-8), an RFC 2231 language suffix (`=?utf-8*en?…`). Whitespace between adjacent
/// encoded words is dropped, and adjacent words in the same charset are decoded together, so a
/// multi-byte character split across two words survives. Anything that is not a well-formed
/// encoded word is kept as it is. Never panics.
pub fn decode_rfc2047(input: &str) -> String {
    if !input.contains("=?") {
        return input.to_owned();
    }
    let mut out = String::with_capacity(input.len());
    // Bytes of the run of adjacent encoded words being collected, and their charset.
    let mut run: Option<(String, Vec<u8>)> = None;
    let mut rest = input;
    while let Some((start, end, word)) = next_encoded_word(rest) {
        let between = &rest[..start];
        let adjacent = run.is_some()
            && between
                .chars()
                .all(char::is_whitespace);
        if !adjacent {
            flush(&mut out, &mut run);
            out.push_str(between);
        }
        match &mut run {
            Some((charset, bytes)) if *charset == word.charset => bytes.extend(word.bytes),
            _ => {
                flush(&mut out, &mut run);
                run = Some((word.charset, word.bytes));
            }
        }
        rest = &rest[end..];
    }
    flush(&mut out, &mut run);
    out.push_str(rest);
    out
}

struct EncodedWord {
    charset: String,
    bytes: Vec<u8>,
}

fn flush(out: &mut String, run: &mut Option<(String, Vec<u8>)>) {
    if let Some((charset, bytes)) = run.take() {
        out.push_str(&decode_charset(&charset, &bytes));
    }
}

fn decode_charset(charset: &str, bytes: &[u8]) -> String {
    match mail_parser::decoders::charsets::map::charset_decoder(charset.as_bytes()) {
        Some(decode) => decode(bytes),
        None => String::from_utf8_lossy(bytes).into_owned(),
    }
}

/// The first well-formed encoded word in `s`: its byte range and decoded bytes.
fn next_encoded_word(s: &str) -> Option<(usize, usize, EncodedWord)> {
    let mut from = 0;
    while let Some(i) = s[from..].find("=?") {
        let start = from + i;
        if let Some((len, word)) = parse_encoded_word(&s[start..]) {
            return Some((start, start + len, word));
        }
        from = start + 2;
    }
    None
}

/// Parse an encoded word at the start of `s`; returns its length and decoded bytes.
fn parse_encoded_word(s: &str) -> Option<(usize, EncodedWord)> {
    let body = s.strip_prefix("=?")?;
    let (raw_charset, body) = body.split_once('?')?;
    let (encoding, body) = body.split_once('?')?;
    let (text, _) = body.split_once("?=")?;
    // RFC 2231 allows a language after the charset: `utf-8*en`.
    let charset = raw_charset
        .split('*')
        .next()?;
    let valid_charset = !charset.is_empty()
        && charset
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.:+".contains(&b));
    if !valid_charset || text.contains(['\r', '\n']) {
        return None;
    }
    let bytes = match encoding {
        "Q" | "q" => decode_q(text),
        "B" | "b" => decode_b(text)?,
        _ => return None,
    };
    let len = "=?".len() + raw_charset.len() + 1 + encoding.len() + 1 + text.len() + "?=".len();
    Some((
        len,
        EncodedWord {
            charset: charset.to_ascii_lowercase(),
            bytes,
        },
    ))
}

fn decode_q(text: &str) -> Vec<u8> {
    let b = text.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'_' => out.push(b' '),
            b'=' if b
                .get(i + 1)
                .is_some_and(u8::is_ascii_hexdigit)
                && b.get(i + 2)
                    .is_some_and(u8::is_ascii_hexdigit) =>
            {
                let hex = |c: u8| match c {
                    b'0'..=b'9' => c - b'0',
                    _ => (c | 0x20) - b'a' + 10,
                };
                out.push(hex(b[i + 1]) << 4 | hex(b[i + 2]));
                i += 2;
            }
            c => out.push(c),
        }
        i += 1;
    }
    out
}

fn decode_b(text: &str) -> Option<Vec<u8>> {
    const LENIENT: GeneralPurpose = GeneralPurpose::new(
        &alphabet::STANDARD,
        GeneralPurposeConfig::new()
            .with_decode_padding_mode(DecodePaddingMode::Indifferent)
            .with_decode_allow_trailing_bits(true),
    );
    let compact: String = text
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect();
    LENIENT
        .decode(compact)
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    /// A raw `* n FETCH (...)` response: `items`, then the header section as a literal.
    fn fetch(items: &str, header: &str) -> Vec<u8> {
        format!(
            "* 1 FETCH ({items} BODY[HEADER.FIELDS ({HEADER_FIELDS})] {{{}}}\r\n{header})\r\n",
            header.len()
        )
        .into_bytes()
    }

    fn parse(items: &str, header: &str) -> Summary {
        parse_fetch_response(&fetch(items, header)).expect("parses")
    }

    fn headers(lines: &[&str]) -> String {
        let mut h = lines.join("\r\n");
        h.push_str("\r\n\r\n");
        h
    }

    fn addr(name: Option<&str>, email: &str) -> Addr {
        Addr {
            name: name.map(str::to_owned),
            email: email.to_owned(),
        }
    }

    const TEXT_PLAIN: &str =
        r#"BODYSTRUCTURE ("TEXT" "PLAIN" ("CHARSET" "UTF-8") NIL NIL "7BIT" 12 1 NIL NIL NIL NIL)"#;

    fn attachments(bodystructure: &str) -> u16 {
        parse(&format!("UID 1 BODYSTRUCTURE {bodystructure}"), "")
            .envelope
            .attachments
    }

    // ---------- whole responses ----------

    #[test]
    fn gmail_style_response() {
        let items = format!(
            r#"X-GM-THRID 1712345678901234567 X-GM-MSGID 1712345678901234568 X-GM-LABELS (\Inbox \Important "Work Stuff") UID 77 MODSEQ (987654) FLAGS (\Seen $NotPhishing) INTERNALDATE "07-Dec-2026 09:15:00 +0000" RFC822.SIZE 4321 {TEXT_PLAIN}"#
        );
        let h = headers(&[
            "From: =?UTF-8?Q?J=C3=B6rg_M=C3=BCller?= <Joerg.Mueller@Example.DE>",
            "To: me@gmail.com, \"Second, Person\" <Second@Example.com>",
            "Subject: =?UTF-8?B?w4lsw6h2ZSDDoCBQYXJpcw==?=",
            "Date: Mon, 7 Dec 2026 10:14:00 +0100",
            "Message-ID: <CAF123@mail.gmail.com>",
            "In-Reply-To: <parent@example.de>",
            "References: <root@example.de> <parent@example.de>",
        ]);
        let s = parse(&items, &h);
        assert_eq!(s.uid, 77);
        let e = &s.envelope;
        assert_eq!(e.subject, "Élève à Paris");
        assert_eq!(
            e.from,
            vec![addr(Some("Jörg Müller"), "joerg.mueller@example.de")]
        );
        assert_eq!(
            e.to,
            vec![
                addr(None, "me@gmail.com"),
                addr(Some("Second, Person"), "second@example.com")
            ]
        );
        assert_eq!(e.date, Some(1_796_634_840));
        assert_eq!(e.internal_date, 1_796_634_900);
        assert_eq!(e.size, 4321);
        assert_eq!(
            e.message_id
                .as_deref(),
            Some("CAF123@mail.gmail.com")
        );
        assert_eq!(
            e.in_reply_to
                .as_deref(),
            Some("parent@example.de")
        );
        assert_eq!(e.references, ["root@example.de", "parent@example.de"]);
        assert_eq!(e.attachments, 0);
        assert_eq!(
            e.gmail,
            Some(GmailIds {
                msg_id: 1_712_345_678_901_234_568,
                thread_id: 1_712_345_678_901_234_567,
            })
        );
        assert_eq!(
            s.flags
                .flags,
            ["\\Seen", "$NotPhishing"]
        );
        assert_eq!(
            s.flags
                .modseq,
            Some(987_654)
        );
        assert_eq!(
            s.flags
                .gmail_labels,
            ["\\Inbox", "\\Important", "Work Stuff"]
        );
    }

    #[test]
    fn icloud_style_response() {
        // iCloud: no Gmail items, MODSEQ with CONDSTORE, lower-case system flags from some
        // proxies, Apple Mail's multipart/mixed with an inline photo.
        let items = r#"UID 16720 FLAGS (\seen \Flagged) MODSEQ (1234) RFC822.SIZE 98765 INTERNALDATE " 3-Nov-2026 18:02:11 -0800" BODYSTRUCTURE (("TEXT" "PLAIN" ("CHARSET" "us-ascii") NIL NIL "7BIT" 20 2 NIL NIL NIL NIL)("IMAGE" "JPEG" ("NAME" "IMG_0042.jpeg" "X-UNIX-MODE" "0644") NIL NIL "BASE64" 90000 NIL ("INLINE" ("FILENAME" "IMG_0042.jpeg")) NIL NIL)("TEXT" "PLAIN" ("CHARSET" "us-ascii") NIL NIL "7BIT" 4 1 NIL NIL NIL NIL) "MIXED" ("BOUNDARY" "Apple-Mail=_ABC") NIL NIL NIL)"#;
        let h = headers(&[
            "From: \"Ana\" <Ana@iCloud.com>",
            "To: =?utf-8?Q?Ren=C3=A9?= <rene@me.com>",
            "Subject: Photo",
            "Date: Tue, 3 Nov 2026 18:02:00 -0800",
            "Message-Id: <5E1D-ABCD@icloud.com>",
        ]);
        let s = parse(items, &h);
        assert_eq!(s.uid, 16720);
        assert_eq!(
            s.flags
                .flags,
            ["\\Seen", "\\Flagged"]
        );
        assert!(
            s.flags
                .has("\\seen")
        );
        assert_eq!(
            s.flags
                .modseq,
            Some(1234)
        );
        assert!(
            s.flags
                .gmail_labels
                .is_empty()
        );
        let e = &s.envelope;
        assert_eq!(e.gmail, None);
        assert_eq!(e.attachments, 1);
        assert_eq!(e.from, vec![addr(Some("Ana"), "ana@icloud.com")]);
        assert_eq!(e.to, vec![addr(Some("René"), "rene@me.com")]);
        assert_eq!(e.internal_date, 1_793_757_731);
        assert_eq!(
            e.message_id
                .as_deref(),
            Some("5E1D-ABCD@icloud.com")
        );
        assert_eq!(e.references, Vec::<String>::new());
    }

    #[test]
    fn envelope_used_when_there_is_no_header_section() {
        let raw = concat!(
            r#"* 3 FETCH (UID 9 FLAGS () RFC822.SIZE 10 ENVELOPE ("Mon, 7 Dec 2026 10:00:00 +0100" "=?ISO-8859-1?Q?Caf=E9?= =?UTF-8?B?4pyT?=" "#,
            r#"(("=?ISO-8859-1?Q?Andr=E9?=" NIL "Andre" "Example.COM")) NIL NIL "#,
            r#"((NIL NIL "team" NIL)("Bob" NIL "bob" "b.org")(NIL NIL NIL NIL)("Carol" NIL "carol" "c.org")) "#,
            r#"NIL NIL "<a@b> <c@d>" "<id-1@example.com>"))"#,
            "\r\n"
        );
        let s = parse_fetch_response(raw.as_bytes()).unwrap();
        let e = &s.envelope;
        assert_eq!(e.subject, "Café✓");
        assert_eq!(e.from, vec![addr(Some("André"), "andre@example.com")]);
        assert_eq!(
            e.to,
            vec![
                addr(Some("Bob"), "bob@b.org"),
                addr(Some("Carol"), "carol@c.org")
            ]
        );
        assert_eq!(e.date, Some(1_796_634_000));
        assert_eq!(
            e.in_reply_to
                .as_deref(),
            Some("a@b")
        );
        assert_eq!(
            e.message_id
                .as_deref(),
            Some("id-1@example.com")
        );
        assert_eq!(e.size, 10);
    }

    #[test]
    fn missing_fields_default() {
        let s = parse("UID 5", &headers(&["Subject: only a subject"]));
        let e = &s.envelope;
        assert_eq!(e.subject, "only a subject");
        assert_eq!(e.date, None);
        assert_eq!(e.internal_date, 0);
        assert_eq!(e.best_date(), None);
        assert_eq!(e.size, 0);
        assert!(
            e.from
                .is_empty()
                && e.to
                    .is_empty()
        );
        assert_eq!(e.message_id, None);
        assert_eq!(e.attachments, 0);
        assert_eq!(s.flags, FlagState::default());
    }

    #[test]
    fn empty_header_section_defaults() {
        let s = parse(r#"UID 5 INTERNALDATE "01-Jan-2026 00:00:00 +0000""#, "");
        assert_eq!(
            s.envelope
                .subject,
            ""
        );
        assert_eq!(
            s.envelope
                .best_date(),
            Some(1_767_225_600)
        );
    }

    #[test]
    fn missing_uid_is_an_error() {
        let err = parse_fetch_response(&fetch("FLAGS (\\Seen)", "Subject: x\r\n\r\n")).unwrap_err();
        assert!(
            err.to_string()
                .contains("UID")
        );
    }

    #[test]
    fn corrupt_responses_are_errors() {
        for raw in [
            &b""[..],
            b"garbage\r\n",
            b"* 1 FETCH (UID",
            b"* 1 FETCH (UID 1 BODY[HEADER] {50}\r\nshort)\r\n",
            b"* OK still here\r\n",
            b"a1 OK done\r\n",
        ] {
            assert!(parse_fetch_response(raw).is_err(), "{raw:?}");
        }
    }

    #[test]
    fn malformed_values_fall_back_to_defaults() {
        let s = parse(
            r#"UID 6 INTERNALDATE "yesterday-ish""#,
            &headers(&[
                "Date: not a date at all",
                "From: <>",
                "To: undisclosed-recipients:;",
                "Message-ID: <>",
                "Subject: =?utf-8?b?!!!not base64?=",
            ]),
        );
        let e = &s.envelope;
        assert_eq!(e.internal_date, 0);
        assert_eq!(e.date, None);
        assert!(
            e.from
                .is_empty()
        );
        assert!(e.to.is_empty());
        assert_eq!(e.message_id, None);
        assert_eq!(e.subject, "=?utf-8?b?!!!not base64?=");
    }

    #[test]
    fn non_utf8_header_bytes_do_not_panic() {
        let header = b"Subject: \xff\xfe\xfd caf\xe9\r\n\r\n";
        let mut raw =
            format!("* 1 FETCH (UID 1 BODY[HEADER] {{{}}}\r\n", header.len()).into_bytes();
        raw.extend_from_slice(header);
        raw.extend_from_slice(b")\r\n");
        let s = parse_fetch_response(&raw).unwrap();
        assert!(
            s.envelope
                .subject
                .contains("caf")
        );
    }

    #[test]
    fn every_truncation_of_a_response_is_handled() {
        let full = fetch(
            &format!(r#"UID 3 FLAGS (\Seen) RFC822.SIZE 9 {TEXT_PLAIN}"#),
            &headers(&["Subject: =?UTF-8?Q?caf=C3=A9?=", "From: a@b.c"]),
        );
        assert!(parse_fetch_response(&full).is_ok());
        for n in 0..full.len() {
            let _ = parse_fetch_response(&full[..n]);
        }
    }

    #[test]
    fn is_summary_tells_flag_updates_apart() {
        let summary = fetch("UID 1", "Subject: x\r\n\r\n");
        let update = b"* 1 FETCH (UID 1 FLAGS (\\Seen))\r\n";
        let attrs = |raw: &[u8]| match Response::parse(raw)
            .unwrap()
            .1
        {
            Response::Fetch(_, a) => is_summary(&a),
            _ => unreachable!(),
        };
        assert!(attrs(&summary));
        assert!(!attrs(update));
    }

    #[test]
    fn summary_query_follows_capabilities() {
        let plain = summary_query(false, false);
        assert!(plain.starts_with("(UID FLAGS RFC822.SIZE INTERNALDATE BODYSTRUCTURE BODY.PEEK["));
        assert!(!plain.contains("MODSEQ") && !plain.contains("X-GM"));
        assert!(plain.contains("REFERENCES)])"));
        assert!(summary_query(false, true).contains(" MODSEQ "));
        let gmail = summary_query(true, true);
        assert!(gmail.contains(" X-GM-MSGID X-GM-THRID X-GM-LABELS "));
    }

    #[test]
    fn internal_dates() {
        assert_eq!(
            parse_internal_date("17-Jul-1996 02:44:25 -0700"),
            Some(837_596_665)
        );
        assert_eq!(
            parse_internal_date(" 7-Jul-1996 02:44:25 +0000"),
            Some(836_707_465)
        );
        assert_eq!(
            parse_internal_date("7-Jul-1996 02:44:25 +0000"),
            Some(836_707_465)
        );
        assert_eq!(parse_internal_date("32-Jul-1996 02:44:25 +0000"), None);
        assert_eq!(parse_internal_date(""), None);
    }

    #[test]
    fn envelope_and_flags_serialize() {
        let s = parse(
            r#"UID 1 X-GM-MSGID 18446744073709551615 X-GM-THRID 1 FLAGS (\Seen)"#,
            &headers(&["From: A <a@b.c>", "Subject: Grüße"]),
        );
        let json = serde_json::to_string(&s.envelope).unwrap();
        let back: Envelope = serde_json::from_str(&json).unwrap();
        assert_eq!(back, s.envelope);
        let json = serde_json::to_string(&s.flags).unwrap();
        assert_eq!(serde_json::from_str::<FlagState>(&json).unwrap(), s.flags);
    }

    // ---------- addresses ----------

    #[test]
    fn addresses_compare_lower_case() {
        let s = parse(
            "UID 1",
            &headers(&[
                "From: \"=?utf-8?q?Ren=C3=A9?=\" <Rene@Example.COM>",
                "Cc: a@X.org, Group: B@y.org, c@Z.org;",
                "Bcc: <Hidden@Example.com>",
                "Reply-To: List <LIST@lists.example.com>",
            ]),
        );
        let e = &s.envelope;
        assert_eq!(e.from, vec![addr(Some("René"), "rene@example.com")]);
        assert_eq!(
            e.cc,
            vec![
                addr(None, "a@x.org"),
                addr(None, "b@y.org"),
                addr(None, "c@z.org")
            ]
        );
        assert_eq!(e.bcc, vec![addr(None, "hidden@example.com")]);
        assert_eq!(
            e.reply_to,
            vec![addr(Some("List"), "list@lists.example.com")]
        );
        assert_eq!(
            Addr::new(Some("Ren\u{e9}"), "RENE@example.com"),
            Addr::new(Some("René"), "rene@EXAMPLE.com")
        );
    }

    #[test]
    fn addr_display() {
        assert_eq!(
            addr(Some("Say \"hi\""), "a@b.c").to_string(),
            "\"Say hi\" <a@b.c>"
        );
        assert_eq!(addr(None, "a@b.c").to_string(), "a@b.c");
        assert_eq!(
            Addr::new(Some("  "), " <A@B.C> "),
            Some(addr(None, "a@b.c"))
        );
        assert_eq!(Addr::new(Some("x"), "  "), None);
    }

    // ---------- encoded subjects ----------

    fn subject(raw: &str) -> String {
        parse("UID 1", &headers(&[&format!("Subject: {raw}")]))
            .envelope
            .subject
    }

    #[test]
    fn subjects_in_several_charsets() {
        assert_eq!(
            subject("=?UTF-8?B?w4lsw6h2ZSDDoCBQYXJpcw==?="),
            "Élève à Paris"
        );
        assert_eq!(subject("=?utf-8?q?R=C3=A9union_demain?="), "Réunion demain");
        assert_eq!(subject("=?ISO-8859-1?Q?Caf=E9_cr=E8me?="), "Café crème");
        assert_eq!(subject("=?iso-8859-1?b?Q2Fm6Q==?="), "Café");
        assert_eq!(
            subject("=?windows-1252?Q?=93quoted=94_=80100?="),
            "\u{201c}quoted\u{201d} €100"
        );
        assert_eq!(subject("=?ISO-8859-15?Q?=A4uro?="), "€uro");
        assert_eq!(subject("plain ASCII"), "plain ASCII");
        assert_eq!(
            subject("raw UTF-8 straight from Gmail ✓"),
            "raw UTF-8 straight from Gmail ✓"
        );
    }

    #[test]
    fn adjacent_and_mixed_encoded_words() {
        assert_eq!(
            subject("=?UTF-8?Q?Hello?= =?UTF-8?Q?_World?="),
            "Hello World"
        );
        assert_eq!(subject("=?ISO-8859-1?Q?Caf=E9?= =?UTF-8?B?4pyT?="), "Café✓");
        assert_eq!(
            subject("Re: =?utf-8?q?R=C3=A9union?= tomorrow"),
            "Re: Réunion tomorrow"
        );
        assert_eq!(
            subject("=?UTF-8?B?w4lsw6h2ZQ==?=\r\n =?UTF-8?B?IMOgIFBhcmlz?="),
            "Élève à Paris"
        );
        assert_eq!(subject("=?UTF-8?Q?caf=C3?=\r\n =?UTF-8?Q?=A9?="), "café");
        assert_eq!(subject("  folded\r\n  subject  "), "folded  subject");
    }

    // ---------- the decoder on its own ----------

    #[test]
    fn decoder_joins_bytes_split_across_words() {
        assert_eq!(decode_rfc2047("=?UTF-8?Q?caf=C3?= =?UTF-8?Q?=A9?="), "café");
        assert_eq!(decode_rfc2047("=?UTF-8?B?w4k=?==?UTF-8?B?bA==?="), "Él");
    }

    #[test]
    fn decoder_keeps_malformed_words() {
        for s in [
            "=?utf-8?q?unterminated",
            "=?utf-8?x?unknown encoding?=",
            "=??q?no charset?=",
            "=?utf-8?b?!!!?=",
            "=?bad charset?q?x?=",
            "=?utf-8?q?line\r\nbreak?=",
            "=?",
            "?=",
            "=?=?=?",
        ] {
            assert_eq!(decode_rfc2047(s), s);
        }
    }

    #[test]
    fn decoder_details() {
        assert_eq!(decode_rfc2047("=?utf-8*en?q?hi?="), "hi");
        assert_eq!(decode_rfc2047("=?utf-8?q?a=ZZb=?="), "a=ZZb=");
        assert_eq!(decode_rfc2047("=?utf-8?b?aGk?="), "hi");
        assert_eq!(decode_rfc2047("=?x-unknown?q?caf=C3=A9?="), "café");
        assert_eq!(decode_rfc2047("a =?utf-8?q?b?= c =?utf-8?q?d?="), "a b c d");
        assert_eq!(decode_rfc2047("=?utf-8?q?a?=  b"), "a  b");
        assert_eq!(decode_rfc2047("=?utf-8?q?=FF?="), "\u{fffd}");
    }

    // ---------- attachments ----------

    #[test]
    fn single_text_part_has_no_attachments() {
        assert_eq!(
            attachments(
                r#"("TEXT" "PLAIN" ("CHARSET" "UTF-8") NIL NIL "7BIT" 12 1 NIL NIL NIL NIL)"#
            ),
            0
        );
    }

    #[test]
    fn nested_multipart_attachments() {
        // mixed( alternative(plain, related(html, inline cid image)), pdf, docx without
        // disposition but with a name, an untitled zip )
        let bs = concat!(
            r#"((("TEXT" "PLAIN" ("CHARSET" "UTF-8") NIL NIL "QUOTED-PRINTABLE" 100 4 NIL NIL NIL NIL)"#,
            r#"(("TEXT" "HTML" ("CHARSET" "UTF-8") NIL NIL "QUOTED-PRINTABLE" 400 10 NIL NIL NIL NIL)"#,
            r#"("IMAGE" "PNG" ("NAME" "image001.png") "<image001@01D>" NIL "BASE64" 5000 NIL ("INLINE" ("FILENAME" "image001.png")) NIL NIL)"#,
            r#" "RELATED" ("BOUNDARY" "r") NIL NIL NIL)"#,
            r#" "ALTERNATIVE" ("BOUNDARY" "a") NIL NIL NIL)"#,
            r#"("APPLICATION" "PDF" ("NAME" "report.pdf") NIL NIL "BASE64" 1000 NIL ("ATTACHMENT" ("FILENAME" "report.pdf")) NIL NIL)"#,
            r#"("APPLICATION" "VND.OPENXMLFORMATS-OFFICEDOCUMENT.WORDPROCESSINGML.DOCUMENT" ("NAME" "notes.docx") NIL NIL "BASE64" 800 NIL NIL NIL NIL)"#,
            r#"("APPLICATION" "ZIP" NIL NIL NIL "BASE64" 300 NIL NIL NIL NIL)"#,
            r#" "MIXED" ("BOUNDARY" "m") NIL NIL NIL)"#,
        );
        // The PDF, the named .docx and the untitled zip; not the image the HTML refers to.
        assert_eq!(attachments(bs), 3);
    }

    #[test]
    fn rfc2231_file_names_count() {
        let bs = concat!(
            r#"(("TEXT" "PLAIN" ("CHARSET" "UTF-8") NIL NIL "7BIT" 1 1 NIL NIL NIL NIL)"#,
            r#"("TEXT" "PLAIN" ("CHARSET" "UTF-8") NIL NIL "7BIT" 1 1 NIL ("INLINE" ("FILENAME*" "utf-8''notes%C3%A9.txt")) NIL NIL)"#,
            r#"("TEXT" "CSV" ("NAME*0" "data" "NAME*1" ".csv") NIL NIL "7BIT" 1 1 NIL NIL NIL NIL)"#,
            r#"("TEXT" "PLAIN" ("NAé" "x" "namé" "y" "nam" "z") NIL NIL "7BIT" 1 1 NIL NIL NIL NIL)"#,
            r#" "MIXED" ("BOUNDARY" "m") NIL NIL NIL)"#,
        );
        assert_eq!(attachments(bs), 2);
    }

    #[test]
    fn attached_message_counts_once() {
        let inner = concat!(
            r#"(("TEXT" "PLAIN" NIL NIL NIL "7BIT" 1 1 NIL NIL NIL NIL)"#,
            r#"("APPLICATION" "PDF" ("NAME" "inner.pdf") NIL NIL "BASE64" 10 NIL ("ATTACHMENT" NIL) NIL NIL)"#,
            r#" "MIXED" ("BOUNDARY" "i") NIL NIL NIL)"#,
        );
        let bs = format!(
            r#"(("TEXT" "PLAIN" NIL NIL NIL "7BIT" 1 1 NIL NIL NIL NIL)("MESSAGE" "RFC822" NIL NIL NIL "7BIT" 300 ("Mon, 7 Dec 2026 10:00:00 +0000" "fwd" NIL NIL NIL NIL NIL NIL NIL NIL) {inner} 12 NIL ("ATTACHMENT" NIL) NIL NIL) "MIXED" ("BOUNDARY" "m") NIL NIL NIL)"#
        );
        assert_eq!(attachments(&bs), 1);
    }

    #[test]
    fn signatures_do_not_count() {
        let bs = concat!(
            r#"(("TEXT" "PLAIN" NIL NIL NIL "7BIT" 1 1 NIL NIL NIL NIL)"#,
            r#"("APPLICATION" "PKCS7-SIGNATURE" ("NAME" "smime.p7s") NIL NIL "BASE64" 10 NIL ("ATTACHMENT" ("FILENAME" "smime.p7s")) NIL NIL)"#,
            r#" "SIGNED" ("PROTOCOL" "application/pkcs7-signature") NIL NIL NIL)"#,
        );
        assert_eq!(attachments(bs), 0);
        let pgp = concat!(
            r#"(("TEXT" "PLAIN" NIL NIL NIL "7BIT" 1 1 NIL NIL NIL NIL)"#,
            r#"("APPLICATION" "PGP-SIGNATURE" ("NAME" "signature.asc") NIL NIL "7BIT" 10 NIL NIL NIL NIL)"#,
            r#" "SIGNED" NIL NIL NIL NIL)"#,
        );
        assert_eq!(attachments(pgp), 0);
    }

    #[test]
    fn deeply_nested_part_counts() {
        // 30 levels parse even on a debug build's 2 MB test stack; imap-proto's recursive
        // parser is what limits depth (around 60 levels in debug, 300 in release).
        let leaf = r#"("APPLICATION" "PDF" ("NAME" "x.pdf") NIL NIL "BASE64" 1 NIL NIL NIL NIL)"#;
        let mut bs = leaf.to_owned();
        for _ in 0..30 {
            bs = format!(r#"({bs} "MIXED" NIL NIL NIL NIL)"#);
        }
        assert_eq!(attachments(&bs), 1);
    }

    #[test]
    fn counting_stops_at_max_depth() {
        let common = |ty: &'static str, subtype: &'static str| BodyContentCommon {
            ty: imap_proto::ContentType {
                ty: ty.into(),
                subtype: subtype.into(),
                params: None,
            },
            disposition: None,
            language: None,
            location: None,
        };
        let nested = |depth: usize| {
            let mut b = BodyStructure::Basic {
                common: common("APPLICATION", "PDF"),
                other: imap_proto::BodyContentSinglePart {
                    id: None,
                    md5: None,
                    description: None,
                    transfer_encoding: imap_proto::ContentEncoding::Base64,
                    octets: 1,
                },
                extension: None,
            };
            for _ in 0..depth {
                b = BodyStructure::Multipart {
                    common: common("MULTIPART", "MIXED"),
                    bodies: vec![b],
                    extension: None,
                };
            }
            b
        };
        assert_eq!(count_attachments(&nested(MAX_DEPTH)), 1);
        assert_eq!(count_attachments(&nested(MAX_DEPTH + 1)), 0);
    }

    // ---------- properties ----------

    fn q_encode(bytes: &[u8]) -> String {
        bytes
            .iter()
            .map(|b| format!("={b:02X}"))
            .collect()
    }

    proptest! {
        #[test]
        fn decoder_never_panics(s in any::<String>()) {
            let _ = decode_rfc2047(&s);
        }

        #[test]
        fn decoder_never_panics_on_word_like_input(
            s in r"(=\?[a-zA-Z0-9*-]{0,12}\?[qQbBx]?\?[ -~]{0,20}\?=|=\?|\?=|[ \r\n]|[a-zé€]{1,3})*"
        ) {
            let _ = decode_rfc2047(&s);
        }

        #[test]
        fn text_without_encoded_words_is_unchanged(s in any::<String>()) {
            prop_assume!(!s.contains("=?"));
            prop_assert_eq!(decode_rfc2047(&s), s);
        }

        #[test]
        fn split_words_round_trip(s in any::<String>(), cuts in proptest::collection::vec(any::<usize>(), 0..4)) {
            prop_assume!(!s.is_empty());
            let bytes = s.as_bytes();
            let mut points: Vec<usize> = cuts.iter().map(|c| c % bytes.len()).collect();
            points.extend([0, bytes.len()]);
            points.sort_unstable();
            points.dedup();
            let words: Vec<String> = points
                .windows(2)
                .map(|w| format!("=?UTF-8?Q?{}?=", q_encode(&bytes[w[0]..w[1]])))
                .collect();
            prop_assert_eq!(decode_rfc2047(&words.join("\r\n ")), s);
        }

        #[test]
        fn parse_fetch_response_never_panics(raw in proptest::collection::vec(any::<u8>(), 0..300)) {
            let _ = parse_fetch_response(&raw);
        }

        #[test]
        fn headers_never_panic(header in r"([A-Za-z-]{1,12}: [ -~\u{80}-\u{10FFFF}]{0,60}\r\n){0,8}\r\n") {
            let _ = parse_fetch_response(&fetch("UID 1", &header));
        }
    }
}

#[cfg(test)]
mod stack_tests {
    /// A BODYSTRUCTURE nested `depth` levels deep, as a hostile message could produce.
    fn nested(depth: usize) -> Vec<u8> {
        let mut bs = String::from("(\"TEXT\" \"PLAIN\" NIL NIL NIL \"7BIT\" 1 1)");
        for _ in 0..depth {
            bs = format!("({bs} \"MIXED\")");
        }
        format!("* 1 FETCH (UID 1 BODYSTRUCTURE {bs})\r\n").into_bytes()
    }

    /// Far deeper than any server allows (Dovecot caps MIME nesting at 100) still parses on a
    /// thread with the recommended stack, even in a debug build, where frames are largest.
    #[test]
    fn deep_nesting_fits_the_recommended_stack() {
        let summary = std::thread::Builder::new()
            .stack_size(crate::RECOMMENDED_STACK_SIZE)
            .spawn(|| super::parse_fetch_response(&nested(1000)))
            .unwrap()
            .join()
            .expect("no stack overflow")
            .unwrap();
        assert_eq!(summary.uid, 1);
    }
}
