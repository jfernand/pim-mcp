use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use super::*;
use crate::filters::{PutOutcome, put_checked};

// ---------- parser ----------

fn line(s: &str) -> Vec<Token> {
    let (toks, used) = parse_line(s.as_bytes())
        .unwrap()
        .expect("a whole line");
    assert_eq!(used, s.len(), "{s:?}");
    toks
}

fn st(s: &str) -> Token {
    Token::Str(s.into())
}

fn atom(s: &str) -> Token {
    Token::Atom(s.into())
}

#[test]
fn quoted_strings_are_unescaped() {
    assert_eq!(
        line("\"a\\\"b\\\\c\" \"\"\r\n"),
        vec![st("a\"b\\c"), st("")]
    );
}

#[test]
fn literals_of_both_kinds_are_read_by_byte_count() {
    assert_eq!(line("{5}\r\nhello \"x\"\r\n"), vec![st("hello"), st("x")]);
    assert_eq!(line("{4+}\r\na\r\nb\r\n"), vec![st("a\r\nb")]);
    // "ñ✓" is 2 characters, 5 bytes.
    assert_eq!(line("{5}\r\nñ✓ ACTIVE\r\n"), vec![st("ñ✓"), atom("ACTIVE")]);
    assert_eq!(line("{0}\r\n\r\n"), vec![st("")]);
}

#[test]
fn every_prefix_of_a_line_is_incomplete() {
    let full = "\"script\" ACTIVE\r\nNO (TAG \"t\") {12}\r\nline1\r\nline2\r\n";
    let first = "\"script\" ACTIVE\r\n".len();
    for cut in 0..first {
        assert_eq!(
            parse_line(&full.as_bytes()[..cut]).unwrap(),
            None,
            "cut {cut}"
        );
    }
    let rest = &full.as_bytes()[first..];
    for cut in 0..rest.len() {
        assert_eq!(parse_line(&rest[..cut]).unwrap(), None, "cut {cut}");
    }
    let (toks, used) = parse_line(rest)
        .unwrap()
        .unwrap();
    assert_eq!(used, rest.len());
    assert_eq!(
        toks,
        vec![
            atom("NO"),
            Token::Open,
            atom("TAG"),
            st("t"),
            Token::Close,
            st("line1\r\nline2")
        ]
    );
}

#[test]
fn malformed_input_is_an_error() {
    // A line break inside a quoted string is kept (see parse_line), not an error.
    assert_eq!(
        parse_line(b"\"a\rb\"\r\n")
            .unwrap()
            .map(|(t, _)| t),
        Some(vec![Token::Str("a\rb".into())])
    );
    assert!(parse_line(b"OK\rX").is_err());
    assert!(parse_line(b"{x}\r\n").is_err());
    assert!(parse_line(b"{3}X").is_err());
    assert!(parse_line(b"\"\xff\"\r\n").is_err());
    assert!(parse_line(b"{99999999999}\r\n").is_err());
}

#[test]
fn bare_words_after_a_status_are_its_text() {
    let (s, code, text) = status_line(&line("OK Authentication successful\r\n"))
        .unwrap()
        .unwrap();
    assert_eq!(s, Status::Ok);
    assert_eq!(code, None);
    assert_eq!(text.as_deref(), Some("Authentication successful"));
}

#[test]
fn status_lines_carry_code_and_text() {
    let (s, code, text) = status_line(&line("OK (WARNINGS) \"line 2: unused\"\r\n"))
        .unwrap()
        .unwrap();
    assert_eq!(s, Status::Ok);
    assert!(
        code.unwrap()
            .is("warnings")
    );
    assert_eq!(text.as_deref(), Some("line 2: unused"));

    let (s, code, text) = status_line(&line("no (quota/maxsize) {8}\r\ntoo big!\r\n"))
        .unwrap()
        .unwrap();
    assert_eq!(s, Status::No);
    assert_eq!(
        code.unwrap()
            .name,
        "QUOTA/MAXSIZE"
    );
    assert_eq!(text.as_deref(), Some("too big!"));

    let (_, code, text) = status_line(&line("NO (TAG \"a1\") \"x\"\r\n"))
        .unwrap()
        .unwrap();
    assert_eq!(
        code.unwrap()
            .args,
        vec![st("a1")]
    );
    assert_eq!(text.as_deref(), Some("x"));

    assert_eq!(
        status_line(&line("BYE\r\n")).unwrap(),
        Some((Status::Bye, None, None))
    );
    assert_eq!(
        status_line(&line("OK \"done\"\r\n")).unwrap(),
        Some((Status::Ok, None, Some("done".into())))
    );
    // A script called "OK" is data, not a status.
    assert_eq!(status_line(&line("\"OK\" ACTIVE\r\n")).unwrap(), None);
    assert!(status_line(&line("OK (WARNINGS\r\n")).is_err());
    assert_eq!(
        status_line(&line("OK \"a\" \"b\"\r\n")).unwrap(),
        Some((Status::Ok, None, Some("a b".into())))
    );
    // A multi-line message in a quoted string, as Purelymail sends for an invalid script.
    assert_eq!(
        status_line(&line("NO \"line 1: error\r\nexpected '}'\"\r\n")).unwrap(),
        Some((
            Status::No,
            None,
            Some("line 1: error\r\nexpected '}'".into())
        ))
    );
}

#[test]
fn refusals_show_the_server_text_verbatim() {
    let r = Response {
        data: vec![],
        status: Status::No,
        code: Some(Code {
            name: "NONEXISTENT".into(),
            args: vec![],
        }),
        text: Some("There is no script by that name".into()),
    };
    let e = r
        .ok("GETSCRIPT")
        .unwrap_err();
    assert_eq!(
        e.to_string(),
        "the ManageSieve server answered GETSCRIPT with NO (NONEXISTENT): There is no script by that name"
    );
}

#[test]
fn purelymail_capabilities_parse() {
    let greeting = "\"IMPLEMENTATION\" \"Apache ManageSieve v1.0\"\r\n\
        \"STARTTLS\"\r\n\
        \"SIEVE\" \"body envelope reject fileinto vacation comparator-i;ascii-numeric variables subaddress imap4flags mailbox copy vacation-seconds spamtest relational date\"\r\n\
        \"VERSION\" \"1.0\"\r\n\
        \"SASL\" \"PLAIN\"\r\n";
    let mut lines = vec![];
    let mut buf = greeting.as_bytes();
    while let Some((toks, used)) = parse_line(buf).unwrap() {
        lines.push(toks);
        buf = &buf[used..];
    }
    let c = Capabilities::parse(&lines).unwrap();
    assert!(c.starttls);
    assert!(c.is_rfc5804());
    assert_eq!(c.sasl, vec!["PLAIN"]);
    assert_eq!(
        c.implementation
            .as_deref(),
        Some("Apache ManageSieve v1.0")
    );
    assert_eq!(
        c.sieve_extensions
            .len(),
        15
    );
    assert!(
        c.sieve_extensions
            .contains(&"vacation".to_owned())
    );
}

#[test]
fn strings_are_quoted_or_sent_as_literals() {
    let mut cmd = vec![];
    push_string(&mut cmd, "a \"b\" \\");
    assert_eq!(cmd, b"\"a \\\"b\\\" \\\\\"");
    let mut cmd = vec![];
    push_string(&mut cmd, "two\r\nlines");
    assert_eq!(cmd, b"{10+}\r\ntwo\r\nlines");
    let mut cmd = vec![];
    push_literal(&mut cmd, "ñ");
    assert_eq!(cmd, "{2+}\r\nñ".as_bytes());
}

// ---------- fake server ----------

#[derive(Clone, Copy)]
struct Options {
    starttls: bool,
    version: bool,
    bye_on_list: bool,
}

const RFC5804: Options = Options {
    starttls: false,
    version: true,
    bye_on_list: false,
};

#[derive(Default)]
struct State {
    scripts: BTreeMap<String, String>,
    active: Option<String>,
    /// Every command line received, raw.
    received: Vec<String>,
}

type Shared = Arc<Mutex<State>>;

/// A one-connection ManageSieve server on 127.0.0.1, without TLS. User "me", password
/// "secret". Scripts containing "syntax error" are invalid; scripts containing "redirect"
/// get a warning.
async fn spawn(opts: Options) -> (SocketAddr, Shared, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap();
    let addr = listener
        .local_addr()
        .unwrap();
    let state = Shared::default();
    let s = state.clone();
    let task = tokio::spawn(async move {
        let (tcp, _) = listener
            .accept()
            .await
            .unwrap();
        let _ = serve(Conn::new(Box::new(tcp)), opts, s).await;
    });
    (addr, state, task)
}

fn q(s: &str) -> String {
    let mut out = vec![];
    push_string(&mut out, s);
    String::from_utf8(out).unwrap()
}

fn validate(script: &str) -> std::result::Result<Option<&'static str>, &'static str> {
    if script.contains("syntax error") {
        Err("NO \"line 1: error: unknown command 'syntax'.\"\r\n")
    } else if script.contains("redirect") {
        Ok(Some(
            "OK (WARNINGS) \"line 1: warning: redirect to an unverified address.\"\r\n",
        ))
    } else {
        Ok(None)
    }
}

async fn serve(mut conn: Conn, opts: Options, state: Shared) -> Result<()> {
    let mut greeting = String::from(
        "\"IMPLEMENTATION\" \"Fake ManageSieve\"\r\n\"SIEVE\" \"fileinto vacation\"\r\n\"SASL\" \"PLAIN\"\r\n",
    );
    if opts.starttls {
        greeting.push_str("\"STARTTLS\"\r\n");
    }
    if opts.version {
        greeting.push_str("\"VERSION\" \"1.0\"\r\n");
    }
    greeting.push_str("OK \"ready\"\r\n");
    conn.write(greeting.as_bytes())
        .await?;
    loop {
        let (toks, raw) = conn
            .read_raw_line()
            .await?;
        state
            .lock()
            .unwrap()
            .received
            .push(String::from_utf8_lossy(&raw).into_owned());
        let Some(Token::Atom(verb)) = toks.first() else {
            conn.write(b"NO \"expected a command\"\r\n")
                .await?;
            continue;
        };
        let args: Vec<&str> = toks[1..]
            .iter()
            .map(|t| match t {
                Token::Str(s) => s.as_str(),
                _ => "",
            })
            .collect();
        let reply = {
            let mut st = state
                .lock()
                .unwrap();
            match (verb.as_str(), args.as_slice()) {
                ("AUTHENTICATE", ["PLAIN", initial]) => {
                    let ok = base64::engine::general_purpose::STANDARD
                        .decode(initial)
                        .is_ok_and(|d| d == b"\0me\0secret");
                    if ok {
                        "OK\r\n".to_owned()
                    } else {
                        "NO \"Authentication failed.\"\r\n".to_owned()
                    }
                }
                ("LISTSCRIPTS", []) if opts.bye_on_list => {
                    "BYE (TRYLATER) \"Server shutting down.\"\r\n".to_owned()
                }
                ("LISTSCRIPTS", []) => {
                    let mut out = String::new();
                    for (i, name) in st
                        .scripts
                        .keys()
                        .enumerate()
                    {
                        // The first name as a literal, the others quoted.
                        if i == 0 {
                            out.push_str(&format!("{{{}}}\r\n{name}", name.len()));
                        } else {
                            out.push_str(&q(name));
                        }
                        if st
                            .active
                            .as_deref()
                            == Some(name)
                        {
                            out.push_str(" ACTIVE");
                        }
                        out.push_str("\r\n");
                    }
                    out + "OK \"Listscripts completed.\"\r\n"
                }
                ("GETSCRIPT", [name]) => match st
                    .scripts
                    .get(*name)
                {
                    Some(s) => format!("{{{}}}\r\n{s}\r\nOK \"Getscript completed.\"\r\n", s.len()),
                    None => "NO (NONEXISTENT) \"There is no script by that name.\"\r\n".to_owned(),
                },
                ("CHECKSCRIPT", [script]) if opts.version => match validate(script) {
                    Err(no) => no.to_owned(),
                    Ok(w) => w
                        .unwrap_or("OK\r\n")
                        .to_owned(),
                },
                ("PUTSCRIPT", [name, script]) => match validate(script) {
                    Err(no) => no.to_owned(),
                    Ok(w) => {
                        st.scripts
                            .insert((*name).to_owned(), (*script).to_owned());
                        w.unwrap_or("OK \"Putscript completed.\"\r\n")
                            .to_owned()
                    }
                },
                ("SETACTIVE", [""]) => {
                    st.active = None;
                    "OK\r\n".to_owned()
                }
                ("SETACTIVE", [name])
                    if st
                        .scripts
                        .contains_key(*name) =>
                {
                    st.active = Some((*name).to_owned());
                    "OK\r\n".to_owned()
                }
                ("DELETESCRIPT", [name])
                    if st
                        .active
                        .as_deref()
                        == Some(*name) =>
                {
                    "NO (ACTIVE) \"You may not delete an active script.\"\r\n".to_owned()
                }
                ("DELETESCRIPT", [name])
                    if st
                        .scripts
                        .remove(*name)
                        .is_some() =>
                {
                    "OK\r\n".to_owned()
                }
                ("RENAMESCRIPT", [_, new])
                    if opts.version
                        && st
                            .scripts
                            .contains_key(*new) =>
                {
                    "NO (ALREADYEXISTS) \"A script with that name already exists.\"\r\n".to_owned()
                }
                ("RENAMESCRIPT", [old, new]) if opts.version => match st
                    .scripts
                    .remove(*old)
                {
                    Some(s) => {
                        st.scripts
                            .insert((*new).to_owned(), s);
                        if st
                            .active
                            .as_deref()
                            == Some(*old)
                        {
                            st.active = Some((*new).to_owned());
                        }
                        "OK\r\n".to_owned()
                    }
                    None => "NO (NONEXISTENT) \"There is no script by that name.\"\r\n".to_owned(),
                },
                ("SETACTIVE" | "DELETESCRIPT", [_]) => {
                    "NO (NONEXISTENT) \"There is no script by that name.\"\r\n".to_owned()
                }
                ("LOGOUT", []) => "OK \"Logout completed.\"\r\n".to_owned(),
                _ => "NO \"Unknown command.\"\r\n".to_owned(),
            }
        };
        conn.write(reply.as_bytes())
            .await?;
        if verb == "LOGOUT" || reply.starts_with("BYE") {
            return Ok(());
        }
    }
}

async fn client(addr: SocketAddr) -> SieveClient {
    SieveClient::open(
        &addr
            .ip()
            .to_string(),
        addr.port(),
        Security::InsecurePlaintext,
        "me",
        "secret",
    )
    .await
    .unwrap()
}

fn received(state: &Shared) -> Vec<String> {
    state
        .lock()
        .unwrap()
        .received
        .clone()
}

fn names(list: &[ScriptInfo]) -> Vec<(&str, bool)> {
    list.iter()
        .map(|s| {
            (
                s.name
                    .as_str(),
                s.active,
            )
        })
        .collect()
}

// ---------- client against the fake server ----------

#[tokio::test]
async fn every_command_round_trips() {
    let (addr, state, task) = spawn(RFC5804).await;
    let mut c = client(addr).await;
    assert_eq!(
        c.capabilities()
            .sieve_extensions,
        vec!["fileinto", "vacation"]
    );
    assert!(
        received(&state)[0].starts_with("AUTHENTICATE \"PLAIN\" \""),
        "{:?}",
        received(&state)
    );
    assert!(
        c.list_scripts()
            .await
            .unwrap()
            .is_empty()
    );

    let vacation = "require \"vacation\";\r\nvacation \"I'm away\";\r\n";
    let out = put_checked(&mut c, "vacation", vacation, true)
        .await
        .unwrap();
    assert_eq!(
        out,
        PutOutcome {
            warnings: None,
            activated: true
        }
    );
    // CHECKSCRIPT, then PUTSCRIPT, then SETACTIVE.
    let verbs: Vec<String> = received(&state)[1..]
        .iter()
        .map(|l| {
            l.split_ascii_whitespace()
                .next()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(
        verbs,
        ["LISTSCRIPTS", "CHECKSCRIPT", "PUTSCRIPT", "SETACTIVE"]
    );

    let fwd = "redirect \"a@example.com\";\n";
    let out = put_checked(&mut c, "forward", fwd, false)
        .await
        .unwrap();
    assert_eq!(
        out.warnings
            .as_deref(),
        Some("line 1: warning: redirect to an unverified address.")
    );
    assert!(!out.activated);
    assert_eq!(
        c.put_script("forward", fwd)
            .await
            .unwrap()
            .as_deref(),
        Some("line 1: warning: redirect to an unverified address.")
    );

    // LISTSCRIPTS: one name arrives as a literal, the active one marked.
    let list = c
        .list_scripts()
        .await
        .unwrap();
    assert_eq!(names(&list), [("forward", false), ("vacation", true)]);
    // GETSCRIPT answers with a literal; CRLFs survive.
    assert_eq!(
        c.get_script("vacation")
            .await
            .unwrap(),
        vacation
    );

    // The active script cannot be deleted; the server's reason is kept.
    let e = c
        .delete_script("vacation")
        .await
        .unwrap_err();
    let msg = format!("{e:#}");
    assert!(msg.contains("'vacation' is the active script"), "{msg}");
    assert!(
        msg.contains("You may not delete an active script."),
        "{msg}"
    );
    assert!(
        e.downcast_ref::<SieveRefused>()
            .unwrap()
            .has_code("ACTIVE")
    );

    c.set_active("forward")
        .await
        .unwrap();
    c.set_active("")
        .await
        .unwrap();
    assert!(
        c.list_scripts()
            .await
            .unwrap()
            .iter()
            .all(|s| !s.active)
    );
    c.delete_script("vacation")
        .await
        .unwrap();

    let e = c
        .get_script("vacation")
        .await
        .unwrap_err();
    let msg = format!("{e:#}");
    assert!(msg.contains("no script named 'vacation'"), "{msg}");
    assert!(msg.contains("NO (NONEXISTENT)"), "{msg}");
    let e = c
        .set_active("vacation")
        .await
        .unwrap_err();
    assert!(
        format!("{e:#}").contains("no script named 'vacation'"),
        "{e:#}"
    );

    c.rename_script("forward", "fwd")
        .await
        .unwrap();
    put_checked(&mut c, "other", "keep;", false)
        .await
        .unwrap();
    let e = c
        .rename_script("fwd", "other")
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("'other' already exists"), "{e:#}");
    assert_eq!(
        names(
            &c.list_scripts()
                .await
                .unwrap()
        ),
        [("fwd", false), ("other", false)]
    );

    c.logout()
        .await;
    task.await
        .unwrap();
    assert_eq!(
        received(&state)
            .last()
            .unwrap(),
        "LOGOUT\r\n"
    );
}

#[tokio::test]
async fn invalid_scripts_are_reported_verbatim_and_not_stored() {
    let (addr, state, _task) = spawn(RFC5804).await;
    let mut c = client(addr).await;
    let bad = "syntax error;\n";
    let e = c
        .check_script(bad)
        .await
        .unwrap_err();
    assert!(
        format!("{e:#}").contains("line 1: error: unknown command 'syntax'."),
        "{e:#}"
    );
    let e = put_checked(&mut c, "bad", bad, true)
        .await
        .unwrap_err();
    assert!(
        format!("{e:#}").contains("line 1: error: unknown command 'syntax'."),
        "{e:#}"
    );
    // PUTSCRIPT on its own also reports the server's reason.
    let e = c
        .put_script("bad", bad)
        .await
        .unwrap_err();
    assert!(
        format!("{e:#}").contains("did not store script 'bad'")
            && format!("{e:#}").contains("unknown command 'syntax'"),
        "{e:#}"
    );
    assert!(
        c.list_scripts()
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        !received(&state)
            .iter()
            .any(|l| l.starts_with("SETACTIVE"))
    );
}

#[tokio::test]
async fn names_and_scripts_with_special_characters_round_trip() {
    let (addr, state, _task) = spawn(RFC5804).await;
    let mut c = client(addr).await;
    // 2-byte and 3-byte characters: the literal counts bytes, not characters.
    let script = "# Ñandú ✓ — filtre\r\nif header :contains \"subject\" \"café\" { discard; }\r\n";
    assert!(
        script.len()
            > script
                .chars()
                .count()
    );
    let name = "my \"odd\" \\ näme";
    put_checked(&mut c, name, script, true)
        .await
        .unwrap();
    let put = received(&state)
        .into_iter()
        .find(|l| l.starts_with("PUTSCRIPT"))
        .unwrap();
    assert!(
        put.contains(&format!("{{{}+}}\r\n", script.len())),
        "{put:?}"
    );
    assert_eq!(
        c.get_script(name)
            .await
            .unwrap(),
        script
    );
    assert_eq!(
        names(
            &c.list_scripts()
                .await
                .unwrap()
        ),
        [(name, true)]
    );
}

#[tokio::test]
async fn bye_ends_the_session() {
    let (addr, _state, _task) = spawn(Options {
        bye_on_list: true,
        ..RFC5804
    })
    .await;
    let mut c = client(addr).await;
    let e = c
        .list_scripts()
        .await
        .unwrap_err();
    let msg = format!("{e:#}");
    assert!(
        msg.contains("BYE (TRYLATER): Server shutting down."),
        "{msg}"
    );
    let e = c
        .get_script("x")
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("connection was lost"), "{e:#}");
}

#[tokio::test]
async fn wrong_password_is_a_login_rejection() {
    let (addr, _state, _task) = spawn(RFC5804).await;
    let e = SieveClient::open(
        &addr
            .ip()
            .to_string(),
        addr.port(),
        Security::InsecurePlaintext,
        "me",
        "wrong",
    )
    .await
    .err()
    .unwrap();
    assert!(e.is::<LoginRejected>(), "{e:#}");
    assert!(format!("{e:#}").contains("Authentication failed."), "{e:#}");
}

#[tokio::test]
async fn no_credentials_without_starttls() {
    let (addr, state, task) = spawn(RFC5804).await;
    let e = SieveClient::open(
        &addr
            .ip()
            .to_string(),
        addr.port(),
        Security::StartTls,
        "me",
        "secret",
    )
    .await
    .err()
    .unwrap();
    assert!(
        format!("{e:#}").contains("does not offer STARTTLS; refusing to send the password"),
        "{e:#}"
    );
    // The client hung up without sending anything.
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap();
    assert!(received(&state).is_empty(), "{:?}", received(&state));
}

#[tokio::test]
async fn pre_rfc5804_servers_skip_checkscript_and_cannot_rename() {
    let (addr, state, _task) = spawn(Options {
        version: false,
        ..RFC5804
    })
    .await;
    let mut c = client(addr).await;
    put_checked(&mut c, "s", "keep;", false)
        .await
        .unwrap();
    assert!(
        !received(&state)
            .iter()
            .any(|l| l.starts_with("CHECKSCRIPT"))
    );
    let e = c
        .rename_script("s", "t")
        .await
        .unwrap_err();
    assert!(
        e.to_string()
            .contains("RENAMESCRIPT"),
        "{e}"
    );
}

#[tokio::test]
async fn oauth_accounts_are_refused() {
    use crate::accounts::NewAccount;
    use crate::config::{AuthMethod, Config};
    let account = NewAccount {
        email: "me@gmail.com".into(),
        auth: Some(AuthMethod::Oauth2),
        ..Default::default()
    }
    .resolve()
    .unwrap();
    let engine = crate::Engine::with_config(Config::default());
    let e = engine
        .list_sieve_scripts(&account)
        .await
        .unwrap_err();
    assert!(
        e.to_string()
            .contains("ManageSieve needs a password account"),
        "{e}"
    );
}
