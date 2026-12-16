# pim-mail

The mail engine behind [pim-mcp](https://github.com/jfernand/pim-mcp). It handles several
IMAP/SMTP accounts (iCloud, Gmail, any other server) and keeps their credentials in the OS
keyring. Every operation is a typed async method on one `Engine`. The crate has no MCP
dependency, so any Rust program can use it.

It covers:

- **Accounts:** add, update and remove accounts, and sign in with a password or Google OAuth.
- **Mailboxes:** list, create, rename and delete them, and resolve "trash", "archive" and
  similar names to the server's folders.
- **Messages:** list, search (including Gmail's syntax), read and parse messages, save
  attachments, change flags, and move, copy and delete messages.
- **Sending:** send over SMTP and file a copy in Sent; drafts, replies and forwards.
- **An optional offline cache with a durable command queue:** reads come from disk, and changes
  are applied locally, run on the server in the background, and reported done only after the
  server has confirmed them.
- **Server-side Sieve filters** over ManageSieve (RFC 5804).

To give an AI agent these abilities, use the [pim-mcp](https://github.com/jfernand/pim-mcp)
server instead of this crate. It exposes 36 tools, which cost about 8,000 tokens of context in
every session that loads them, so
[register it per project](https://github.com/jfernand/pim-mcp#register-it-per-project-not-globally)
rather than for every session.

```toml
[dependencies]
pim-mail = "0.1"
tokio = { version = "1", features = ["full"] }
anyhow = "1"
```

## Contents

- [Quick start](#quick-start)
- [Configuration](#configuration)
- [Accounts and sign-in](#accounts-and-sign-in)
- [Mailboxes](#mailboxes)
- [Listing, searching and reading](#listing-searching-and-reading)
- [Changing messages](#changing-messages)
- [Sending](#sending)
- [Sieve filters](#sieve-filters)
- [The cache and command queue](#the-cache-and-command-queue)
- [Testing against the fake server](#testing-against-the-fake-server)
- [Robustness](#robustness)
- [Features](#features)
- [Modules](#modules)

## Quick start

```rust,no_run
use pim_mail::{Engine, tls};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tls::init(); // install the rustls crypto provider, once per process
    let engine = Engine::load()?; // reads ~/.config/pim-mcp/config.toml
    let account = engine.account(None).await?; // None = the default (first) account
    let page = engine.list_messages(&account, "INBOX", false, 0, 10).await?;
    println!("{} messages in INBOX", page.total);
    for m in page.messages {
        println!("{:>6} {:?} {}", m.uid, m.from, m.subject);
    }
    Ok(())
}
```

Messages are identified by **account, mailbox and UID**. The UIDs come from `list_messages` and
`search`, and every other message operation takes them.

The engine is meant to be run on threads with large stacks. A hostile message can nest MIME
parts deeply enough to overflow tokio's default 2 MiB stack while the IMAP parser reads it, so
build the runtime with `pim_mail::RECOMMENDED_STACK_SIZE` (64 MiB of address space, committed
only when used):

```rust,no_run
fn main() -> anyhow::Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(pim_mail::RECOMMENDED_STACK_SIZE)
        .build()?
        .block_on(async {
            // ... use the engine here ...
            Ok(())
        })
}
```

The futures in the `block_on` call run on the calling thread, so in production start that
thread with the same stack size, as pim-mcp's `main` does.

## Configuration

`Engine::load()` reads `config.toml` from the configuration directory. That is
`~/.config/pim-mcp` on Linux, or the folder `PIM_MCP_CONFIG_DIR` names. The folder rules are
listed in [pim-commons](https://github.com/jfernand/pim-mcp/blob/master/pim-commons/README.md#directories). The file is written by the engine
when accounts change, and you can also edit it by hand:

```toml
secret_store = "keyring"      # or "file": a 0600 secrets.json next to this file

[[account]]                   # the first account is the default
id = "me"
email = "me@icloud.com"
display_name = "Me"
provider = "icloud"           # icloud | gmail | custom
imap_host = "imap.mail.me.com"
imap_port = 993
smtp_host = "smtp.mail.me.com"
smtp_port = 587
smtp_security = "starttls"    # starttls | tls
save_sent = true              # file a copy of sent mail in Sent
remove_by = "move_to_trash"   # or "delete": how a front end should remove messages
trash_mailbox = "Trash"       # optional: the folder "trash" means

[[account]]
id = "work"
email = "me@example.com"
provider = "custom"
imap_host = "imap.example.com"
imap_port = 993
smtp_host = "smtp.example.com"
smtp_port = 465
smtp_security = "tls"
sieve_host = "imap.example.com"   # optional; ManageSieve defaults to the IMAP host, port 4190
sieve_port = 4190

[cache]
enabled = true                # false: every call goes to the server
freshness_secs = 60           # a read syncs the mailbox first if its last sync is older
```

To build a configuration in code instead, construct a `config::Config` and pass it to
`Engine::with_config(config)`. An engine made that way does not save account changes to disk.

## Accounts and sign-in

```rust,no_run
# use std::sync::Arc;
# use pim_mail::Engine;
use pim_mail::accounts::{LoginStart, NewAccount};

# async fn run(engine: Arc<Engine>) -> anyhow::Result<()> {
// iCloud and Gmail server settings are filled in from the address.
let added = engine
    .add_account(NewAccount {
        email: "me@icloud.com".into(),
        ..Default::default()
    })
    .await?;
println!("added {} at position {}", added.account.id, added.index);

// The password is checked against the IMAP server before it is stored in the keyring.
match engine.login("me", Some("app-specific-password".into())).await? {
    (_, LoginStart::LoggedIn) => println!("signed in"),
    (_, LoginStart::BrowserSignIn { auth_url }) => println!("open {auth_url}"),
}

// Settings and sign-in state of every account, optionally checking the servers.
for s in engine.status(None, true).await? {
    println!("{s:?}");
}
# Ok(())
# }
```

| Provider | Server settings | Sign-in |
|---|---|---|
| iCloud (`me.com`, `mac.com`, `icloud.com`) | filled in | [app-specific password](https://support.apple.com/en-us/102654) |
| Gmail | filled in | [app password](https://myaccount.google.com/apppasswords), or OAuth with your own Google Cloud "Desktop app" client (`set_google_oauth_client`) |
| Anything else | `provider: Some(Provider::Custom)` with the hosts and ports | password |

For Gmail with OAuth, `login` returns `LoginStart::BrowserSignIn` and opens the URL in a
browser. A loopback listener catches the redirect, finishes the PKCE exchange, and stores the
refresh token. `status` then reports the outcome. `update_account` (with
`accounts::AccountUpdate`), `remove_account` and `logout` round out account management.
Removing an account also deletes its secrets.

## Mailboxes

```rust,no_run
# use pim_mail::{Engine, config::Account};
# async fn run(engine: &Engine, account: &Account) -> anyhow::Result<()> {
for mb in engine.list_mailboxes(account, true).await? {
    println!("{mb:?}"); // name, special use (trash, sent, junk, ...), message and unread counts
}
let trash = engine.resolve_mailbox(account, "trash").await?; // e.g. "Deleted Messages"
engine.create_mailbox(account, "Receipts/2026").await?;
engine.rename_mailbox(account, "Receipts/2026", "Receipts/Archive").await?;
engine.delete_mailbox(account, "Receipts/Archive").await?;
# let _ = trash;
# Ok(())
# }
```

Wherever a mailbox name is accepted, the well-known names `trash`, `sent`, `drafts`, `junk`
(or `spam`) and `archive`, in any case, resolve to the server's folder for that role (from
SPECIAL-USE, or the account's `trash_mailbox` for trash), unless a mailbox with exactly that
name exists. `inbox` matches INBOX in any case.

## Listing, searching and reading

```rust,no_run
# use pim_mail::{Engine, config::Account};
use pim_mail::messages::{MessageView, SearchCriteria};

# async fn run(engine: &Engine, account: &Account) -> anyhow::Result<()> {
// Newest first, paged with offset and limit; `true` would list only unread messages.
let page = engine.list_messages(account, "INBOX", false, 0, 50).await?;
if let Some(why) = &page.stale {
    eprintln!("served from the cache: {why}");
}

// Criteria are ANDed together. `gmail_query` takes Gmail's search syntax on Gmail accounts,
// and `raw` takes IMAP SEARCH keys.
let criteria = SearchCriteria {
    from: Some("billing@example.com".into()),
    since: Some("2026-01-01".into()),
    unread: Some(true),
    ..Default::default()
};
let (_query, found) = engine.search(account, "INBOX", &criteria, 100).await?;

// Read one message, leaving it unread, and parse it.
if let Some(m) = found.messages.first() {
    let fetched = engine.fetch_message(account, "INBOX", m.uid, false).await?;
    let view = MessageView::parse(&fetched.raw)?;
    println!("{:?}\n\n{}", view.subject, view.text);
    for a in &view.attachments {
        println!("attachment {a:?}");
    }
    // Save every attachment (None) to the Downloads folder (None).
    let saved = engine.save_attachments(account, "INBOX", m.uid, None, None).await?;
    # let _ = saved;
}
# Ok(())
# }
```

`MessageView` holds the decoded headers, a plain-text body (HTML converted when there is no
text part), the HTML body, and the attachment list. `fetch_message` gives the raw RFC 5322
bytes, so you can parse them yourself as well.

Some servers handle search in their own way. iCloud's IMAP SEARCH ignores non-standard headers
such as `List-Unsubscribe` and misses some `FROM` matches. For an exhaustive sweep, list the
whole mailbox and filter in your own code. With the cache on, that listing is served locally
after the first sync.

## Changing messages

```rust,no_run
# use pim_mail::{Engine, config::Account};
use pim_mail::cache::worker::CommandStatus;

# async fn run(engine: &Engine, account: &Account) -> anyhow::Result<()> {
let uids = [1201, 1202];
let (_added, _removed, m) = engine
    .update_flags(account, "INBOX", &uids, &["\\Seen".into()], &[])
    .await?;
let (_dest, moved) = engine.move_messages(account, "INBOX", &uids, "trash").await?;
match moved.status {
    CommandStatus::Done => println!("moved"),
    CommandStatus::Queued => println!("pending: commands {:?}", moved.commands),
    CommandStatus::Failed { error } => eprintln!("failed: {error}"),
}
# let _ = m;
# Ok(())
# }
```

`copy_messages`, `delete_messages` (permanent: `\Deleted` plus `UID EXPUNGE`) and `gmail_labels`
work the same way. Each returns a `queued::Mutation`. Without the cache its status is always
`Done`, because the server has already answered `OK`. With the cache it can also be `Queued`,
which means the change is applied locally and the worker will confirm it later, or `Failed`.
**Don't report a queued change as done.**

Gmail removes a message from a label when it is moved out of that label, so on Gmail the engine
verifies moves and deletes by label rather than by mailbox.

## Sending

```rust,no_run
# use pim_mail::{Engine, config::Account};
use pim_mail::compose::Compose;

# async fn run(engine: &Engine, account: &Account) -> anyhow::Result<()> {
let mail = Compose {
    to: vec!["Ana <ana@example.com>".into()],
    subject: "Lunch".into(),
    text: Some("Thursday at one?".into()),
    ..Default::default()
};
let report = engine.send(account, &mail, None).await?;
println!("{:?}", report.notes); // where the Sent copy went

// Replies quote the original and set In-Reply-To and References; the engine marks the
// original answered once the reply is sent.
let reply = engine
    .reply_to(account, "INBOX", 1201, "Sounds good.", None, false)
    .await?;
engine.send(account, &reply, Some(("INBOX", 1201))).await?;
# Ok(())
# }
```

`forward` builds a forward of a message, with its attachments if you ask for them. `save_draft` stores a `Compose` in
Drafts, and `send_draft` sends a stored draft and removes it. Every message gets a fresh
`Message-ID` on the sender's domain. If the account has `save_sent` set, a copy is filed in
Sent. Gmail files its own copy.

## Sieve filters

On servers with ManageSieve (Purelymail, many Dovecot hosts), the engine reads and writes the
account's Sieve scripts. These are filters the server runs on every incoming message.

```rust,no_run
# use pim_mail::{Engine, config::Account};
# async fn run(engine: &Engine, account: &Account) -> anyhow::Result<()> {
let listing = engine.list_sieve_scripts(account).await?;
println!("{:?} / extensions {:?}", listing.scripts, listing.capabilities);

let script = r#"require ["fileinto"];
if header :contains "list-id" "rust-users" { fileinto "Lists/Rust"; }
"#;
// Validated first (CHECKSCRIPT); nothing is stored if the server rejects it, and its error
// text comes back verbatim.
let outcome = engine.put_sieve_script(account, "lists", script, true).await?;
println!("active: {}, warnings: {:?}", outcome.activated, outcome.warnings);
# Ok(())
# }
```

`get_sieve_script`, `activate_sieve_script` (`None` deactivates every script),
`rename_sieve_script` and `delete_sieve_script` complete the set. The server refuses to delete
the active script.

The connection goes to `sieve_host:sieve_port` (by default the IMAP host and port 4190). It must
upgrade with STARTTLS: a server without STARTTLS is refused, so the password is never sent in
clear. Sign-in uses SASL PLAIN with the account's password, so OAuth accounts aren't supported.
Gmail and iCloud don't offer ManageSieve anyway. The lower-level client is in the `sieve`
module.

## The cache and command queue

Without a cache, every call goes to the server. To add the offline cache, open the stores,
attach a `CacheHandle`, and start the worker and the background tasks. This is the same wiring
pim-mcp uses:

```rust,no_run
use std::{sync::Arc, time::Duration};
use pim_mail::background::{self, BackgroundOptions};
use pim_mail::cache::{queue::Queue, stores::{self, Opened}, worker::WorkerConfig};
use pim_mail::cached::CacheHandle;
use pim_mail::config::Config;
use pim_mail::Engine;

# async fn run() -> anyhow::Result<()> {
let config = Config::load()?;
let Opened::Stores(stores) = stores::open_stores(&config.cache) else {
    // Disabled, locked by another process, or unusable: run uncached.
    return Ok(());
};
let queue = Arc::new(Queue::open(stores.queue.clone())?);
let mut handle = CacheHandle::new(stores.cache.clone(), queue);
handle.freshness = Duration::from_secs(config.cache.freshness_secs);

let engine = Arc::new(Engine::with_config(config).with_cache(handle));
let worker = engine.start_worker(WorkerConfig::default())?; // runs queued commands
let bg = background::spawn_background(
    &engine, stores.cache, stores.queue, BackgroundOptions::default(),
); // periodic INBOX sync, backfill and disk flushes

// ... use the engine ...

bg.shutdown([worker]).await; // stop the tasks and flush the cache to disk
# Ok(())
# }
```

How it behaves once attached:

- **Reads** sync the mailbox first if its last sync is older than `freshness`, then answer from
  the cache. `sync_mailbox` (or listing with a refresh) forces a sync. If the server can't be
  reached, the answer comes from the cache with `stale` set. A body-text search over messages
  whose bodies were never fetched is marked `partial`.
- **Changes** (flags, moves, copies, deletes, Sent copies) are written to a durable queue and
  applied to the cache at once. The worker runs them on the server and reads each message back
  to check the result. It retries after network errors, for up to 10 attempts or 24 hours.
  `pending_commands`, `retry_command`, `discard_command` and `cache_status` let you inspect and
  steer it.
- **Storage:** the cache lives under `~/.cache/pim-mcp/cache` and can be thrown away; deleting
  it only costs a resync. The queue lives under `~/.local/share/pim-mcp/queue` and is never
  deleted automatically. Both are plain text inside 0700 directories. Only one process can hold
  them; a second one gets `Opened::Uncached` and should run without the cache.

## Testing against the fake server

With the `test-util` feature, `pim_mail::fake` provides an in-memory IMAP server. Mailboxes,
UIDs, flags, SEARCH, MOVE and COPY work as on a real server. You can also inject dropped
connections, stalls, `NO` responses and responses the parser rejects.
`Engine::with_connector(config, connector)` runs a whole engine against it, so code built on
pim-mail can be tested without a network.

```toml
[dev-dependencies]
pim-mail = { version = "0.1", features = ["test-util"] }
```

## Robustness

- **Deadlines:** connecting has 30 s, NOOP and SELECT 30 s, and a whole operation 180 s
  (`PIM_MCP_CALL_TIMEOUT_SECS` changes the last). A stalled session is dropped instead of
  blocking the account.
- **Large messages:** a message over 1 MiB is downloaded in 1 MiB pieces
  (`BODY.PEEK[]<offset.length>`). A single multi-megabyte FETCH can stall: a 27 MB message on
  iCloud never arrived in 30 minutes, but came in 16 s in pieces.
- **Retries:** a dropped connection is retried on a fresh session.
- **Unparsable messages:** if the IMAP parser rejects a message's BODYSTRUCTURE (iCloud sends
  some malformed ones), that message is fetched again without its structure. Its attachment
  count reads as 0, and the rest of the listing goes on.
- **TLS:** every connection uses [pim-commons](https://github.com/jfernand/pim-mcp/blob/master/pim-commons/README.md#tls)' trust store,
  which is Mozilla's roots minus eMudhra/emSign.

## Features

| Feature | What it adds |
|---|---|
| `schema` | `schemars::JsonSchema` on the account-setting enums, for front ends that expose them as typed parameters. |
| `test-util` | The in-memory fake IMAP server, `pim_mail::fake`. |

## Modules

| Module | What it does |
|---|---|
| `accounts` | Add, update and remove accounts; password and Google OAuth sign-in; status checks |
| `mailboxes` | List, create, delete and rename mailboxes; resolve special-use names |
| `messages` | List, search, fetch and parse messages; save attachments; flags, move, copy, delete, Gmail labels |
| `sending` | Send over SMTP with a Sent copy, drafts, replies, forwards |
| `filters`, `sieve` | Sieve filters, and the ManageSieve client under them |
| `cache`, `cached`, `queued`, `background` | The offline cache, command queue, worker and background tasks |
| `imap`, `smtp`, `compose`, `envelope`, `mail_server` | The lower layers, for callers that need them |
| `config`, `oauth`, `error` | The configuration file, Google OAuth (PKCE), and errors that need the user's attention |
| `secrets`, `tls` | Re-exported from [pim-commons](https://github.com/jfernand/pim-mcp/blob/master/pim-commons/README.md) (`tls` adds SMTP's TLS parameters) |

## Requirements

Rust 1.89 or newer. Builds on Linux, macOS and Windows; the keyring is Secret Service on Linux,
Keychain on macOS and the Credential Manager on Windows.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.
