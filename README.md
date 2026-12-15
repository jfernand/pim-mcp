# email-mcp

An [MCP](https://modelcontextprotocol.io) server that lets an AI agent read, write, send and
organize email across several IMAP/SMTP accounts: iCloud, Gmail, and any other IMAP server.
Accounts themselves are managed through the MCP too (add, remove, log in, change settings).

## Install

```sh
cargo install email-mcp
```

Register it with your MCP client, e.g. Claude Code:

```sh
claude mcp add email -- ~/.cargo/bin/email-mcp
```

Then ask the agent to add an account. The first account added is the default.

## Accounts

| Provider | Server settings | Sign-in |
|---|---|---|
| iCloud (me.com, mac.com, icloud.com) | filled in automatically | [app-specific password](https://support.apple.com/en-us/102654) |
| Gmail | filled in automatically | [app password](https://myaccount.google.com/apppasswords), or OAuth with your own Google Cloud "Desktop app" client |
| Anything else | `provider = custom` with IMAP/SMTP hosts and ports | password |

Passwords are checked against the IMAP server before they are stored. Credentials live in the
OS keyring (Secret Service on Linux, Keychain on macOS) under the service name `email-mcp`.
Accounts and settings are stored in `~/.config/email-mcp/config.toml` (or the platform
equivalent; override with `EMAIL_MCP_CONFIG_DIR`).

### Per-account settings

| Setting | Meaning |
|---|---|
| `display_name` | Name shown in the From header |
| `save_sent` | Append a copy of sent mail to Sent (Gmail does this itself) |
| `remove_by` | `move_to_trash` (default) or `delete`: how the agent should remove messages |
| `trash_mailbox` | Folder "trash" refers to, when the server's flagged one isn't the one your clients use |
| `sieve_host`, `sieve_port` | ManageSieve server for server-side filters (default: the IMAP host, port 4190) |

The tools do not apply `remove_by` themselves. `list_accounts` returns a `remove_messages`
instruction for each account, and the agent follows it by calling either `move_messages` to
trash or `delete_messages` (which always deletes permanently). Asking to "permanently delete"
therefore always works, whatever the setting.

## Tools

Accounts: `list_accounts`, `add_account`, `update_account`, `remove_account`, `login`, `logout`,
`account_status`, `set_google_oauth_client`.
Mailboxes: `list_mailboxes`, `create_mailbox`, `delete_mailbox`, `rename_mailbox`.
Reading: `list_messages`, `search_messages` (including Gmail search syntax), `read_message`,
`save_attachment`.
Writing: `send_email`, `reply_to_message`, `forward_message`, `save_draft`, `send_draft`.
Organizing: `update_flags`, `move_messages`, `copy_messages`, `delete_messages`, `gmail_labels`.
Server-side filters: `list_sieve_scripts`, `get_sieve_script`, `put_sieve_script`,
`activate_sieve_script`, `delete_sieve_script`.

To review exactly what the agent is told:

```sh
email-mcp --describe          # instructions, tools and parameters as text
email-mcp --describe --json   # the raw tool schemas
```

## Server-side filters (Sieve)

On servers that offer [ManageSieve](https://www.rfc-editor.org/rfc/rfc5804) (Purelymail,
Dovecot-based hosts, ...), the agent can read and write the account's
[Sieve](https://www.rfc-editor.org/rfc/rfc5228) scripts: filters the server runs on every
incoming message, whether or not a mail client is open. The server holds any number of scripts
but runs only one, the active one. `put_sieve_script` has the server validate a script before
storing it and returns its errors and warnings verbatim; `activate` makes it the active script.
The server refuses to delete the active script.

The connection goes to the account's IMAP host on port 4190 unless `sieve_host` / `sieve_port`
say otherwise, is upgraded with STARTTLS (a server without STARTTLS is refused, so the password
is never sent in clear), and signs in with SASL PLAIN using the account's stored password.
OAuth accounts (Gmail) are not supported; Gmail and iCloud do not offer ManageSieve anyway.

## Structure

The repository is a Cargo workspace with two crates:

| Crate | Role |
|---|---|
| [`email-engine`](email-engine) | The mail engine: accounts, credentials, IMAP, SMTP and composing, as typed async operations. No MCP dependency. |
| `email-mcp` (root) | The MCP server: tool parameter schemas, JSON results, and the guidance the agent receives. |

IMAP calls run under deadlines (connect 30 s, NOOP/SELECT 30 s, a whole tool call 180 s), so a
stalled server fails the call instead of hanging every later call for that account.

## TLS

All connections (IMAP, SMTP, OAuth) use Mozilla's root store from `webpki-root-certs` rather
than the OS store, minus every eMudhra/emSign root following the October 2026 key compromise.

## Local cache and command queue

Listing, searching and reading are served from a local cache, and changes (flags, moves,
copies, deletes, the Sent copy) go through a durable command queue: they show in the cache at
once, run on the server in the background, are retried when the network fails, and are
reported `done` only once the server has confirmed them and a read-back agrees. Until then a
tool reports `queued`; `pending_commands` lists what is still waiting.

| What | Where (Linux) | Notes |
|---|---|---|
| Cache | `~/.cache/email-mcp/cache` | Headers and flags of synced mailboxes; bodies once read. Disposable: deleting it costs a resync. Override with `EMAIL_MCP_CACHE_DIR`. |
| Queue | `~/.local/share/email-mcp/queue` | Pending changes; never deleted automatically. Override the parent with `EMAIL_MCP_DATA_DIR`. |

```toml
[cache]
enabled = true        # false: every tool talks to the server directly, as before
freshness_secs = 60   # a read syncs the mailbox first if its last sync is older
```

A mailbox is synced when it is read and its cache is older than `freshness_secs`, or when a
tool is called with `refresh: true`. If the server cannot be reached, results come from the
cache and say they are stale; a body-text search over messages that were never read is then
marked partial.

**Mail at rest is plain text.** The cache and queue are protected only by file permissions
(directories 0700). lz4 compression is not encryption. `~/.cache` is copied by some backup
tools; exclude it if that matters to you. Only one `email-mcp` process uses the cache at a
time; a second one runs uncached.

## Future work

- A shared daemon, so several agent sessions can use one cache.
- IMAP IDLE instead of polling, and QRESYNC for cheaper expunge detection.
- Encryption at rest for the cache and queue.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion
in this crate by you, as defined in the Apache-2.0 license, shall be dual licensed as above,
without any additional terms or conditions.
