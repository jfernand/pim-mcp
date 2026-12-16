# pim-mcp

An [MCP](https://modelcontextprotocol.io) server for personal information. An AI agent can use
it to read, write, send and organize email across several accounts: iCloud, Gmail, and any
other IMAP/SMTP server. Calendars (CalDAV) and contacts (CardDAV) will be added to the same
server.

Accounts are managed through the MCP as well: the agent can add and remove them, sign in, and
change settings. Credentials stay in the OS keyring.

The project was called **email-mcp** until version 0.1. See
[Upgrading from email-mcp](#upgrading-from-email-mcp).

## Contents

- [Crates](#crates)
- [Install](#install)
- [Register it per project, not globally](#register-it-per-project-not-globally)
- [Accounts](#accounts)
- [Tools](#tools)
- [Server-side filters (Sieve)](#server-side-filters-sieve)
- [Local cache and command queue](#local-cache-and-command-queue)
- [Files and environment](#files-and-environment)
- [Upgrading from email-mcp](#upgrading-from-email-mcp)
- [Roadmap](#roadmap)

## Crates

The repository is a Cargo workspace. There is one server binary, and each kind of data lives
in its own library crate, usable without MCP. Each crate's README explains in detail how to use
it.

| Crate | What it is | Guide |
|---|---|---|
| `pim-mcp` (this directory) | The MCP server binary: tool schemas, JSON results, and the guidance the agent receives | this README |
| [`pim-mail`](https://github.com/jfernand/pim-mcp/tree/master/pim-mail) | The mail engine: accounts and sign-in, IMAP, SMTP, composing, the offline cache and command queue, Sieve filters | [pim-mail/README.md](https://github.com/jfernand/pim-mcp/blob/master/pim-mail/README.md) |
| [`pim-commons`](https://github.com/jfernand/pim-mcp/tree/master/pim-commons) | Shared foundations: application directories, secrets in the OS keyring, the TLS trust store | [pim-commons/README.md](https://github.com/jfernand/pim-mcp/blob/master/pim-commons/README.md) |
| `pim-calendar`, `pim-contacts` | Planned: CalDAV and CardDAV, sharing accounts and credentials through `pim-commons` | |

## Install

```sh
cargo install pim-mcp
# or, from a checkout:
cargo install --path .
```

This installs the binary as `~/.cargo/bin/pim-mcp`. It needs Rust 1.89 or newer and runs on
Linux, macOS and Windows.

## Register it per project, not globally

> **Every tool costs context in every session that loads the server.** pim-mcp offers 36 tools
> today, and their descriptions and schemas take about 32 KB, roughly 8,000 tokens. Each Claude
> Code session (or other MCP client) that has the server pays that cost on every request,
> whether or not it touches mail. Calendar and contacts will add more tools.

So register pim-mcp only in the projects that need it. Don't register it for every project.
In Claude Code, run this from the project's directory:

```sh
claude mcp add --scope local pim -- ~/.cargo/bin/pim-mcp     # this project, only for you
```

The scopes behave like this:

- `--scope local` (the default) registers the server for the current project, privately.
- `--scope project` writes `.mcp.json` for everyone working on the repository.
- **Avoid `--scope user`.** It loads all the tools into every session on the machine.

All registrations share the same accounts and keyring, so an account added in one project
works in the others with no new sign-in.

**Only one server process can hold the cache at a time.** If two sessions with pim-mcp run at
once, the second one runs uncached, which is correct but slower. To give a project its own
cache and command queue, set the folders when registering it:

```sh
claude mcp add --scope local pim \
  -e PIM_MCP_CACHE_DIR=$HOME/.cache/pim-mcp-myproject \
  -e PIM_MCP_DATA_DIR=$HOME/.local/share/pim-mcp-myproject \
  -- ~/.cargo/bin/pim-mcp
```

Then ask the agent to add an account. The first account added is the default.

## Accounts

| Provider | Server settings | Sign-in |
|---|---|---|
| iCloud (me.com, mac.com, icloud.com) | filled in automatically | [app-specific password](https://support.apple.com/en-us/102654) |
| Gmail | filled in automatically | [app password](https://myaccount.google.com/apppasswords), or OAuth with your own Google Cloud "Desktop app" client |
| Anything else | `provider = custom` with IMAP/SMTP hosts and ports | password |

Passwords are checked against the IMAP server before they are stored in the OS keyring. The
keyring is Secret Service on Linux, Keychain on macOS and the Credential Manager on Windows,
and the service name is `pim-mcp`. Accounts and settings are stored in `config.toml`; see
[Files and environment](#files-and-environment).

### Per-account settings

| Setting | Meaning |
|---|---|
| `display_name` | Name shown in the From header |
| `save_sent` | Append a copy of sent mail to Sent (Gmail does this itself) |
| `remove_by` | `move_to_trash` (default) or `delete`: how the agent should remove messages |
| `trash_mailbox` | The folder "trash" refers to, when the server's flagged one isn't the one your clients use |
| `sieve_host`, `sieve_port` | ManageSieve server for server-side filters (default: the IMAP host, port 4190) |

The tools do not apply `remove_by` themselves. Instead, `list_accounts` returns a
`remove_messages` instruction for each account. The agent follows it by calling either
`move_messages` to trash or `delete_messages`, which always deletes permanently. So a request
to "permanently delete" works whatever the setting is.

## Tools

| Area | Tools |
|---|---|
| Accounts | `list_accounts`, `add_account`, `update_account`, `remove_account`, `login`, `logout`, `account_status`, `set_google_oauth_client` |
| Mailboxes | `list_mailboxes`, `create_mailbox`, `delete_mailbox`, `rename_mailbox` |
| Reading | `list_messages`, `search_messages` (including Gmail search syntax), `read_message`, `save_attachment` |
| Writing | `send_email`, `reply_to_message`, `forward_message`, `save_draft`, `send_draft` |
| Organizing | `update_flags`, `move_messages`, `copy_messages`, `delete_messages`, `gmail_labels` |
| Cache and queue | `sync_mailbox`, `cache_status`, `pending_commands`, `retry_command`, `discard_command` |
| Server-side filters | `list_sieve_scripts`, `get_sieve_script`, `put_sieve_script`, `activate_sieve_script`, `delete_sieve_script` |

The server tells the agent to confirm recipients and content with the user before sending, and
before deleting messages.

To review exactly what the agent is told:

```sh
pim-mcp --describe          # instructions, tools and parameters as text
pim-mcp --describe --json   # the raw tool schemas
```

## Server-side filters (Sieve)

Some servers offer [ManageSieve](https://www.rfc-editor.org/rfc/rfc5804): Purelymail and many
Dovecot-based hosts do. On those, the agent can read and write the account's
[Sieve](https://www.rfc-editor.org/rfc/rfc5228) scripts. These are filters the server runs on
every incoming message, whether or not a mail client is open.

- **Active script:** the server holds any number of scripts but runs only one, the active one.
- **Validation:** `put_sieve_script` has the server check a script before storing it, and
  returns any errors and warnings verbatim. Its `activate` option makes the script the active
  one.
- **Deleting:** the server refuses to delete the active script.

The connection goes to the account's IMAP host on port 4190, unless `sieve_host` and
`sieve_port` say otherwise. It is upgraded with STARTTLS; a server without STARTTLS is refused,
so the password is never sent in clear. Sign-in uses SASL PLAIN with the account's stored
password. OAuth accounts (Gmail) aren't supported, and Gmail and iCloud don't offer ManageSieve
anyway.

## Local cache and command queue

Listing, searching and reading are served from a local cache. Changes go through a durable
command queue; this covers flags, moves, copies, deletes and the Sent copy of a sent message.

- **Applying a change:** it shows in the cache at once and runs on the server in the
  background. It is retried when the network fails.
- **Status:** a change is reported `done` only once the server has confirmed it and a
  read-back agrees. Until then the tool reports `queued`, and `pending_commands` lists what is
  still waiting.
- **Freshness:** a mailbox is synced when it is read and its cache is older than
  `freshness_secs`, or when a tool is called with `refresh: true`.
- **Offline:** if the server can't be reached, results come from the cache and say they are
  stale. A body-text search over messages that were never read is then marked partial.

```toml
[cache]
enabled = true        # false: every tool talks to the server directly
freshness_secs = 60   # a read syncs the mailbox first if its last sync is older
```

**Mail at rest is plain text.** The cache and queue are protected only by file permissions
(0700 directories); their lz4 compression is not encryption. Some backup tools copy `~/.cache`,
so exclude it if that matters to you.

How the cache works, and how to use it from Rust, is in
[pim-mail's README](https://github.com/jfernand/pim-mcp/blob/master/pim-mail/README.md#the-cache-and-command-queue).

## Files and environment

| What | Linux default | Override |
|---|---|---|
| Configuration (`config.toml`) | `~/.config/pim-mcp` | `PIM_MCP_CONFIG_DIR` |
| Cache: rebuildable, deleting it costs a resync | `~/.cache/pim-mcp/cache` | `PIM_MCP_CACHE_DIR` (the parent) |
| Command queue: pending changes, never deleted automatically | `~/.local/share/pim-mcp/queue` | `PIM_MCP_DATA_DIR` (the parent) |
| Secrets | OS keyring, service `pim-mcp` | `secret_store = "file"` in `config.toml` |
| Logs | stderr | `RUST_LOG` (default `warn`) |
| Deadline for one mail operation | 180 s | `PIM_MCP_CALL_TIMEOUT_SECS` |

macOS and Windows use their platform equivalents. The rules are in
[pim-commons' README](https://github.com/jfernand/pim-mcp/blob/master/pim-commons/README.md#directories).

## Upgrading from email-mcp

The old installation keeps working with no changes:

- **Files:** the `~/.config/email-mcp`, `~/.cache/email-mcp` and `~/.local/share/email-mcp`
  directories are used as long as no `pim-mcp` directories exist.
- **Environment:** the `EMAIL_MCP_*_DIR` variables are honoured when the `PIM_MCP_*` ones are
  unset.
- **Secrets:** secrets stored under the keyring service `email-mcp` are found, and are copied
  to `pim-mcp` the first time they are read.

To finish the move:

1. Install `pim-mcp`, and replace the old registration with a per-project one:
   `claude mcp remove email`, then the `claude mcp add` command above. The tools then appear
   as `mcp__pim__*` instead of `mcp__email__*`.
2. Optionally, with the server stopped, rename the directories, for example
   `mv ~/.config/email-mcp ~/.config/pim-mcp`. Do the same for the cache and data directories.
3. Remove the old binary: `cargo uninstall email-mcp`.

## Roadmap

- `pim-calendar` (CalDAV): list calendars; list, search, read, create, update and delete events.
- `pim-contacts` (CardDAV): list address books; search, read, create, update and delete
  contacts.
- A `services` setting that turns groups of tools on or off, so each project loads only what it
  needs.
- A shared daemon, so several sessions can use one cache.
- IMAP IDLE instead of polling, and QRESYNC for cheaper expunge detection.
- Encryption at rest for the cache and queue.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion
in this crate by you, as defined in the Apache-2.0 license, shall be dual licensed as above,
without any additional terms or conditions.
