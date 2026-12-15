# pim-commons

Shared foundations of the [pim-mcp](https://github.com/jfernand/pim-mcp) crates
([pim-mail](https://crates.io/crates/pim-mail) today; calendars and contacts to come):

- [`paths`](#directories): where configuration, caches and durable data live.
- [`secrets`](#secrets): passwords and OAuth refresh tokens, kept in the OS keyring or a
  private file.
- [`tls`](#tls): one trust store for every TLS connection, as a rustls configuration and as
  an HTTP client.

Every pim crate uses these, so their accounts share one configuration folder, one keyring
service and one set of trusted roots.

You only need this crate directly when writing a pim crate of your own, or when reading
pim-mcp's files from another program. Most users want the
[pim-mcp server](https://github.com/jfernand/pim-mcp) or [pim-mail](https://crates.io/crates/pim-mail). If you install
the server, [register it per project](https://github.com/jfernand/pim-mcp#register-it-per-project-not-globally):
its tools cost context in every session that loads them.

```toml
[dependencies]
pim-commons = "0.1"
```

## Directories

```rust,no_run
use pim_commons::paths;

# fn run() -> anyhow::Result<()> {
let config = paths::config_dir()?.join("config.toml");
let cache = paths::cache_dir()?.join("my-cache");
paths::ensure_private_dir(&cache)?; // create it, 0700 on Unix
let queue = paths::data_dir()?.join("my-queue");
# let _ = (config, queue);
# Ok(())
# }
```

| Function | Environment override | Linux default | For |
|---|---|---|---|
| `config_dir()` | `PIM_MCP_CONFIG_DIR` | `~/.config/pim-mcp` | `config.toml`, and `secrets.json` when secrets are kept in a file |
| `cache_dir()` | `PIM_MCP_CACHE_DIR` | `~/.cache/pim-mcp` | data that can be rebuilt from the servers |
| `data_dir()` | `PIM_MCP_DATA_DIR` | `~/.local/share/pim-mcp` | data that must not be lost, such as queued changes |

macOS and Windows use their platform equivalents (Application Support and Caches under
`~/Library`; `%APPDATA%` and `%LOCALAPPDATA%`), as chosen by the `directories` crate.

An override names the directory itself. Point the variables at scratch folders to run a
second copy of the server, or a test, without touching your real data.

`ensure_private_dir` creates a directory and restricts it to the user (0700 on Unix). Use it
for anything that holds mail, events or contacts, because those are stored as plain text.

### Migrating from email-mcp

The project used to be called email-mcp. Each directory still falls back to the old name:

1. `PIM_MCP_*_DIR` wins if it is set.
2. Otherwise `EMAIL_MCP_*_DIR` is used if it is set.
3. Otherwise the `pim-mcp` platform directory is used if it exists.
4. Otherwise the old `email-mcp` platform directory is used if it exists.
5. Otherwise `pim-mcp` is used and created on first write.

Nothing is moved automatically. To migrate, stop the server and rename each old directory to
the new name, for example `mv ~/.config/email-mcp ~/.config/pim-mcp`.

## Secrets

```rust,no_run
use pim_commons::secrets::{self, SecretKind, SecretStore};

# async fn run() -> anyhow::Result<()> {
let store = SecretStore::Keyring;
secrets::set(store, "work", SecretKind::Password, "hunter2".into()).await?;
let pw: Option<String> = secrets::get(store, "work", SecretKind::Password).await?;
secrets::delete_all(store, "work").await?; // every secret of the account
# let _ = pw;
# Ok(())
# }
```

- **Where they live:** secrets are keyed by account id and kind (`Password`,
  `OauthRefreshToken`).
  - `SecretStore::Keyring` keeps them in the OS keyring under the service `pim-mcp`, as
    `<account>:password` or `<account>:oauth-refresh-token`. The keyring is Secret Service on
    Linux, Keychain on macOS and the Credential Manager on Windows.
  - `SecretStore::File` keeps them in `secrets.json`, a 0600 file in the configuration
    directory, for machines without a keyring.
- **Async:** the calls run on tokio's blocking pool, because keyring backends block. Call them
  from within a tokio runtime.
- **Migration:** a secret stored by email-mcp under the old service name `email-mcp` is still
  found. The first read copies it to `pim-mcp`. `delete` removes it under both names.

`SecretStore` is the type of the `secret_store` setting in `config.toml`. It serializes as
`"keyring"` or `"file"`, and with the `schema` feature it implements `schemars::JsonSchema`.

## TLS

```rust,no_run
# async fn run() -> anyhow::Result<()> {
pim_commons::tls::init(); // once per process, before any connection

// Raw TLS (IMAP, ManageSieve, ...)
let connector = tokio_rustls::TlsConnector::from(pim_commons::tls::client_config());

// HTTPS (OAuth, CalDAV, CardDAV, ...): 30 s to connect, 60 s per request
let http = pim_commons::tls::http_client()?;
# let _ = (connector, http);
# Ok(())
# }
```

- **Which roots are trusted:** Mozilla's root list from `webpki-root-certs` 1.0.10 or later,
  not the OS store, so an outdated system `ca-certificates` package can't bring back a
  distrusted root.
- **What is removed:** every eMudhra and emSign root is dropped from that list, following the
  October 2026 key compromise.
- **Inspecting it:** `roots()` yields the trusted certificates as DER, for libraries that
  configure TLS their own way. pim-mail uses it to build lettre's SMTP parameters.
  `root_store()` is the same set as a rustls `RootCertStore`.
- **Why `init()` is needed:** it installs aws-lc-rs as rustls' process-wide crypto provider.
  Several dependencies enable different backends, so rustls can't choose one on its own.

## Features

| Feature | What it adds |
|---|---|
| `schema` | `schemars::JsonSchema` on `secrets::SecretStore` |

## Requirements

Rust 1.89 or newer.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.
