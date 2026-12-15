//! Server-side mail filters: the account's Sieve scripts, managed over ManageSieve
//! (RFC 5804, see [`crate::sieve`]). The server runs at most one script, the active one, on
//! every incoming message, whether or not any mail client is running.
//!
//! Each operation opens its own ManageSieve session (STARTTLS, then SASL PLAIN with the
//! account's stored password) and logs out afterwards. OAuth accounts are not supported.

use anyhow::{Result, bail};

use crate::config::{Account, AuthMethod};
use crate::engine::Engine;
use crate::imap::Credential;
use crate::mail_server::Connector;
use crate::sieve::{Capabilities, ScriptInfo, Security, SieveClient};

/// The account's scripts and what the server supports.
#[derive(Debug, Clone)]
pub struct SieveListing {
    pub scripts: Vec<ScriptInfo>,
    pub capabilities: Capabilities,
}

/// How storing a script went.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PutOutcome {
    /// The server's warnings about the script (from CHECKSCRIPT or PUTSCRIPT), verbatim.
    pub warnings: Option<String>,
    /// Whether the script was made the active one.
    pub activated: bool,
}

/// Validate `script` (CHECKSCRIPT, when the server has it), store it as `name`, and make it
/// the active script if `activate`. Nothing is stored if the server finds the script invalid.
pub async fn put_checked(
    client: &mut SieveClient,
    name: &str,
    script: &str,
    activate: bool,
) -> Result<PutOutcome> {
    let mut warnings = if client
        .capabilities()
        .is_rfc5804()
    {
        client
            .check_script(script)
            .await?
    } else {
        None
    };
    if let Some(w) = client
        .put_script(name, script)
        .await?
    {
        warnings = Some(w);
    }
    if activate {
        client
            .set_active(name)
            .await?;
    }
    Ok(PutOutcome {
        warnings,
        activated: activate,
    })
}

impl<C: Connector> Engine<C> {
    /// An authenticated ManageSieve session for `account`.
    async fn sieve_session(&self, account: &Account) -> Result<SieveClient> {
        if account.auth == AuthMethod::Oauth2 {
            bail!(
                "ManageSieve needs a password account; '{}' signs in with OAuth",
                account.id
            );
        }
        let Credential::Password(password) = self
            .credential(account)
            .await?
        else {
            bail!("ManageSieve needs a password account");
        };
        SieveClient::open(
            account.sieve_host(),
            account.sieve_port(),
            Security::StartTls,
            account.username(),
            &password,
        )
        .await
    }

    /// Run `f` in a fresh ManageSieve session, then log out.
    async fn with_sieve<T>(
        &self,
        account: &Account,
        f: impl AsyncFnOnce(&mut SieveClient) -> Result<T>,
    ) -> Result<T> {
        let mut client = self
            .sieve_session(account)
            .await?;
        let result = f(&mut client).await;
        client
            .logout()
            .await;
        result
    }

    /// The account's Sieve scripts (which one is active) and the server's capabilities.
    pub async fn list_sieve_scripts(&self, account: &Account) -> Result<SieveListing> {
        self.with_sieve(account, async |c: &mut SieveClient| {
            Ok(SieveListing {
                scripts: c
                    .list_scripts()
                    .await?,
                capabilities: c
                    .capabilities()
                    .clone(),
            })
        })
        .await
    }

    /// The text of script `name`.
    pub async fn get_sieve_script(&self, account: &Account, name: &str) -> Result<String> {
        self.with_sieve(account, async |c: &mut SieveClient| {
            c.get_script(name)
                .await
        })
        .await
    }

    /// Store `script` as `name`, replacing any script of that name, after the server has
    /// validated it; with `activate`, make it the active script.
    pub async fn put_sieve_script(
        &self,
        account: &Account,
        name: &str,
        script: &str,
        activate: bool,
    ) -> Result<PutOutcome> {
        self.with_sieve(account, async |c: &mut SieveClient| {
            put_checked(c, name, script, activate).await
        })
        .await
    }

    /// Make `name` the active script, or with `None` deactivate filtering altogether.
    pub async fn activate_sieve_script(&self, account: &Account, name: Option<&str>) -> Result<()> {
        self.with_sieve(account, async |c: &mut SieveClient| {
            c.set_active(name.unwrap_or(""))
                .await
        })
        .await
    }

    /// Delete script `name`. Servers refuse to delete the active script.
    pub async fn delete_sieve_script(&self, account: &Account, name: &str) -> Result<()> {
        self.with_sieve(account, async |c: &mut SieveClient| {
            c.delete_script(name)
                .await
        })
        .await
    }

    /// Rename script `old` to `new` (RFC 5804 servers only).
    pub async fn rename_sieve_script(&self, account: &Account, old: &str, new: &str) -> Result<()> {
        self.with_sieve(account, async |c: &mut SieveClient| {
            c.rename_script(old, new)
                .await
        })
        .await
    }
}
