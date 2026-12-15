//! Sending mail, drafts, replies and forwards.

use anyhow::{Result, anyhow, bail};
use mail_parser::MessageParser;

use crate::cache::queue::Op as QueuedOp;
use crate::cache::worker::CommandStatus;
use crate::compose::{self, Compose};
use crate::config::Account;
use crate::engine::Engine;
use crate::imap::{self, SpecialUse};
use crate::mail_server::{Connector, FlagOp, MailServer};
use crate::queued::Mutation;
use crate::smtp;

/// What happened besides the send itself.
#[derive(Debug, Clone, Default)]
pub struct SendReport {
    /// E.g. where the Sent copy went, or why saving it failed.
    pub notes: Vec<String>,
    /// How filing the Sent copy went: `None` if the account does not save one or it could not
    /// even be attempted (see `notes`). Queued through the cache when it is enabled.
    pub sent_copy: Option<Mutation>,
}

impl<C: Connector> Engine<C> {
    /// Send over SMTP, file a copy in Sent if the account's `save_sent` is on, and mark
    /// `answered` (mailbox, UID) as answered. Failing to file the copy does not fail the send.
    pub async fn send(
        &self,
        account: &Account,
        c: &Compose,
        answered: Option<(&str, u32)>,
    ) -> Result<SendReport> {
        if c.to
            .is_empty()
            && c.cc
                .is_empty()
            && c.bcc
                .is_empty()
        {
            bail!("no recipients");
        }
        let msg = compose::build(account, c, false)?;
        let raw = msg.formatted();
        let cred = self
            .credential(account)
            .await?;
        smtp::send(account, &cred, msg.envelope(), &raw).await?;

        let mut report = SendReport::default();
        if account.save_sent {
            if self.queued_mode() {
                // The Sent copy goes through the queue: applied (on its next sync) and
                // retried until confirmed, even across restarts.
                let queued = match self
                    .resolve_destination(account, "sent")
                    .await
                {
                    Ok(sent) => self
                        .enqueue_op(
                            account,
                            QueuedOp::Append {
                                mailbox: sent.clone(),
                                flags: vec!["\\Seen".into()],
                                raw: raw.clone(),
                            },
                            self.mutation_wait(),
                        )
                        .await
                        .map(|m| (sent, m)),
                    Err(e) => Err(e),
                };
                report
                    .notes
                    .push(match &queued {
                        Ok((sent, m)) => match &m.status {
                            CommandStatus::Done => format!("copy saved to {sent}"),
                            CommandStatus::Queued => format!(
                                "copy to {sent} queued (command {}); not yet confirmed by the server",
                                m.commands[0]
                            ),
                            CommandStatus::Failed { error } => {
                                format!("sent, but saving a copy to {sent} failed: {error}")
                            }
                        },
                        Err(e) => format!("sent, but saving a copy to Sent failed: {e:#}"),
                    });
                report.sent_copy = queued
                    .ok()
                    .map(|(_, m)| m);
            } else {
                let r = self
                    .with_session(account, None, async |s| {
                        let sent = imap::find_special(s, SpecialUse::Sent).await?;
                        s.append(&sent, &["\\Seen".into()], &raw)
                            .await?;
                        Ok(sent)
                    })
                    .await;
                report
                    .notes
                    .push(match &r {
                        Ok(sent) => format!("copy saved to {sent}"),
                        Err(e) => format!("sent, but saving a copy to Sent failed: {e:#}"),
                    });
                if let Ok(sent) = &r {
                    self.note_direct_change(account, sent, &[]);
                    report.sent_copy = Some(Mutation::direct());
                }
            }
        }
        if let Some((mailbox, uid)) = answered {
            let mailbox = crate::mailboxes::canonical_mailbox(mailbox);
            // Best effort, and not waited for: the send already succeeded.
            let queued = self
                .enqueue_for(account, mailbox, None, |uidvalidity| QueuedOp::SetFlags {
                    mailbox: mailbox.to_owned(),
                    uidvalidity,
                    uids: vec![uid],
                    add: vec!["\\Answered".into()],
                    remove: vec![],
                })
                .await;
            if !matches!(queued, Ok(Some(_))) {
                let _ = self
                    .with_session(account, Some(mailbox), async |s| {
                        s.store_flags(&[uid], FlagOp::Add, &["\\Answered".into()])
                            .await
                    })
                    .await;
                self.note_direct_change(account, mailbox, &[]);
            }
        }
        Ok(report)
    }

    /// Save a draft, replacing draft `replace_uid` if given. Returns the Drafts mailbox.
    pub async fn save_draft(
        &self,
        account: &Account,
        c: &Compose,
        replace_uid: Option<u32>,
    ) -> Result<String> {
        let raw = compose::build(account, c, true)?.formatted();
        // Drafts are not queued; keep the cache in step by hand. The mailbox is known only
        // once found, so it is reported out of the session even when a later step fails.
        let mut found = None;
        let r = self
            .with_session(account, None, async |s| {
                let drafts = imap::find_special(s, SpecialUse::Drafts).await?;
                found = Some(drafts.clone());
                s.append(&drafts, &["\\Draft".into(), "\\Seen".into()], &raw)
                    .await?;
                if let Some(old) = replace_uid {
                    s.select(&drafts, false)
                        .await?;
                    s.store_flags(&[old], FlagOp::Add, &["\\Deleted".into()])
                        .await?;
                    imap::expunge_uids(s, &[old]).await?;
                }
                Ok(drafts)
            })
            .await;
        if let Some(drafts) = &found {
            let removed: &[u32] = match (&r, replace_uid) {
                (Ok(_), Some(old)) => &[old],
                _ => &[],
            };
            self.note_direct_change(account, drafts, removed);
        }
        r
    }

    /// A threaded reply to message `uid` in `mailbox`, quoting the original.
    pub async fn reply_to(
        &self,
        account: &Account,
        mailbox: &str,
        uid: u32,
        body: &str,
        html: Option<String>,
        reply_all: bool,
    ) -> Result<Compose> {
        let raw = self
            .fetch_message(account, mailbox, uid, false)
            .await?
            .raw;
        let orig = MessageParser::default()
            .parse(&raw)
            .ok_or_else(|| anyhow!("could not parse original message"))?;
        Ok(compose::reply(account, &orig, body, html, reply_all))
    }

    /// A forward of message `uid` in `mailbox` to `to`, with `body` above it.
    pub async fn forward(
        &self,
        account: &Account,
        mailbox: &str,
        uid: u32,
        to: Vec<String>,
        body: &str,
        include_attachments: bool,
    ) -> Result<Compose> {
        let raw = self
            .fetch_message(account, mailbox, uid, false)
            .await?
            .raw;
        let orig = MessageParser::default()
            .parse(&raw)
            .ok_or_else(|| anyhow!("could not parse original message"))?;
        Ok(compose::forward(&orig, to, body, include_attachments))
    }

    /// Send draft `uid` from the Drafts mailbox, then remove the draft. Returns what was sent,
    /// the send report, and whether the draft was removed.
    pub async fn send_draft(
        &self,
        account: &Account,
        uid: u32,
    ) -> Result<(Compose, SendReport, bool)> {
        let drafts = self
            .resolve_mailbox(account, "drafts")
            .await?;
        let raw = self
            .fetch_message(account, &drafts, uid, false)
            .await?
            .raw;
        let msg = MessageParser::default()
            .parse(&raw)
            .ok_or_else(|| anyhow!("could not parse draft"))?;
        let c = compose::from_draft(&msg);
        let report = self
            .send(account, &c, None)
            .await?;
        let removed = self
            .remove_sent_draft(account, &drafts, uid)
            .await;
        Ok((c, report, removed))
    }

    /// Expunge draft `uid` from `drafts` once it has been sent, and drop it from the cache
    /// at once: a cached copy left behind would let `send_draft` read — and send — it again.
    /// Whether the server removed it.
    pub(crate) async fn remove_sent_draft(
        &self,
        account: &Account,
        drafts: &str,
        uid: u32,
    ) -> bool {
        let removed = self
            .with_session(account, Some(drafts), async |s| {
                s.store_flags(&[uid], FlagOp::Add, &["\\Deleted".into()])
                    .await?;
                imap::expunge_uids(s, &[uid]).await
            })
            .await
            .is_ok();
        // Even if the server did not confirm it, the draft may be gone: resync, and never
        // serve the cached body again.
        self.note_direct_change(account, drafts, &[uid]);
        removed
    }
}
