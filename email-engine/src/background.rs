//! Background upkeep of the on-disk stores (cache plan step 4.4): every account's INBOX is
//! synced periodically so listing it is instant, the cache is flushed to disk on a timer (its
//! writes skip fsync, being rebuildable), and both stores are merged (compacted) hourly.

use std::sync::Arc;
use std::time::Duration;

use crate::cache::disk::{DiskCache, DiskQueue};
use crate::engine::Engine;
use crate::mail_server::Connector;

/// Intervals for [`spawn_background`].
#[derive(Debug, Clone, Copy)]
pub struct BackgroundOptions {
    /// Sync each account's INBOX this often.
    pub inbox_sync: Duration,
    /// Flush the cache to disk this often.
    pub cache_flush: Duration,
    /// Merge both stores this often.
    pub merge: Duration,
}

impl Default for BackgroundOptions {
    fn default() -> Self {
        BackgroundOptions {
            inbox_sync: Duration::from_secs(5 * 60),
            cache_flush: Duration::from_secs(60),
            merge: Duration::from_secs(60 * 60),
        }
    }
}

/// Start the background tasks. They hold only a weak reference to the engine and stop when
/// it is dropped.
pub fn spawn_background<C: Connector>(
    engine: &Arc<Engine<C>>,
    cache: Arc<DiskCache>,
    queue: Arc<DiskQueue>,
    opts: BackgroundOptions,
) -> Vec<tokio::task::JoinHandle<()>> {
    let weak = Arc::downgrade(engine);
    let inbox = tokio::spawn(async move {
        let mut tick = tokio::time::interval(opts.inbox_sync);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick()
                .await;
            let Some(engine) = weak.upgrade() else {
                return;
            };
            sync_inboxes(&engine).await;
        }
    });
    let flush_cache = cache.clone();
    let flush = tokio::spawn(async move {
        let mut tick = tokio::time::interval(opts.cache_flush);
        tick.tick()
            .await;
        loop {
            tick.tick()
                .await;
            let c = flush_cache.clone();
            match tokio::task::spawn_blocking(move || c.sync()).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => tracing::warn!("flushing the cache: {e:#}"),
                Err(e) => tracing::warn!("flushing the cache: {e}"),
            }
        }
    });
    let merge = tokio::spawn(async move {
        let mut tick = tokio::time::interval(opts.merge);
        tick.tick()
            .await;
        loop {
            tick.tick()
                .await;
            let (c, q) = (cache.clone(), queue.clone());
            let merged = tokio::task::spawn_blocking(move || {
                c.merge()?;
                q.merge()
            })
            .await;
            match merged {
                Ok(Ok(())) => tracing::debug!("merged the cache and queue stores"),
                Ok(Err(e)) => tracing::warn!("merging the stores: {e:#}"),
                Err(e) => tracing::warn!("merging the stores: {e}"),
            }
        }
    });
    vec![inbox, flush, merge]
}

/// Sync every account's INBOX once, one account at a time. Accounts that are not signed in,
/// or whose server is unreachable, are skipped until the next round.
pub async fn sync_inboxes<C: Connector>(engine: &Engine<C>) {
    let accounts = engine
        .config
        .read()
        .await
        .accounts
        .clone();
    for account in accounts {
        match engine
            .ensure_synced(&account, "INBOX", true)
            .await
        {
            Ok(s)
                if s.stale
                    .is_none() =>
            {
                tracing::debug!("background sync of {} INBOX done", account.id)
            }
            Ok(s) => tracing::debug!(
                "background sync of {} INBOX failed: {}",
                account.id,
                s.stale
                    .unwrap_or_default()
            ),
            Err(e) => tracing::debug!("background sync of {} INBOX failed: {e:#}", account.id),
        }
    }
}
