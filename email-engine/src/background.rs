//! Background upkeep of the on-disk stores (cache plan step 4.4): every account's INBOX is
//! synced periodically so listing it is instant, the cache is flushed to disk on a timer (its
//! writes skip fsync, being rebuildable), and both stores are merged (compacted) hourly.
//! [`Background::shutdown`] stops it all and flushes the cache one last time.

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

/// The running background tasks (see [`spawn_background`]).
pub struct Background {
    tasks: Vec<tokio::task::JoinHandle<()>>,
    stop: tokio::sync::watch::Sender<bool>,
    cache: Arc<DiskCache>,
}

impl Background {
    /// Stop every task and wait for it to end — a flush or merge already running finishes
    /// first, an INBOX sync in progress is abandoned (its checkpoint is written last, so the
    /// next sync redoes it) — abort `others` (e.g. the command worker: an interrupted
    /// command is verified at the next start), then flush the cache to disk.
    pub async fn shutdown(self, others: impl IntoIterator<Item = tokio::task::JoinHandle<()>>) {
        let _ = self
            .stop
            .send(true);
        for t in self.tasks {
            let _ = t.await;
        }
        for t in others {
            t.abort();
            let _ = t.await;
        }
        let c = self.cache;
        match tokio::task::spawn_blocking(move || c.sync()).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => tracing::warn!("flushing the cache at shutdown: {e:#}"),
            Err(e) => tracing::warn!("flushing the cache at shutdown: {e}"),
        }
    }
}

/// Wait for the next tick; `false` once `stop` is set (or its sender is gone).
async fn next_tick(
    tick: &mut tokio::time::Interval,
    stop: &mut tokio::sync::watch::Receiver<bool>,
) -> bool {
    if *stop.borrow() {
        return false;
    }
    tokio::select! {
        _ = tick.tick() => true,
        _ = stop.changed() => false,
    }
}

/// Start the background tasks. The INBOX sync holds only a weak reference to the engine and
/// stops once it is dropped; the flush and merge tasks own the stores and run until
/// [`Background::shutdown`] (or the runtime ends).
pub fn spawn_background<C: Connector>(
    engine: &Arc<Engine<C>>,
    cache: Arc<DiskCache>,
    queue: Arc<DiskQueue>,
    opts: BackgroundOptions,
) -> Background {
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let final_flush = cache.clone();
    let weak = Arc::downgrade(engine);
    let mut halt = stopped.clone();
    let inbox = tokio::spawn(async move {
        let mut tick = tokio::time::interval(opts.inbox_sync);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        while next_tick(&mut tick, &mut halt).await {
            let Some(engine) = weak.upgrade() else {
                return;
            };
            tokio::select! {
                _ = sync_inboxes(&engine) => {}
                _ = halt.changed() => return,
            }
        }
    });
    let flush_cache = cache.clone();
    let mut halt = stopped.clone();
    let flush = tokio::spawn(async move {
        let mut tick = tokio::time::interval(opts.cache_flush);
        tick.tick()
            .await;
        while next_tick(&mut tick, &mut halt).await {
            let c = flush_cache.clone();
            match tokio::task::spawn_blocking(move || c.sync()).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => tracing::warn!("flushing the cache: {e:#}"),
                Err(e) => tracing::warn!("flushing the cache: {e}"),
            }
        }
    });
    let mut halt = stopped;
    let merge = tokio::spawn(async move {
        let mut tick = tokio::time::interval(opts.merge);
        tick.tick()
            .await;
        while next_tick(&mut tick, &mut halt).await {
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
    Background {
        tasks: vec![inbox, flush, merge],
        stop,
        cache: final_flush,
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::fake::FakeServer;

    #[tokio::test]
    async fn shutdown_stops_every_task_and_releases_the_stores() {
        let tmp = tempfile::tempdir().unwrap();
        let cache = Arc::new(
            DiskCache::open(
                &tmp.path()
                    .join("cache"),
            )
            .unwrap(),
        );
        let queue = Arc::new(
            DiskQueue::open(
                &tmp.path()
                    .join("queue"),
            )
            .unwrap(),
        );
        let engine = Arc::new(Engine::with_connector(
            Config::default(),
            FakeServer::new().connector(),
        ));
        let bg = spawn_background(
            &engine,
            cache.clone(),
            queue.clone(),
            BackgroundOptions {
                inbox_sync: Duration::from_millis(5),
                cache_flush: Duration::from_millis(5),
                merge: Duration::from_millis(5),
            },
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
        let worker = tokio::spawn(std::future::pending::<()>());
        bg.shutdown([worker])
            .await;
        assert_eq!(Arc::strong_count(&cache), 1, "no task holds the cache");
        assert_eq!(Arc::strong_count(&queue), 1, "no task holds the queue");
    }
}
