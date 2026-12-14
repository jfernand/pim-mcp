//! Opening the on-disk cache and queue at startup, with the plan's fallbacks.
//!
//! - `[cache] enabled = false` → no stores: every tool talks to the server.
//! - Either store locked by another process → no stores, and a warning: one email-mcp at a
//!   time uses the cache; the others run uncached and unqueued.
//! - The cache's schema changed or its files are unreadable → it was rebuilt empty; the
//!   queue is replayed into it and mailboxes resync on demand.
//! - The queue's schema changed → no stores, reported as [`Opened::Unusable`]: the queue is
//!   left exactly as it is (pending changes are never thrown away) and the server runs
//!   uncached rather than refusing to start.
//! - Any other failure to open either store (I/O, permissions, no home directory) → no
//!   stores, [`Opened::Unusable`] too.

use std::path::PathBuf;
use std::sync::Arc;

use super::disk::{DiskCache, DiskQueue, OpenError};
use crate::config::{self, CacheConfig};

/// Both stores, opened.
pub struct Stores {
    pub cache: Arc<DiskCache>,
    pub queue: Arc<DiskQueue>,
    /// Things the caller should log: a rebuilt cache, for instance.
    pub notes: Vec<String>,
}

/// What [`open_stores`] decided.
pub enum Opened {
    Stores(Stores),
    /// Run without a cache, for this reason (to log): disabled, or held by another process.
    Uncached(String),
    /// Run without a cache because a store could not be opened: something is wrong that the
    /// user should fix. Log it prominently.
    Unusable(String),
}

/// Open the stores in the configured directories (see [`config::cache_dir`] and
/// [`config::queue_dir`]). Never fails: whatever goes wrong means running uncached.
pub fn open_stores(cfg: &CacheConfig) -> Opened {
    if !cfg.enabled {
        return Opened::Uncached("the cache is disabled in the configuration".into());
    }
    let dirs = config::cache_dir().and_then(|c| Ok((c, config::queue_dir()?)));
    match dirs {
        Ok((cache, queue)) => open_stores_in(cache, queue),
        Err(e) => Opened::Unusable(format!(
            "could not locate the cache directories ({e:#}); running without the cache"
        )),
    }
}

/// [`open_stores`] in explicit directories. The queue is opened first: if it is locked,
/// another process owns both, and the cache is left alone.
pub fn open_stores_in(cache_dir: PathBuf, queue_dir: PathBuf) -> Opened {
    let queue = match DiskQueue::open(&queue_dir) {
        Ok(q) => q,
        Err(OpenError::Locked(dir)) => return Opened::Uncached(locked(&dir)),
        Err(e @ OpenError::SchemaMismatch { .. }) => {
            return Opened::Unusable(format!(
                "{e}. The queue in {} holds changes not yet made on the server, so it is left \
                 exactly as it is and nothing in it is lost; running without the cache and \
                 queue until it can be opened (a newer email-mcp may be needed)",
                queue_dir.display()
            ));
        }
        Err(OpenError::Other(e)) => {
            return Opened::Unusable(format!(
                "could not open the queue in {} ({e:#}); pending changes in it are kept. \
                 Running without the cache and queue",
                queue_dir.display()
            ));
        }
    };
    let cache = match DiskCache::open(&cache_dir) {
        Ok(c) => c,
        Err(OpenError::Locked(dir)) => return Opened::Uncached(locked(&dir)),
        Err(OpenError::SchemaMismatch { dir, detail }) => {
            // DiskCache rebuilds instead of reporting this; treat it as unusable if it ever does.
            return Opened::Unusable(format!(
                "the cache in {} could not be used: {detail}; running without the cache",
                dir.display()
            ));
        }
        Err(OpenError::Other(e)) => {
            return Opened::Unusable(format!(
                "could not open the cache in {} ({e:#}); running without the cache",
                cache_dir.display()
            ));
        }
    };
    let mut notes = vec![];
    if let Some(why) = cache.rebuilt() {
        notes.push(format!(
            "the cache in {} was rebuilt: {why}",
            cache_dir.display()
        ));
    }
    Opened::Stores(Stores {
        cache: Arc::new(cache),
        queue: Arc::new(queue),
        notes,
    })
}

fn locked(dir: &std::path::Path) -> String {
    format!(
        "{} is in use by another email-mcp process; running without the cache",
        dir.display()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opens_both_and_a_second_opener_runs_uncached() {
        let tmp = tempfile::tempdir().unwrap();
        let (c, q) = (
            tmp.path()
                .join("cache"),
            tmp.path()
                .join("queue"),
        );
        let Opened::Stores(first) = open_stores_in(c.clone(), q.clone()) else {
            panic!("expected stores");
        };
        assert!(
            first
                .notes
                .is_empty()
        );
        match open_stores_in(c, q) {
            Opened::Uncached(why) => assert!(why.contains("another email-mcp"), "{why}"),
            _ => panic!("the stores are locked"),
        }
        drop(first);
    }

    #[test]
    fn an_unopenable_store_means_uncached_not_an_error() {
        let tmp = tempfile::tempdir().unwrap();
        // A file where the queue directory should be.
        let q = tmp
            .path()
            .join("queue");
        std::fs::write(&q, "not a directory").unwrap();
        match open_stores_in(
            tmp.path()
                .join("cache"),
            q,
        ) {
            Opened::Unusable(why) => assert!(why.contains("queue"), "{why}"),
            _ => panic!("expected Unusable"),
        }
    }

    #[test]
    fn a_queue_with_another_schema_means_uncached_and_is_kept() {
        use yabiir_tables::{Codec, Compress, Db, Options, Raw, Schema, TableDef};
        const COMMANDS_V0: TableDef<u64, Vec<u8>, Raw> =
            TableDef::new(1, "commands", 0, Codec::new(Compress::None));
        const SCHEMA_V0: Schema<'static> = Schema::new(&[COMMANDS_V0.info()]);
        let tmp = tempfile::tempdir().unwrap();
        let q = tmp
            .path()
            .join("queue");
        {
            let db = Db::open(&q, Options::default(), &SCHEMA_V0).unwrap();
            db.table(&COMMANDS_V0)
                .unwrap()
                .put(&1, &b"old format".to_vec())
                .unwrap();
        }
        match open_stores_in(
            tmp.path()
                .join("cache"),
            q.clone(),
        ) {
            Opened::Unusable(why) => {
                assert!(why.contains("left exactly as it is"), "{why}")
            }
            _ => panic!("expected Unusable"),
        }
        let db = Db::open(&q, Options::default(), &SCHEMA_V0).unwrap();
        assert_eq!(
            db.table(&COMMANDS_V0)
                .unwrap()
                .get(&1)
                .unwrap(),
            Some(b"old format".to_vec())
        );
    }

    #[test]
    fn disabled_means_uncached() {
        assert!(matches!(
            open_stores(&CacheConfig {
                enabled: false,
                ..Default::default()
            }),
            Opened::Uncached(_)
        ));
    }
}
