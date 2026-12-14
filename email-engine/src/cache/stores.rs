//! Opening the on-disk cache and queue at startup, with the plan's fallbacks.
//!
//! - `[cache] enabled = false` → no stores: every tool talks to the server.
//! - Either store locked by another process → no stores, and a warning: one email-mcp at a
//!   time uses the cache; the others run uncached and unqueued.
//! - The cache's schema changed or its files are unreadable → it was rebuilt empty; the
//!   queue is replayed into it and mailboxes resync on demand.
//! - The queue's schema changed → an error: pending changes are never thrown away.

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Result, anyhow};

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
    /// Run without a cache, for this reason (to log).
    Uncached(String),
}

/// Open the stores in the configured directories (see [`config::cache_dir`] and
/// [`config::queue_dir`]).
pub fn open_stores(cfg: &CacheConfig) -> Result<Opened> {
    if !cfg.enabled {
        return Ok(Opened::Uncached(
            "the cache is disabled in the configuration".into(),
        ));
    }
    open_stores_in(config::cache_dir()?, config::queue_dir()?)
}

/// [`open_stores`] in explicit directories. The queue is opened first: if it is locked,
/// another process owns both, and the cache is left alone.
pub fn open_stores_in(cache_dir: PathBuf, queue_dir: PathBuf) -> Result<Opened> {
    let queue = match DiskQueue::open(&queue_dir) {
        Ok(q) => q,
        Err(OpenError::Locked(dir)) => return Ok(Opened::Uncached(locked(&dir))),
        Err(e @ OpenError::SchemaMismatch { .. }) => {
            return Err(anyhow!(
                "{e}; the queue holds changes not yet made on the server, so it is left as it \
                 is. Set [cache] enabled = false to run without it."
            ));
        }
        Err(OpenError::Other(e)) => {
            return Err(e.context(format!("opening {}", queue_dir.display())));
        }
    };
    let cache = match DiskCache::open(&cache_dir) {
        Ok(c) => c,
        Err(OpenError::Locked(dir)) => return Ok(Opened::Uncached(locked(&dir))),
        Err(OpenError::SchemaMismatch { dir, detail }) => {
            // DiskCache rebuilds instead of reporting this; treat it as unusable if it ever does.
            return Ok(Opened::Uncached(format!(
                "the cache in {} could not be used: {detail}",
                dir.display()
            )));
        }
        Err(OpenError::Other(e)) => {
            return Err(e.context(format!("opening {}", cache_dir.display())));
        }
    };
    let mut notes = vec![];
    if let Some(why) = cache.rebuilt() {
        notes.push(format!(
            "the cache in {} was rebuilt: {why}",
            cache_dir.display()
        ));
    }
    Ok(Opened::Stores(Stores {
        cache: Arc::new(cache),
        queue: Arc::new(queue),
        notes,
    }))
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
        let Opened::Stores(first) = open_stores_in(c.clone(), q.clone()).unwrap() else {
            panic!("expected stores");
        };
        assert!(
            first
                .notes
                .is_empty()
        );
        match open_stores_in(c, q).unwrap() {
            Opened::Uncached(why) => assert!(why.contains("another email-mcp"), "{why}"),
            Opened::Stores(_) => panic!("the stores are locked"),
        }
        drop(first);
    }

    #[test]
    fn disabled_means_uncached() {
        assert!(matches!(
            open_stores(&CacheConfig {
                enabled: false,
                ..Default::default()
            })
            .unwrap(),
            Opened::Uncached(_)
        ));
    }
}
