//! The on-disk stores (cache plan step 3.3): [`DiskCache`], a [`CacheTables`] on
//! `yabiir-tables`, and [`DiskQueue`], a [`QueueStore`]. Each is one yabiir store in its own
//! directory (0700, files 0600), opened with a sorted keydir and a fixed [`Schema`].
//!
//! The two differ in what a damaged or outdated store means. The cache is a view that can be
//! rebuilt: a schema mismatch or a store that will not open is wiped and started over, and
//! [`DiskCache::rebuilt`] says so (the caller replays the queue into it and syncs on demand).
//! The queue is the source of truth: it is opened with every write fsynced, and a mismatch is
//! an error ([`OpenError::SchemaMismatch`]); it is never wiped.
//!
//! Both are synchronous, like yabiir; async callers wrap them in `spawn_blocking`.

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Bound;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};
use yabiir_tables::yabiir::{self, Direction};
use yabiir_tables::{
    Codec, Compress, Cond, Db, Format, Json, Key, KeyPart, Options, Postcard, Raw, Schema,
    TableDef, prefix,
};

use super::memory::Snapshot;
use super::queue::{Command, QueueStore, Stored};
use super::{CacheTables, CachedMessage, MailboxList, MailboxState};
use crate::config::ensure_private_dir;
use crate::envelope::{Envelope, FlagState};

#[cfg(test)]
mod tests;

/// `(account, mailbox)`.
type MailboxKey = (String, String);
/// `(account, mailbox, uidvalidity, uid)`.
type MsgKey = (String, String, u32, u32);

/// lz4 only pays above this size (and is only kept when it shrinks the value).
const LZ4: Compress = Compress::Lz4 { min_size: 512 };

/// Per-mailbox sync checkpoints.
pub const MAILBOXES: TableDef<MailboxKey, MailboxState, Json> =
    TableDef::new(1, "mailboxes", 1, Codec::new(Compress::None));
/// Each account's cached LIST.
pub const MAILBOX_LIST: TableDef<String, MailboxList, Json> =
    TableDef::new(2, "mailbox_list", 1, Codec::new(Compress::None));
/// Immutable envelopes, written once per message.
pub const ENVELOPES: TableDef<MsgKey, Envelope, Json> =
    TableDef::new(3, "envelopes", 1, Codec::new(LZ4));
/// Flags, rewritten on every change: small, so compact postcard and no compression.
pub const FLAGS: TableDef<MsgKey, FlagState, Postcard> =
    TableDef::new(4, "flags", 1, Codec::new(Compress::None));
/// Raw RFC 822 bodies.
pub const BODIES: TableDef<MsgKey, Vec<u8>, Raw> = TableDef::new(5, "bodies", 1, Codec::new(LZ4));
/// Plain text extracted from each body, UTF-8.
pub const TEXTS: TableDef<MsgKey, Vec<u8>, Raw> = TableDef::new(6, "texts", 1, Codec::new(LZ4));

/// The cache store's tables. Bumping a table's version (or changing its format) makes the next
/// open wipe the cache.
pub const CACHE_SCHEMA: Schema<'static> = Schema::new(&[
    MAILBOXES.info(),
    MAILBOX_LIST.info(),
    ENVELOPES.info(),
    FLAGS.info(),
    BODIES.info(),
    TEXTS.info(),
]);

/// Queued commands by `seq`. lz4 above 512 bytes: an `Append` carries a whole message, which
/// JSON writes as an array of numbers.
pub const COMMANDS: TableDef<u64, Command, Json> = TableDef::new(1, "commands", 1, Codec::new(LZ4));

/// The queue's own records, by name: [`SEQ_HIGH_WATER`].
pub const QUEUE_META: TableDef<String, u64, Json> =
    TableDef::new(2, "meta", 1, Codec::new(Compress::None));

/// [`QUEUE_META`] key of the highest `seq` ever handed out.
pub const SEQ_HIGH_WATER: &str = "seq_high_water";

/// The queue store's tables. Adding a table needs nothing (an older store simply lacks it);
/// changing one needs a migration: the queue is never wiped.
pub const QUEUE_SCHEMA: Schema<'static> = Schema::new(&[COMMANDS.info(), QUEUE_META.info()]);

/// Keys per write batch when deleting a range.
const DELETE_CHUNK: usize = 1024;

/// Why a store could not be opened.
#[derive(Debug)]
pub enum OpenError {
    /// Another read-write handle — another email-mcp process, most likely — has the store.
    /// The caller runs uncached and unqueued (a read-only handle is no fallback: it is a
    /// snapshot the owner's merge can invalidate).
    Locked(PathBuf),
    /// The queue was written with other tables than this version declares. Nothing was
    /// written; migrating it is future work. (The cache never reports this: it rebuilds.)
    SchemaMismatch { dir: PathBuf, detail: String },
    /// Anything else (I/O, permissions).
    Other(anyhow::Error),
}

impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OpenError::Locked(dir) => write!(
                f,
                "{} is in use by another process (is another email-mcp running?)",
                dir.display()
            ),
            OpenError::SchemaMismatch { dir, detail } => {
                write!(f, "{} has an unexpected layout: {detail}", dir.display())
            }
            OpenError::Other(e) => write!(f, "{e:#}"),
        }
    }
}

impl std::error::Error for OpenError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            OpenError::Other(e) => Some(e.as_ref()),
            _ => None,
        }
    }
}

impl From<yabiir_tables::Error> for OpenError {
    fn from(e: yabiir_tables::Error) -> Self {
        OpenError::Other(e.into())
    }
}

impl From<anyhow::Error> for OpenError {
    fn from(e: anyhow::Error) -> Self {
        OpenError::Other(e)
    }
}

fn options(sync_on_put: bool) -> Options {
    Options {
        should_sync_on_put: sync_on_put,
        ..Options::default()
    }
}

fn condition_failed(e: &yabiir_tables::Error) -> bool {
    matches!(
        e,
        yabiir_tables::Error::Store(yabiir::Error::ConditionFailed { .. })
    )
}

/// Whether `name` is one of yabiir's files: data and hint files, and the lock file.
fn is_store_file(name: &str) -> bool {
    name.ends_with(".bitcask.data") || name.ends_with(".bitcask.hint") || name == ".bitcask.lock"
}

/// Make yabiir's files in `dir` 0600 (only those: the directory may be one the user named).
/// yabiir creates its files with the process umask; the directory's 0700 is what keeps
/// others out, this keeps the files private too should the directory's mode ever be loosened.
/// Run after open and after every sync / merge, which may have started new files.
fn restrict_files(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for entry in std::fs::read_dir(dir).with_context(|| format!("listing {}", dir.display()))? {
            let entry = entry?;
            if !is_store_file(
                &entry
                    .file_name()
                    .to_string_lossy(),
            ) {
                continue;
            }
            let meta = entry.metadata()?;
            if meta.is_file()
                && meta
                    .permissions()
                    .mode()
                    & 0o777
                    != 0o600
            {
                std::fs::set_permissions(entry.path(), std::fs::Permissions::from_mode(0o600))
                    .with_context(|| {
                        format!(
                            "restricting {}",
                            entry
                                .path()
                                .display()
                        )
                    })?;
            }
        }
    }
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

/// Remove yabiir's data and hint files from `dir` (never anything else: the directory may be
/// one the user named).
fn remove_store_files(dir: &Path) -> Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if is_store_file(&name) && name != ".bitcask.lock" {
            std::fs::remove_file(entry.path()).with_context(|| {
                format!(
                    "removing {}",
                    entry
                        .path()
                        .display()
                )
            })?;
        }
    }
    Ok(())
}

fn msg_key(acct: &str, mbox: &str, uidv: u32, uid: u32) -> MsgKey {
    (acct.to_owned(), mbox.to_owned(), uidv, uid)
}

// ---------------------------------------------------------------------------------------------
// The cache
// ---------------------------------------------------------------------------------------------

/// The message cache on disk. Writes are not fsynced (the cache is rebuildable); call
/// [`sync`](Self::sync) on a timer to bound what a power loss can take.
pub struct DiskCache {
    db: Db,
    dir: PathBuf,
    rebuilt: Option<String>,
}

impl DiskCache {
    /// Open (creating if needed) the cache in `dir`, private to the user.
    ///
    /// A store written with other tables, or one that cannot be read, is wiped and rebuilt
    /// empty: see [`rebuilt`](Self::rebuilt). Fails with [`OpenError::Locked`] if another
    /// process has it open.
    pub fn open(dir: &Path) -> Result<DiskCache, OpenError> {
        ensure_private_dir(dir)?;
        let opts = options(false);
        let (db, rebuilt) = match Db::open(dir, opts.clone(), &CACHE_SCHEMA) {
            Ok(db) => (db, None),
            Err(yabiir_tables::Error::AlreadyLocked) => {
                return Err(OpenError::Locked(dir.to_owned()));
            }
            Err(
                e @ (yabiir_tables::Error::SchemaMismatch(_)
                | yabiir_tables::Error::CorruptSchema(_)),
            ) => {
                // Wipe through the store, keeping its lock. A crash part-way leaves keys
                // without the record (deleted first, as id 0 sorts first), which the next open
                // reports as a mismatch again.
                let mut db = match Db::open_unchecked(dir, opts) {
                    Ok(db) => db,
                    Err(yabiir_tables::Error::AlreadyLocked) => {
                        return Err(OpenError::Locked(dir.to_owned()));
                    }
                    Err(e) => return Err(e.into()),
                };
                db.wipe()?;
                db.write_schema(&CACHE_SCHEMA)?;
                (db, Some(e.to_string()))
            }
            Err(yabiir_tables::Error::Store(e))
                if !matches!(&e, yabiir::Error::Io(io)
                    if io.kind() == std::io::ErrorKind::PermissionDenied) =>
            {
                // yabiir could not read its files: start over without them.
                remove_store_files(dir)?;
                let db = match Db::open(dir, opts, &CACHE_SCHEMA) {
                    Ok(db) => db,
                    Err(yabiir_tables::Error::AlreadyLocked) => {
                        return Err(OpenError::Locked(dir.to_owned()));
                    }
                    Err(e) => return Err(e.into()),
                };
                (
                    db,
                    Some(format!(
                        "the store could not be read ({e}), so it was removed"
                    )),
                )
            }
            Err(e) => return Err(e.into()),
        };
        restrict_files(dir)?;
        Ok(DiskCache {
            db,
            dir: dir.to_owned(),
            rebuilt,
        })
    }

    /// Why the store was wiped when it was opened, if it was. The caller should log it,
    /// replay the queue into the (now empty) cache, and let reads sync on demand.
    pub fn rebuilt(&self) -> Option<&str> {
        self.rebuilt
            .as_deref()
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Make every write so far durable. For a timer: cache writes are not fsynced.
    pub fn sync(&self) -> Result<()> {
        self.db
            .sync()?;
        restrict_files(&self.dir)
    }

    /// Reclaim the space of replaced and deleted records (hourly, off the async runtime).
    pub fn merge(&self) -> Result<()> {
        self.db
            .merge()?;
        restrict_files(&self.dir)
    }

    /// A copy of everything stored, in [`MemCache`](super::MemCache)'s form: for comparing a
    /// disk cache with the in-memory reference in tests.
    pub fn snapshot(&self) -> Result<Snapshot> {
        let mut s = Snapshot {
            states: self
                .db
                .table(&MAILBOXES)?
                .all()
                .entries()?
                .into_iter()
                .collect(),
            lists: self
                .db
                .table(&MAILBOX_LIST)?
                .all()
                .entries()?
                .into_iter()
                .collect(),
            envelopes: self
                .db
                .table(&ENVELOPES)?
                .all()
                .entries()?
                .into_iter()
                .collect(),
            flags: self
                .db
                .table(&FLAGS)?
                .all()
                .entries()?
                .into_iter()
                .collect(),
            bodies: self
                .db
                .table(&BODIES)?
                .all()
                .entries()?
                .into_iter()
                .collect(),
            texts: BTreeMap::new(),
        };
        for (k, t) in self
            .db
            .table(&TEXTS)?
            .all()
            .entries()?
        {
            s.texts
                .insert(
                    k,
                    String::from_utf8(t).context("a cached text is not UTF-8")?,
                );
        }
        Ok(s)
    }

    /// Delete the keys of `def` in `(lo, hi)`, a write batch per [`DELETE_CHUNK`] keys.
    fn delete_range<V, F: Format<V>>(
        &self,
        def: &TableDef<MsgKey, V, F>,
        lo: &Bound<MsgKey>,
        hi: &Bound<MsgKey>,
    ) -> Result<()> {
        let table = self
            .db
            .table(def)?;
        loop {
            let keys = table
                .range((lo.clone(), hi.clone()))
                .limit(DELETE_CHUNK)
                .keys()?;
            let mut batch = self
                .db
                .batch();
            for k in &keys {
                batch.delete(def, k)?;
            }
            batch.commit()?;
            if keys.len() < DELETE_CHUNK {
                return Ok(());
            }
        }
    }

    /// [`delete_range`](Self::delete_range) on every message table.
    fn delete_messages_in(&self, lo: Bound<MsgKey>, hi: Bound<MsgKey>) -> Result<()> {
        self.delete_range(&ENVELOPES, &lo, &hi)?;
        self.delete_range(&FLAGS, &lo, &hi)?;
        self.delete_range(&BODIES, &lo, &hi)?;
        self.delete_range(&TEXTS, &lo, &hi)
    }
}

/// Clearing (`clear_mailbox_except`, `clear_account`) deletes in chunks of [`DELETE_CHUNK`]
/// keys, each chunk atomic and the whole not. That is enough: every cache write is idempotent
/// and every read is scoped by a UIDVALIDITY taken from a checkpoint, so a crash part-way
/// leaves records that are either still invisible (another UIDVALIDITY) or unreachable (their
/// checkpoint was deleted first) and the clear is simply redone. The per-message writes that
/// must not be seen half-done (`put_message`, `put_body`, `remove_messages`, `put_flags`) are
/// single atomic batches.
impl CacheTables for DiskCache {
    fn size_bytes(&self) -> Option<u64> {
        dir_size(self.dir())
    }

    fn mailbox_state(&self, acct: &str, mbox: &str) -> Result<Option<MailboxState>> {
        Ok(self
            .db
            .table(&MAILBOXES)?
            .get(&(acct.to_owned(), mbox.to_owned()))?)
    }

    fn put_mailbox_state(&self, acct: &str, mbox: &str, state: &MailboxState) -> Result<()> {
        Ok(self
            .db
            .table(&MAILBOXES)?
            .put(&(acct.to_owned(), mbox.to_owned()), state)?)
    }

    fn mailboxes(&self, acct: &str) -> Result<Vec<String>> {
        Ok(self
            .db
            .table(&MAILBOXES)?
            .prefix(&prefix!(acct))
            .keys()?
            .into_iter()
            .map(|(_, m)| m)
            .collect())
    }

    fn mailbox_list(&self, acct: &str) -> Result<Option<MailboxList>> {
        Ok(self
            .db
            .table(&MAILBOX_LIST)?
            .get(&acct.to_owned())?)
    }

    fn put_mailbox_list(&self, acct: &str, list: &MailboxList) -> Result<()> {
        Ok(self
            .db
            .table(&MAILBOX_LIST)?
            .put(&acct.to_owned(), list)?)
    }

    fn put_message(&self, acct: &str, mbox: &str, uidv: u32, msg: &CachedMessage) -> Result<()> {
        let k = msg_key(acct, mbox, uidv, msg.uid);
        let mut batch = self
            .db
            .batch();
        batch
            .put(&ENVELOPES, &k, &msg.envelope)?
            .put(&FLAGS, &k, &msg.flags)?;
        Ok(batch.commit()?)
    }

    fn envelope(&self, acct: &str, mbox: &str, uidv: u32, uid: u32) -> Result<Option<Envelope>> {
        Ok(self
            .db
            .table(&ENVELOPES)?
            .get(&msg_key(acct, mbox, uidv, uid))?)
    }

    fn flags(&self, acct: &str, mbox: &str, uidv: u32, uid: u32) -> Result<Option<FlagState>> {
        Ok(self
            .db
            .table(&FLAGS)?
            .get(&msg_key(acct, mbox, uidv, uid))?)
    }

    /// One batch: `Cond::Exists` on the envelope, then the flags put. The check is evaluated
    /// by yabiir's writer together with the write, so a concurrent `remove_messages` either
    /// lands before (and the put is skipped) or after (and removes these flags too): a flags
    /// record can never outlive its envelope, which a get-then-put could allow.
    fn put_flags(
        &self,
        acct: &str,
        mbox: &str,
        uidv: u32,
        uid: u32,
        flags: &FlagState,
    ) -> Result<()> {
        let k = msg_key(acct, mbox, uidv, uid);
        let mut batch = self
            .db
            .batch();
        batch
            .check(&ENVELOPES, &k, Cond::Exists)?
            .put(&FLAGS, &k, flags)?;
        match batch.commit() {
            Err(e) if condition_failed(&e) => Ok(()),
            r => Ok(r?),
        }
    }

    fn body(&self, acct: &str, mbox: &str, uidv: u32, uid: u32) -> Result<Option<Vec<u8>>> {
        Ok(self
            .db
            .table(&BODIES)?
            .get(&msg_key(acct, mbox, uidv, uid))?)
    }

    fn put_body(
        &self,
        acct: &str,
        mbox: &str,
        uidv: u32,
        uid: u32,
        raw: &[u8],
        text: &str,
    ) -> Result<()> {
        let k = msg_key(acct, mbox, uidv, uid);
        let mut batch = self
            .db
            .batch();
        batch
            .put(&BODIES, &k, &raw.to_vec())?
            .put(
                &TEXTS,
                &k,
                &text
                    .as_bytes()
                    .to_vec(),
            )?;
        Ok(batch.commit()?)
    }

    fn text(&self, acct: &str, mbox: &str, uidv: u32, uid: u32) -> Result<Option<String>> {
        self.db
            .table(&TEXTS)?
            .get(&msg_key(acct, mbox, uidv, uid))?
            .map(|t| String::from_utf8(t).context("a cached text is not UTF-8"))
            .transpose()
    }

    fn remove_messages(&self, acct: &str, mbox: &str, uidv: u32, uids: &[u32]) -> Result<()> {
        let mut batch = self
            .db
            .batch();
        for &uid in uids {
            let k = msg_key(acct, mbox, uidv, uid);
            batch
                .delete(&ENVELOPES, &k)?
                .delete(&FLAGS, &k)?
                .delete(&BODIES, &k)?
                .delete(&TEXTS, &k)?;
        }
        Ok(batch.commit()?)
    }

    fn uids(&self, acct: &str, mbox: &str, uidv: u32) -> Result<Vec<u32>> {
        Ok(self
            .db
            .table(&ENVELOPES)?
            .prefix(&prefix!(acct, mbox, uidv))
            .keys()?
            .into_iter()
            .map(|k| k.3)
            .collect())
    }

    /// One range query on `flags` (a flags record exists exactly when its envelope does).
    fn unread_count(&self, acct: &str, mbox: &str, uidv: u32) -> Result<u32> {
        Ok(self
            .db
            .table(&FLAGS)?
            .range(msg_key(acct, mbox, uidv, 0)..=msg_key(acct, mbox, uidv, u32::MAX))
            .entries()?
            .iter()
            .filter(|(_, f)| !f.has("\\Seen"))
            .count() as u32)
    }

    /// A reverse range query on `envelopes` below `before`, limited; then one forward range
    /// query on `flags` over the same UIDs (instead of a get per row).
    fn page(
        &self,
        acct: &str,
        mbox: &str,
        uidv: u32,
        before: Option<u32>,
        limit: usize,
    ) -> Result<Vec<CachedMessage>> {
        if limit == 0 || before == Some(0) {
            return Ok(vec![]);
        }
        let lo = Bound::Included(msg_key(acct, mbox, uidv, 0));
        let hi = match before {
            Some(b) => Bound::Excluded(msg_key(acct, mbox, uidv, b)),
            None => Bound::Included(msg_key(acct, mbox, uidv, u32::MAX)),
        };
        let envelopes = self
            .db
            .table(&ENVELOPES)?
            .range((lo, hi))
            .reverse()
            .limit(limit)
            .entries()?;
        let (Some((newest, _)), Some((oldest, _))) = (envelopes.first(), envelopes.last()) else {
            return Ok(vec![]);
        };
        let mut flags: BTreeMap<u32, FlagState> = self
            .db
            .table(&FLAGS)?
            .range(oldest.clone()..=newest.clone())
            .entries()?
            .into_iter()
            .map(|(k, f)| (k.3, f))
            .collect();
        Ok(envelopes
            .into_iter()
            .map(|(k, envelope)| CachedMessage {
                uid: k.3,
                envelope,
                flags: flags
                    .remove(&k.3)
                    .unwrap_or_default(),
            })
            .collect())
    }

    fn clear_mailbox_except(&self, acct: &str, mbox: &str, keep: Option<u32>) -> Result<()> {
        match keep {
            None => {
                // The checkpoint first: without it nothing reads the records left by a crash.
                self.db
                    .table(&MAILBOXES)?
                    .delete(&(acct.to_owned(), mbox.to_owned()))?;
                let p = prefix!(acct, mbox);
                self.db
                    .table(&ENVELOPES)?
                    .delete_prefix(&p)?;
                self.db
                    .table(&FLAGS)?
                    .delete_prefix(&p)?;
                self.db
                    .table(&BODIES)?
                    .delete_prefix(&p)?;
                self.db
                    .table(&TEXTS)?
                    .delete_prefix(&p)?;
            }
            Some(keep) => {
                self.delete_messages_in(
                    Bound::Included(msg_key(acct, mbox, 0, 0)),
                    Bound::Excluded(msg_key(acct, mbox, keep, 0)),
                )?;
                if let Some(next) = keep.checked_add(1) {
                    self.delete_messages_in(
                        Bound::Included(msg_key(acct, mbox, next, 0)),
                        Bound::Included(msg_key(acct, mbox, u32::MAX, u32::MAX)),
                    )?;
                }
            }
        }
        Ok(())
    }

    fn clear_account(&self, acct: &str) -> Result<()> {
        // Checkpoints and the LIST first, then the records they make reachable.
        let p = prefix!(acct);
        self.db
            .table(&MAILBOXES)?
            .delete_prefix(&p)?;
        self.db
            .table(&MAILBOX_LIST)?
            .delete(&acct.to_owned())?;
        self.db
            .table(&ENVELOPES)?
            .delete_prefix(&p)?;
        self.db
            .table(&FLAGS)?
            .delete_prefix(&p)?;
        self.db
            .table(&BODIES)?
            .delete_prefix(&p)?;
        self.db
            .table(&TEXTS)?
            .delete_prefix(&p)?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------------
// The queue
// ---------------------------------------------------------------------------------------------

/// The command queue on disk. Every write is fsynced before it returns.
///
/// [`Stored::version`] is yabiir's per-key version (the sequence number of the write that
/// stored the record): it changes on every write and never repeats, not even across a delete
/// and re-insert of the same `seq` or a restart, so [`QueueStore::replace`] maps directly onto
/// `Cond::Version`.
pub struct DiskQueue {
    db: Db,
    dir: PathBuf,
}

/// `seq`'s physical key in [`COMMANDS`]: the table id, then the key encoding.
fn command_key(seq: u64) -> Vec<u8> {
    let mut k = COMMANDS
        .id()
        .to_be_bytes()
        .to_vec();
    seq.encode(&mut k);
    k
}

impl DiskQueue {
    /// Open (creating if needed) the queue in `dir`, private to the user. A store written with
    /// other tables fails with [`OpenError::SchemaMismatch`], untouched; one another process
    /// has open, with [`OpenError::Locked`].
    pub fn open(dir: &Path) -> Result<DiskQueue, OpenError> {
        ensure_private_dir(dir)?;
        let db = match Db::open(dir, options(true), &QUEUE_SCHEMA) {
            Ok(db) => db,
            Err(yabiir_tables::Error::AlreadyLocked) => {
                return Err(OpenError::Locked(dir.to_owned()));
            }
            Err(
                e @ (yabiir_tables::Error::SchemaMismatch(_)
                | yabiir_tables::Error::CorruptSchema(_)),
            ) => {
                return Err(OpenError::SchemaMismatch {
                    dir: dir.to_owned(),
                    detail: e.to_string(),
                });
            }
            Err(e) => return Err(e.into()),
        };
        restrict_files(dir)?;
        Ok(DiskQueue {
            db,
            dir: dir.to_owned(),
        })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Reclaim the space of replaced and deleted commands.
    pub fn merge(&self) -> Result<()> {
        self.db
            .merge()?;
        restrict_files(&self.dir)
    }

    fn decode(&self, key: &[u8], value: &[u8], version: u64) -> Result<Stored> {
        let seq = u64::from_bytes(&key[2..])?;
        Ok(Stored {
            version,
            command: COMMANDS
                .codec()
                .decode(value)
                .with_context(|| format!("decoding command {seq}"))?,
        })
    }
}

impl QueueStore for DiskQueue {
    fn size_bytes(&self) -> Option<u64> {
        dir_size(self.dir())
    }

    fn seq_high_water(&self) -> Result<u64> {
        Ok(self
            .db
            .table(&QUEUE_META)?
            .get(&SEQ_HIGH_WATER.to_owned())?
            .unwrap_or(0))
    }

    /// Read the mark with its version, and write the new one only if that version still holds
    /// (`Cond::Version`, or `Cond::Absent` for the first): two concurrent raises can't let the
    /// lower one win. Retried on a lost race.
    fn set_seq_high_water(&self, seq: u64) -> Result<()> {
        let key = SEQ_HIGH_WATER.to_owned();
        let mut physical = QUEUE_META
            .id()
            .to_be_bytes()
            .to_vec();
        key.encode(&mut physical);
        loop {
            let cond = match self
                .db
                .engine()
                .get_versioned(&physical)?
            {
                Some(v) => {
                    let current: u64 = QUEUE_META
                        .codec()
                        .decode(&v.value)?;
                    if current >= seq {
                        return Ok(());
                    }
                    Cond::Version(v.version)
                }
                None => Cond::Absent,
            };
            let mut batch = self
                .db
                .batch();
            batch
                .check(&QUEUE_META, &key, cond)?
                .put(&QUEUE_META, &key, &seq)?;
            match batch.commit() {
                Err(e) if condition_failed(&e) => continue,
                r => return Ok(r?),
            }
        }
    }

    fn last_seq(&self) -> Result<Option<u64>> {
        Ok(self
            .db
            .table(&COMMANDS)?
            .all()
            .reverse()
            .limit(1)
            .keys()?
            .pop())
    }

    fn insert(&self, cmd: &Command) -> Result<()> {
        let mut batch = self
            .db
            .batch();
        batch
            .check(&COMMANDS, &cmd.seq, Cond::Absent)?
            .put(&COMMANDS, &cmd.seq, cmd)?;
        match batch.commit() {
            Err(e) if condition_failed(&e) => bail!("command {} already exists", cmd.seq),
            r => Ok(r?),
        }
    }

    fn get(&self, seq: u64) -> Result<Option<Stored>> {
        let key = command_key(seq);
        self.db
            .engine()
            .get_versioned(&key)?
            .map(|v| self.decode(&key, &v.value, v.version))
            .transpose()
    }

    fn list(&self, account: Option<&str>) -> Result<Vec<Stored>> {
        // Through the engine rather than a `Query`, which drops the versions.
        let id = COMMANDS.id();
        let start = id.to_be_bytes();
        let end = id
            .checked_add(1)
            .ok_or_else(|| anyhow!("the commands table has the last id"))?
            .to_be_bytes();
        let rows = self
            .db
            .engine()
            .scan_page(
                Bound::Included(&start[..]),
                Bound::Excluded(&end[..]),
                Direction::Forward,
                usize::MAX,
            )?;
        let mut out = Vec::new();
        for (key, v) in rows {
            let s = self.decode(&key, &v.value, v.version)?;
            if account.is_none_or(|a| {
                s.command
                    .account
                    == a
            }) {
                out.push(s);
            }
        }
        Ok(out)
    }

    fn replace(&self, cmd: &Command, expected: u64) -> Result<bool> {
        let mut batch = self
            .db
            .batch();
        batch
            .check(&COMMANDS, &cmd.seq, Cond::Version(expected))?
            .put(&COMMANDS, &cmd.seq, cmd)?;
        match batch.commit() {
            Ok(()) => Ok(true),
            Err(e) if condition_failed(&e) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    fn delete(&self, seq: u64) -> Result<()> {
        Ok(self
            .db
            .table(&COMMANDS)?
            .delete(&seq)?)
    }
}

/// Total size of the regular files directly in `dir`.
fn dir_size(dir: &Path) -> Option<u64> {
    let mut total = 0;
    for entry in std::fs::read_dir(dir).ok()? {
        let meta = entry
            .ok()?
            .metadata()
            .ok()?;
        if meta.is_file() {
            total += meta.len();
        }
    }
    Some(total)
}
