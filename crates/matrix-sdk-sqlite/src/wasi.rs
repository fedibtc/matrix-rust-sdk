//! Single-threaded WASI P2. SQLite's unix-none VFS has no OS locks, so the
//! shell owns an exclusive lock on the whole data directory for the life of
//! this guest. The guest must also open each database only once. Pool leases
//! are logical; whole SQL transactions execute inline, with no await point.
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use deadpool_sync::InteractError;
use rusqlite::{Connection, Error, OpenFlags, Result};

static OPEN: Mutex<BTreeSet<PathBuf>> = Mutex::new(BTreeSet::new());

#[derive(Debug)]
struct Reservation(PathBuf);
impl Reservation {
    fn new(path: &Path) -> Result<Self> {
        let key = path.to_owned();
        if !path.is_absolute()
            || path.components().any(|c| c == std::path::Component::ParentDir)
            || !OPEN.lock().expect("path registry").insert(key.clone())
        {
            return Err(Error::InvalidPath(key));
        }
        Ok(Self(key))
    }
}
impl Drop for Reservation {
    fn drop(&mut self) {
        OPEN.lock().expect("path registry").remove(&self.0);
    }
}

#[derive(Debug)]
struct Raw {
    conn: Mutex<Connection>,
    // Released after the handle closes.
    _path: Reservation,
}

#[derive(Debug, Clone)]
pub struct Handle(Arc<Raw>);

/// Lets the other tasks run now and then. With threads, the caller would wait
/// here too.
pub(super) async fn pause() {
    static LAST: Mutex<Option<Instant>> = Mutex::new(None);
    let last = *LAST.lock().expect("single WASI thread");
    if last.is_none_or(|last| last.elapsed() >= Duration::from_millis(4)) {
        tokio::task::yield_now().await;
        *LAST.lock().expect("single WASI thread") = Some(Instant::now());
    }
}

impl Handle {
    pub(super) fn open(path: &Path, pragmas: &str) -> Result<Self> {
        let reservation = Reservation::new(path)?;
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = Connection::open_with_flags_and_vfs(path, flags, "unix-none")?;
        conn.set_prepared_statement_cache_capacity(64);
        // Before the first read: use an in-process WAL index, not -shm.
        conn.execute_batch("PRAGMA locking_mode=EXCLUSIVE; PRAGMA temp_store=MEMORY;")?;
        conn.execute_batch(pragmas)?;
        let mode: String = conn.query_row("PRAGMA locking_mode", [], |r| r.get(0))?;
        let wal: String = conn.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        let sync: i32 = conn.query_row("PRAGMA synchronous", [], |r| r.get(0))?;
        if mode != "exclusive" || wal != "wal" || sync < 2 {
            return Err(Error::InvalidQuery);
        }
        Ok(Self(Arc::new(Raw { conn: Mutex::new(conn), _path: reservation })))
    }

    pub fn is_mutex_poisoned(&self) -> bool {
        self.0.conn.is_poisoned()
    }

    pub async fn interact<R>(
        &self,
        f: impl FnOnce(&mut Connection) -> R,
    ) -> Result<R, InteractError> {
        pause().await;
        let mut conn = self.0.conn.lock().map_err(|_| InteractError::Cancelled)?;
        Ok(f(&mut conn))
    }
}
