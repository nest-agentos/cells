//! Durable bindings for Cells draft IDs assigned before agy supplies a conversation ID.
use super::*;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use std::{os::unix::fs::OpenOptionsExt, path::PathBuf, time::Duration};

pub(super) fn draft_id(id: &str) -> bool {
    id.strip_prefix("agy-").is_some_and(|digest| {
        digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
    })
}

pub(super) struct Bindings {
    db: Option<Connection>,
    profile: String,
}

impl Bindings {
    pub fn open(config: &ProfileConfig) -> Result<Self, Error> {
        let path = path(config);
        let db = match std::fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.is_file() => {
                let db = connect(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
                let initialized: bool = db
                    .query_row(
                        "SELECT EXISTS(
                    SELECT 1 FROM sqlite_schema WHERE type='table' AND name='bindings')",
                        [],
                        |row| row.get(0),
                    )
                    .map_err(|_| storage_error())?;
                initialized.then_some(db)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            _ => return Err(storage_error()),
        };
        Ok(Self {
            db,
            profile: config.id.clone(),
        })
    }

    pub fn native(&self, public: &str) -> Result<Option<String>, Error> {
        self.lookup(
            "SELECT native FROM bindings WHERE profile=?1 AND public=?2",
            public,
        )
    }

    pub fn public(&self, native: &str) -> Result<Option<String>, Error> {
        self.lookup(
            "SELECT public FROM bindings WHERE profile=?1 AND native=?2",
            native,
        )
    }

    fn lookup(&self, sql: &str, id: &str) -> Result<Option<String>, Error> {
        let Some(db) = &self.db else {
            return Ok(None);
        };
        db.prepare_cached(sql)
            .and_then(|mut query| {
                query
                    .query_row(params![self.profile, id], |row| row.get(0))
                    .optional()
            })
            .map_err(|_| storage_error())
    }
}

pub(super) fn save(config: &ProfileConfig, public: &str, native: &str) -> Result<(), Error> {
    let path = path(config);
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&path)
    {
        Ok(_) => (),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => (),
        Err(_) => return Err(storage_error()),
    }
    let db = connect(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS bindings(
        profile TEXT, public TEXT, native TEXT,
        PRIMARY KEY(profile, public), UNIQUE(profile, native)) WITHOUT ROWID",
    )
    .map_err(|_| storage_error())?;
    db.execute("INSERT INTO bindings VALUES (?1, ?2, ?3)
        ON CONFLICT(profile, public) DO UPDATE SET native=excluded.native WHERE native=excluded.native",
        params![config.id, public, native])
        .map_err(|_| storage_error())?
        .eq(&1).then_some(()).ok_or_else(storage_error)
}

fn path(config: &ProfileConfig) -> PathBuf {
    config.home.join(".cells-agy-session-bindings.sqlite")
}

fn connect(path: PathBuf, mode: OpenFlags) -> Result<Connection, Error> {
    let db = Connection::open_with_flags(path, mode | OpenFlags::SQLITE_OPEN_NOFOLLOW)
        .map_err(|_| storage_error())?;
    db.busy_timeout(Duration::from_millis(150))
        .map_err(|_| storage_error())?;
    Ok(db)
}

fn storage_error() -> Error {
    Error::conflict("AGY_SESSION_BINDING_FAILED")
}
