//! Project Codex's native session names into a private Cells index.
use crate::core::{error::Error, trace};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use serde::Deserialize;
use serde_json::{json, Value};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;
use std::time::{Duration, Instant};

const SOURCE: &str = "session_index.jsonl";
const INDEX: &str = ".cells-session-titles.sqlite";
const BATCH: u64 = 1024 * 1024;

#[derive(Deserialize)]
struct Entry {
    id: String,
    thread_name: String,
}

fn storage(_: impl std::fmt::Display) -> Error {
    Error::conflict("CODEX_TITLE_INDEX_STORAGE")
}

fn database(home: &Path) -> Result<Connection, Error> {
    let path = home.join(INDEX);
    OpenOptions::new()
        .write(true)
        .create(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(&path)
        .map_err(storage)?;
    let db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .map_err(storage)?;
    db.busy_timeout(Duration::from_millis(100))
        .map_err(storage)?;
    db.execute_batch("CREATE TABLE IF NOT EXISTS titles (id TEXT PRIMARY KEY, name TEXT NOT NULL, source_offset INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS subagents (id TEXT PRIMARY KEY, parent_id TEXT NOT NULL, nickname TEXT);
        CREATE INDEX IF NOT EXISTS subagents_parent ON subagents(parent_id);
        CREATE TABLE IF NOT EXISTS cursor (id INTEGER PRIMARY KEY CHECK (id=1), device INTEGER NOT NULL, inode INTEGER NOT NULL, offset INTEGER NOT NULL);")
        .map_err(storage)?;
    Ok(db)
}

fn source(home: &Path) -> Result<Option<File>, Error> {
    match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(home.join(SOURCE))
    {
        Ok(file) if file.metadata().map_err(storage)?.is_file() => Ok(Some(file)),
        Ok(_) => Err(Error::conflict("CODEX_TITLE_INDEX_SOURCE_INVALID")),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(Error::conflict("CODEX_TITLE_INDEX_SOURCE_UNAVAILABLE")),
    }
}

fn cursor(db: &Connection) -> Result<Option<(u64, u64, u64)>, Error> {
    db.query_row(
        "SELECT device,inode,offset FROM cursor WHERE id=1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )
    .optional()
    .map_err(storage)
}

fn sync(home: &Path, db: &mut Connection) -> Result<bool, Error> {
    let Some(file) = source(home)? else {
        return Ok(false);
    };
    let metadata = file.metadata().map_err(storage)?;
    if cursor(db)? == Some((metadata.dev(), metadata.ino(), metadata.len())) {
        return Ok(false);
    }
    sync_changed(home, db)
}

fn sync_changed(home: &Path, db: &mut Connection) -> Result<bool, Error> {
    let tx = db
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(storage)?;
    let Some(mut file) = source(home)? else {
        return Ok(false);
    };
    let metadata = file.metadata().map_err(storage)?;
    let key = (metadata.dev(), metadata.ino());
    let length = metadata.len();
    let offset = match cursor(&tx)? {
        Some((dev, ino, offset)) if (dev, ino) == key && offset <= length => offset,
        Some(_) => {
            tx.execute("DELETE FROM titles", []).map_err(storage)?;
            0
        }
        None => 0,
    };
    let (end, more) = ingest(&tx, &mut file, offset, length)?;
    tx.execute("INSERT INTO cursor VALUES(1,?1,?2,?3) ON CONFLICT(id) DO UPDATE SET device=excluded.device,inode=excluded.inode,offset=excluded.offset",
        params![key.0, key.1, end]).map_err(storage)?;
    tx.commit().map_err(storage)?;
    Ok(more)
}

fn ingest(
    db: &Connection,
    file: &mut File,
    offset: u64,
    length: u64,
) -> Result<(u64, bool), Error> {
    let mut bytes = Vec::new();
    file.seek(SeekFrom::Start(offset)).map_err(storage)?;
    file.take(BATCH.min(length - offset))
        .read_to_end(&mut bytes)
        .map_err(storage)?;
    let end = bytes
        .iter()
        .rposition(|byte| *byte == b'\n')
        .map_or(0, |index| index + 1);
    if end == 0 && bytes.len() as u64 == BATCH {
        return Err(Error::conflict("CODEX_TITLE_INDEX_RECORD_TOO_LARGE"));
    }
    let mut store = db.prepare("INSERT INTO titles VALUES(?1,?2,?3) ON CONFLICT(id) DO UPDATE SET name=excluded.name,source_offset=excluded.source_offset
        WHERE titles.source_offset >= 0 OR excluded.source_offset > -titles.source_offset - 1").map_err(storage)?;
    let mut position = offset;
    let mut invalid = 0;
    for line in bytes[..end].split_inclusive(|byte| *byte == b'\n') {
        position += line.len() as u64;
        let Ok(entry) = serde_json::from_slice::<Entry>(line) else {
            invalid += 1;
            continue;
        };
        if valid(&entry.id, &entry.thread_name) {
            store
                .execute(params![entry.id, entry.thread_name.trim(), position])
                .map_err(storage)?;
        }
    }
    if invalid > 0 {
        crate::core::events::emit(
            crate::core::events::Level::Warn,
            "harness.catalog.titles",
            json!({"stage":"ingest","result":"partial","code":"CODEX_TITLE_INDEX_RECORD_INVALID","count":invalid}),
        );
    }
    Ok((position, position < length && bytes.len() as u64 == BATCH))
}

fn valid(id: &str, name: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && !name.trim().is_empty()
        && name.len() <= 2048
        && !name.trim().chars().any(char::is_control)
}

pub(super) fn decorate(home: &Path, rows: &mut [Value]) {
    if rows.is_empty() {
        return;
    }
    let mut ids = rows
        .iter()
        .filter_map(|row| row["id"].as_str())
        .collect::<Vec<_>>();
    ids.sort_unstable();
    let ids = json!(ids).to_string();
    let names = report("list", || {
        let mut db = database(home)?;
        // A bounded catch-up also covers changes made in an independent Codex client.
        report("catch-up", || sync(home, &mut db));
        let mut statement = db
            .prepare("SELECT id,name FROM titles WHERE id IN (SELECT value FROM json_each(?1))")
            .map_err(storage)?;
        let rows = statement
            .query_map([ids], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(storage)?;
        rows.collect::<Result<std::collections::HashMap<_, _>, _>>()
            .map_err(storage)
    });
    if let Some(names) = names {
        for row in rows {
            if let Some(name) = row["id"].as_str().and_then(|id| names.get(id)) {
                row["name"] = json!(name);
            }
        }
    }
}

pub(super) fn index_subagents(home: &Path, rows: &[Value]) {
    report("index-subagents", || {
        let mut db = database(home)?;
        let tx = db.transaction().map_err(storage)?;
        {
            let mut insert = tx.prepare("INSERT INTO subagents VALUES(?1,?2,?3)
                ON CONFLICT(id) DO UPDATE SET parent_id=excluded.parent_id,nickname=excluded.nickname
                WHERE parent_id<>excluded.parent_id OR nickname IS NOT excluded.nickname").map_err(storage)?;
            for row in rows {
                if let (Some(id), Some(parent)) = (row["id"].as_str(), row["subagent"]["parentSessionId"].as_str()) {
                    insert.execute(params![id, parent, row["subagent"]["nickname"].as_str()]).map_err(storage)?;
                }
            }
        }
        tx.commit().map_err(storage)
    });
}

pub(in crate::plugin::harness) fn schedule(home: &Path, stage: &'static str) {
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let home = home.to_owned();
    let context = trace::resume(&trace::capture());
    runtime.spawn_blocking(move || {
        trace::sync_scope(context, || {
            report(stage, || {
                if source(&home)?.is_none() {
                    return Ok(());
                }
                let mut db = database(&home)?;
                for _ in 0..64 {
                    if !sync(&home, &mut db)? {
                        break;
                    }
                }
                Ok(())
            })
        })
    });
}

pub(in crate::plugin::harness) fn source_length(home: &Path) -> u64 {
    source(home)
        .ok()
        .flatten()
        .and_then(|file| file.metadata().ok())
        .map_or(0, |meta| meta.len())
}

pub(super) fn renamed(home: &Path, id: &str, title: &str, previous_length: u64) {
    report("rename-confirmed", || {
        let db = database(home)?;
        let offset = -(i64::try_from(previous_length).map_err(storage)? + 1);
        db.execute("INSERT INTO titles VALUES(?1,?2,?3) ON CONFLICT(id) DO UPDATE SET name=excluded.name,source_offset=excluded.source_offset
            WHERE titles.source_offset <= ?4 OR titles.source_offset < 0",
            params![id, title, offset, previous_length]).map_err(storage)?;
        Ok(())
    });
}

fn report<T>(stage: &str, run: impl FnOnce() -> Result<T, Error>) -> Option<T> {
    let started = Instant::now();
    let result = run();
    crate::core::events::emit(
        if result.is_err() {
            crate::core::events::Level::Warn
        } else {
            crate::core::events::Level::Debug
        },
        "harness.catalog.titles",
        json!({"operation":"codex.catalog.titles","stage":stage,
            "result":if result.is_ok(){"success"}else{"failure"},"code":result.as_ref().err().map(|e|e.code),
            "durationMs":started.elapsed().as_millis()}),
    );
    result.ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn append(home: &Path, line: &str) {
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(home.join(SOURCE))
            .unwrap();
        write!(file, "{line}").unwrap();
    }

    fn name(home: &Path) -> Value {
        let mut rows = [json!({"id":"session","name":"native fallback"})];
        decorate(home, &mut rows);
        rows[0]["name"].clone()
    }

    #[test]
    fn preserves_confirmed_rename_and_ingests_a_later_external_title() {
        let home = tempfile::tempdir().unwrap();
        let home = home.path();
        append(home, "{\"id\":\"session\",\"thread_name\":\"initial\"}\n");
        let offset = source_length(home);
        renamed(home, "session", "confirmed", offset);
        assert_eq!(name(home), "confirmed");
        append(home, "{\"id\":\"session\",\"thread_name\":\"external\"}");
        assert_eq!(name(home), "confirmed");
        append(home, "\n");
        assert_eq!(name(home), "external");
        let db = database(home).unwrap();
        assert_eq!(cursor(&db).unwrap().unwrap().2, source_length(home));
    }

    #[test]
    fn reads_after_an_index_replacement_and_recovers_from_a_bad_record() {
        let home = tempfile::tempdir().unwrap();
        let home = home.path();
        append(home, "{\"id\":\"session\",\"thread_name\":\"old\"}\n");
        assert_eq!(name(home), "old");
        std::fs::rename(home.join(SOURCE), home.join("old.jsonl")).unwrap();
        append(
            home,
            "invalid\n{\"id\":\"session\",\"thread_name\":\"new\"}\n",
        );
        assert_eq!(name(home), "new");
        std::fs::write(home.join(SOURCE), "").unwrap();
        assert_eq!(name(home), "native fallback");
    }

    #[test]
    fn rejects_a_linked_native_index_and_keeps_the_existing_name() {
        let home = tempfile::tempdir().unwrap();
        let other = tempfile::NamedTempFile::new().unwrap();
        std::os::unix::fs::symlink(other.path(), home.path().join(SOURCE)).unwrap();
        assert_eq!(name(home.path()), "native fallback");
    }
}
