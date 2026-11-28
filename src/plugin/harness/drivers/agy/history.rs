//! Read-only projection of AGY 1.5 SQLite conversation steps.
use super::{json, Agy, Error, ProfileConfig, Value};
use crate::harness::{models, service::string};
use rusqlite::{Connection, OpenFlags};
use std::{
    path::Path,
    time::{Duration, Instant},
};

const USER_INPUT: i64 = 14;
const PLANNER_RESPONSE: i64 = 15;
const MAX_STEP_BYTES: usize = 512 * 1024;
const MAX_GENERATION_BYTES: usize = 2 * 1024 * 1024;
const MAX_PAGE_BYTES: usize = 2 * 1024 * 1024;
const MAX_SCAN_STEPS: usize = 512;
const CURSOR_PREFIX: &str = "agy-step:";

impl Agy {
    pub(super) async fn native_history_boundary(
        &self,
        id: &str,
        native: Option<&str>,
    ) -> Option<i64> {
        let native = native?.to_owned();
        let config = self.config.clone();
        let started = Instant::now();
        let result = tokio::task::spawn_blocking(move || boundary(&config, &native))
            .await
            .unwrap_or_else(|_| Err(Error::internal()));
        if let Err(error) = &result {
            crate::core::events::emit(
                crate::core::events::Level::Warn,
                "harness.agy.history",
                json!({"operation":"harness.history.read","operationId":id,"sessionId":id,"stage":"native_boundary",
                    "result":"failure","code":error.code,"elapsedMs":started.elapsed().as_millis()}),
            );
        }
        result.ok().flatten()
    }
    pub(super) async fn read_native_history(
        &self,
        session: Value,
        native: &str,
        args: &Value,
    ) -> Result<Value, Error> {
        let native = super::process::conversation_id(&json!(native))?.to_owned();
        let before = cursor(args)?;
        let limit = args["limit"].as_u64().unwrap_or(50).clamp(1, 100) as usize;
        let config = self.config.clone();
        let session_id = string(&session, "id")?.to_owned();
        let started = Instant::now();
        let result =
            tokio::task::spawn_blocking(move || read(&config, session, &native, before, limit))
                .await
                .map_err(|_| Error::internal())?;
        report(&session_id, started, &result);
        self.check()?;
        result
    }
    pub(super) async fn read_native_model(&self, native: &str) -> Option<Value> {
        let native = super::process::conversation_id(&json!(native))
            .ok()?
            .to_owned();
        let config = self.config.clone();
        tokio::task::spawn_blocking(move || read_native_model_sync(&config, &native))
            .await
            .ok()
            .flatten()
    }
}

pub(super) fn is_native_cursor(args: &Value) -> bool {
    args["cursor"]
        .as_str()
        .is_some_and(|cursor| cursor.starts_with(CURSOR_PREFIX))
}

pub(super) fn encode_cursor(index: i64) -> String {
    format!("{CURSOR_PREFIX}{index}")
}

fn boundary(config: &ProfileConfig, native: &str) -> Result<Option<i64>, Error> {
    let Some(db) = open(config, native)? else {
        return Ok(None);
    };
    let index: Option<i64> = db.query_row(
        "SELECT max(idx) FROM steps WHERE EXISTS (SELECT 1 FROM trajectory_meta WHERE cascade_id = ?1)",
        [native], |row| row.get(0),
    ).map_err(sql_error)?;
    Ok(index.and_then(|index| index.checked_add(1)))
}

fn cursor(args: &Value) -> Result<Option<i64>, Error> {
    if args["cursor"].is_null() {
        return Ok(None);
    }
    args["cursor"]
        .as_str()
        .and_then(|cursor| cursor.strip_prefix(CURSOR_PREFIX))
        .and_then(|index| index.parse::<i64>().ok())
        .filter(|index| *index > 0)
        .map(Some)
        .ok_or_else(Error::invalid)
}

fn read(
    config: &ProfileConfig,
    mut session: Value,
    native: &str,
    before: Option<i64>,
    limit: usize,
) -> Result<Value, Error> {
    let Some(db) = open(config, native)? else {
        return Ok(json!({"session":session,"turns":null,"nextCursor":null}));
    };
    let transaction = db.unchecked_transaction().map_err(sql_error)?;
    let identity: String = transaction
        .query_row("SELECT cascade_id FROM trajectory_meta", [], |row| {
            row.get(0)
        })
        .map_err(sql_error)?;
    if identity != native {
        return Err(Error::forbidden("AGY_HISTORY_IDENTITY_MISMATCH"));
    }
    let id = string(&session, "id")?;
    let page = page(&transaction, id, before, limit)?;
    if before.is_none() && !session["executedModel"].is_object() {
        if let Some(model) = read_model(&transaction, id) {
            session["executedModel"] = model;
        }
    }
    Ok(json!({"session":session,"turns":[{"items":page.items}],
        "nextCursor":page.next.map(encode_cursor)}))
}

fn open(config: &ProfileConfig, native: &str) -> Result<Option<Connection>, Error> {
    let data = config.agy_data();
    let conversations = data.join("conversations");
    let path = conversations.join(format!("{native}.db"));
    for directory in [
        data.parent().ok_or_else(Error::invalid)?,
        &data,
        &conversations,
    ] {
        if !check_path(directory, true)? {
            return Ok(None);
        }
    }
    if !check_path(&path, false)? {
        return Ok(None);
    }
    let db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_NOFOLLOW
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(sql_error)?;
    db.busy_timeout(Duration::from_millis(150))
        .map_err(sql_error)?;
    Ok(Some(db))
}

fn check_path(path: &Path, directory: bool) -> Result<bool, Error> {
    match std::fs::symlink_metadata(path) {
        Ok(info) if directory && info.is_dir() || !directory && info.is_file() => Ok(true),
        Ok(_) => Err(Error::forbidden("AGY_HISTORY_UNSAFE_PATH")),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(_) => Err(Error::conflict("AGY_HISTORY_OPEN_FAILED")),
    }
}

#[derive(Default)]
struct Page {
    items: Vec<Value>,
    next: Option<i64>,
}

fn latest_model(db: &Connection) -> Result<Option<Value>, Error> {
    use rusqlite::OptionalExtension;
    let generation: Option<Option<Vec<u8>>> = db.query_row(
        "SELECT CASE WHEN length(data) <= ?1 THEN data END FROM gen_metadata ORDER BY idx DESC LIMIT 1",
        [MAX_GENERATION_BYTES], |row| row.get(0),
    ).optional().map_err(sql_error)?;
    let Some(generation) = generation.flatten() else {
        return Ok(None);
    };
    // GenerationMetadata.chat_model_metadata.response_model.
    let Some(chat) = bytes(&generation, 1)? else {
        return Ok(None);
    };
    let model = text(chat, 19)?;
    Ok(models::executed(&json!(model), &Value::Null, &Value::Null))
}

fn read_native_model_sync(config: &ProfileConfig, native: &str) -> Option<Value> {
    let db = open(config, native).ok()??;
    let transaction = db.unchecked_transaction().ok()?;
    let identity: String = transaction
        .query_row("SELECT cascade_id FROM trajectory_meta", [], |row| {
            row.get(0)
        })
        .ok()?;
    if identity != native {
        return None;
    }
    read_model(&transaction, native)
}

fn read_model(db: &Connection, id: &str) -> Option<Value> {
    let started = Instant::now();
    match latest_model(db) {
        Ok(model) => model,
        Err(error) => {
            crate::core::events::emit(
                crate::core::events::Level::Debug,
                "harness.agy.history",
                json!({"operation":"harness.history.read","operationId":id,"sessionId":id,"stage":"native_model",
                    "result":"unavailable","code":error.code,"elapsedMs":started.elapsed().as_millis()}),
            );
            None
        }
    }
}

fn page(db: &Connection, id: &str, before: Option<i64>, limit: usize) -> Result<Page, Error> {
    let mut query = db
        .prepare(
            "SELECT idx,step_type,step_format,
                CASE WHEN step_type IN (14,15) THEN length(step_payload) END,
                CASE WHEN step_type IN (14,15) AND length(step_payload) <= ?3 THEN step_payload END
         FROM steps WHERE idx >= 0 AND idx < ?1
         ORDER BY idx DESC LIMIT ?2",
        )
        .map_err(sql_error)?;
    let mut rows = query
        .query((
            before.unwrap_or(i64::MAX),
            MAX_SCAN_STEPS + 1,
            MAX_STEP_BYTES,
        ))
        .map_err(sql_error)?;
    let mut page = Page::default();
    let mut oldest = None;
    let mut used = 0;
    for count in 0..=MAX_SCAN_STEPS {
        let Some(row) = rows.next().map_err(sql_error)? else {
            break;
        };
        let len = row.get::<_, Option<usize>>(3).map_err(sql_error)?;
        if count == MAX_SCAN_STEPS
            || page.items.len() == limit
            || used + len.unwrap_or(0) > MAX_PAGE_BYTES && oldest.is_some()
        {
            page.next = oldest;
            break;
        }
        let index = row.get::<_, i64>(0).map_err(sql_error)?;
        oldest = Some(index);
        let Some(len) = len else {
            continue;
        };
        if len > MAX_STEP_BYTES {
            return Err(Error::too_large("AGY_HISTORY_STEP_LIMIT"));
        }
        if row.get::<_, i64>(2).map_err(sql_error)? != 0 {
            return Err(Error::conflict("AGY_HISTORY_STEP_FORMAT"));
        }
        let blob = row
            .get_ref(4)
            .map_err(sql_error)?
            .as_blob()
            .map_err(|_| malformed())?;
        project(&mut page, id, index, row.get(1).map_err(sql_error)?, blob)?;
        used += len;
    }
    page.items.reverse();
    Ok(page)
}

fn project(page: &mut Page, id: &str, index: i64, kind: i64, blob: &[u8]) -> Result<(), Error> {
    let body = match kind {
        USER_INPUT => bytes(blob, 19)?,
        PLANNER_RESPONSE => bytes(blob, 20)?,
        _ => return Err(malformed()),
    }
    .ok_or_else(malformed)?;
    let message_text = if kind == USER_INPUT {
        text(body, 2)?
    } else {
        // PlannerResponse.response or its explicitly modified display text.
        match text(body, 8)?.filter(|text| !text.is_empty()) {
            Some(modified) => Some(modified),
            None => text(body, 1)?,
        }
    };
    let Some(text) = message_text.filter(|text| !text.trim().is_empty()) else {
        return Ok(());
    };
    let message = format!("{id}:agy-step:{index}");
    page.items.push(if kind == USER_INPUT {
        json!({"id":message,"type":"userMessage","status":"completed","content":[{"type":"text","text":text}]})
    } else {
        json!({"id":message,"type":"agentMessage","status":"completed","text":text})
    });
    Ok(())
}

fn text(input: &[u8], field: u64) -> Result<Option<&str>, Error> {
    bytes(input, field)?
        .map(|value| std::str::from_utf8(value).map_err(|_| malformed()))
        .transpose()
}

fn bytes(mut input: &[u8], target: u64) -> Result<Option<&[u8]>, Error> {
    while !input.is_empty() {
        let tag = varint(&mut input)?;
        let value = match tag & 7 {
            0 => {
                varint(&mut input)?;
                continue;
            }
            1 => take(&mut input, 8)?,
            2 => {
                let len = usize::try_from(varint(&mut input)?).map_err(|_| malformed())?;
                take(&mut input, len)?
            }
            5 => take(&mut input, 4)?,
            _ => return Err(malformed()),
        };
        if tag == target << 3 | 2 {
            return Ok(Some(value));
        }
    }
    Ok(None)
}

fn take<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8], Error> {
    let (value, rest) = input.split_at_checked(len).ok_or_else(malformed)?;
    *input = rest;
    Ok(value)
}

fn varint(input: &mut &[u8]) -> Result<u64, Error> {
    let mut value = 0;
    for shift in (0..64).step_by(7) {
        let byte = take(input, 1)?[0];
        if shift == 63 && byte > 1 {
            return Err(malformed());
        }
        value |= u64::from(byte & 127) << shift;
        if byte < 128 {
            return Ok(value);
        }
    }
    Err(malformed())
}

fn malformed() -> Error {
    Error::conflict("AGY_HISTORY_STEP_INVALID")
}

fn sql_error(error: rusqlite::Error) -> Error {
    match error.sqlite_error_code() {
        Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked) => {
            Error::conflict("AGY_HISTORY_BUSY")
        }
        _ => Error::conflict("AGY_HISTORY_DATABASE_INVALID"),
    }
}

fn report(id: &str, started: Instant, result: &Result<Value, Error>) {
    use crate::core::events::{emit, Level};
    let code = result.as_ref().err().map(|error| error.code);
    let items = result
        .as_ref()
        .ok()
        .and_then(|row| row["turns"][0]["items"].as_array())
        .map(Vec::len);
    emit(
        if code.is_some() {
            Level::Warn
        } else {
            Level::Debug
        },
        "harness.agy.history",
        json!({"operation":"harness.history.read","operationId":id,"sessionId":id,"stage":"native_sqlite",
            "result":if code.is_some() {"failure"} else if items.is_some() {"success"} else {"unavailable"},
            "code":code.or_else(||items.is_none().then_some("AGY_HISTORY_DATABASE_MISSING")),
            "messageCount":items,"elapsedMs":started.elapsed().as_millis()}),
    );
}
