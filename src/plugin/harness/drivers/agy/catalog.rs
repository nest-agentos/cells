//! Read-only access to the agy 1.5 session summary index. Transcript bodies are separate.
use super::*;
use percent_encoding::percent_decode_str;
use rusqlite::{Connection, OpenFlags, Row};
use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const MAX_SCAN: usize = 10_000;

pub(super) struct NativeSession {
    pub id: String,
    pub summary: Value,
}

impl Agy {
    pub(super) async fn native_sessions(
        &self,
        id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<NativeSession>, Error> {
        let config = self.config.clone();
        let runtime = self.runtime.clone();
        let id = id.map(str::to_owned);
        let stage = if id.is_some() {
            "session-lookup"
        } else {
            "session-list"
        };
        let started = Instant::now();
        let trace = crate::core::trace::current();
        let result = tokio::task::spawn_blocking(move || {
            crate::core::trace::sync_scope(trace, || {
                scan(&config, runtime.as_deref(), id.as_deref(), limit)
            })
        })
        .await
        .map_err(|_| Error::internal())?;
        super::diagnostic(stage, started, &result);
        self.check()?;
        result
    }

    pub(super) async fn delete_native_session(&self, native_id: &str) -> Result<(), Error> {
        let config = self.config.clone();
        let native_id = native_id.to_owned();
        tokio::task::spawn_blocking(move || delete_from_disk(&config, &native_id))
            .await
            .map_err(|_| Error::internal())?
    }
}

fn delete_from_disk(config: &ProfileConfig, native_id: &str) -> Result<(), Error> {
    if native_id.is_empty() || native_id.contains('/') || native_id.contains('\\') || native_id == "." || native_id == ".." {
        return Err(Error::invalid());
    }
    let data = config.agy_data();
    let db_path = data.join("conversation_summaries.db");
    if db_path.is_file() {
        let db = Connection::open_with_flags(
            &db_path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX
                | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        ).map_err(|_| index_error("AGY_CATALOG_OPEN_FAILED"))?;
        db.busy_timeout(Duration::from_millis(500)).map_err(sql_error)?;
        db.execute(
            "DELETE FROM conversation_summaries WHERE conversation_id = ?1",
            rusqlite::params![native_id],
        ).map_err(sql_error)?;
    }
    let brain = data.join("brain").join(native_id);
    if brain.is_dir() {
        let _ = std::fs::remove_dir_all(&brain);
    }
    let conv = data.join("conversations").join(format!("{native_id}.pb"));
    if conv.is_file() {
        let _ = std::fs::remove_file(&conv);
    }
    Ok(())
}

fn database(config: &ProfileConfig) -> Result<Option<Connection>, Error> {
    let data = config.agy_data();
    let path = data.join("conversation_summaries.db");
    for entry in [
        data.parent().ok_or_else(Error::invalid)?,
        data.as_path(),
        path.as_path(),
    ] {
        match std::fs::symlink_metadata(entry) {
            Ok(metadata) if metadata.is_symlink() => {
                return Err(Error::forbidden("AGY_CATALOG_SYMLINK"))
            }
            Ok(_) => (),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(index_error("AGY_CATALOG_OPEN_FAILED")),
        }
    }
    let db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .map_err(|_| index_error("AGY_CATALOG_OPEN_FAILED"))?;
    db.busy_timeout(Duration::from_millis(150))
        .map_err(sql_error)?;
    Ok(Some(db))
}

fn scan(
    config: &ProfileConfig,
    runtime: Option<&ProjectRuntime>,
    id: Option<&str>,
    limit: usize,
) -> Result<Vec<NativeSession>, Error> {
    let Some(db) = database(config)? else {
        return Ok(Vec::new());
    };
    let bindings = bindings::Bindings::open(config)?;
    let native = match id {
        Some(id) if bindings::draft_id(id) => {
            let Some(native) = bindings.native(id)? else {
                return Ok(Vec::new());
            };
            Some(native)
        }
        _ => id.map(str::to_owned),
    };
    let mut query = db
        .prepare(&format!(
            "SELECT conversation_id, title, last_modified_time, workspace_uris, not_fully_idle
         FROM conversation_summaries WHERE nesting_depth = 0 AND killed = 0 {}
         ORDER BY last_modified_time DESC, conversation_id LIMIT {}",
            if id.is_some() {
                "AND conversation_id = ?1"
            } else {
                ""
            },
            MAX_SCAN + 1
        ))
        .map_err(sql_error)?;
    let mut rows = query
        .query(rusqlite::params_from_iter(native.as_deref()))
        .map_err(sql_error)?;
    let mut roots = Roots::new(config, runtime)?;
    let mut results = Vec::new();
    let mut scanned = 0;
    while let Some(row) = rows.next().map_err(sql_error)? {
        scanned += 1;
        if scanned > MAX_SCAN {
            return Err(Error::too_large("AGY_CATALOG_SCAN_LIMIT"));
        }
        let Some(mut session) = summary(row, &mut roots)? else {
            continue;
        };
        let public = bindings
            .public(&session.id)?
            .unwrap_or_else(|| session.id.clone());
        if id.is_some_and(|requested| requested != public) {
            continue;
        }
        session.summary["id"] = json!(public);
        results.push(session);
        if results.len() >= limit {
            break;
        }
    }
    Ok(results)
}

struct Roots {
    physical: Vec<PathBuf>,
    sandbox: Option<PathBuf>,
    checked: BTreeMap<String, bool>,
}
impl Roots {
    fn new(config: &ProfileConfig, runtime: Option<&ProjectRuntime>) -> Result<Self, Error> {
        if let Some(runtime) = runtime {
            let state = runtime.state()?;
            let root = crate::projects::native::root(&state, &runtime.project)?;
            return Ok(Self {
                physical: vec![root.into()],
                sandbox: runtime.isolated().then(|| runtime.cwd().into()),
                checked: BTreeMap::new(),
            });
        }
        Ok(Self {
            physical: config
                .workspaces
                .iter()
                .map(|root| root.path.clone())
                .collect(),
            sandbox: None,
            checked: BTreeMap::new(),
        })
    }

    fn authorized(&mut self, cwd: &str) -> bool {
        if let Some(checked) = self.checked.get(cwd) {
            return *checked;
        }
        let authorized = self.check_path(cwd);
        self.checked.insert(cwd.into(), authorized);
        authorized
    }

    fn check_path(&self, cwd: &str) -> bool {
        if crate::process::policy::virtual_path(cwd).is_err() {
            return false;
        }
        let path = Path::new(cwd);
        if let Some(root) = &self.sandbox {
            if let Ok(relative) = path.strip_prefix(root) {
                return self.matches_physical(&self.physical[0].join(relative));
            }
        }
        self.matches_physical(path)
    }

    fn matches_physical(&self, path: &Path) -> bool {
        self.physical.iter().any(|root| path.starts_with(root))
            && path.canonicalize().is_ok_and(|canonical| canonical == path)
    }
}

fn summary(row: &Row<'_>, roots: &mut Roots) -> Result<Option<NativeSession>, Error> {
    let id = json!(row.get::<_, String>(0).map_err(sql_error)?);
    if process::conversation_id(&id).is_err() {
        return Ok(None);
    }
    let workspaces = row
        .get_ref(3)
        .map_err(sql_error)?
        .as_str()
        .map_err(|_| index_error("AGY_CATALOG_WORKSPACE_INVALID"))?;
    let Some(cwd) = workspace(workspaces, roots) else {
        return Ok(None);
    };
    let time: String = row.get(2).map_err(sql_error)?;
    let updated = chrono::DateTime::parse_from_rfc3339(&time.replacen(' ', "T", 1))
        .ok()
        .map(|time| time.timestamp_millis());
    let busy: bool = row.get(4).map_err(sql_error)?;
    let title: String = row
        .get::<_, String>(1)
        .map_err(sql_error)?
        .chars()
        .take(512)
        .collect();
    Ok(Some(NativeSession {
        id: id.as_str().unwrap().into(),
        summary: json!({"cwd":cwd,"title":title,"status":if busy {"active"} else {"idle"},
        "owned":false,"loaded":false,"interruptible":false,"resumable":!busy,
        "archived":false,"updatedAt":updated}),
    }))
}

fn workspace(value: &str, roots: &mut Roots) -> Option<String> {
    let uris: Vec<String> = serde_json::from_str(value).ok()?;
    let mut cwd = None;
    for uri in uris {
        let path = percent_decode_str(uri.strip_prefix("file://")?)
            .decode_utf8()
            .ok()?;
        if !roots.authorized(&path) {
            return None;
        }
        cwd.get_or_insert_with(|| path.into_owned());
    }
    cwd
}

fn index_error(code: &'static str) -> Error {
    Error::conflict(code)
}
fn sql_error(error: rusqlite::Error) -> Error {
    match error.sqlite_error_code() {
        Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked) => {
            index_error("AGY_CATALOG_BUSY")
        }
        _ => index_error("AGY_CATALOG_SCHEMA_UNAVAILABLE"),
    }
}
