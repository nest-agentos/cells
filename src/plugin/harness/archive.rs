//! Archive visibility for drivers without native archive or restore.
use super::{driver::HarnessDriver, service::string};
use crate::core::{error::Error, sqlite_shards::SqliteShards};
use serde_json::{json, Value};
use std::{collections::BTreeSet, path::Path, sync::Arc};

pub(super) struct Archive {
    store: Arc<SqliteShards>,
    scope: String,
}

pub(super) fn managed(descriptor: &Value) -> bool {
    let cap = &descriptor["capabilities"];
    cap["history"] == true && cap["archive"] != true && cap["unarchive"] != true
}

impl Archive {
    pub fn open(home: &Path, scope: String) -> Result<Self, Error> {
        Ok(Self {
            store: Arc::new(SqliteShards::new(home.join(".cells/archives"), |db| {
                db.execute_batch("CREATE TABLE IF NOT EXISTS archived(session TEXT PRIMARY KEY)")
                    .map_err(|_| storage())
            })?),
            scope,
        })
    }

    async fn access<T: Send + 'static>(
        &self,
        work: impl FnOnce(&rusqlite::Connection) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        let (store, scope) = (self.store.clone(), self.scope.clone());
        tokio::task::spawn_blocking(move || store.with(&scope, |db| work(db)))
            .await
            .map_err(|_| storage())?
    }

    async fn ids(&self) -> Result<BTreeSet<String>, Error> {
        if !self.store.path(&self.scope).try_exists()? {
            return Ok(BTreeSet::new());
        }
        self.access(|db| {
            let mut stmt = db
                .prepare("SELECT session FROM archived")
                .map_err(|_| storage())?;
            let rows = stmt
                .query_map([], |row| row.get(0))
                .map_err(|_| storage())?;
            rows.collect::<Result<_, _>>().map_err(|_| storage())
        })
        .await
    }

    pub async fn change(
        &self,
        driver: &dyn HarnessDriver,
        args: &Value,
        archived: bool,
        dispatched: &mut bool,
    ) -> Result<Value, Error> {
        let id = string(args, "sessionId")?.to_owned();
        let mut lookup = args.clone();
        lookup["digestProjection"] = json!(true);
        let mut value = driver.read("harness_session_info", lookup).await?;
        if value["session"]["id"] != id
            || (value["session"]["owned"] != true && value["session"]["status"] != "notLoaded")
            || args["readOnly"] == true
        {
            return Err(Error::forbidden("EACCES"));
        }
        if archived
            && (value["session"]["activeTurnId"].is_string()
                || value["session"]["status"] == "active")
        {
            return Err(Error::busy());
        }
        *dispatched = true;
        self.set(id, archived).await?;
        value["session"]["archived"] = json!(archived);
        Ok(value)
    }

    pub async fn resume(&self, id: &str) -> Result<(), Error> {
        if !self
            .store
            .path(&self.scope)
            .try_exists()
            .map_err(|_| storage())?
        {
            return Ok(());
        }
        self.set(id.to_owned(), false).await
    }

    async fn set(&self, id: String, archived: bool) -> Result<(), Error> {
        self.access(move |db| {
            db.execute(
                if archived {
                    "INSERT OR IGNORE INTO archived VALUES (?1)"
                } else {
                    "DELETE FROM archived WHERE session=?1"
                },
                [id],
            )
            .map_err(|_| storage())?;
            Ok(())
        })
        .await
        .map_err(|_| storage())
    }

    pub async fn read(
        &self,
        driver: &dyn HarnessDriver,
        name: &str,
        mut args: Value,
    ) -> Result<Value, Error> {
        if !matches!(
            name,
            "harness_sessions"
                | "harness_session_search"
                | "harness_session_read"
                | "harness_session_info"
        ) {
            return driver.read(name, args).await;
        }
        let ids = self.ids().await?;
        let archived = args["archived"] == true;
        if matches!(name, "harness_sessions" | "harness_session_search") {
            if ids.is_empty() && archived {
                return Ok(if name == "harness_sessions" {
                    json!({"sessions":[],"nextCursor":null})
                } else {
                    json!({"matches":[],"truncated":false,"nextCursor":null})
                });
            }
            args["archived"] = json!(false);
            if !ids.is_empty() {
                let index: serde_json::Map<String, Value> =
                    ids.iter().map(|id| (id.clone(), Value::Null)).collect();
                args["_cellsArchive"] = json!({"ids":index,"archived":archived});
            }
        }
        let mut result = driver.read(name, args).await?;
        project(&mut result, &ids, archived);
        Ok(result)
    }
}

pub(crate) fn visible(filter: &Value, session_id: &str) -> bool {
    let Some(ids) = filter["ids"].as_object() else {
        return true;
    };
    ids.contains_key(session_id) == (filter["archived"] == true)
}

fn project(value: &mut Value, ids: &BTreeSet<String>, archived: bool) {
    let contains = |id: &Value| id.as_str().is_some_and(|id| ids.contains(id));
    if let Some(rows) = value["sessions"].as_array_mut() {
        rows.retain(|session| contains(&session["id"]) == archived);
        for session in rows {
            session["archived"] = json!(archived);
        }
    }
    if let Some(rows) = value["matches"].as_array_mut() {
        rows.retain(|session| contains(&session["sessionId"]) == archived);
    }
    if let Some(session) = value["session"].as_object_mut() {
        if session.get("id").is_some_and(contains) {
            session.insert("archived".into(), json!(true));
        }
    }
}

fn storage() -> Error {
    Error::new(axum::http::StatusCode::SERVICE_UNAVAILABLE, "EIO")
}
