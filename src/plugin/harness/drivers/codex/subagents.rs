//! Resolve spawned Codex threads against authorized session metadata.
use super::super::presentation::session_title;
use super::{local_catalog, titles, Codex, ProfileConfig};
use crate::{
    core::{error::Error, trace},
    plugin::projects::runtime::ProjectRuntime,
};
use rusqlite::Connection;
use serde_json::{json, Value};
use std::{collections::HashMap, time::Instant};

pub(super) fn metadata(thread: &Value) -> Value {
    let source = &thread["source"];
    let spawn = &source.get("subAgent").unwrap_or(&source["subagent"])["thread_spawn"];
    let Some(parent) = thread["parentThreadId"]
        .as_str()
        .or_else(|| spawn["parent_thread_id"].as_str())
        .filter(|id| !id.is_empty() && id.len() <= 128)
    else {
        return Value::Null;
    };
    let nickname = thread["agentNickname"]
        .as_str()
        .or_else(|| spawn["agent_nickname"].as_str());
    json!({"parentSessionId":parent,"nickname":nickname})
}

pub(super) fn decorate(
    config: &ProfileConfig,
    runtime: Option<&ProjectRuntime>,
    db: Option<&Connection>,
    rows: &mut [Value],
) {
    for row in rows.iter_mut() {
        let agent = metadata(row);
        if agent.is_object() {
            row["subagent"] = agent;
        }
    }
    let ids = rows
        .iter()
        .filter_map(|row| row["subagent"]["parentSessionId"].as_str())
        .collect::<Vec<_>>();
    if ids.is_empty() {
        return;
    }
    titles::index_subagents(&config.home, rows);
    let started = Instant::now();
    let mut parents = match local_catalog::parents(config, db, &ids) {
        Ok(parents) => parents,
        Err(error) => {
            report_failure(&error, started);
            return;
        }
    };
    parents.retain(|row| {
        row["cwd"]
            .as_str()
            .is_some_and(|cwd| super::authorized_cwd(config, runtime, cwd))
    });
    titles::decorate(&config.home, &mut parents);
    apply_parent_titles(rows, &parents);
}

fn apply_parent_titles(rows: &mut [Value], parents: &[Value]) {
    let titles: HashMap<_, _> = parents
        .iter()
        .filter_map(|parent| Some((parent["id"].as_str()?, session_title(parent))))
        .collect();
    for agent in rows.iter_mut().filter_map(|row| row.get_mut("subagent")) {
        if let Some(title) = agent["parentSessionId"]
            .as_str()
            .and_then(|id| titles.get(id))
            .filter(|title| !title.is_empty())
        {
            agent["parentTitle"] = json!(title);
        }
    }
}

fn report_failure(error: &Error, started: Instant) {
    crate::core::events::emit(
        crate::core::events::Level::Warn,
        "harness.catalog.subagents",
        json!({"operation":"codex.catalog.subagents","stage":"read-parent-metadata","result":"failure","code":error.code,"durationMs":started.elapsed().as_millis()}),
    );
}

impl Codex {
    pub(super) async fn decorate_subagents(&self, rows: &[Value]) -> Vec<Value> {
        if !rows.iter().any(|row| metadata(row).is_object()) {
            return rows.to_vec();
        }
        let config = self.config.clone();
        let runtime = self.runtime.clone();
        let trace = trace::current();
        let mut resolved = rows.to_vec();
        let started = Instant::now();
        match tokio::task::spawn_blocking(move || {
            trace::sync_scope(trace, || {
                decorate(&config, runtime.as_deref(), None, &mut resolved);
                resolved
            })
        })
        .await
        {
            Ok(rows) => rows,
            Err(_) => {
                report_failure(&Error::internal(), started);
                rows.to_vec()
            }
        }
    }
}
