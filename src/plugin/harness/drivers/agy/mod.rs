//! Google Antigravity's documented headless protocol.
mod process;
#[cfg(test)]
mod tests;

use crate::{
    core::error::Error,
    harness::{
        config::{ProfileConfig, WorkspaceConfig},
        driver::{HarnessDriver, NativeExecution},
        events::Events,
        service::string,
    },
    projects::runtime::ProjectRuntime,
};
use futures_util::future::BoxFuture;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
};
use tokio_util::sync::CancellationToken;

struct Session {
    summary: Value,
    conversation: Option<String>,
    turns: VecDeque<Value>,
    cancel: Option<CancellationToken>,
}

type Sessions = Arc<Mutex<BTreeMap<String, Session>>>;

pub struct Agy {
    config: ProfileConfig,
    runtime: Option<Arc<ProjectRuntime>>,
    sessions: Sessions,
    events: Arc<Mutex<Events>>,
    admission: tokio::sync::Mutex<()>,
    stop: CancellationToken,
    tasks: tokio_util::task::TaskTracker,
}

impl Agy {
    pub fn new(mut config: ProfileConfig, runtime: Option<Arc<ProjectRuntime>>) -> Self {
        if let Some(runtime) = &runtime {
            config.workspaces = vec![WorkspaceConfig {
                id: runtime.project.id.clone(),
                path: runtime.cwd().into(),
            }];
        }
        let mut events = Events::new();
        events.runtime = runtime.clone();
        Self {
            config,
            runtime,
            events: Arc::new(Mutex::new(events)),
            sessions: Arc::default(),
            admission: Default::default(),
            stop: CancellationToken::new(),
            tasks: Default::default(),
        }
    }

    fn create(&self, args: &Value) -> Result<Value, Error> {
        let workspace = self
            .config
            .workspaces
            .iter()
            .find(|workspace| args["workspaceId"] == workspace.id)
            .ok_or_else(Error::invalid)?;
        let cwd = crate::harness::session_channel::directory(
            self.runtime.as_deref(),
            &workspace.path,
            args,
        )?;
        let operation = string(args, "requestId")?;
        let id = format!(
            "agy-{:x}",
            Sha256::digest(json!([self.config.id, cwd, operation]).to_string())
        );
        let mut sessions = self.sessions.lock().unwrap();
        if !sessions.contains_key(&id) && sessions.len() >= 128 {
            return Err(Error::too_many("AGY_SESSION_LIMIT"));
        }
        let session = sessions.entry(id.clone()).or_insert_with(|| Session {
            summary: json!({"id":id,"cwd":cwd,"title":"","status":"idle","owned":true,"loaded":true,"interruptible":true,
                "resumable":true,"archived":false,"createdAt":now(),"updatedAt":now()}),
            conversation: None,
            turns: VecDeque::new(),
            cancel: None,
        });
        Ok(json!({"session":session.summary}))
    }

    fn list(&self, args: &Value) -> Result<Value, Error> {
        if args["archived"] == true {
            return Ok(json!({"sessions":[],"nextCursor":null}));
        }
        let sessions = self.sessions.lock().unwrap();
        let mut rows = sessions
            .values()
            .map(|session| &session.summary)
            .collect::<Vec<_>>();
        rows.sort_by_key(|row| {
            (
                std::cmp::Reverse(row["updatedAt"].as_i64()),
                row["id"].as_str(),
            )
        });
        let (offset, limit) = bounds(args)?;
        let end = (offset + limit).min(rows.len());
        let page = rows.get(offset..end).ok_or_else(Error::invalid)?;
        Ok(json!({"sessions":page,"nextCursor":(end < rows.len()).then(|| end.to_string())}))
    }

    fn session(&self, name: &str, args: &Value) -> Result<Value, Error> {
        let id = string(args, "sessionId")?;
        let sessions = self.sessions.lock().unwrap();
        let session = sessions.get(id).ok_or_else(|| Error::not_found("ENOENT"))?;
        if name != "harness_session_read" {
            return Ok(json!({"session":session.summary}));
        }
        let (offset, limit) = bounds(args)?;
        let end = (offset + limit).min(session.turns.len());
        if offset > end {
            return Err(Error::invalid());
        }
        let turns = session
            .turns
            .iter()
            .rev()
            .skip(offset)
            .take(end - offset)
            .rev()
            .collect::<Vec<_>>();
        Ok(json!({"session":session.summary,"turns":turns,
            "nextCursor":(end < session.turns.len()).then(|| end.to_string())}))
    }

    async fn turn(&self, args: &Value, dispatched: &mut bool) -> Result<Value, Error> {
        let id = string(args, "sessionId")?;
        let turn = string(args, "requestId")?;
        let prompt = process::prompt(args)?;
        let admission = self.admission.lock().await;
        let (cwd, conversation) = self.target(id)?;
        let permit = process::slot()?;
        if let Some(runtime) = &self.runtime {
            runtime.begin(id, turn).await?;
        }
        let child = self.launch(id, turn, args, &cwd, conversation.as_deref())?;
        *dispatched = true;
        let cancel = self.stop.child_token();
        self.start_turn(id, turn, &prompt, cancel.clone());
        let (accepted, receipt) = tokio::sync::oneshot::channel();
        let work = process::Work {
            id: id.into(),
            turn: turn.into(),
            prompt,
            conversation,
            cancel,
            child,
            runtime: self.runtime.clone(),
            sessions: self.sessions.clone(),
            events: self.events.clone(),
            accepted: Some(accepted),
            _permit: permit,
        };
        let trace = crate::core::trace::resume(&crate::core::trace::capture());
        self.tasks
            .spawn(crate::core::trace::scope(trace, work.run()));
        drop(admission);
        receipt
            .await
            .map_err(|_| Error::unknown("AGY_ADMISSION_UNKNOWN"))??;
        Ok(json!({"turnId":turn}))
    }

    fn target(&self, id: &str) -> Result<(String, Option<String>), Error> {
        self.check()?;
        let sessions = self.sessions.lock().unwrap();
        let session = sessions.get(id).ok_or_else(|| Error::not_found("ENOENT"))?;
        if session.cancel.is_some() {
            return Err(Error::busy());
        }
        Ok((
            string(&session.summary, "cwd")?.into(),
            session.conversation.clone(),
        ))
    }

    fn launch(
        &self,
        id: &str,
        turn: &str,
        args: &Value,
        cwd: &str,
        conversation: Option<&str>,
    ) -> Result<tokio::process::Child, Error> {
        let child = if self.stop.is_cancelled() {
            Err(Error::unavailable())
        } else {
            process::launch(
                &self.config,
                self.runtime.as_deref(),
                cwd,
                conversation,
                args,
            )
        };
        if let Some(runtime) = &self.runtime {
            match &child {
                Ok(_) => runtime.bind_turn(id, turn, turn),
                Err(_) => runtime.reject(id, turn),
            }
        }
        child
    }

    fn start_turn(&self, id: &str, turn: &str, prompt: &str, cancel: CancellationToken) {
        let mut sessions = self.sessions.lock().unwrap();
        let session = sessions.get_mut(id).unwrap();
        session.summary["status"] = json!("active");
        session.summary["activeTurnId"] = json!(turn);
        if session.summary["title"] == "" {
            session.summary["title"] = json!(prompt
                .lines()
                .next()
                .unwrap_or("")
                .chars()
                .take(80)
                .collect::<String>());
        }
        session.cancel = Some(cancel);
        let _ = self
            .events
            .lock()
            .unwrap()
            .push(json!({"method":"turn/started",
            "params":{"threadId":id,"turn":{"id":turn,"status":"inProgress"}}}));
    }

    fn interrupt(&self, args: &Value) -> Result<Value, Error> {
        let id = string(args, "sessionId")?;
        let turn = string(args, "turnId")?;
        let sessions = self.sessions.lock().unwrap();
        let session = sessions.get(id).ok_or_else(|| Error::not_found("ENOENT"))?;
        if session.summary["activeTurnId"] != turn {
            return Err(Error::invalid());
        }
        session.cancel.as_ref().ok_or_else(Error::invalid)?.cancel();
        Ok(json!({"interrupted":true}))
    }

    async fn mutate(
        &self,
        name: &str,
        args: &Value,
        dispatched: &mut bool,
    ) -> Result<Value, Error> {
        self.check()?;
        match name {
            "harness_create" => self.create(args),
            "harness_resume" => self.session(name, args),
            "harness_turn" => self.turn(args, dispatched).await,
            "harness_interrupt" => self.interrupt(args),
            _ => Err(Error::unsupported()),
        }
    }

    fn check(&self) -> Result<(), Error> {
        if self.stop.is_cancelled() {
            return Err(Error::unavailable());
        }
        if let Some(runtime) = &self.runtime {
            runtime.state()?;
        }
        Ok(())
    }
}

impl HarnessDriver for Agy {
    fn descriptor(&self) -> Value {
        json!({"id":self.config.id,"kind":"agy","projectRuntime":self.config.projects,
            "workspaces":self.config.workspaces.iter().map(|workspace|json!({"id":workspace.id})).collect::<Vec<_>>(),
            "capabilities":{"workingDirectory":self.config.projects,"history":true,
                "historyWithoutUsage":true,"create":true,"resume":true,"interrupt":true,
                "interactions":false,"sessionChannels":false,"attachments":[]}})
    }

    fn active_sessions(&self) -> Option<usize> {
        Some(
            self.sessions
                .lock()
                .unwrap()
                .values()
                .filter(|session| session.cancel.is_some())
                .count(),
        )
    }

    fn subscribe(&self, args: Value) -> crate::plugins::EventFuture<'_> {
        Box::pin(async move {
            self.check()?;
            Ok(crate::harness::events::stream(&self.events, args))
        })
    }

    fn read<'a>(&'a self, name: &'a str, args: Value) -> BoxFuture<'a, Result<Value, Error>> {
        Box::pin(async move {
            self.check()?;
            match name {
                "harness_sessions" => self.list(&args),
                "harness_session_info" | "harness_session_read" => self.session(name, &args),
                _ => Err(Error::unsupported()),
            }
        })
    }

    fn execute<'a>(
        &'a self,
        name: &'a str,
        args: &'a Value,
    ) -> BoxFuture<'a, Result<Value, Error>> {
        Box::pin(async move { self.mutate(name, args, &mut false).await })
    }

    fn execute_checked<'a>(
        &'a self,
        name: &'a str,
        args: &'a Value,
    ) -> BoxFuture<'a, NativeExecution> {
        Box::pin(async move {
            let mut dispatched = false;
            match self.mutate(name, args, &mut dispatched).await {
                Err(error) if !dispatched => NativeExecution::NotStarted(error),
                result => NativeExecution::Dispatched(result),
            }
        })
    }

    fn stop(&self) {
        self.stop.cancel();
    }

    fn drain(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.stop();
            let _admission = self.admission.lock().await;
            self.tasks.close();
            self.tasks.wait().await;
        })
    }
}

fn bounds(args: &Value) -> Result<(usize, usize), Error> {
    let offset = args["cursor"]
        .as_str()
        .unwrap_or("0")
        .parse::<usize>()
        .ok()
        .filter(|offset| *offset <= 128)
        .ok_or_else(Error::invalid)?;
    let limit = args["limit"].as_u64().unwrap_or(50).clamp(1, 100) as usize;
    Ok((offset, limit))
}

fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}
