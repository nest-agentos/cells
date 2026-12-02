//! Google Antigravity's headless protocol and native catalogs.
mod acp;
mod acp_approval;
mod activity;
mod bindings;
mod catalog;
mod channel;
mod history;
mod models;
mod process;
mod quota;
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

#[derive(Clone)]
struct Session {
    summary: Value,
    conversation: Option<String>,
    turns: VecDeque<CapturedTurn>,
    cancel: Option<CancellationToken>,
    selection: Option<Value>,
    active_selection: Option<Value>,
    context: Option<Value>,
    approval: Option<Arc<acp_approval::Approval>>,
    commands: Vec<Value>,
    read_grants: BTreeMap<[u8; 32], u64>,
}

#[derive(Clone)]
struct CapturedTurn {
    state: Value,
    native_before: Option<i64>,
}

type Sessions = Arc<Mutex<BTreeMap<String, Session>>>;

pub struct Agy {
    config: ProfileConfig,
    runtime: Option<Arc<ProjectRuntime>>,
    sessions: Sessions,
    models: tokio::sync::Mutex<models::Catalog>,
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
            models: Default::default(),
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
        let cwd = match &self.runtime {
            Some(runtime) if self.config.agy_home.is_some() => runtime.source_cwd(&cwd)?,
            _ => cwd,
        };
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
            selection: None,
            active_selection: None,
            context: None,
            approval: None,
            commands: Vec::new(),
            read_grants: Default::default(),
        });
        Ok(json!({"session":session.summary}))
    }

    async fn list(&self, args: &Value) -> Result<Value, Error> {
        if args["archived"] == true {
            return Ok(json!({"sessions":[],"nextCursor":null}));
        }
        let (offset, limit) = bounds(args)?;
        let mut rows = self.local_summaries();
        let local = rows
            .iter()
            .filter_map(|row| row["id"].as_str().map(str::to_owned))
            .collect::<std::collections::HashSet<_>>();
        let native = self
            .native_sessions(None, offset + limit + local.len() + 1)
            .await?;
        rows.extend(
            native
                .into_iter()
                .map(|session| session.summary)
                .filter(|row| row["id"].as_str().is_some_and(|id| !local.contains(id))),
        );
        rows.sort_by(|left, right| {
            right["updatedAt"]
                .as_i64()
                .cmp(&left["updatedAt"].as_i64())
                .then_with(|| left["id"].as_str().cmp(&right["id"].as_str()))
        });
        let end = (offset + limit).min(rows.len());
        let page = &rows[offset.min(end)..end];
        Ok(json!({"sessions":page,"nextCursor":(end < rows.len()).then(|| end.to_string())}))
    }

    fn local_summaries(&self) -> Vec<Value> {
        self.sessions
            .lock()
            .unwrap()
            .values()
            .map(|session| session.summary.clone())
            .collect()
    }

    async fn find_session(&self, id: &str) -> Result<Session, Error> {
        if let Some(session) = self.sessions.lock().unwrap().get(id).cloned() {
            return Ok(session);
        }
        if !bindings::draft_id(id) && process::conversation_id(&json!(id)).is_err() {
            return Err(Error::not_found("ENOENT"));
        }
        let native = self
            .native_sessions(Some(id), 1)
            .await?
            .pop()
            .ok_or_else(|| Error::not_found("ENOENT"))?;
        Ok(Session {
            summary: native.summary,
            conversation: Some(native.id),
            turns: VecDeque::new(),
            cancel: None,
            selection: None,
            active_selection: None,
            context: None,
            approval: None,
            commands: Vec::new(),
            read_grants: Default::default(),
        })
    }

    async fn session_model(&self, session: &Session) -> Option<String> {
        if let Some(model) = session
            .active_selection
            .as_ref()
            .or(session.selection.as_ref())
            .and_then(|selection| selection["modelId"].as_str())
        {
            return Some(model.to_owned());
        }
        if let Some(model) = session.summary["executedModel"]["modelId"].as_str() {
            return Some(model.to_owned());
        }
        if let Some(native) = &session.conversation {
            if let Some(model) = self.read_native_model(native).await {
                if let Some(id) = model["modelId"].as_str() {
                    return Some(id.to_owned());
                }
            }
        }
        None
    }

    async fn metrics(&self, args: &Value) -> Result<Value, Error> {
        let started = std::time::Instant::now();
        let id = string(args, "sessionId")?;
        let session = self.find_session(id).await?;
        let mut metrics = super::metrics::empty();
        if let Some(context) = session.context.clone() {
            metrics["contextWindow"] = context;
        }
        let model_id = self.session_model(&session).await;
        let quota = self
            .read_quota(model_id.as_deref(), args["fresh"].as_bool().unwrap_or(false))
            .await;
        if let Some(value) = quota.quota {
            metrics["quota"] = value;
            if let Some(observed_at) = quota.observed_at {
                metrics["observedAt"] = json!(observed_at);
            }
        }
        if let Some(code) = quota.error {
            metrics["errors"]["quota"] = json!(code);
        }
        super::metrics::report(args, &metrics, started);
        Ok(json!({"sessionId":id,"metrics":metrics}))
    }

    async fn session(&self, name: &str, args: &Value) -> Result<Value, Error> {
        let id = string(args, "sessionId")?;
        let session = self.find_session(id).await?;
        if name != "harness_session_read" {
            return Ok(json!({"session":session.summary}));
        }
        if let Some(native) = &session.conversation {
            if session.turns.is_empty() || history::is_native_cursor(args) {
                return self.read_native_history(session.summary, native, args).await;
            }
        }
        self.read_captured_history(session, args).await
    }

    async fn read_captured_history(&self, session: Session, args: &Value) -> Result<Value, Error> {
        let (offset, limit) = bounds(args)?;
        let end = (offset + limit).min(session.turns.len());
        if offset > end {
            return Err(Error::invalid());
        }
        let mut turns = session
            .turns
            .iter()
            .rev()
            .skip(offset)
            .take(end - offset)
            .rev()
            .map(|turn| turn.state.clone())
            .collect::<Vec<_>>();
        let next = if end < session.turns.len() {
            Some(end.to_string())
        } else {
            self.prepend_native_history(&session, &mut turns, limit).await?
        };
        Ok(json!({"session":session.summary,"turns":turns,
            "nextCursor":next}))
    }

    async fn prepend_native_history(&self, session: &Session, turns: &mut Vec<Value>, limit: usize) -> Result<Option<String>, Error> {
        let before = session.turns.front().and_then(|turn| turn.native_before).filter(|index| *index > 0);
        let (Some(native), Some(before)) = (&session.conversation, before) else {
            return Ok(None);
        };
        let cursor = history::encode_cursor(before);
        if turns.len() == limit {
            return Ok(Some(cursor));
        }
        let args = json!({"cursor":cursor,"limit":limit - turns.len()});
        let older = self.read_native_history(session.summary.clone(), native, &args).await?;
        if let Some(prefix) = older["turns"].as_array() {
            turns.splice(..0, prefix.iter().cloned());
        }
        Ok(older["nextCursor"].as_str().map(str::to_owned))
    }

    async fn turn(&self, args: &Value, dispatched: &mut bool) -> Result<Value, Error> {
        let id = string(args, "sessionId")?;
        let turn = string(args, "requestId")?;
        let prompt = process::prompt(args)?;
        let selection = self.select_models(args).await?;
        let admission = self.admission.lock().await;
        let target = self.target(id).await?;
        let cwd = string(&target.summary, "cwd")?.to_owned();
        let conversation = target.conversation.clone();
        let permit = process::slot()?;
        let channel = self
            .runtime
            .as_deref()
            .map(|runtime| channel::ChannelHome::prepare(&self.config, runtime, &cwd, id))
            .transpose()?
            .flatten();
        self.ensure_approval_transport(channel.is_some())?;
        if let Some(runtime) = &self.runtime {
            runtime.begin(id, turn).await?;
        }
        let native_before = self.native_history_boundary(id, conversation.as_deref()).await;
        let child = self.launch(
            id,
            turn,
            selection.as_ref(),
            &cwd,
            conversation.as_deref(),
            channel.as_ref(),
        )?;
        *dispatched = true;
        let cancel = self.stop.child_token();
        self.start_turn(id, turn, &prompt, selection.clone(), cancel.clone(), target);
        let (accepted, receipt) = tokio::sync::oneshot::channel();
        let work = process::Work {
            id: id.into(),
            turn: turn.into(),
            prompt,
            conversation,
            native_before,
            selection,
            config: self.config.clone(),
            cancel,
            child,
            cwd,
            channel,
            runtime: self.runtime.clone(),
            sessions: self.sessions.clone(),
            events: self.events.clone(),
            accepted: Some(accepted),
            prompt_dispatched: false,
            activity: activity::TurnActivity::new(),
            _permit: permit,
            _quota_activity: quota::begin_turn(&self.config, &self.stop),
        };
        let trace = crate::core::trace::resume(&crate::core::trace::capture());
        self.tasks
            .spawn(crate::core::trace::scope(trace, work.run()));
        drop(admission);
        if let Err((error, physical)) = receipt
            .await
            .map_err(|_| Error::unknown("AGY_ADMISSION_UNKNOWN"))?
        {
            *dispatched = physical;
            return Err(error);
        }
        Ok(json!({"turnId":turn}))
    }

    async fn target(&self, id: &str) -> Result<Session, Error> {
        self.check()?;
        let cached = self.sessions.lock().unwrap().contains_key(id);
        let session = self.find_session(id).await?;
        if session.cancel.is_some() || session.summary["resumable"] != true {
            return Err(Error::busy());
        }
        if cached && session.conversation.is_some() {
            self.check_native_target(id, &session).await?;
        }
        let sessions = self.sessions.lock().unwrap();
        if !sessions.contains_key(id) && sessions.len() >= 128 {
            return Err(Error::too_many("AGY_SESSION_LIMIT"));
        }
        Ok(session)
    }

    async fn check_native_target(&self, id: &str, session: &Session) -> Result<(), Error> {
        match self.native_sessions(Some(id), 1).await?.pop() {
            Some(native) if native.summary["resumable"] != true => Err(Error::busy()),
            Some(native)
                if Some(&native.id) != session.conversation.as_ref()
                    || native.summary["cwd"] != session.summary["cwd"] =>
            {
                Err(Error::conflict("AGY_SESSION_CHANGED"))
            }
            None if !bindings::draft_id(id) => Err(Error::not_found("ENOENT")),
            _ => Ok(()),
        }
    }

    fn launch(
        &self,
        id: &str,
        turn: &str,
        selection: Option<&Value>,
        cwd: &str,
        conversation: Option<&str>,
        channel: Option<&channel::ChannelHome>,
    ) -> Result<tokio::process::Child, Error> {
        let child = if self.stop.is_cancelled() {
            Err(Error::unavailable())
        } else {
            process::launch(
                &self.config,
                self.runtime.as_deref(),
                cwd,
                conversation,
                selection,
                channel,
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

    fn start_turn(
        &self,
        id: &str,
        turn: &str,
        prompt: &str,
        selection: Option<Value>,
        cancel: CancellationToken,
        target: Session,
    ) {
        let mut sessions = self.sessions.lock().unwrap();
        let session = sessions.entry(id.into()).or_insert(target);
        session.summary["status"] = json!("active");
        session.summary["loaded"] = json!(true);
        session.summary["owned"] = json!(true);
        session.summary["interruptible"] = json!(true);
        session.summary["activeTurnId"] = json!(turn);
        session.active_selection = selection;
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

    fn ensure_approval_transport(&self, channel: bool) -> Result<(), Error> {
        use crate::projects::execution::HarnessApproval;
        let explicit = self
            .runtime
            .as_ref()
            .and_then(|runtime| runtime.approval_policy().ok())
            .is_some_and(|(_, defaults)| defaults.agy != HarnessApproval::Ask);
        if explicit && (channel || self.config.agy_stream_json) {
            return Err(Error::conflict("AGY_APPROVAL_REQUIRES_ACP"));
        }
        Ok(())
    }

    fn respond(&self, args: &Value) -> Result<Value, Error> {
        let id = string(args, "nativeRequestId")?;
        let decision = string(&args["response"], "decision")?;
        let approval = self
            .sessions
            .lock()
            .unwrap()
            .values()
            .filter_map(|s| s.approval.as_ref())
            .find(|approval| approval.id == id)
            .cloned()
            .ok_or_else(|| Error::not_found("ENOENT"))?;
        approval.respond(decision, &self.events, self.runtime.as_deref())?;
        Ok(json!({}))
    }

    fn command_catalog(&self, id: Option<&str>) -> Value {
        use super::{approval_policy, commands};
        const RESERVED: &[&str] = &[
            "clear",
            "reset",
            "new",
            "resume",
            "fork",
            "exit",
            "quit",
            "usage",
            "model",
            "models",
            "permissions",
            "permissions:reset",
            "status",
            "session:status",
        ];
        let sessions = self.sessions.lock().unwrap();
        let mut rows = id
            .and_then(|id| sessions.get(id))
            .into_iter()
            .flat_map(|session| &session.commands)
            .filter(|row| !RESERVED.contains(&row["name"].as_str().unwrap_or("")))
            .cloned()
            .collect::<Vec<_>>();
        rows.truncate(252);
        rows.push(commands::query("permissions", "Read Cells approval policy"));
        rows.push(approval_policy::reset_command());
        json!({"commands": commands::with_status(json!(rows))})
    }

    async fn read_commands(&self, args: &Value) -> Result<Value, Error> {
        if let Some(id) = args["sessionId"].as_str() {
            self.find_session(id).await?;
        }
        Ok(self.command_catalog(args["sessionId"].as_str()))
    }

    async fn query_command(&self, args: &Value) -> Result<Value, Error> {
        use super::{approval_policy, commands};
        let catalog = self.command_catalog(args["sessionId"].as_str());
        let name = commands::verify_query(args, &catalog)?;
        let id = string(args, "sessionId")?;
        let session = self.find_session(id).await?;
        if matches!(name, "status" | "session:status") {
            return commands::status(args, &session.summary);
        }
        let mut status = approval_policy::status(
            &self.events.lock().unwrap(),
            approval_policy::Driver::Agy,
            id,
        );
        status["reset"] = json!("/permissions:reset");
        commands::result(args, status)
    }

    async fn execute_command(&self, args: &Value, dispatched: &mut bool) -> Result<Value, Error> {
        use super::{approval_policy, commands};
        let name = string(args, "command")?;
        let catalog = self.command_catalog(args["sessionId"].as_str());
        let descriptor = catalog["commands"]
            .as_array()
            .and_then(|rows| rows.iter().find(|row| row["name"] == name))
            .ok_or_else(Error::unsupported)?;
        commands::verify(args, descriptor)?;
        if descriptor["execution"] == "query" {
            return self.query_command(args).await;
        }
        if name != "permissions:reset" {
            let input = commands::arguments(args)?;
            let mut turn = args.clone();
            turn["prompt"] = json!(format!("/{name} {input}").trim_end());
            return self.turn(&turn, dispatched).await;
        }
        let id = string(args, "sessionId")?;
        self.find_session(id).await?;
        if self
            .sessions
            .lock()
            .unwrap()
            .get(id)
            .is_some_and(|session| session.cancel.is_some())
        {
            return Err(Error::busy());
        }
        let result = approval_policy::reset(&mut self.events.lock().unwrap(), id, args)?;
        if let Some(session) = self.sessions.lock().unwrap().get_mut(id) {
            session.read_grants.clear();
        }
        Ok(result)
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
            "harness_resume" => self.session(name, args).await,
            "harness_turn" => self.turn(args, dispatched).await,
            "harness_interrupt" => self.interrupt(args),
            "harness_respond" if !self.config.agy_stream_json => self.respond(args),
            "harness_command" if !self.config.agy_stream_json => {
                self.execute_command(args, dispatched).await
            }
            "harness_delete" => {
                *dispatched = true;
                self.delete(args).await
            }
            _ => Err(Error::unsupported()),
        }
    }

    async fn delete(&self, args: &Value) -> Result<Value, Error> {
        let id = string(args, "sessionId")?;
        let mut native_id = id.to_owned();
        let mut removed_memory = false;
        {
            let mut sessions = self.sessions.lock().unwrap();
            if let Some(session) = sessions.get(id) {
                if session.cancel.is_some() {
                    return Err(Error::busy());
                }
                if let Some(native) = &session.conversation {
                    native_id = native.clone();
                }
                sessions.remove(id);
                removed_memory = true;
            }
        }
        if let Some(found) = self.native_sessions(Some(id), 1).await?.into_iter().next() {
            self.delete_native_session(&found.id).await?;
        } else if removed_memory && native_id != id {
            let _ = self.delete_native_session(&native_id).await;
        } else if !removed_memory {
            return Err(Error::not_found("HARNESS_SESSION_NOT_FOUND"));
        }
        self.events.lock().unwrap().approval_grants.remove(id);
        Ok(json!({"deletedSessionIds":[id]}))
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
                "historyWithoutUsage":true,"create":true,"resume":true,"interrupt":true,"models":true,"metrics":!self.config.agy_stream_json,
                "freshMetrics":!self.config.agy_stream_json,"interactions":!self.config.agy_stream_json,"slashCommands":!self.config.agy_stream_json,
                "commandQueries":!self.config.agy_stream_json,"sessionChannels":self.config.projects,"delete":true,"attachments":[]}})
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
    fn grant_session_approval<'a>(&'a self, session: &'a str) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            crate::harness::approval_policy::grant_session(
                &mut self.events.lock().unwrap(),
                crate::harness::approval_policy::Driver::Agy,
                session,
            ).map(|_| ())
        })
    }

    fn read<'a>(&'a self, name: &'a str, args: Value) -> BoxFuture<'a, Result<Value, Error>> {
        Box::pin(async move {
            self.check()?;
            match name {
                "harness_sessions" => self.list(&args).await,
                "harness_session_info" | "harness_session_read" => self.session(name, &args).await,
                "harness_session_metrics" if !self.config.agy_stream_json => {
                    self.metrics(&args).await
                }
                "harness_commands" if !self.config.agy_stream_json => self.read_commands(&args).await,
                "harness_query" if !self.config.agy_stream_json => self.query_command(&args).await,
                "harness_models" => self.read_models(&args).await,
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
        .filter(|offset| *offset <= 10_000)
        .ok_or_else(Error::invalid)?;
    let limit = args["limit"].as_u64().unwrap_or(50).clamp(1, 100) as usize;
    Ok((offset, limit))
}

fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn diagnostic<T>(stage: &str, started: std::time::Instant, result: &Result<T, Error>) {
    use crate::core::events::{emit, Level};
    emit(
        if result.is_ok() {
            Level::Debug
        } else {
            Level::Warn
        },
        "harness.agy.catalog",
        json!({"stage":stage,"result":if result.is_ok() {"success"} else {"failure"},
            "code":result.as_ref().err().map(|error| error.code),"elapsedMs":started.elapsed().as_millis()}),
    );
}
