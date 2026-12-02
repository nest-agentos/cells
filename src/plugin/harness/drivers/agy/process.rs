//! One supervised native invocation per turn, with bounded output and explicit conversation IDs.
use super::*;
use crate::{harness::config::AGY_DATA_DIRECTORY, projects::runtime::HarnessHome};
use std::{
    os::unix::{fs::FileTypeExt, process::CommandExt},
    path::PathBuf,
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, Command},
    sync::{OwnedSemaphorePermit, Semaphore},
};

const MAX_TEXT: usize = 64 * 1024;
pub(super) const MAX_FRAME: u64 = 2 * 1024 * 1024;
const SANDBOX_KEYRING: &str = "/run/cells-agy-keyring";

pub(super) fn slot() -> Result<OwnedSemaphorePermit, Error> {
    static SLOTS: std::sync::OnceLock<Arc<Semaphore>> = std::sync::OnceLock::new();
    SLOTS
        .get_or_init(|| Arc::new(Semaphore::new(4)))
        .clone()
        .try_acquire_owned()
        .map_err(|_| Error::too_many("AGY_TURN_LIMIT"))
}

pub(super) fn prompt(args: &Value) -> Result<String, Error> {
    let prompt = string(args, "prompt")?;
    if prompt.trim().is_empty() || prompt.len() > MAX_TEXT || prompt.contains('\0') {
        return Err(Error::invalid());
    }
    if !args["attachments"].is_null()
        && args["attachments"]
            .as_array()
            .is_none_or(|files| !files.is_empty())
    {
        return Err(Error::unsupported());
    }
    Ok(prompt.into())
}

fn arguments(
    conversation: Option<&str>,
    selection: Option<&Value>,
    settings: Option<&Value>,
) -> Vec<String> {
    let mut flags = [
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--settings",
    ]
    .map(str::to_owned)
    .to_vec();
    flags.push(
        settings
            .map(Value::to_string)
            .unwrap_or_else(|| r#"{"agentMode":"","allowNonWorkspaceAccess":false}"#.to_owned()),
    );
    flags.push("--disable-slash-commands".into());
    if let Some(id) = conversation {
        flags.extend(["--conversation".into(), id.into()]);
    }
    if let Some(selection) = selection {
        for (field, flag) in [("modelId", "--model"), ("reasoningEffort", "--effort")] {
            if let Some(value) = selection[field].as_str() {
                flags.extend([flag.into(), value.into()]);
            }
        }
    }
    flags
}

pub(super) fn launch(
    config: &ProfileConfig,
    runtime: Option<&ProjectRuntime>,
    cwd: &str,
    conversation: Option<&str>,
    selection: Option<&Value>,
    channel: Option<&channel::ChannelHome>,
) -> Result<Child, Error> {
    let flags = if uses_acp(config, channel) {
        vec!["acp".to_owned()]
    } else {
        arguments(conversation, selection, channel.map(|home| &home.settings))
    };
    let socket = keyring_socket(config);
    let home = HarnessHome {
        root: config.agy_home(),
        data_subdirectory: Some(AGY_DATA_DIRECTORY),
        socket: socket.as_deref().map(|path| (path, SANDBOX_KEYRING)),
        private_home: channel.map(channel::ChannelHome::path),
    };
    let invocation_home = home.private_home.unwrap_or(home.root);
    let mut prepared = runtime
        .map(|runtime| runtime.prepare_at_with_home(config, flags.clone(), cwd, home))
        .transpose()?;
    let mut command = if let Some(prepared) = &mut prepared {
        std::mem::replace(&mut prepared.command, Command::new("/bin/false"))
    } else {
        let mut command = Command::new(&config.command);
        command.args(flags).current_dir(cwd);
        command
    };
    environment(
        &mut command,
        config,
        runtime.is_some_and(ProjectRuntime::isolated),
    );
    if let Some(runtime) = runtime {
        runtime.finish_environment(&mut command)?;
    }
    command.env("HOME", invocation_home);
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                Error::not_found("AGY_COMMAND_NOT_FOUND")
            } else {
                failure("AGY_SPAWN_FAILED")
            }
        })
}

fn uses_acp(config: &ProfileConfig, channel: Option<&channel::ChannelHome>) -> bool {
    !config.agy_stream_json && channel.is_none()
}

pub(super) fn environment(command: &mut Command, config: &ProfileConfig, isolated: bool) {
    command
        .env_clear()
        .env("HOME", config.agy_home())
        .env("AGY_CLI_DISABLE_AUTO_UPDATE", "true");
    command.as_std_mut().process_group(0);
    for key in ["PATH", "LANG", "USER", "GEMINI_API_KEY"] {
        if let Some(value) = std::env::var_os(key) {
            command.env(key, value);
        }
    }
    crate::harness::environment::inherit(command);
    if let Some(socket) = keyring_socket(config) {
        let address = if isolated {
            SANDBOX_KEYRING.into()
        } else {
            socket
        };
        command.env(
            "DBUS_SESSION_BUS_ADDRESS",
            format!("unix:path={}", address.display()),
        );
    }
}

fn keyring_socket(config: &ProfileConfig) -> Option<PathBuf> {
    let directory = config.agy_home().join(".dbus");
    if !std::fs::symlink_metadata(&directory).is_ok_and(|entry| entry.is_dir()) {
        return None;
    }
    let socket = directory.join("socket");
    std::fs::symlink_metadata(&socket)
        .is_ok_and(|entry| entry.file_type().is_socket())
        .then_some(socket)
}

pub(super) struct Work {
    pub id: String,
    pub turn: String,
    pub prompt: String,
    pub conversation: Option<String>,
    pub native_before: Option<i64>,
    pub selection: Option<Value>,
    pub config: ProfileConfig,
    pub cancel: CancellationToken,
    pub child: Child,
    pub cwd: String,
    pub channel: Option<channel::ChannelHome>,
    pub runtime: Option<Arc<ProjectRuntime>>,
    pub sessions: Sessions,
    pub events: Arc<Mutex<Events>>,
    pub accepted: Option<tokio::sync::oneshot::Sender<Result<(), (Error, bool)>>>,
    pub prompt_dispatched: bool,
    pub(super) activity: super::activity::TurnActivity,
    pub _permit: OwnedSemaphorePermit,
    pub _quota_activity: super::quota::TurnActivity,
}

#[derive(Default)]
pub(super) struct Output {
    pub conversation: Option<String>,
    pub configured_model: Option<Value>,
    pub executed_model: Option<Value>,
    pub response: String,
    pub reasoning: String,
    pub reasoning_completed: bool,
    pub tools: Vec<ToolEntry>,
}

pub(super) struct ToolEntry {
    pub raw_id: String,
    pub raw: Value,
    pub item: Value,
    pub completed: bool,
}

impl Work {
    pub async fn run(mut self) {
        let started = std::time::Instant::now();
        let transport = if uses_acp(&self.config, self.channel.as_ref()) {
            "acp"
        } else {
            "stream-json"
        };
        let mut output = Output {
            conversation: self.conversation.clone(),
            ..Default::default()
        };
        let result = self.exchange_until_done(&mut output).await;
        let exit = self.cleanup(result.is_ok()).await;
        let result = exit.and_then(|status| {
            result.and_then(|()| {
                status
                    .success()
                    .then_some(())
                    .ok_or_else(|| failure("AGY_EXIT_FAILED"))
            })
        });
        let cleanup = self
            .channel
            .take()
            .map(channel::ChannelHome::close)
            .transpose();
        let result = result.and(cleanup.map(|_| ()));
        let model_reported = output.executed_model.is_some();
        let effort_reported = output.executed_model.as_ref().is_some_and(|model| model["reasoningEffort"].is_string());
        self.finish(output, &result);
        self.admit(result);
        crate::core::events::emit(
            if result.is_ok() {
                crate::core::events::Level::Info
            } else {
                crate::core::events::Level::Warn
            },
            "harness.agy.turn",
            json!({"operation":"harness_turn","operationId":self.turn,"sessionId":self.id,
                "transport":transport,"modelReported":model_reported,"effortReported":effort_reported,
                "stage":"complete","result":if result.is_ok() {"success"} else {"failure"},
                "code":result.err().map(|error| error.code),"elapsedMs":started.elapsed().as_millis()}),
        );
    }

    async fn exchange_until_done(&mut self, output: &mut Output) -> Result<(), Error> {
        let cancel = self.cancel.clone();
        let activity = self.activity.clone();
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(Error::cancelled()),
            result = self.exchange(output) => result,
            error = activity.expired() => Err(error),
        }
    }

    async fn exchange(&mut self, output: &mut Output) -> Result<(), Error> {
        let mut input = self.child.stdin.take().ok_or_else(Error::internal)?;
        let stdout = self.child.stdout.take().ok_or_else(Error::internal)?;
        let stderr = self.child.stderr.take().ok_or_else(Error::internal)?;
        if uses_acp(&self.config, self.channel.as_ref()) {
            let rpc = super::acp::Exchange::new(input, stdout);
            let (result, diagnostic) = tokio::join!(rpc.turn(self, output), diagnostics(stderr));
            return result.map_err(|error| diagnostic.map_or(error, failure));
        }
        let message = json!({"event":"user","message":{"content":self.prompt}});
        let mut bytes = serde_json::to_vec(&message).map_err(|_| Error::internal())?;
        bytes.push(b'\n');
        self.prompt_dispatched = true;
        let run = async {
            input
                .write_all(&bytes)
                .await
                .map_err(|_| failure("AGY_STDIN_FAILED"))?;
            let result = self.frames(BufReader::new(stdout), output).await;
            drop(input);
            result
        };
        let (result, diagnostic) = tokio::join!(run, diagnostics(stderr));
        if diagnostic == Some("AGY_AUTH_REQUIRED") {
            return Err(failure("AGY_AUTH_REQUIRED"));
        }
        if result.is_ok() && diagnostic == Some("AGY_PERMISSION_DENIED") {
            return Err(Error::forbidden("AGY_PERMISSION_DENIED"));
        }
        result
    }

    async fn frames<R: AsyncBufReadExt + AsyncReadExt + Unpin>(
        &mut self,
        mut stdout: R,
        output: &mut Output,
    ) -> Result<(), Error> {
        let mut line = Vec::new();
        let mut initialized = false;
        loop {
            line.clear();
            let size = (&mut stdout)
                .take(MAX_FRAME + 1)
                .read_until(b'\n', &mut line)
                .await
                .map_err(|_| failure("AGY_STDOUT_FAILED"))?;
            if size == 0 {
                return Err(failure("AGY_RESULT_MISSING"));
            }
            if size as u64 > MAX_FRAME {
                return Err(Error::too_large("AGY_FRAME_LIMIT"));
            }
            let frame: Value =
                serde_json::from_slice(&line).map_err(|_| failure("AGY_PROTOCOL_INVALID"))?;
            let first = !initialized;
            if self.frame(&frame, output, &mut initialized)? {
                return Ok(());
            }
            if first && initialized && self.conversation.is_none() {
                if let Some(native) = &output.conversation {
                    let _ = self.bind(native).await;
                }
            }
        }
    }

    pub(super) async fn bind(&self, native: &str) -> Result<(), Error> {
        let started = std::time::Instant::now();
        let (config, public, native) = (self.config.clone(), self.id.clone(), native.to_owned());
        let result = tokio::task::spawn_blocking(move || bindings::save(&config, &public, &native))
            .await
            .unwrap_or_else(|_| Err(Error::internal()));
        crate::core::events::emit(
            if result.is_ok() {
                crate::core::events::Level::Debug
            } else {
                crate::core::events::Level::Warn
            },
            "harness.agy.binding",
            json!({"operation":"harness_turn","operationId":self.turn,"stage":"bind-conversation",
                "result":if result.is_ok() {"success"} else {"failure"},
                "code":result.err().map(|error|error.code),"elapsedMs":started.elapsed().as_millis()}),
        );
        result
    }

    fn frame(
        &mut self,
        frame: &Value,
        output: &mut Output,
        initialized: &mut bool,
    ) -> Result<bool, Error> {
        match frame["event"].as_str() {
            Some("init") if !*initialized => {
                let id = conversation_id(&frame["conversation_id"])?;
                if output
                    .conversation
                    .as_ref()
                    .is_some_and(|prior| prior != id)
                {
                    return Err(failure("AGY_CONVERSATION_MISMATCH"));
                }
                output.conversation = Some(id.into());
                output.configured_model = super::super::models::executed(
                    &frame["init"]["model"],
                    &frame["init"]["reasoning_effort"],
                    &Value::Null,
                );
                *initialized = true;
                self.activity.progress();
            }
            Some("step_update") if *initialized => self.step(&frame["step_update"], output)?,
            Some("result") => return terminal(&frame["result"], output, *initialized),
            Some("init" | "step_update") | None => return Err(failure("AGY_PROTOCOL_INVALID")),
            _ => (),
        }
        Ok(false)
    }

    fn step(&mut self, step: &Value, output: &mut Output) -> Result<(), Error> {
        if step["conversation_id"].as_str() != output.conversation.as_deref() {
            return Err(failure("AGY_CONVERSATION_MISMATCH"));
        }
        if step["step_type"].as_str().is_some_and(|kind| !kind.is_empty())
            && matches!(step["state"].as_str(), Some("ACTIVE" | "DONE"))
        {
            self.activity.progress();
        }
        if step["step_type"] == "user_input" && step["state"] == "DONE" && self.accepted.is_some() {
            self.record_admitted_input();
            self.admit(Ok(()));
        }
        if step["step_type"] != "agent_response" {
            return Ok(());
        }
        if let Some(delta) = step["text_delta"].as_str() {
            self.delta(output, delta)?;
        }
        Ok(())
    }

    pub(super) fn delta(&self, output: &mut Output, delta: &str) -> Result<(), Error> {
        self.complete_reasoning(output);
        append(&mut output.response, delta)?;
        if !delta.is_empty() {
            self.activity.progress();
        }
        self.emit(
            "item/agentMessage/delta",
            json!({"threadId":self.id,"turnId":self.turn,"itemId":self.item_id(),"delta":delta}),
        );
        Ok(())
    }

    pub(super) fn thought_delta(&self, output: &mut Output, delta: &str) {
        if delta.is_empty() {
            return;
        }
        append_bounded(&mut output.reasoning, delta);
        self.activity.progress();
        self.emit(
            "item/reasoning/textDelta",
            json!({"threadId":self.id,"turnId":self.turn,"itemId":self.reasoning_item_id(),"delta":delta}),
        );
    }

    fn complete_reasoning(&self, output: &mut Output) {
        if output.reasoning.is_empty() || output.reasoning_completed {
            return;
        }
        output.reasoning_completed = true;
        let item = self.reasoning_item(&output.reasoning);
        self.emit(
            "item/completed",
            json!({"threadId":self.id,"turnId":self.turn,"item":item}),
        );
    }

    pub(super) fn tool_update(&self, output: &mut Output, update: &Value) {
        let Some(raw_id) = update["toolCallId"].as_str().filter(|id| !id.is_empty()) else {
            return;
        };
        self.activity.progress();
        let id = format!("{}-tool-{raw_id}", self.turn);
        let index = output.tools.iter().position(|entry| entry.raw_id == raw_id);
        let is_new = index.is_none();
        let entry = match index {
            Some(index) => &mut output.tools[index],
            None => {
                if output.tools.len() >= 128 {
                    return;
                }
                output.tools.push(ToolEntry {
                    raw_id: raw_id.to_owned(),
                    raw: json!({"id":id,"turnId":self.turn}),
                    item: Value::Null,
                    completed: false,
                });
                output.tools.last_mut().unwrap()
            }
        };
        merge_tool_raw(&mut entry.raw, update);
        let item = crate::harness::presentation::item(&entry.raw).unwrap_or_else(|| entry.raw.clone());
        entry.item = item.clone();
        let terminal = matches!(
            item["status"].as_str(),
            Some("completed" | "failed" | "cancelled")
        );
        if is_new && !terminal {
            self.emit(
                "item/started",
                json!({"threadId":self.id,"turnId":self.turn,"item":item}),
            );
        } else if terminal && !entry.completed {
            entry.completed = true;
            self.emit(
                "item/completed",
                json!({"threadId":self.id,"turnId":self.turn,"item":item}),
            );
        }
    }

    pub(super) fn context(&self, used: &Value, size: &Value) {
        let Some(mut metrics) = super::super::metrics::context(used, size) else {
            return;
        };
        metrics["observedAt"] = json!(now());
        if let Some(session) = self.sessions.lock().unwrap().get_mut(&self.id) {
            session.context = Some(metrics.clone());
        }
        self.emit("thread/tokenUsage/updated", json!({"threadId":self.id,"turnId":self.turn,
            "tokenUsage":{"last":{"totalTokens":metrics["usedTokens"]},"modelContextWindow":metrics["limitTokens"]}}));
    }

    pub(super) fn record_admitted_input(&self) {
        let item = self.user_item();
        {
            let mut sessions = self.sessions.lock().unwrap();
            let session = sessions.get_mut(&self.id).unwrap();
            session
                .turns
                .push_back(super::CapturedTurn {
                    state: json!({"id":self.turn,"status":"inProgress","items":[item]}),
                    native_before: self.native_before,
                });
            trim_turns(&mut session.turns);
        }
        self.emit(
            "item/completed",
            json!({"threadId":self.id,"turnId":self.turn,"item":item}),
        );
    }

    pub(super) fn observe_admission(&mut self) {
        if self.accepted.is_some() {
            self.record_admitted_input();
            self.admit(Ok(()));
        }
    }

    async fn cleanup(&mut self, graceful: bool) -> Result<std::process::ExitStatus, Error> {
        if graceful {
            if let Ok(Ok(status)) =
                tokio::time::timeout(Duration::from_secs(2), self.child.wait()).await
            {
                return Ok(status);
            }
        }
        terminate(&mut self.child).await
    }

    fn finish(&self, output: Output, result: &Result<(), Error>) {
        if result
            .as_ref()
            .is_err_and(|error| error.code == "AGY_CLEANUP_UNKNOWN")
        {
            self.disconnect_unconfirmed();
            return;
        }
        let status = match result {
            Ok(()) => "completed",
            Err(error) if error.code == "ECANCELLED" => "interrupted",
            Err(_) => "failed",
        };
        let mut sessions = self.sessions.lock().unwrap();
        let session = sessions.get_mut(&self.id).unwrap();
        if let Some(approval) = session.approval.take() {
            self.resolve_approval(&approval.id);
        }
        session.conversation = output.conversation;
        session.summary["status"] = json!("idle");
        session.summary["activeTurnId"] = Value::Null;
        session.summary["lastTurnId"] = json!(self.turn);
        session.summary["executedModel"] = output.executed_model.unwrap_or(Value::Null);
        session.summary["lastTurnResult"] = json!(if status == "interrupted" {
            "cancelled"
        } else {
            status
        });
        session.summary["updatedAt"] = json!(now());
        session.cancel = None;
        session.active_selection = None;
        let admitted = session
            .turns
            .back()
            .is_some_and(|row| row.state["id"] == self.turn);
        if admitted {
            session.turns.pop_back();
        }
        let (items, pending) = self.collect_items(
            output.response,
            output.reasoning,
            output.reasoning_completed,
            output.tools,
            admitted,
            status,
        );
        session
            .turns
            .push_back(super::CapturedTurn {
                state: json!({"id":self.turn,"status":status,"items":items,"error":result.as_ref().err().map(|error|json!({"code":error.code,"message":error.code}))}),
                native_before: self.native_before,
            });
        trim_turns(&mut session.turns);
        self.complete(
            pending.into_iter(),
            status,
            result.as_ref().err().map(|error| error.code),
        );
    }

    fn disconnect_unconfirmed(&self) {
        if let Some(runtime) = &self.runtime {
            runtime.stopped_thread(&self.id, false);
        }
        let mut sessions = self.sessions.lock().unwrap();
        if let Some(session) = sessions.get_mut(&self.id) {
            session.summary["status"] = json!("disconnected");
            session.summary["owned"] = json!(false);
            session.summary["interruptible"] = json!(false);
            session.active_selection = None;
        }
        self.emit(
            "harness/disconnected",
            json!({"threadId":self.id,"code":"AGY_CLEANUP_UNKNOWN"}),
        );
    }

    fn user_item(&self) -> Value {
        json!({"id":format!("{}-user",self.turn),"type":"userMessage",
            "content":[{"type":"text","text":self.prompt}],"turnId":self.turn,"status":"completed"})
    }

    fn collect_items(
        &self,
        response: String,
        reasoning: String,
        reasoning_completed: bool,
        tools: Vec<ToolEntry>,
        admitted: bool,
        turn_status: &str,
    ) -> (Vec<Value>, Vec<Value>) {
        let mut items = vec![self.user_item()];
        let mut pending = if admitted { Vec::new() } else { items.clone() };
        if !reasoning.is_empty() {
            let item = self.reasoning_item(&reasoning);
            if !reasoning_completed {
                pending.push(item.clone());
            }
            items.push(item);
        }
        let fallback_status = if turn_status == "completed" {
            "completed"
        } else {
            turn_status
        };
        for mut tool in tools {
            if !tool.completed {
                tool.item["status"] = json!(fallback_status);
                pending.push(tool.item.clone());
            }
            items.push(tool.item);
        }
        if !response.is_empty() {
            let item = json!({"id":self.item_id(),"type":"agentMessage","text":response,
                "turnId":self.turn,"status":"completed"});
            pending.push(item.clone());
            items.push(item);
        }
        (items, pending)
    }

    fn reasoning_item(&self, text: &str) -> Value {
        json!({"id":self.reasoning_item_id(),"type":"reasoning","text":text,
            "turnId":self.turn,"status":"completed"})
    }

    fn reasoning_item_id(&self) -> String {
        format!("{}-reasoning", self.turn)
    }

    fn complete(&self, items: impl Iterator<Item = Value>, status: &str, code: Option<&str>) {
        for item in items {
            self.emit(
                "item/completed",
                json!({"threadId":self.id,"turnId":self.turn,"item":item}),
            );
        }
        self.emit("turn/completed", json!({"threadId":self.id,
            "turn":{"id":self.turn,"status":status,"error":code.map(|code|json!({"message":code,"code":code}))}}));
    }

    fn item_id(&self) -> String {
        format!("{}-assistant", self.turn)
    }

    pub(super) fn emit(&self, method: &str, params: Value) {
        let _ = self
            .events
            .lock()
            .unwrap()
            .push(json!({"method":method,"params":params}));
    }

    pub(super) fn resolve_approval(&self, id: &str) {
        self.emit(
            "serverRequest/resolved",
            json!({"requestId":id,"threadId":self.id}),
        );
    }

    pub(super) fn update_commands(&self, raw: &Value) {
        let Some(entries) = raw.as_array() else {
            return;
        };
        let rows = entries
            .iter()
            .take(252)
            .filter_map(|entry| {
                let name = entry.as_str().or(entry["name"].as_str())?.trim_start_matches('/');
                if name.is_empty() {
                    return None;
                }
                let hint = entry["input"]["hint"]
                    .as_str()
                    .or_else(|| entry["argumentHint"].as_str())
                    .unwrap_or("");
                Some(json!({
                    "name": name,
                    "description": entry["description"].as_str().unwrap_or(""),
                    "argumentHint": hint,
                    "kind": "prompt",
                    "execution": "serial",
                }))
            })
            .collect::<Vec<_>>();
        if let Some(session) = self.sessions.lock().unwrap().get_mut(&self.id) {
            session.commands = crate::harness::commands::normalize(&json!(rows)).as_array().cloned().unwrap_or_default();
        }
    }

    pub(super) fn admit(&mut self, result: Result<(), Error>) {
        if let Some(accepted) = self.accepted.take() {
            if result.is_ok() && self.selection.is_some() {
                if let Some(session) = self.sessions.lock().unwrap().get_mut(&self.id) {
                    session.selection = self.selection.clone();
                }
            }
            let physical = self.prompt_dispatched
                || result.is_err_and(|error| error.code == "AGY_CLEANUP_UNKNOWN");
            let _ = accepted.send(result.map_err(|error| {
                (
                    if physical {
                        admission_error(error)
                    } else {
                        error
                    },
                    physical,
                )
            }));
        }
    }
}

fn trim_turns(turns: &mut VecDeque<super::CapturedTurn>) {
    if turns.len() > 12 {
        turns.pop_front();
    }
}

pub(super) async fn terminate(child: &mut Child) -> Result<std::process::ExitStatus, Error> {
    if let Some(pid) = child
        .id()
        .and_then(|id| rustix::process::Pid::from_raw(id as i32))
    {
        let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
    }
    let _ = child.start_kill();
    tokio::time::timeout(Duration::from_secs(5), child.wait())
        .await
        .ok()
        .and_then(Result::ok)
        .ok_or_else(|| Error::unknown("AGY_CLEANUP_UNKNOWN"))
}

fn admission_error(error: Error) -> Error {
    match error.code {
        "AGY_AUTH_REQUIRED" | "ECANCELLED" => error,
        _ => Error::unknown("AGY_ADMISSION_UNKNOWN"),
    }
}

fn terminal(result: &Value, output: &mut Output, initialized: bool) -> Result<bool, Error> {
    if result["status"] == "ERROR" {
        return Err(failure(
            classify(result["error"].as_str().unwrap_or("")).unwrap_or("AGY_NATIVE_FAILED"),
        ));
    }
    if !initialized || result["status"] != "SUCCESS" {
        return Err(failure("AGY_PROTOCOL_INVALID"));
    }
    if let Some(id) = result["conversation_id"].as_str() {
        if output.conversation.as_deref() != Some(id) {
            return Err(failure("AGY_CONVERSATION_MISMATCH"));
        }
    }
    let response = string(result, "response")?;
    output.executed_model = super::super::models::executed(
        &result["model"],
        &result["reasoning_effort"],
        &Value::Null,
    )
    .or_else(|| output.configured_model.take());
    output.response.clear();
    append(&mut output.response, response)?;
    Ok(true)
}

pub(super) fn conversation_id(value: &Value) -> Result<&str, Error> {
    value
        .as_str()
        .filter(|value| {
            value.len() == 36
                && value.bytes().enumerate().all(|(index, byte)| {
                    if [8, 13, 18, 23].contains(&index) {
                        byte == b'-'
                    } else {
                        byte.is_ascii_hexdigit()
                    }
                })
        })
        .ok_or_else(|| failure("AGY_PROTOCOL_INVALID"))
}

fn append(target: &mut String, text: &str) -> Result<(), Error> {
    if target.len() + text.len() > MAX_TEXT {
        return Err(Error::too_large("AGY_RESPONSE_LIMIT"));
    }
    target.push_str(text);
    Ok(())
}

fn append_bounded(target: &mut String, text: &str) {
    let room = MAX_TEXT.saturating_sub(target.len());
    if room == 0 {
        return;
    }
    if text.len() <= room {
        target.push_str(text);
        return;
    }
    let mut end = room;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    target.push_str(&text[..end]);
}

fn merge_tool_raw(raw: &mut Value, update: &Value) {
    let kind = update["kind"]
        .as_str()
        .or_else(|| raw["acpKind"].as_str())
        .unwrap_or("other")
        .to_owned();
    raw["acpKind"] = json!(kind);
    raw["type"] = json!(match kind.as_str() {
        "execute" => "commandExecution",
        "edit" | "delete" | "move" => "fileChange",
        _ => "functionCall",
    });
    if let Some(name) = update["name"].as_str().or_else(|| update["title"].as_str()) {
        raw["name"] = json!(name);
    }
    if !update["rawInput"].is_null() {
        raw["arguments"] = update["rawInput"].clone();
        if kind == "execute" {
            if let Some(command) = update["rawInput"]["CommandLine"]
                .as_str()
                .or_else(|| update["rawInput"]["command"].as_str())
                .or_else(|| update["rawInput"]["cmd"].as_str())
            {
                raw["command"] = json!(command);
            }
        }
    }
    if let Some(locations) = update["locations"].as_array() {
        let paths: Vec<Value> = locations
            .iter()
            .filter_map(|loc| loc["path"].as_str().map(|path| json!(path)))
            .collect();
        if !paths.is_empty() {
            raw["paths"] = json!(paths);
        }
    }
    raw["status"] = json!(match update["status"].as_str() {
        Some("completed") => "completed",
        Some("failed" | "cancelled") => "failed",
        _ => "inProgress",
    });
}

pub(super) async fn diagnostics(mut reader: impl AsyncReadExt + Unpin) -> Option<&'static str> {
    let mut chunk = [0; 4096];
    let mut result = None;
    while let Ok(size) = reader.read(&mut chunk).await {
        if size == 0 {
            break;
        }
        result = classify(&String::from_utf8_lossy(&chunk[..size])).or(result);
    }
    result
}

fn classify(text: &str) -> Option<&'static str> {
    let text = text.to_ascii_lowercase();
    if text.contains("authentication required")
        || text.contains("authentication failed or timed out")
        || text.contains("gemini_api_key is not set")
    {
        Some("AGY_AUTH_REQUIRED")
    } else if text.contains("permission denied") || text.contains("requires approval") {
        Some("AGY_PERMISSION_DENIED")
    } else {
        None
    }
}

pub(super) fn failure(code: &'static str) -> Error {
    Error::new(axum::http::StatusCode::BAD_GATEWAY, code)
}
