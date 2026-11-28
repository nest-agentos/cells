//! ACP exchanges are scoped to one already-authorized Cells turn.
use super::{json, process, Error, Value};
use sha2::{Digest, Sha256};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{ChildStdin, ChildStdout},
    sync::oneshot,
};

pub(super) struct Approval {
    pub id: String,
    allow: Option<String>,
    reject: Option<String>,
    reply: Mutex<Option<oneshot::Sender<Value>>>,
}

impl Approval {
    pub fn respond(&self, decision: &str) -> Result<(), Error> {
        let option = match decision {
            "accept" => Some(self.allow.as_ref().ok_or_else(Error::invalid)?),
            "decline" => Some(self.reject.as_ref().ok_or_else(Error::invalid)?),
            "cancel" => None,
            _ => return Err(Error::invalid()),
        };
        self.reply
            .lock()
            .unwrap()
            .take()
            .ok_or_else(Error::invalid)?
            .send(permission_result(option))
            .map_err(|_| Error::not_found("ENOENT"))
    }
}

fn permission_result(option: Option<&String>) -> Value {
    json!({"outcome":match option {
        Some(id) => json!({"outcome":"selected","optionId":id}),
        None => json!({"outcome":"cancelled"}),
    }})
}

async fn request_permission(frame: &Value, session: &str, work: &process::Work) -> Option<Value> {
    let params = &frame["params"];
    if params["sessionId"] != session {
        return None;
    }
    let options = params["options"].as_array()?;
    let select = |kind: &str| {
        options.iter().find(|row| row["kind"] == kind)?["optionId"]
            .as_str()
            .filter(|id| !id.is_empty() && id.len() <= 256)
            .map(str::to_owned)
    };
    let (allow, reject) = (select("allow_once"), select("reject_once"));
    if allow.is_none() && reject.is_none() {
        return None;
    }
    let id = format!(
        "agy-acp-{:x}",
        Sha256::digest(json!([work.id, work.turn, frame["id"]]).to_string())
    );
    let (sender, receiver) = oneshot::channel();
    let mut decisions = vec!["cancel"];
    if allow.is_some() {
        decisions.push("accept");
    }
    if reject.is_some() {
        decisions.push("decline");
    }
    let approval = Arc::new(Approval {
        id: id.clone(),
        allow,
        reject,
        reply: Mutex::new(Some(sender)),
    });
    work.sessions.lock().unwrap().get_mut(&work.id)?.approval = Some(approval);
    let tool = &params["toolCall"];
    let title: String = tool["title"]
        .as_str()
        .unwrap_or("AGY")
        .chars()
        .filter(|c| !c.is_control())
        .take(200)
        .collect();
    let method = if tool["kind"] == "edit" {
        "item/fileChange/requestApproval"
    } else {
        "item/commandExecution/requestApproval"
    };
    if work
        .events
        .lock()
        .unwrap()
        .push(json!({"id":id,"method":method,
        "params":{"threadId":work.id,"turnId":work.turn,"toolName":title,"decisions":decisions}}))
        .is_err()
    {
        return None;
    }
    let result = receiver.await.ok();
    work.sessions.lock().unwrap().get_mut(&work.id)?.approval = None;
    work.resolve_approval(&id);
    result
}

pub(super) struct Exchange {
    input: ChildStdin,
    output: BufReader<ChildStdout>,
    line: Vec<u8>,
    id: u64,
    denied: bool,
}

impl Exchange {
    pub(super) fn new(input: ChildStdin, output: ChildStdout) -> Self {
        Self {
            input,
            output: BufReader::new(output),
            line: Vec::new(),
            id: 0,
            denied: false,
        }
    }

    pub(super) async fn turn(
        mut self,
        work: &mut process::Work,
        output: &mut process::Output,
    ) -> Result<(), Error> {
        let session = tokio::time::timeout(Duration::from_secs(20), self.prepare(work, output))
            .await
            .map_err(|_| process::failure("AGY_ACP_SETUP_TIMEOUT"))??;
        let params = json!({"sessionId":session,"prompt":[{"type":"text","text":work.prompt}]});
        work.prompt_dispatched = true;
        let id = self.send("session/prompt", params).await?;
        let result = self.reply(id, Some((&session, work, output))).await?;
        if result["stopReason"].is_string() {
            work.observe_admission();
        }
        match result["stopReason"].as_str() {
            Some("cancelled") => return Err(Error::cancelled()),
            Some("end_turn") if !self.denied => (),
            _ if self.denied => return Err(Error::forbidden("AGY_PERMISSION_DENIED")),
            _ => return Err(process::failure("AGY_ACP_INCOMPLETE")),
        }
        tokio::time::timeout(
            Duration::from_secs(4),
            self.request("session/close", json!({"sessionId":session})),
        )
        .await
        .map_err(|_| process::failure("AGY_ACP_CLOSE_TIMEOUT"))??;
        Ok(())
    }

    async fn prepare(
        &mut self,
        work: &process::Work,
        output: &mut process::Output,
    ) -> Result<String, Error> {
        let init = self
            .request(
                "initialize",
                json!({"protocolVersion":1,"clientCapabilities":{},
            "clientInfo":{"name":"Cells","version":env!("CARGO_PKG_VERSION")}}),
            )
            .await?;
        if init["protocolVersion"] != 1 {
            return Err(process::failure("AGY_ACP_VERSION_UNSUPPORTED"));
        }
        let mut params = json!({"cwd":work.cwd,"mcpServers":[]});
        let method = if let Some(session) = &work.conversation {
            params["sessionId"] = json!(session);
            "session/resume"
        } else {
            "session/new"
        };
        let reply = self.request(method, params).await?;
        let session = process::conversation_id(&reply["sessionId"])?.to_owned();
        if work
            .conversation
            .as_ref()
            .is_some_and(|expected| expected != &session)
        {
            return Err(process::failure("AGY_CONVERSATION_MISMATCH"));
        }
        if work.conversation.is_none() {
            work.bind(&session).await?;
        }
        output.conversation = Some(session.clone());
        self.configure(&session, work.selection.as_ref(), reply)
            .await?;
        Ok(session)
    }

    async fn configure(
        &mut self,
        session: &str,
        selection: Option<&Value>,
        mut reply: Value,
    ) -> Result<(), Error> {
        let Some(selection) = selection else {
            return Ok(());
        };
        for (field, config) in [("modelId", "model"), ("reasoningEffort", "thought_level")] {
            let Some(value) = selection[field].as_str() else {
                continue;
            };
            let option = config_option(&reply, config)
                .ok_or_else(|| process::failure("AGY_ACP_SELECTION_UNAVAILABLE"))?;
            if option["currentValue"] == value {
                continue;
            }
            reply = self
                .request(
                    "session/set_config_option",
                    json!({"sessionId":session,"configId":config,"value":value}),
                )
                .await?;
            if config_option(&reply, config).is_none_or(|option| option["currentValue"] != value) {
                return Err(process::failure("AGY_ACP_SELECTION_REJECTED"));
            }
        }
        Ok(())
    }

    async fn send(&mut self, method: &str, params: Value) -> Result<u64, Error> {
        self.id += 1;
        self.write(json!({"jsonrpc":"2.0","id":self.id,"method":method,"params":params}))
            .await?;
        Ok(self.id)
    }

    async fn write(&mut self, value: Value) -> Result<(), Error> {
        let mut bytes = serde_json::to_vec(&value).map_err(|_| Error::internal())?;
        bytes.push(b'\n');
        self.input
            .write_all(&bytes)
            .await
            .map_err(|_| process::failure("AGY_STDIN_FAILED"))
    }

    async fn request(&mut self, method: &str, params: Value) -> Result<Value, Error> {
        let id = self.send(method, params).await?;
        self.reply(id, None).await
    }

    async fn reply(
        &mut self,
        id: u64,
        mut turn: Option<(&str, &mut process::Work, &mut process::Output)>,
    ) -> Result<Value, Error> {
        loop {
            let frame = self.read().await?;
            if frame["method"].is_string() {
                self.incoming(&frame, turn.as_mut()).await?;
            } else if frame["id"] == id {
                return result(frame);
            }
        }
    }

    async fn read(&mut self) -> Result<Value, Error> {
        self.line.clear();
        let size = (&mut self.output)
            .take(process::MAX_FRAME + 1)
            .read_until(b'\n', &mut self.line)
            .await
            .map_err(|_| process::failure("AGY_STDOUT_FAILED"))?;
        if size == 0 {
            return Err(process::failure("AGY_RESULT_MISSING"));
        }
        if size as u64 > process::MAX_FRAME {
            return Err(Error::too_large("AGY_FRAME_LIMIT"));
        }
        serde_json::from_slice(&self.line).map_err(|_| process::failure("AGY_PROTOCOL_INVALID"))
    }

    async fn incoming(
        &mut self,
        frame: &Value,
        turn: Option<&mut (&str, &mut process::Work, &mut process::Output)>,
    ) -> Result<(), Error> {
        match frame["method"].as_str() {
            Some("session/update") => {
                if let Some((session, work, output)) = turn {
                    update(&frame["params"], session, work, output)?;
                }
            }
            Some("session/request_permission") if !frame["id"].is_null() => {
                let result = match turn {
                    Some((session, work, _)) if frame["params"]["sessionId"] == *session => {
                        work.observe_admission();
                        request_permission(frame, session, work).await
                    }
                    _ => None,
                };
                self.denied |= result.is_none();
                self.write(json!({"jsonrpc":"2.0","id":frame["id"],"result":result.unwrap_or_else(|| permission_result(None))})).await?;
            }
            _ if !frame["id"].is_null() => {
                self.write(json!({"jsonrpc":"2.0","id":frame["id"],"error":{"code":-32601,"message":"Method not available"}})).await?;
            }
            _ => (),
        }
        Ok(())
    }
}

fn result(mut frame: Value) -> Result<Value, Error> {
    if frame["error"]["code"] == -32000 {
        return Err(process::failure("AGY_AUTH_REQUIRED"));
    }
    if !frame["error"].is_null() {
        return Err(process::failure("AGY_ACP_REQUEST_FAILED"));
    }
    frame
        .as_object_mut()
        .and_then(|row| row.remove("result"))
        .ok_or_else(|| process::failure("AGY_PROTOCOL_INVALID"))
}

fn config_option<'a>(reply: &'a Value, id: &str) -> Option<&'a Value> {
    reply["configOptions"]
        .as_array()?
        .iter()
        .find(|row| row["id"] == id)
}

fn update(
    params: &Value,
    session: &str,
    work: &mut process::Work,
    output: &mut process::Output,
) -> Result<(), Error> {
    if params["sessionId"] != session {
        return Err(process::failure("AGY_CONVERSATION_MISMATCH"));
    }
    let update = &params["update"];
    if matches!(
        update["sessionUpdate"].as_str(),
        Some(
            "agent_message_chunk"
                | "agent_thought_chunk"
                | "tool_call"
                | "tool_call_update"
                | "plan"
        )
    ) {
        work.observe_admission();
    }
    match update["sessionUpdate"].as_str() {
        Some("agent_message_chunk") if update["content"]["type"] == "text" => {
            if let Some(text) = update["content"]["text"].as_str() {
                work.delta(output, text)?;
            }
        }
        Some("usage_update") => work.context(&update["used"], &update["size"]),
        _ => (),
    }
    Ok(())
}
