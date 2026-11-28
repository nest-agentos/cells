//! Translate ACP permission requests into the shared Cells approval policy.
use super::{json, process, Arc, Error, Mutex, Value};
use crate::harness::{
    approval_policy::{self, Decision, Driver},
    events::Events,
};
use sha2::{Digest, Sha256};
use std::{path::Path, time::Instant};
use tokio::sync::oneshot;

const DRIVER: Driver = Driver::Agy;
const REPEAT: &str = "allowRepeatedRead";
type ReadGrant = [u8; 32];
enum Grant {
    Session(u64),
    Read(ReadGrant, u64),
}

pub(super) struct Reply {
    pub value: Value,
    grant: Option<Grant>,
    automatic: Option<(Value, Decision, Instant)>,
}

impl Reply {
    fn new(value: Value) -> Self {
        Self {
            value,
            grant: None,
            automatic: None,
        }
    }

    pub fn finish(self, work: &process::Work, result: Result<(), Error>) {
        if let Some((id, decision, start)) = self.automatic {
            approval_policy::record(&id, decision, start, &result.map(|_| self.value));
        }
        if result.is_err() {
            return;
        }
        match self.grant {
            Some(Grant::Session(revision)) => {
                work.events
                    .lock()
                    .unwrap()
                    .approval_grants
                    .insert(work.id.clone(), revision);
            }
            Some(Grant::Read(key, revision)) => {
                if let Some(session) = work.sessions.lock().unwrap().get_mut(&work.id) {
                    if session.read_grants.len() < 256 {
                        session.read_grants.insert(key, revision);
                    }
                }
            }
            None => (),
        }
    }
}

pub(super) struct Approval {
    pub id: String,
    allow: Option<String>,
    reject: Option<String>,
    request: Value,
    read: Option<ReadGrant>,
    reply: Mutex<Option<oneshot::Sender<Reply>>>,
}

impl Approval {
    pub fn respond(
        &self,
        choice: &str,
        events: &Arc<Mutex<Events>>,
        runtime: Option<&super::ProjectRuntime>,
    ) -> Result<(), Error> {
        if !self.request["params"]["decisions"]
            .as_array()
            .is_some_and(|options| options.iter().any(|id| id == choice))
        {
            return Err(Error::invalid());
        }
        let mut revision = None;
        let mut reply = Reply::new(outcome(match choice {
            "decline" => self.reject.as_ref(),
            "cancel" => None,
            _ => {
                revision = runtime
                    .map(|runtime| runtime.approval_policy())
                    .transpose()?
                    .map(|(revision, _)| revision);
                let events = events.lock().unwrap();
                if approval_policy::denies(&events, DRIVER) {
                    return Err(Error::forbidden("HARNESS_APPROVAL_DENIED"));
                }
                self.allow.as_ref()
            }
        }));
        reply.grant = match choice {
            approval_policy::ALLOW_SESSION => Some(Grant::Session(
                approval_policy::grant_revision(&events.lock().unwrap(), &self.request)?,
            )),
            REPEAT => {
                let revision = revision.ok_or_else(Error::unsupported)?;
                if self.request["params"]["approvalPolicyRevision"].as_u64() != Some(revision) {
                    return Err(Error::conflict("HARNESS_APPROVAL_POLICY_CHANGED"));
                }
                Some(Grant::Read(self.read.ok_or_else(Error::invalid)?, revision))
            }
            _ => None,
        };
        self.reply
            .lock()
            .unwrap()
            .take()
            .ok_or_else(Error::invalid)?
            .send(reply)
            .map_err(|_| Error::not_found("ENOENT"))
    }
}

pub(super) fn cancelled() -> Value {
    outcome(None)
}
fn outcome(option: Option<&String>) -> Value {
    json!({"outcome":match option {
        Some(id) => json!({"outcome":"selected","optionId":id}),
        None => json!({"outcome":"cancelled"}),
    }})
}

pub(super) async fn request(frame: &Value, work: &process::Work) -> Option<Reply> {
    let params = &frame["params"];
    let options = params["options"].as_array()?;
    let allow = option(options, "allow_once");
    let reject = option(options, "reject_once");
    let tool = &params["toolCall"];
    let read = read_grant(tool, work);
    let native = native_tool(tool) && (tool["kind"] != "read" || read.is_some());
    if let Some(decision) = automatic(work, native, read.as_ref()) {
        let selected = if decision.allows() {
            allow.as_ref()
        } else {
            reject.as_ref()
        };
        if selected.is_some() || !decision.allows() {
            return Some(Reply {
                value: outcome(selected),
                grant: None,
                automatic: Some((frame["id"].clone(), decision, Instant::now())),
            });
        }
    }
    if allow.is_none() && reject.is_none() {
        return None;
    }
    manual(frame, work, tool, native, read, allow, reject).await
}

fn option(options: &[Value], kind: &str) -> Option<String> {
    options.iter().find(|row| row["kind"] == kind)?["optionId"]
        .as_str()
        .filter(|id| !id.is_empty() && id.len() <= 256)
        .map(str::to_owned)
}

fn automatic(work: &process::Work, native: bool, read: Option<&ReadGrant>) -> Option<Decision> {
    let (revision, _) = work.runtime.as_ref()?.approval_policy().ok()?;
    {
        let events = work.events.lock().unwrap();
        if approval_policy::denies(&events, DRIVER) {
            return Some(Decision::ProjectDeny);
        }
        if !native {
            return None;
        }
        if let Some(decision) = approval_policy::consider(&events, DRIVER, &work.id, read.is_some())
        {
            return Some(decision);
        }
    }
    let key = read?;
    let sessions = work.sessions.lock().unwrap();
    (sessions.get(&work.id)?.read_grants.get(key) == Some(&revision))
        .then_some(Decision::RepeatedRead)
}

pub(super) fn native_tool(tool: &Value) -> bool {
    let name = tool["name"].as_str();
    if name.is_some_and(|value| value.starts_with("mcp__")) {
        return false;
    }
    match tool["kind"].as_str() {
        Some("read") => matches!(
            name,
            None | Some(
                "read_file"
                    | "view_file"
                    | "list_dir"
                    | "find_by_name"
                    | "grep_search"
                    | "view_file_outline"
                    | "view_code_item"
            )
        ),
        Some("execute") => matches!(name, None | Some("run_command")),
        Some("edit" | "delete" | "move") => matches!(
            name,
            None | Some(
                "edit_file"
                    | "write_file"
                    | "apply_patch"
                    | "write_to_file"
                    | "replace_file_content"
                    | "multi_replace_file_content"
            )
        ),
        _ => false,
    }
}

pub(super) fn tool_path(tool: &Value) -> Option<&str> {
    tool["locations"][0]["path"]
        .as_str()
        .or_else(|| tool["rawInput"]["Path"].as_str())
        .or_else(|| tool["rawInput"]["path"].as_str())
        .or_else(|| tool["rawInput"]["TargetFile"].as_str())
        .or_else(|| tool["rawInput"]["AbsolutePath"].as_str())
        .filter(|path| !path.is_empty())
}

fn read_grant(tool: &Value, work: &process::Work) -> Option<ReadGrant> {
    if tool["kind"] != "read" {
        return None;
    }
    let path = Path::new(tool_path(tool)?);
    if !path.is_absolute()
        || path
            .components()
            .any(|part| part == std::path::Component::ParentDir)
    {
        return None;
    }
    let runtime = work.runtime.as_ref()?;
    let root = runtime.source_cwd(&runtime.cwd()).ok()?;
    let parent = runtime.source_cwd(path.parent()?.to_str()?).ok()?;
    let actual = Path::new(&parent)
        .join(path.file_name()?)
        .canonicalize()
        .ok()?;
    if !actual.starts_with(root) || !actual.is_file() {
        return None;
    }
    Some(Sha256::digest(serde_json::to_vec(&json!([actual, tool["rawInput"]])).ok()?).into())
}

async fn manual(
    frame: &Value,
    work: &process::Work,
    tool: &Value,
    native: bool,
    read: Option<ReadGrant>,
    allow: Option<String>,
    reject: Option<String>,
) -> Option<Reply> {
    let id = format!(
        "agy-acp-{:x}",
        Sha256::digest(json!([work.id, work.turn, frame["id"]]).to_string())
    );
    let (sender, receiver) = oneshot::channel();
    let request = event(
        work,
        tool,
        &id,
        native && allow.is_some(),
        allow.is_some(),
        reject.is_some(),
        read.is_some(),
    );
    let approval = Arc::new(Approval {
        id: id.clone(),
        allow,
        reject,
        read,
        request: request.clone(),
        reply: Mutex::new(Some(sender)),
    });
    work.sessions.lock().unwrap().get_mut(&work.id)?.approval = Some(approval);
    if work.events.lock().unwrap().push(request).is_err() {
        return None;
    }
    work.activity.awaiting_approval();
    let result = receiver.await.ok();
    work.activity.progress();
    work.sessions.lock().unwrap().get_mut(&work.id)?.approval = None;
    work.resolve_approval(&id);
    result
}

fn event(
    work: &process::Work,
    tool: &Value,
    id: &str,
    grant: bool,
    allow: bool,
    reject: bool,
    read: bool,
) -> Value {
    let mut decisions = vec!["cancel"];
    if allow {
        decisions.push("accept");
        if read {
            decisions.push(REPEAT);
        }
    }
    if reject {
        decisions.push("decline");
    }
    let title = sanitize(tool["title"].as_str().unwrap_or("AGY"), 200);
    let method = if tool["kind"] == "edit" {
        "item/fileChange/requestApproval"
    } else {
        "item/commandExecution/requestApproval"
    };
    let mut params =
        json!({"threadId":work.id,"turnId":work.turn,"toolName":title,"decisions":decisions});
    if let Some(path) = tool_path(tool).map(|value| sanitize(value, 512)) {
        params["path"] = json!(path);
    }
    let command = (tool["kind"] == "execute")
        .then(|| {
            tool["rawInput"]["CommandLine"]
                .as_str()
                .or_else(|| tool["rawInput"]["command"].as_str())
                .or_else(|| tool["rawInput"]["cmd"].as_str())
        })
        .flatten()
        .filter(|value| !value.is_empty())
        .map(|value| sanitize(value, 512));
    if let Some(command) = &command {
        params["command"] = json!(command);
    }
    let reason = tool["reason"]
        .as_str()
        .or_else(|| tool["rawInput"]["reason"].as_str())
        .or_else(|| tool["description"].as_str())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| sanitize(value, 512))
        .or_else(|| (title != "AGY" && !title.is_empty()).then(|| title.clone()));
    if let Some(reason) = reason {
        params["reason"] = json!(reason);
    }
    if grant {
        approval_policy::offer_for_request(&work.events.lock().unwrap(), &mut params);
    }
    if read {
        if let Some((revision, _)) = work
            .runtime
            .as_ref()
            .and_then(|runtime| runtime.approval_policy().ok())
        {
            if params["approvalPolicyRevision"].is_null() {
                params["approvalPolicyRevision"] = json!(revision);
            }
        }
    }
    json!({"id":id,"method":method,"params":params})
}

fn sanitize(text: &str, limit: usize) -> String {
    text.chars()
        .filter(|c| !c.is_control())
        .take(limit)
        .collect()
}
