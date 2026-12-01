//! Process API operations: admission policy around the registry and launcher.
//!
//! The HTTP handlers only extract the identity and the body; everything about
//! epochs, duplicate request ids, capacity and per-request execution identity are
//! decided here.

use crate::projects::runtime::ProjectLauncher;
use crate::{
    app::State,
    core::{error::Error, ids},
    process::{
        model::{Process, Request, Status},
        policy, runner, sandbox,
    },
};
use std::sync::Arc;

pub(crate) const VERIFICATION_REQUEST_PREFIX: &str = "verify-process-";

/// Start a command, or return the record of an identical earlier request.
pub fn start(state: &Arc<State>, identity: usize, request: Request) -> Result<Status, Error> {
    if request.request_id.starts_with(VERIFICATION_REQUEST_PREFIX) { return Err(Error::invalid()); }
    let id: String = request.request_id.chars().take(128).collect();
    start_authorized(state, identity, request, None, false).inspect_err(|error| {
        crate::core::events::emit(
            crate::core::events::Level::Warn,
            "process.rejected",
            serde_json::json!({"operationId":id,"requestId": id, "identity": identity, "code": error.code}),
        );
    })
}

/// Admit an independent command; duplicate request identities never replay.
pub async fn start_command(
    state: &Arc<State>,
    identity: usize,
    request: Request,
) -> Result<Status, Error> {
    if request.request_id.starts_with(VERIFICATION_REQUEST_PREFIX) { return Err(Error::invalid()); }
    start_command_with_boundary(state, identity, request, false).await
}

pub(crate) async fn start_isolated_project_command(
    state: &Arc<State>, identity: usize, request: Request,
) -> Result<Status, Error> {
    if !request.read_only || request.project_id.is_none() || !request.request_id.starts_with(VERIFICATION_REQUEST_PREFIX) { return Err(Error::invalid()); }
    start_command_with_boundary(state, identity, request, true).await
}

async fn start_command_with_boundary(
    state:&Arc<State>, identity:usize, request:Request, force_isolation:bool,
) -> Result<Status, Error> {
    let id = request.request_id.clone();
    let kind = command_kind(&request.command);
    let read_only = request.read_only;
    let argument_count = request.args.len();
    let result = async {
        authorize_request(state, identity, &request)?;
        if let Some(process) = state
            .services
            .require::<crate::process::Execution>()?
            .registry()
            .get(identity, &id)?
        {
            return Ok(process.status());
        }
        let permit = admission(state,identity,&request)?;
        start_authorized(state, identity, request, Some(permit), force_isolation)
    }
    .await;
    result.inspect_err(|error: &Error| crate::core::events::emit(crate::core::events::Level::Warn,
        "process.rejected", serde_json::json!({"operation":"process.start","operationId":id,"requestId":id,"identity":identity,"code":error.code,
            "stage":"admission","result":"failure","executionStarted":false,"commandKind":kind,"argumentCount":argument_count,"requestedReadOnly":read_only,"gateMode":"shared"})))
}

fn admission(state:&State,identity:usize,request:&Request)->Result<crate::core::gate::ExecutionPermit,Error>{
    let permit=state.files.command_now(&request.request_id)?;
    let Some(id)=&request.project_id else{return Ok(permit);};
    let projects=state.services.require::<crate::projects::ProjectService>()?;
    projects.get(identity,id)?;
    Ok(permit.with_resource(projects.lifecycle(id).command_now(&request.request_id)?))
}

fn authorize_request(state: &Arc<State>, identity: usize, request: &Request) -> Result<(), Error> {
    if request
        .mounts
        .iter()
        .any(|m| !state.auth.client(identity).may_execute(&m.alias))
    {
        return Err(Error::forbidden("EACCES"));
    }
    authorize(state, &request.epoch, &request.request_id)?;
    if state.auth.server_id() != Some(request.server_id.as_str()) {
        return Err(Error::conflict("SERVER_ID_CHANGED"));
    }
    Ok(())
}

fn start_authorized(
    state: &Arc<State>,
    identity: usize,
    request: Request,
    permit: Option<crate::core::gate::ExecutionPermit>,
    force_isolation: bool,
) -> Result<Status, Error> {
    authorize_request(state, identity, &request)?;
    let process =
        state.services.require::<crate::process::Execution>()?
            .registry()
            .get_or_create(identity, &request.request_id, || {
                // Track command lifetime without blocking unrelated file or native work.
                let gate = match permit {Some(permit) => permit, None => admission(state,identity,&request)?};
                let plan = if force_isolation {
                    policy::plan_verification(state, identity, &request)?
                } else {
                    policy::plan(state, identity, &request)?
                };
                let lock = match plan.writer() {
                    Some(export) => export.try_clone_root()?,
                    None => state.services.require::<crate::process::Execution>()?.root_handle()?,
                };
                let prepared = if force_isolation {sandbox::assemble_verification(&plan, lock)?}
                else if request.project_id.is_some() {
                    {
                        let service = state.services.get::<crate::projects::ProjectService>().ok_or_else(Error::unsupported)?;
                        let project = service.get(identity, request.project_id.as_deref().ok_or_else(Error::invalid)?)?;
                        let selected = crate::projects::execution::resolve(&service.execution_profiles, &project.owner, &project.execution)?;
                        let fallback = crate::projects::execution::ExecutionProfile::default();
                        service.launcher.prepare_process(&plan, lock, Some((selected.unwrap_or(&fallback), &project.execution)))?
                    }
                } else if crate::projects::native::enabled(state) {crate::projects::native::Native.prepare_process(&plan,lock,None)?}
                else {sandbox::assemble(&plan, lock)?};
                let process = Arc::new(Process::new());
                crate::core::events::emit(crate::core::events::Level::Debug, "process.accepted", serde_json::json!({"requestId": request.request_id,
                    "identity": identity, "cwd": plan.cwd, "mountCount": plan.mounts.len(), "timeoutMs": plan.timeout_ms}));
                crate::core::events::emit(crate::core::events::Level::Info, "process.admitted",
                    serde_json::json!({"operation":"process.start","stage":"launch","result":"success",
                        "operationId":request.request_id,"identity":identity,"projectId":request.project_id,
                        "mountCount":plan.mounts.len(),"timeoutMs":plan.timeout_ms,
                        "requestedReadOnly":request.read_only,"readOnlyEnforced":request.read_only&&(force_isolation||!crate::projects::native::enabled(state)),
                        "gateMode":"shared","commandKind":command_kind(&request.command),"argumentCount":request.args.len()}));
                // The registered task, not the HTTP waiter, owns spawn and cleanup.
                tokio::spawn(crate::core::trace::scope(crate::core::trace::current(), runner::run(
                    state.clone(),
                    prepared,
                    process.clone(),
                    gate,
                    plan.timeout_ms,
                    identity,
                    request.request_id.clone(),
                )));
                Ok(process)
            })?;
    Ok(process.status())
}

/// Query one command by request id.
pub fn status(state: &State, identity: usize, epoch: &str, id: &str) -> Result<Status, Error> {
    authorize(state, epoch, id)?;
    state
        .services
        .require::<crate::process::Execution>()?
        .registry()
        .get(identity, id)?
        .map(|process| process.status())
        .ok_or_else(|| Error::not_found("PROCESS_UNKNOWN"))
}

/// Cancel a command. An id that was never started yields a refusal record, so
/// the caller learns the request will not run.
pub fn cancel(state: &State, identity: usize, epoch: &str, id: &str) -> Result<Status, Error> {
    authorize(state, epoch, id)?;
    let status = state
        .services
        .require::<crate::process::Execution>()?
        .registry()
        .cancel(identity, id)?
        .status();
    crate::core::events::emit(
        crate::core::events::Level::Info,
        "process.cancel_requested",
        serde_json::json!({"operationId":id,"requestId": id, "identity": identity}),
    );
    Ok(status)
}

/// Shared admission checks: capability, epoch and identifier shape.
fn authorize(state: &State, epoch: &str, id: &str) -> Result<(), Error> {
    if !state
        .services
        .get::<crate::process::Execution>()
        .is_some_and(|service| service.ready())
    {
        return Err(Error::unsupported());
    }
    if epoch != state.epoch.as_str() {
        return Err(Error::conflict("STALE_SERVER_EPOCH"));
    }
    if !ids::is_identifier_within(id, ids::IDENTIFIER_MAX) {
        return Err(Error::invalid());
    }
    Ok(())
}

fn command_kind(command: &str) -> &'static str {
    match std::path::Path::new(command)
        .file_name()
        .and_then(|s| s.to_str())
    {
        Some("git") => "git",
        Some("sh" | "bash" | "dash") => "shell",
        Some("node" | "nodejs") => "node",
        _ => "other",
    }
}
