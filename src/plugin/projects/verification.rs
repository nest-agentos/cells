//! Administrator-installed verification tools use the existing project process boundary.
use super::{runtime::ProjectRuntime, service};
use crate::{core::error::Error, process};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::Read,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

pub(crate) const COMMAND: &str = "project:verify";
const DIRECTORY: &str = "/usr/local/lib/nestos/cells/verification";
const LIMIT: u64 = 1024 * 1024;

fn trusted_owner(uid: u32) -> bool {
    uid == 0 || uid == rustix::process::geteuid().as_raw()
}

fn trusted_dir(path: &Path) -> bool {
    path.symlink_metadata()
        .is_ok_and(|m| m.is_dir() && trusted_owner(m.uid()) && m.mode() & 0o022 == 0)
}

fn verifier(project: &str) -> Option<(PathBuf, String)> {
    if !crate::core::ids::is_identifier_within(project, 128) {
        return None;
    }
    let directory = Path::new(DIRECTORY);
    if !directory.ancestors().all(trusted_dir) {
        return None;
    }
    let path = directory.join(project);
    let file: File = File::options()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(&path)
        .ok()?;
    let meta = file.metadata().ok()?;
    if !meta.is_file()
        || !trusted_owner(meta.uid())
        || meta.mode() & 0o022 != 0
        || meta.mode() & 0o111 == 0
        || meta.len() > LIMIT
    {
        return None;
    }
    let mut bytes = Vec::new();
    file.take(LIMIT + 1).read_to_end(&mut bytes).ok()?;
    (bytes.len() as u64 <= LIMIT).then(|| (path, format!("{:x}", Sha256::digest(bytes))))
}

pub(crate) fn descriptor(runtime: &ProjectRuntime) -> Option<Value> {
    runtime.state().ok()?;
    let (_, id) = verifier(&runtime.project.id)?;
    Some(
        json!({"name":COMMAND,"id":id,"kind":"action","execution":"serial","description":"Run registered project verification cases"}),
    )
}

fn valid_input(value: &Value) -> bool {
    let Some(fields) = value.as_object() else {
        return false;
    };
    let identifier = |key: &str| {
        value[key]
            .as_str()
            .is_some_and(|v| crate::core::ids::is_identifier_within(v, 128))
    };
    let fields_valid = fields.keys().all(|k| {
        matches!(
            k.as_str(),
            "schema"
                | "action"
                | "operationId"
                | "serviceId"
                | "version"
                | "sourceCommit"
                | "suiteRevision"
                | "caseIds"
        )
    });
    let commit = value["sourceCommit"]
        .as_str()
        .is_some_and(|v| matches!(v.len(), 40 | 64) && v.bytes().all(|b| b.is_ascii_hexdigit()));
    fields_valid
        && value["schema"] == 1
        && identifier("operationId")
        && identifier("serviceId")
        && identifier("version")
        && commit
        && match value["action"].as_str() {
            Some("suite") => {
                !fields.contains_key("caseIds") && !fields.contains_key("suiteRevision")
            }
            Some("batch") => {
                value["suiteRevision"]
                    .as_str()
                    .is_some_and(|v| !v.is_empty() && v.len() <= 256)
                    && value["caseIds"].as_array().is_some_and(|ids| {
                        !ids.is_empty()
                            && ids.len() <= 256
                            && ids.iter().all(|id| {
                                id.as_str().is_some_and(|v| {
                                    !v.is_empty()
                                        && v.len() <= 80
                                        && v.bytes().all(|b| {
                                            b.is_ascii_alphanumeric() || b"_.-".contains(&b)
                                        })
                                })
                            })
                    })
            }
            _ => false,
        }
}

pub(crate) async fn execute(
    runtime: &ProjectRuntime,
    request_id: &str,
    expected_tool: &str,
    input: &str,
) -> Result<Value, Error> {
    let started = Instant::now();
    let result = run(runtime, request_id, expected_tool, input).await;
    crate::core::events::emit(
        if result.is_ok() {
            crate::core::events::Level::Info
        } else {
            crate::core::events::Level::Warn
        },
        "project.verification",
        json!({"operationId":request_id,"projectId":runtime.project.id,"stage":"execute",
            "result":if result.is_ok() {"success"} else {"failure"},"code":result.as_ref().err().map(|e|e.code),
            "durationMs":started.elapsed().as_millis()}),
    );
    result
}

async fn run(
    runtime: &ProjectRuntime,
    request_id: &str,
    expected_tool: &str,
    input: &str,
) -> Result<Value, Error> {
    let state = runtime.state()?;
    let value: Value = serde_json::from_str(input)
        .map_err(|_| Error::conflict("PROJECT_VERIFICATION_INPUT_INVALID"))?;
    if !valid_input(&value) {
        return Err(Error::conflict("PROJECT_VERIFICATION_INPUT_INVALID"));
    }
    let (path, id) = verifier(&runtime.project.id).ok_or_else(Error::unsupported)?;
    if id != expected_tool {
        return Err(Error::conflict("HARNESS_COMMAND_CHANGED"));
    }
    let epoch = state
        .services
        .require::<process::Execution>()?
        .epoch()
        .to_owned();
    let identity = runtime.identity();
    let mut request = service::request(
        &state,
        &runtime.project,
        path.to_string_lossy().into_owned(),
        vec![input.into()],
        process::policy::VERIFICATION_TIMEOUT_MS,
    );
    request.epoch = epoch.clone();
    request.request_id = format!("{}{request_id}", process::VERIFICATION_REQUEST_PREFIX);
    request.project_id = Some(runtime.project.id.clone());
    request.project_revision = Some(runtime.project.revision);
    request.read_only = true;
    for mount in &mut request.mounts {
        mount.access = "ro".into();
    }
    let id = request.request_id.clone();
    let initial = process::start_isolated_project_command(&state, identity, request)
        .await
        .map_err(|error| {
            if error.code == "EINVAL" {
                Error::conflict("PROJECT_VERIFICATION_PROCESS_INVALID")
            } else {
                error
            }
        })?;
    let status = wait(&state, identity, &epoch, &id, initial).await?;
    if status.state == "timed-out" {
        return Err(Error::conflict("PROJECT_VERIFICATION_PROCESS_TIMEOUT"));
    }
    if status.state != "exited" || status.code != Some(0) || status.truncated {
        return Err(Error::conflict("PROJECT_VERIFICATION_PROCESS_FAILED"));
    }
    Ok(json!({"commandId":request_id,"status":"completed","output":status.stdout}))
}

async fn wait(
    state: &crate::app::State,
    identity: usize,
    epoch: &str,
    id: &str,
    mut status: process::Status,
) -> Result<process::Status, Error> {
    let watchdog =
        Duration::from_millis(process::policy::VERIFICATION_TIMEOUT_MS) + Duration::from_secs(5);
    let result = tokio::time::timeout(watchdog, async {
        while status.state == "running" {
            tokio::time::sleep(Duration::from_millis(250)).await;
            status = process::status(state, identity, epoch, id)?;
        }
        Ok(status)
    })
    .await;
    match result {
        Ok(status) => status,
        Err(_) => {
            process::cancel(state, identity, epoch, id)?;
            Err(Error::unknown("PROJECT_VERIFICATION_PROCESS_UNKNOWN"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn accepts_registered_case_ids_and_rejects_script_arguments() {
        let mut input = json!({"schema":1,"action":"batch","operationId":"run-1","serviceId":"httpd","version":"release-1",
            "sourceCommit":"a".repeat(40),"suiteRevision":"suite-1","caseIds":["path.open","workbench-id"]});
        assert!(valid_input(&input));
        input["caseIds"] = json!(["../exec", "--danger; touch path"]);
        assert!(!valid_input(&input));
        input["caseIds"] = json!(["path.open"]);
        input["command"] = json!("sh");
        assert!(!valid_input(&input));
    }
}
