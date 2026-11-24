//! Resolve displayed paths only through the current project directory capabilities.
use super::{model::Project, service};
use crate::{app::State, core::error::Error};
use serde_json::{json, Value};
use std::path::Path;

struct Candidate { root: String, relative: String, virtual_path: String, kind: &'static str }

pub(super) fn resolve(state: &State, identity: usize, args: &Value) -> Result<Value, Error> {
    let started = std::time::Instant::now();
    let result = resolve_inner(state, identity, args);
    crate::core::events::emit(crate::core::events::Level::Info, "project.path.resolve", json!({
        "operation":"project.path.resolve", "operationId":args["requestId"].as_str().filter(|id| id.len() <= 128 && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')), "stage":"resolve", "result":if result.is_ok(){"success"}else{"failure"},
        "code":result.as_ref().err().map(|e|e.code), "elapsedMs":started.elapsed().as_millis()
    }));
    result
}
fn resolve_inner(state: &State, identity: usize, args: &Value) -> Result<Value, Error> {
    let id = args["projectId"].as_str().ok_or_else(Error::invalid)?;
    let path = args["path"].as_str().filter(|p| p.starts_with('/') && p.len() <= 4096).ok_or_else(Error::invalid)?;
    crate::fs::path::validate(path.strip_prefix('/').ok_or_else(Error::invalid)?)?;
    let service = state.services.require::<super::ProjectService>()?;
    let project = service.get(identity, id)?;
    let _guard = service.lifecycle(id).shared()?;
    if service.get(identity, id)?.revision != project.revision || args["revision"].as_u64() != Some(project.revision) {
        return Err(Error::conflict("PROJECT_REVISION_CHANGED"));
    }
    service::authorize(state, identity, &project)?;
    let candidate = select_candidate(candidates(state, &project, path)?)?;
    let relative = verify_candidate(state, identity, &project, &candidate)?;
    Ok(json!({"path":relative,"revision":project.revision,"specificity":candidate.root.len(),"kind":candidate.kind,"project":super::descriptor::binding(&service::effective(state,identity,&project))}))
}
fn select_candidate(candidates: Vec<Candidate>) -> Result<Candidate, Error> {
    let Some(longest) = candidates.iter().map(|c| c.root.len()).max() else { return Err(Error::forbidden("PATH_UNMAPPED")); };
    let mut matches: Vec<_> = candidates.into_iter().filter(|c| c.root.len() == longest).collect();
    matches.sort_by(|a,b| a.virtual_path.cmp(&b.virtual_path));
    matches.dedup_by(|a,b| a.virtual_path == b.virtual_path);
    if matches.len() != 1 { return Err(Error::conflict("PATH_AMBIGUOUS")); }
    Ok(matches.pop().unwrap())
}
fn verify_candidate(state: &State, identity: usize, project: &Project, candidate: &Candidate) -> Result<String, Error> {
    let mounts = service::mounts(project);
    let mount = mounts.iter().filter(|m| beneath(&candidate.virtual_path, &m.at)).max_by_key(|m| m.at.len()).ok_or_else(Error::invalid)?;
    let suffix = candidate.virtual_path.strip_prefix(&mount.at).unwrap().trim_start_matches('/');
    let source = [mount.path.as_str(), suffix].into_iter().filter(|s| !s.is_empty()).collect::<Vec<_>>().join("/");
    crate::fs::path::validate(&source)?;
    let claims = std::collections::BTreeMap::from([
        ("x-fsagent-project".to_string(), project.id.clone()),
        ("x-fsagent-project-revision".to_string(), project.revision.to_string()),
    ]);
    let _access = state.plugins.authorize_path(state, &crate::plugin::common::PathAccess {
        identity, claims: &claims, alias: &mount.alias, path: &source, write: false, metadata: false,
    })?;
    let export = state.exports.get(&mount.alias).ok_or_else(Error::invalid)?;
    let stat = export.stat_fields(&source, crate::fs::model::ReadFields::Entry)?.ok_or_else(|| Error::forbidden("PATH_NOT_FOUND"))?;
    if stat.kind != "file" { return Err(Error::forbidden("PATH_NOT_FILE")); }
    Ok(candidate.relative.clone())
}
fn candidates(state: &State, project: &Project, path: &str) -> Result<Vec<Candidate>, Error> {
    let mut result = Vec::new();
    let mounts = service::mounts(project);
    let project_root = super::native::root(state, project)?;
    for mount in &mounts {
        let directory = state.exports.get(&mount.alias).ok_or_else(Error::invalid)?.open_dir(&mount.path)?;
        let physical = super::native::physical(&directory)?;
        let physical = physical.to_str().ok_or_else(Error::invalid)?;
        let logical = format!("/projects/{}{}", project.id, mount.at.strip_prefix("/workspace").unwrap_or(""));
        let source_alias = format!("{}{}", project_root, mount.at.strip_prefix("/workspace").unwrap_or(""));
        for (root, kind) in [(physical, "physical"), (source_alias.as_str(), "source"), (mount.at.as_str(), "workspace"), (logical.as_str(), "project")] {
            if !beneath(path, root) { continue; }
            let suffix = path[root.len()..].trim_start_matches('/');
            let virtual_path = if suffix.is_empty() {mount.at.clone()} else {format!("{}/{suffix}", mount.at)};
            if kind == "physical" && mounts.iter().filter(|m| beneath(&virtual_path, &m.at)).max_by_key(|m| m.at.len()).is_some_and(|selected| selected.at != mount.at) { continue; }
            let relative = virtual_path.strip_prefix("/workspace/").unwrap_or("").to_owned();
            result.push(Candidate {root:root.into(), relative, virtual_path, kind: if kind == "source" {"physical"} else {kind}});
        }
    }
    Ok(result)
}
fn beneath(path: &str, root: &str) -> bool {
    Path::new(path).strip_prefix(Path::new(root)).is_ok()
}
