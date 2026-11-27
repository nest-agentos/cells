//! Skill metadata is derived solely from the caller's frozen channel projection.
use crate::{app::State,core::error::Error};
use serde_json::{json,Value};
use std::collections::HashSet;

const PAGE_SIZE:usize=50;

pub fn call(state:&State,token:&str,method:&str,params:&Value)->Result<Option<Value>,Error> {
    let service=state.services.require::<crate::projects::ProjectService>()?;
    let projection=local_projection(state,service.channels.skill_projection(token)?)?;
    let (_,project)=service.channel_project(state,token)?;
    let entries=entries(&projection,&project.id,project.revision)?;
    match method {
        "skills/list"=>list(&entries,params),
        "resources/list"=>resources(&entries,params),
        "resources/templates/list"=>Ok(Some(json!({"resultType":"complete","ttlMs":0,"cacheScope":"private","resourceTemplates":[]}))),
        "skills/get"=>Ok(params["uri"].as_str().and_then(|uri|entries.iter().find(|entry|entry["uri"]==uri)).map(|entry|
            json!({"resultType":"complete","ttlMs":0,"cacheScope":"private","skill":entry}))),
        _=>Err(Error::unsupported()),
    }
}

pub(crate) fn local_projection(state:&State,projection:Value)->Result<Vec<Value>,Error> {
    let server=state.auth.server_id();
    let grants=projection.as_array().ok_or_else(Error::invalid)?;
    Ok(grants.iter().filter(|grant|server.is_some()&&grant["serverId"].as_str()==server).cloned().collect())
}

fn resources(entries:&[Value],params:&Value)->Result<Option<Value>,Error> {
    let mut seen=HashSet::new();let mut rows=Vec::new();
    for entry in entries {for resource in entry["resources"].as_array().into_iter().flatten() {
        let uri=resource["uri"].as_str().ok_or_else(Error::invalid)?;
        if seen.insert(uri.to_owned()){rows.push(json!({"uri":uri,"name":uri.rsplit('/').next().unwrap_or(uri)}));}
    }}
    let Some(mut page)=list(&rows,params)? else{return Ok(None)};
    let items=page.as_object_mut().unwrap().remove("skills").unwrap();page["resources"]=items;Ok(Some(page))
}

pub(crate) fn entries(projection:&[Value],project_id:&str,revision:u64)->Result<Vec<Value>,Error> {
    let mut seen=HashSet::new();let mut result=Vec::new();
    for grant in projection {
        let Some(uri)=grant["uri"].as_str() else {return Err(Error::invalid())};
        let dynamic=grant["resources"]=="dynamic";
        let resources=grant["resources"].as_array();
        if !dynamic&&resources.is_none(){continue;}
        if !grant["source"].is_object() || !grant["frontmatter"].is_object() {return Err(Error::invalid());}
        if grant["source"]["projectId"].as_str()!=Some(project_id)||grant["source"]["revision"].as_u64()!=Some(revision){continue;}
        if !seen.insert(uri.to_owned()) {return Err(Error::invalid());}
        let mut files=Vec::new();let mut file_uris=HashSet::new();
        for item in resources.into_iter().flatten() {
            let uri=item["uri"].as_str().ok_or_else(Error::invalid)?;
            if !file_uris.insert(uri)||!item["digest"].is_string()||!item["size"].is_u64()||!item["path"].is_string(){return Err(Error::invalid());}
            files.push(json!({"uri":item["uri"],"digest":item["digest"],"size":item["size"]}));
        }
        if !dynamic&&!files.iter().any(|file|file["uri"]==uri){return Err(Error::invalid());}
        result.push(json!({"uri":uri,"frontmatter":grant["frontmatter"],"resources":if dynamic{json!("dynamic")}else{json!(files)}}));
    }
    Ok(result)
}

pub(crate) fn module_versions(projection:&[Value],entries:&[Value])->Vec<Value> {
    let allowed:HashSet<_>=entries.iter().filter_map(|entry|entry["uri"].as_str()).collect();
    projection.iter().filter(|grant|grant["uri"].as_str().is_some_and(|uri|allowed.contains(uri)))
        .filter(|grant|grant["moduleId"].is_string()&&grant["moduleVersion"].is_string())
        .map(|grant|json!({"uri":grant["uri"],"moduleId":grant["moduleId"],"moduleVersion":grant["moduleVersion"]})).collect()
}

fn list(entries:&[Value],params:&Value)->Result<Option<Value>,Error> {
    let offset=match params.get("cursor") {
        None=>0,
        Some(value)=>match value.as_str().and_then(|s|s.parse::<usize>().ok()) {Some(n) if n>0&&n<entries.len()&&n%PAGE_SIZE==0=>n,_=>return Ok(None)},
    };
    let end=offset.saturating_add(PAGE_SIZE).min(entries.len());
    let mut response=json!({"resultType":"complete","ttlMs":0,"cacheScope":"private","skills":&entries[offset..end]});
    if end<entries.len(){response["nextCursor"]=json!(end.to_string());}
    Ok(Some(response))
}

pub(crate) fn grants_resource(grant:&Value,uri:&str)->bool {
    grant_resource(grant,uri).is_some()
}

fn grant_resource<'a>(grant:&'a Value,uri:&str)->Option<&'a Value> {
    if grant["resources"]=="dynamic" {
        return (grant["uri"].as_str()==Some(uri)&&grant["dynamicPath"].is_string()).then_some(grant);
    }
    let mut matching=grant["resources"].as_array()?.iter().filter(|item|item["uri"].as_str()==Some(uri));
    let first=matching.next()?;
    matching.all(|item|item==first).then_some(first)
}

pub async fn read(state:&State,token:&str,uri:&str)->Result<Option<Value>,Error> {
    let service=state.services.require::<crate::projects::ProjectService>()?;
    let projection=local_projection(state,service.channels.skill_projection(token)?)?;
    let mut matches=projection.iter().filter_map(|grant|grant_resource(grant,uri).map(|resource|(grant,resource)));
    let Some((grant,resource))=matches.next() else{return Ok(None)};
    let source=&grant["source"];
    if matches.any(|(other,item)|other["source"]!=*source||other["serverId"]!=grant["serverId"]||item!=resource){return Ok(None);}
    let Some(bytes)=read_granted(state,token,grant,resource).await? else{return Ok(None)};
    if local_projection(state,service.channels.skill_projection(token)?)?!=projection{return Ok(None);}
    use base64::Engine;
    let content=match std::str::from_utf8(&bytes) {Ok(text)=>json!({"uri":uri,"text":text}),Err(_)=>json!({"uri":uri,"blob":base64::engine::general_purpose::STANDARD.encode(bytes)})};
    Ok(Some(json!({"resultType":"complete","ttlMs":0,"cacheScope":"private","contents":[content]})))
}

async fn read_granted(state:&State,token:&str,grant:&Value,resource:&Value)->Result<Option<Vec<u8>>,Error> {
    let service=state.services.require::<crate::projects::ProjectService>()?;
    let source=&grant["source"];
    let (identity,project)=service.channel_project(state,token)?;
    if source["projectId"].as_str()!=Some(project.id.as_str())||source["revision"].as_u64()!=Some(project.revision){return Ok(None);}
    let alias=source["mountId"].as_str().ok_or_else(Error::invalid)?;
    let mounts=crate::projects::service::mounts(&project);
    let selected=mounts.iter().filter(|mount|mount.alias==alias).collect::<Vec<_>>();
    if selected.len()!=1{return Ok(None);}
    let dynamic=grant["resources"]=="dynamic";
    let relative=resource[if dynamic{"dynamicPath"}else{"path"}].as_str().ok_or_else(Error::invalid)?;
    crate::fs::path::validate(relative)?;
    let path=[selected[0].path.as_str(),relative].into_iter().filter(|part|!part.is_empty()).collect::<Vec<_>>().join("/");
    let claims=std::collections::BTreeMap::from([("x-fsagent-project".into(),project.id.clone()),("x-fsagent-project-revision".into(),project.revision.to_string())]);
    let guard=crate::projects::access::project_path(state,identity,&claims,alias,&path,false,false)?;
    read_bytes(state,identity,alias,path,guard,(!dynamic).then_some(resource)).await.map(Some)
}

async fn read_bytes(state:&State,identity:usize,alias:&str,path:String,guard:Option<tokio::sync::OwnedRwLockReadGuard<()>>,resource:Option<&Value>)->Result<Vec<u8>,Error> {
    use sha2::Digest;
    use tokio::io::AsyncReadExt;
    let deadline=tokio::time::Instant::now()+std::time::Duration::from_secs(30);
    let reading=crate::plugin::files::reading::Reading::authorize(state,identity,alias,guard.into_iter().collect(),deadline)?;
    let opened=reading.run("skill.open",reading.source.open(path,reading.context.clone())).await?;
    let size=opened.size;
    if size>16*1024*1024{return Err(Error::conflict("SKILL_SIZE_LIMIT"));}
    if resource.is_some_and(|item|item["size"].as_u64()!=Some(size)){return Err(Error::conflict("SKILL_SIZE_MISMATCH"));}
    let mut reader=reading.run("skill.read",opened.content.read(0,size)).await?.take(size+1);
    let mut bytes=Vec::with_capacity(size as usize);
    tokio::time::timeout_at(deadline,reader.read_to_end(&mut bytes)).await.map_err(|_|Error::timed_out())??;
    if bytes.len()!=size as usize{return Err(Error::conflict("SKILL_SIZE_MISMATCH"));}
    if let Some(item)=resource {
        let digest=format!("sha256:{:x}",sha2::Sha256::digest(&bytes));
        if item["digest"].as_str()!=Some(digest.as_str()){return Err(Error::conflict("SKILL_DIGEST_MISMATCH"));}
    }
    Ok(bytes)
}
