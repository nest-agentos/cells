use super::service::string;
use crate::core::{error::Error, ids::is_identifier_within};
use serde_json::Value;
use std::collections::BTreeSet;

pub(super) fn parse(args: &mut Value) -> Result<(&'static str, Vec<Value>), Error> {
    let name = match args["action"].as_str() {
        Some("archive") => "harness_archive",
        Some("unarchive") => "harness_unarchive",
        Some("delete") => "harness_delete",
        _ => return Err(Error::invalid()),
    };
    let object = args.as_object_mut().ok_or_else(Error::invalid)?;
    let items = object
        .remove("items")
        .and_then(|v| match v {
            Value::Array(items) if !items.is_empty() && items.len() <= 100 => Some(items),
            _ => None,
        })
        .ok_or_else(Error::invalid)?;
    let mut sessions = BTreeSet::new();
    let mut requests = BTreeSet::new();
    for item in &items {
        let request = string(item, "requestId")?;
        let session = string(item, "sessionId")?;
        if !is_identifier_within(request, 128)
            || session.len() > 1024
            || !sessions.insert(session)
            || !requests.insert(request)
        {
            return Err(Error::invalid());
        }
    }
    object.remove("action");
    Ok((name, items))
}
