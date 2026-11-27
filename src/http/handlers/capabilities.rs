use crate::{app::State, core::error::Error, http::access, plugin::common::object};
use axum::{extract::State as AxumState, http::HeaderMap, Json};
use serde_json::{json, Value};
use std::sync::Arc;
pub async fn capabilities(
    AxumState(state): AxumState<Arc<State>>,
    headers: HeaderMap,
) -> Result<Json<Value>, Error> {
    let identity = access::identity(&state, &headers)?;
    let mut http = state.plugins.capabilities(&state, identity, base(&state, identity), true)?;
    http["node"] = node_descriptor(&state, identity)?;
    Ok(Json(http))
}

fn base(state: &State, identity: usize) -> serde_json::Map<String, Value> {
    object(
        json!({"processEpoch":state.epoch,"version":1,"serverId":state.auth.server_id(),
        "authorization":state.auth.client(identity).authorization(),"plugins":state.plugins.statuses(),"terminal":{"pty":false},"events":crate::http::subscriptions::capability()}),
    )
}

pub(crate) fn node_descriptor(state: &State, identity: usize) -> Result<Value, Error> {
    let mut node = state.plugins.capabilities(state, identity, base(state, identity), false)?;
    node["httpEndpoint"] = json!("./");
    node["api"] = json!({"version":1,"endpoint":"v1/api/"});
    Ok(node)
}
