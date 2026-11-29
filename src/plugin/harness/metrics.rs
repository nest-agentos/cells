//! Safe native observations, independent of transcript totals and host price estimates.
use serde_json::{json, Value};
const MAX_SAFE: u64 = 9_007_199_254_740_991;
pub(super) fn context(used: &Value, limit: &Value) -> Option<Value> {
    let limit = limit.as_u64().filter(|n| *n > 0 && *n <= MAX_SAFE)?;
    let used = used.as_u64().filter(|n| *n <= MAX_SAFE);
    Some(json!({"limitTokens":limit,"usedTokens":used}))
}
pub(super) fn empty() -> Value {
    json!({"observedAt":chrono::Utc::now().timestamp_millis()})
}
pub(super) fn codex_context(raw: &Value) -> Option<Value> {
    context(&raw["last"]["totalTokens"], &raw["modelContextWindow"])
}
fn window(id: &str, raw: &Value) -> Option<Value> {
    let used = raw["usedPercent"]
        .as_f64()
        .filter(|n| n.is_finite() && *n >= 0.0 && *n <= 100.0)?;
    Some(json!({"id":id,"usedPercent":used,
        "windowMinutes":raw["windowDurationMins"].as_u64().filter(|n|*n <= MAX_SAFE),
        "resetsAt":raw["resetsAt"].as_u64().filter(|n|*n <= 8_640_000_000_000).and_then(|n|n.checked_mul(1000))}))
}
pub(super) fn codex_quota(raw: &Value) -> Option<Value> {
    if !raw.is_object() {
        return None;
    }
    let mut windows = Vec::new();
    for key in ["primary", "secondary"] {
        if let Some(value) = window(key, &raw[key]) {
            windows.push(value);
        }
    }
    let balance = raw["credits"]["balance"].as_str().filter(|s| {
        s.len() <= 64
            && !s.is_empty()
            && !s.starts_with('.')
            && !s.ends_with('.')
            && s.matches('.').count() <= 1
            && s.chars().all(|c| c.is_ascii_digit() || c == '.')
    });
    let unlimited = raw["credits"]["unlimited"].as_bool();
    if windows.is_empty() && balance.is_none() && unlimited.is_none() {
        return None;
    }
    Some(json!({"windows":windows,"creditBalance":balance,"unlimited":unlimited}))
}
pub(super) fn codex_quota_response(raw: &Value) -> Option<Value> {
    let legacy = codex_quota(&raw["rateLimits"]);
    let id = raw["rateLimits"]["limitId"].as_str().unwrap_or("codex");
    let bucket = codex_quota(&raw["rateLimitsByLimitId"][id]);
    match (&legacy, &bucket) {
        (Some(old), Some(new))
            if old["windows"].as_array()?.is_empty() && !new["windows"].as_array()?.is_empty() =>
        {
            bucket
        }
        _ => legacy.or(bucket),
    }
}
pub(super) fn claude_quota(raw: &Value) -> Option<Value> {
    let status = raw["status"]
        .as_str()
        .filter(|s| matches!(*s, "allowed" | "allowed_warning" | "rejected"))?;
    let used = raw["utilization"]
        .as_f64()
        .filter(|n| n.is_finite() && *n >= 0.0 && *n <= 1.0)
        .map(|n| n * 100.0);
    let id = raw["rateLimitType"]
        .as_str()
        .filter(|s| s.len() <= 128 && !s.chars().any(char::is_control))
        .unwrap_or("native");
    Some(
        json!({"windows":[{"id":id,"status":status,"usedPercent":used,
        "resetsAt":raw["resetsAt"].as_u64().filter(|n|*n <= 8_640_000_000_000).and_then(|n|n.checked_mul(1000))}]}),
    )
}
fn agy_window_minutes(window: Option<&str>) -> Option<u64> {
    match window? {
        "weekly" => Some(7 * 24 * 60),
        s if s.ends_with('h') => s[..s.len() - 1]
            .parse::<u64>()
            .ok()
            .and_then(|h| h.checked_mul(60))
            .filter(|m| *m <= MAX_SAFE),
        s if s.ends_with('d') => s[..s.len() - 1]
            .parse::<u64>()
            .ok()
            .and_then(|d| d.checked_mul(24 * 60))
            .filter(|m| *m <= MAX_SAFE),
        _ => None,
    }
}
fn agy_reset_ms(reset_time: Option<&str>) -> Option<u64> {
    let ms = chrono::DateTime::parse_from_rfc3339(reset_time?)
        .ok()?
        .timestamp_millis();
    (ms > 0 && ms <= 8_640_000_000_000_000).then_some(ms as u64)
}
#[derive(Clone, Debug)]
pub(super) struct AgyQuota {
    gemini: Option<Value>,
    third_party: Option<Value>,
}

impl AgyQuota {
    pub(super) fn select(&self, model_id: Option<&str>) -> Option<Value> {
        match model_id {
            Some(id) if is_gemini_model(id) => self.gemini.clone(),
            Some(_) => self.third_party.clone(),
            None => match (&self.gemini, &self.third_party) {
                (Some(gemini), None) => Some(gemini.clone()),
                (None, Some(third_party)) => Some(third_party.clone()),
                _ => None,
            },
        }
    }
}

fn is_gemini_model(model_id: &str) -> bool {
    model_id.to_ascii_lowercase().contains("gemini")
}

fn agy_group_windows(buckets: &[Value], limit: usize) -> Vec<Value> {
    let mut windows = Vec::new();
    for bucket in buckets {
        let Some(id) = bucket["id"]
            .as_str()
            .filter(|s| !s.is_empty() && s.len() <= 128 && !s.chars().any(char::is_control))
        else {
            continue;
        };
        let Some(remaining) = bucket["remaining_fraction"]
            .as_f64()
            .filter(|n| n.is_finite() && *n >= 0.0 && *n <= 1.0)
        else {
            continue;
        };
        let used = ((1.0 - remaining) * 100.0).clamp(0.0, 100.0);
        let status = if remaining <= 0.0 {
            "rejected"
        } else if remaining <= 0.1 {
            "allowed_warning"
        } else {
            "allowed"
        };
        windows.push(json!({
            "id": id,
            "usedPercent": used,
            "status": status,
            "windowMinutes": agy_window_minutes(bucket["window"].as_str()),
            "resetsAt": agy_reset_ms(bucket["reset_time"].as_str()),
        }));
        if windows.len() >= limit {
            break;
        }
    }
    windows
}

pub(super) fn agy_quota(raw: &Value) -> Option<AgyQuota> {
    let groups = raw["command"]["data"]["groups"].as_array()?;
    let mut gemini_windows = Vec::new();
    let mut third_party_windows = Vec::new();
    for group in groups {
        let Some(buckets) = group["buckets"].as_array() else {
            continue;
        };
        let is_gemini_group = group["name"]
            .as_str()
            .is_some_and(|name| name.to_ascii_lowercase().contains("gemini"))
            || buckets.iter().any(|bucket| {
                bucket["id"]
                    .as_str()
                    .is_some_and(|id| id.to_ascii_lowercase().starts_with("gemini"))
            });
        let target = if is_gemini_group {
            &mut gemini_windows
        } else {
            &mut third_party_windows
        };
        if target.len() >= 64 {
            continue;
        }
        let remaining = 64 - target.len();
        target.extend(agy_group_windows(buckets, remaining));
    }
    if gemini_windows.is_empty() && third_party_windows.is_empty() {
        return None;
    }
    Some(AgyQuota {
        gemini: (!gemini_windows.is_empty()).then(|| json!({"windows": gemini_windows})),
        third_party: (!third_party_windows.is_empty())
            .then(|| json!({"windows": third_party_windows})),
    })
}
pub(super) fn cost(raw: &Value) -> Option<Value> {
    raw.as_f64()
        .filter(|n| n.is_finite() && *n >= 0.0 && *n <= MAX_SAFE as f64)
        .map(|amount| json!({"amountUsd":amount,"kind":"native-estimate"}))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn latest_explicit_unknown_context_does_not_reuse_an_older_models_capacity() {
        let mut events = super::super::events::Events::new();
        events.push(json!({"method":"thread/tokenUsage/updated","params":{"threadId":"s","tokenUsage":{"last":{"totalTokens":100},"modelContextWindow":200000}}})).unwrap();
        assert_eq!(events.context_usage("s").unwrap()["limitTokens"], 200000);
        events.push(json!({"method":"thread/tokenUsage/updated","params":{"threadId":"s","tokenUsage":{"last":{"totalTokens":100},"modelContextWindow":null}}})).unwrap();
        assert!(events.context_usage("s").unwrap().is_null());
    }
    #[test]
    fn codex_subscription_quota_accepts_multi_bucket_windows_before_credit_only_legacy() {
        let raw = json!({"rateLimits":{"credits":{"balance":"0","unlimited":false}},
            "rateLimitsByLimitId":{"codex":{"primary":{"usedPercent":0,"windowDurationMins":300},"secondary":{"usedPercent":75}}}});
        let quota = codex_quota_response(&raw).unwrap();
        assert_eq!(quota["windows"][0]["usedPercent"].as_f64(), Some(0.0));
        assert_eq!(quota["windows"][1]["usedPercent"].as_f64(), Some(75.0));
        assert!(quota["creditBalance"].is_null());
        assert_eq!(codex_quota_response(&json!({"rateLimits":{"primary":{"usedPercent":25}},"rateLimitsByLimitId":{"codex":{"primary":{"usedPercent":90}}}})).unwrap()["windows"][0]["usedPercent"].as_f64(),Some(25.0));
        assert!(codex_quota_response(
            &json!({"rateLimitsByLimitId":{"unrelated":{"primary":{"usedPercent":90}}}})
        )
        .is_none());
    }
    #[test]
    fn observations_keep_unknowns_and_strip_account_identity() {
        assert_eq!(context(&json!(0), &json!(200000)).unwrap()["usedTokens"], 0);
        assert!(context(&json!(10), &json!(0)).is_none());
        let quota = codex_quota(&json!({"primary":{"usedPercent":25,"resetsAt":1800000000},"email":"private","accessToken":"secret"})).unwrap();
        assert_eq!(quota["windows"][0]["resetsAt"], 1800000000000u64);
        assert!(!quota.to_string().contains("private"));
        assert!(!quota.to_string().contains("secret"));
        assert!(codex_quota(&json!({"primary":{"usedPercent":-1}})).is_none());
        assert_eq!(cost(&json!(0)).unwrap()["amountUsd"], 0.0);
        assert!(cost(&Value::Null).is_none());
    }
    #[test]
    fn agy_quota_extracts_windows_and_ignores_epoch_resets() {
        let raw = json!({
            "status": "SUCCESS",
            "command": {
                "name": "usage",
                "data": {
                    "description": "internal account note",
                    "groups": [{
                        "name": "Gemini Models",
                        "buckets": [
                            {"id": "gemini-weekly", "window": "weekly", "remaining_fraction": 0.6, "reset_time": "2026-12-04T04:24:32Z"},
                            {"id": "gemini-5h", "window": "5h", "remaining_fraction": 0.05, "reset_time": "1970-01-01T00:00:00Z"},
                            {"id": "gemini-empty", "window": "5h", "remaining_fraction": 0.0}
                        ]
                    }]
                }
            }
        });
        let parsed = agy_quota(&raw).unwrap();
        let quota = parsed.select(Some("gemini-4-hydrogen")).unwrap();
        assert!(!quota.to_string().contains("internal account note"));
        let windows = quota["windows"].as_array().unwrap();
        assert_eq!(windows.len(), 3);
        assert_eq!(windows[0]["id"], "gemini-weekly");
        assert!((windows[0]["usedPercent"].as_f64().unwrap() - 40.0).abs() < 1e-6);
        assert_eq!(windows[0]["windowMinutes"], 10080);
        assert_eq!(windows[0]["status"], "allowed");
        assert!(windows[0]["resetsAt"].as_u64().is_some());
        assert_eq!(windows[1]["windowMinutes"], 300);
        assert_eq!(windows[1]["status"], "allowed_warning");
        assert!(windows[1]["resetsAt"].is_null());
        assert_eq!(windows[2]["status"], "rejected");
        assert_eq!(parsed.select(None).unwrap(), quota);
        assert!(parsed.select(Some("claude-opus-5-5")).is_none());
    }

    #[test]
    fn agy_quota_selects_gemini_or_third_party_group_by_model() {
        let raw = json!({
            "status": "SUCCESS",
            "command": {
                "name": "usage",
                "data": {
                    "groups": [
                        {
                            "name": "Gemini Models",
                            "buckets": [
                                {"id": "gemini-weekly", "window": "weekly", "remaining_fraction": 0.56, "reset_time": "2026-12-04T04:24:32Z"},
                                {"id": "gemini-5h", "window": "5h", "remaining_fraction": 0.91, "reset_time": "2026-11-28T17:39:56Z"}
                            ]
                        },
                        {
                            "name": "Claude and GPT models",
                            "buckets": [
                                {"id": "3p-weekly", "window": "weekly", "remaining_fraction": 0.50, "reset_time": "2026-12-04T05:43:00Z"},
                                {"id": "3p-5h", "window": "5h", "remaining_fraction": 1.0, "reset_time": "1970-01-01T00:00:00Z"}
                            ]
                        }
                    ]
                }
            }
        });
        let parsed = agy_quota(&raw).unwrap();
        let gemini = parsed.select(Some("gemini-4-hydrogen")).unwrap();
        let gemini_ids: Vec<_> = gemini["windows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|w| w["id"].as_str().unwrap())
            .collect();
        assert_eq!(gemini_ids, vec!["gemini-weekly", "gemini-5h"]);

        let orchestrator = parsed.select(Some("gemini-pro-orchestrator-neon")).unwrap();
        assert_eq!(orchestrator, gemini);

        let claude = parsed.select(Some("claude-opus-5-5")).unwrap();
        let claude_ids: Vec<_> = claude["windows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|w| w["id"].as_str().unwrap())
            .collect();
        assert_eq!(claude_ids, vec!["3p-weekly", "3p-5h"]);

        let gpt = parsed.select(Some("gpt-oss-120b")).unwrap();
        assert_eq!(gpt, claude);

        assert!(parsed.select(None).is_none());
    }
}

pub(super) fn report(args: &Value, metrics: &Value, started: std::time::Instant) {
    let errors = metrics["errors"]
        .as_object()
        .map(|values| {
            values
                .iter()
                .map(|(stage, code)| json!({"stage":stage,"code":code}))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    crate::core::events::emit(
        crate::core::events::Level::Info,
        "harness.metrics.read",
        json!({"operation":"harness.metrics","operationId":args["requestId"].as_str().filter(|id|!id.is_empty() && id.len() <= 128 && id.bytes().all(|c|c.is_ascii_alphanumeric() || c == b'-' || c == b'_')),
            "sessionId":args["sessionId"],"stage":"read","result":if errors.is_empty(){"success"}else{"partial"},
            "errors":errors,"contextAvailable":metrics["contextWindow"].is_object(),"quotaAvailable":metrics["quota"].is_object(),
            "freshRequested":args["fresh"].as_bool().unwrap_or(false),"durationMs":started.elapsed().as_millis() as u64}),
    );
}
