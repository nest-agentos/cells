//! Account-level quota discovery via standalone `agy -p /usage --output-format json`
//! with an internal background timer active only while AGY sessions are active.
use super::*;
use std::{
    collections::HashMap,
    path::PathBuf,
    process::Stdio,
    sync::OnceLock,
    time::{Duration, Instant},
};
use tokio::{
    io::AsyncReadExt,
    process::{Child, Command},
    sync::{Notify, Semaphore},
};

const MAX_OUTPUT: u64 = 256 * 1024;
const QUOTA_TIMEOUT: Duration = Duration::from_secs(20);
const QUOTA_MIN_INTERVAL: Duration = Duration::from_secs(300);
const QUOTA_MANUAL_INTERVAL: Duration = Duration::from_secs(15);
const QUOTA_FAILURE_COOLDOWN: Duration = Duration::from_secs(15);
const QUOTA_IDLE_STOP: Duration = Duration::from_secs(300);
static GLOBAL_QUOTA_SLOTS: Semaphore = Semaphore::const_new(2);

#[derive(Default)]
struct QuotaState {
    quota: Option<(super::super::metrics::AgyQuota, i64, Instant)>,
    last_failure: Option<(String, Instant)>,
    active_turns: usize,
    last_activity: Option<Instant>,
    worker_running: bool,
    refresh_requested: bool,
}

struct IdentityQuota {
    flight: tokio::sync::Mutex<()>,
    state: std::sync::Mutex<QuotaState>,
    wake: Notify,
}

impl Default for IdentityQuota {
    fn default() -> Self {
        Self {
            flight: tokio::sync::Mutex::new(()),
            state: std::sync::Mutex::new(QuotaState::default()),
            wake: Notify::new(),
        }
    }
}

fn identity_slot(config: &ProfileConfig) -> Arc<IdentityQuota> {
    static SLOTS: OnceLock<Mutex<HashMap<PathBuf, Arc<IdentityQuota>>>> = OnceLock::new();
    let slots = SLOTS.get_or_init(Default::default);
    let key = std::fs::canonicalize(config.agy_home())
        .unwrap_or_else(|_| config.agy_home().to_path_buf());
    slots.lock().unwrap().entry(key).or_default().clone()
}

pub(super) struct QuotaOutcome {
    pub quota: Option<Value>,
    pub observed_at: Option<i64>,
    pub error: Option<String>,
}

pub(super) struct TurnActivity {
    slot: Option<Arc<IdentityQuota>>,
}

impl Drop for TurnActivity {
    fn drop(&mut self) {
        if let Some(slot) = &self.slot {
            let mut guard = slot.state.lock().unwrap();
            guard.active_turns = guard.active_turns.saturating_sub(1);
            guard.last_activity = Some(Instant::now());
        }
    }
}

pub(super) fn begin_turn(config: &ProfileConfig, stop: &CancellationToken) -> TurnActivity {
    if config.agy_stream_json {
        return TurnActivity { slot: None };
    }
    let slot = identity_slot(config);
    {
        let mut guard = slot.state.lock().unwrap();
        guard.active_turns += 1;
        guard.last_activity = Some(Instant::now());
    }
    ensure_worker(&slot, config, stop);
    TurnActivity { slot: Some(slot) }
}

impl Agy {
    pub(super) async fn read_quota(&self, model_id: Option<&str>, fresh: bool) -> QuotaOutcome {
        let slot = identity_slot(&self.config);
        let should_wait_initial = {
            let mut guard = slot.state.lock().unwrap();
            guard.last_activity = Some(Instant::now());
            guard.refresh_requested |= fresh;
            guard.quota.is_none()
        };
        ensure_worker(&slot, &self.config, &self.stop);
        if should_wait_initial {
            if let Some(outcome) = failure_cooldown_outcome(&slot, model_id) {
                return outcome;
            }
            return refresh_once(
                &slot,
                &self.config,
                &self.stop,
                model_id,
                QUOTA_MIN_INTERVAL,
            )
            .await;
        }
        if fresh || needs_refresh(&slot, QUOTA_MIN_INTERVAL) {
            slot.wake.notify_one();
        }
        cached_outcome(&slot, model_id)
    }
}

fn ensure_worker(slot: &Arc<IdentityQuota>, config: &ProfileConfig, stop: &CancellationToken) {
    let mut guard = slot.state.lock().unwrap();
    if guard.worker_running {
        return;
    }
    guard.worker_running = true;
    drop(guard);
    let slot = slot.clone();
    let config = config.clone();
    let stop = stop.clone();
    tokio::spawn(async move {
        run_worker(slot, config, stop).await;
    });
}

async fn run_worker(slot: Arc<IdentityQuota>, config: ProfileConfig, stop: CancellationToken) {
    loop {
        let Some(interval) = worker_interval(&slot, &stop) else {
            return;
        };
        if needs_refresh(&slot, interval) && failure_cooldown_outcome(&slot, None).is_none() {
            let _ = refresh_once(&slot, &config, &stop, None, interval).await;
        }
        tokio::select! {
            _ = stop.cancelled() => {
                slot.state.lock().unwrap().worker_running = false;
                return;
            }
            _ = tokio::time::sleep(QUOTA_MIN_INTERVAL) => {}
            _ = slot.wake.notified() => {}
        }
    }
}

fn worker_interval(slot: &IdentityQuota, stop: &CancellationToken) -> Option<Duration> {
    let mut guard = slot.state.lock().unwrap();
    let idle = guard.active_turns == 0
        && guard
            .last_activity
            .is_none_or(|at| at.elapsed() >= QUOTA_IDLE_STOP);
    if idle || stop.is_cancelled() {
        guard.worker_running = false;
        return None;
    }
    Some(if std::mem::take(&mut guard.refresh_requested) {
        QUOTA_MANUAL_INTERVAL
    } else {
        QUOTA_MIN_INTERVAL
    })
}

fn needs_refresh(slot: &IdentityQuota, interval: Duration) -> bool {
    let guard = slot.state.lock().unwrap();
    match &guard.quota {
        Some((_, _, fetched_at)) => fetched_at.elapsed() >= interval,
        None => true,
    }
}

fn failure_cooldown_outcome(slot: &IdentityQuota, model_id: Option<&str>) -> Option<QuotaOutcome> {
    let guard = slot.state.lock().unwrap();
    let (code, failed_at) = guard.last_failure.as_ref()?;
    (failed_at.elapsed() < QUOTA_FAILURE_COOLDOWN).then(|| QuotaOutcome {
        quota: guard.quota.as_ref().and_then(|(q, _, _)| q.select(model_id)),
        observed_at: guard.quota.as_ref().map(|(_, t, _)| *t),
        error: Some(code.clone()),
    })
}

fn cached_outcome(slot: &IdentityQuota, model_id: Option<&str>) -> QuotaOutcome {
    let guard = slot.state.lock().unwrap();
    let error = guard
        .last_failure
        .as_ref()
        .filter(|(_, at)| at.elapsed() < QUOTA_FAILURE_COOLDOWN)
        .map(|(code, _)| code.clone());
    QuotaOutcome {
        quota: guard.quota.as_ref().and_then(|(q, _, _)| q.select(model_id)),
        observed_at: guard.quota.as_ref().map(|(_, t, _)| *t),
        error,
    }
}

async fn refresh_once(
    slot: &IdentityQuota,
    config: &ProfileConfig,
    stop: &CancellationToken,
    model_id: Option<&str>,
    interval: Duration,
) -> QuotaOutcome {
    // Coalesce concurrent `/usage` queries sharing the same AGY home/login identity.
    let _guard = slot.flight.lock().await;
    if !needs_refresh(slot, interval) {
        return cached_outcome(slot, model_id);
    }
    if let Some(outcome) = failure_cooldown_outcome(slot, model_id) {
        return outcome;
    }
    let Ok(_permit) = GLOBAL_QUOTA_SLOTS.try_acquire() else {
        return previous_outcome(slot, Some("AGY_QUOTA_RATE_LIMITED".into()), model_id);
    };
    let started = Instant::now();
    let result = fetch_quota(config, stop).await;
    super::diagnostic("quota", started, &result);
    match result {
        Ok(quota) => {
            let observed_at = now();
            let selected = quota.select(model_id);
            let mut guard = slot.state.lock().unwrap();
            guard.quota = Some((quota, observed_at, Instant::now()));
            guard.last_failure = None;
            QuotaOutcome {
                quota: selected,
                observed_at: Some(observed_at),
                error: None,
            }
        }
        Err(error) => {
            let code = error.code.to_string();
            slot.state.lock().unwrap().last_failure = Some((code.clone(), Instant::now()));
            previous_outcome(slot, Some(code), model_id)
        }
    }
}

fn previous_outcome(
    slot: &IdentityQuota,
    error: Option<String>,
    model_id: Option<&str>,
) -> QuotaOutcome {
    let guard = slot.state.lock().unwrap();
    let previous = guard
        .quota
        .as_ref()
        .map(|(q, t, _)| (q.select(model_id), *t));
    QuotaOutcome {
        quota: previous.as_ref().and_then(|(q, _)| q.clone()),
        observed_at: previous.map(|(_, t)| t),
        error,
    }
}

#[cfg(test)]
pub(super) fn expire_cache_for_test(config: &ProfileConfig) {
    age_cache_for_test(config, QUOTA_MIN_INTERVAL);
}

#[cfg(test)]
pub(super) fn age_cache_for_test(config: &ProfileConfig, age: Duration) {
    let slot = identity_slot(config);
    let mut guard = slot.state.lock().unwrap();
    if let Some((_, _, fetched_at)) = guard.quota.as_mut() {
        *fetched_at -= age + Duration::from_secs(1);
    }
    guard.last_failure = None;
}

#[cfg(test)]
pub(super) fn worker_state_for_test(config: &ProfileConfig) -> (bool, usize) {
    let slot = identity_slot(config);
    let guard = slot.state.lock().unwrap();
    (guard.worker_running, guard.active_turns)
}

async fn fetch_quota(
    config: &ProfileConfig,
    stop: &CancellationToken,
) -> Result<super::super::metrics::AgyQuota, Error> {
    let mut command = Command::new(&config.command);
    process::environment(&mut command, config, false);
    let mut child = command
        .args(["-p", "/usage", "--output-format", "json"])
        .current_dir(config.agy_home())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                Error::not_found("AGY_COMMAND_NOT_FOUND")
            } else {
                process::failure("AGY_QUOTA_SPAWN_FAILED")
            }
        })?;
    let result = tokio::select! {
        _ = stop.cancelled() => Err(Error::cancelled()),
        result = tokio::time::timeout(QUOTA_TIMEOUT, read_quota_output(&mut child)) =>
            result.unwrap_or_else(|_| Err(Error::timed_out())),
    };
    if result.is_err() && child.id().is_some() {
        process::terminate(&mut child).await?;
    }
    result
}

async fn read_quota_output(child: &mut Child) -> Result<super::super::metrics::AgyQuota, Error> {
    let stdout = child.stdout.take().ok_or_else(Error::internal)?;
    let stderr = child.stderr.take().ok_or_else(Error::internal)?;
    let mut bytes = Vec::new();
    let mut input = stdout.take(MAX_OUTPUT + 1);
    let (read, error) = tokio::join!(input.read_to_end(&mut bytes), process::diagnostics(stderr));
    read.map_err(|_| process::failure("AGY_QUOTA_READ_FAILED"))?;
    if bytes.len() as u64 > MAX_OUTPUT {
        return Err(Error::too_large("AGY_QUOTA_OUTPUT_LIMIT"));
    }
    let status = child
        .wait()
        .await
        .map_err(|_| process::failure("AGY_QUOTA_WAIT_FAILED"))?;
    if !status.success() || error.is_some() {
        return Err(process::failure(error.unwrap_or("AGY_QUOTA_EXIT_FAILED")));
    }
    let raw: Value =
        serde_json::from_slice(&bytes).map_err(|_| process::failure("AGY_QUOTA_FORMAT"))?;
    if raw["status"].as_str() != Some("SUCCESS") {
        return Err(process::failure("AGY_QUOTA_FAILED"));
    }
    super::super::metrics::agy_quota(&raw).ok_or_else(|| process::failure("AGY_QUOTA_FORMAT"))
}
