//! Account-specific model and effort variants reported by the agy CLI.
use super::*;
use crate::harness::models::{model, selection};
use std::{
    process::Stdio,
    time::{Duration, Instant},
};
use tokio::{
    io::AsyncReadExt,
    process::{Child, Command},
};

const MAX_OUTPUT: u64 = 128 * 1024;
const EFFORTS: &[&str] = &["low", "medium", "high", "xhigh", "max"];

#[derive(Default)]
pub(super) struct Catalog {
    loaded: Option<(Instant, Value)>,
}

impl Agy {
    async fn model_catalog(&self) -> Result<Value, Error> {
        let mut cache = self.models.lock().await;
        if let Some((time, catalog)) = &cache.loaded {
            if time.elapsed() < Duration::from_secs(60) {
                return Ok(catalog.clone());
            }
        }
        let started = Instant::now();
        let result = discover(&self.config, &self.stop).await;
        super::diagnostic("models", started, &result);
        let catalog = result?;
        cache.loaded = Some((Instant::now(), catalog.clone()));
        Ok(catalog)
    }

    pub(super) async fn read_models(&self, args: &Value) -> Result<Value, Error> {
        let current = match args.get("sessionId") {
            Some(_) => {
                self.find_session(string(args, "sessionId")?)
                    .await?
                    .selection
            }
            None => None,
        };
        let mut catalog = self.model_catalog().await?;
        self.check()?;
        if current.is_some() {
            catalog["current"] = json!(current);
        }
        Ok(catalog)
    }

    pub(super) async fn select_models(&self, args: &Value) -> Result<Option<Value>, Error> {
        if args.get("selection").is_none() {
            return Ok(None);
        }
        let catalog = self.model_catalog().await?;
        Ok(selection(args, &catalog)?.cloned())
    }
}

async fn discover(config: &ProfileConfig, stop: &CancellationToken) -> Result<Value, Error> {
    let mut command = Command::new(&config.command);
    process::environment(&mut command, config, false);
    let mut child = command
        .arg("models")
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
                process::failure("AGY_MODELS_SPAWN_FAILED")
            }
        })?;
    let result = tokio::select! {
        _ = stop.cancelled() => Err(Error::cancelled()),
        result = tokio::time::timeout(Duration::from_secs(12), read_models(&mut child)) =>
            result.unwrap_or_else(|_| Err(Error::timed_out())),
    };
    if result.is_err() && child.id().is_some() {
        process::terminate(&mut child).await?;
    }
    result
}

async fn read_models(child: &mut Child) -> Result<Value, Error> {
    let stdout = child.stdout.take().ok_or_else(Error::internal)?;
    let stderr = child.stderr.take().ok_or_else(Error::internal)?;
    let mut bytes = Vec::new();
    let mut input = stdout.take(MAX_OUTPUT + 1);
    let (read, error) = tokio::join!(input.read_to_end(&mut bytes), process::diagnostics(stderr));
    read.map_err(|_| process::failure("AGY_MODELS_READ_FAILED"))?;
    if bytes.len() as u64 > MAX_OUTPUT {
        return Err(Error::too_large("AGY_MODELS_OUTPUT_LIMIT"));
    }
    let status = child
        .wait()
        .await
        .map_err(|_| process::failure("AGY_MODELS_WAIT_FAILED"))?;
    if !status.success() || error.is_some() {
        return Err(process::failure(error.unwrap_or("AGY_MODELS_EXIT_FAILED")));
    }
    let output = std::str::from_utf8(&bytes).map_err(|_| process::failure("AGY_MODELS_FORMAT"))?;
    parse(output)
}

fn variant<'a>(id: &'a str, label: &'a str) -> Option<(&'a str, &'a str, &'a str)> {
    let (base, effort) = id.rsplit_once('-')?;
    let (name, title) = label.strip_suffix(')')?.rsplit_once(" (")?;
    (EFFORTS.contains(&effort) && title.eq_ignore_ascii_case(effort))
        .then_some((base, name, effort))
}

fn model_id(id: &str) -> bool {
    id.len() <= 128
        && id.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

fn parse(output: &str) -> Result<Value, Error> {
    let mut rows = BTreeMap::new();
    for line in output.lines().filter(|line| !line.trim().is_empty()) {
        if line.trim() == "Fetching available models..." {
            continue;
        }
        let (id, label) = line
            .split_once('\t')
            .ok_or_else(|| process::failure("AGY_MODELS_FORMAT"))?;
        if !model_id(id)
            || label.trim().is_empty()
            || label.len() > 512
            || label.chars().any(char::is_control)
        {
            return Err(process::failure("AGY_MODELS_FORMAT"));
        }
        let (id, label, effort) = variant(id, label).unwrap_or((id, label, ""));
        let (name, efforts) = rows.entry(id).or_insert_with(|| (label, BTreeMap::new()));
        if *name != label || rows_conflict(efforts, effort) {
            return Err(process::failure("AGY_MODELS_FORMAT"));
        }
        efforts.insert(effort, json!({"id":effort,"label":effort}));
    }
    if rows.is_empty() || rows.len() > 512 {
        return Err(process::failure("AGY_MODELS_FORMAT"));
    }
    Ok(json!({"models":rows.into_iter().map(model_row).collect::<Vec<_>>()}))
}

fn rows_conflict(efforts: &BTreeMap<&str, Value>, effort: &str) -> bool {
    !efforts.is_empty() && (effort.is_empty() || efforts.contains_key(""))
}

fn model_row((id, (label, efforts)): (&str, (&str, BTreeMap<&str, Value>))) -> Value {
    let levels = EFFORTS
        .iter()
        .filter_map(|effort| efforts.get(*effort).cloned())
        .collect();
    model(id, label, levels, None)
}
