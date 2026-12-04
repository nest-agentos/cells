use super::archive::{self, Archive};
use super::mutation_queue::{MutationGuard, MutationQueues};
use super::receipts::{ReceiptScope, Receipts, Reservation};
use super::{config::ProfileConfig, driver_slot::DriverSlot, HarnessPlugins};
use crate::app::State;
use crate::core::error::Error;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};
use tokio::sync::Mutex;

pub struct Harnesses {
    profiles: BTreeMap<String, Arc<Profile>>,
    configs: Vec<ProfileConfig>,
    scoped: Mutex<BTreeMap<String, Arc<Profile>>>,
    epoch: String,
    closed: AtomicBool,
    plugins: HarnessPlugins,
    receipts: Arc<Receipts>,
}
pub(super) struct Profile {
    pub(super) driver: DriverSlot,
    receipts: ReceiptScope,
    archive: Option<Archive>,
    mutations: MutationQueues,
    context_id: String,
    executions: super::execution_state::ExecutionState,
    activity_scope: Option<(String, String, Vec<String>)>,
}

impl Harnesses {
    pub fn maintain(state: std::sync::Weak<crate::app::State>) {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let mut timer = tokio::time::interval(std::time::Duration::from_secs(60));
                timer.tick().await;
                loop {
                    timer.tick().await;
                    let Some(state) = state.upgrade() else {
                        break;
                    };
                    let Some(harness) = state.services.get::<Harnesses>() else {
                        break;
                    };
                    if harness.closed.load(Ordering::Acquire) {
                        break;
                    }
                    harness.reap_idle(std::time::Instant::now()).await;
                }
            });
        }
    }
    pub async fn reap_idle(&self, now: std::time::Instant) {
        let ttl = std::time::Duration::from_secs(300);
        let mut profiles: Vec<_> = self.profiles.values().cloned().collect();
        profiles.extend(self.scoped.lock().await.values().cloned());
        for profile in profiles {
            if let Some(driver) = profile.driver.idle(now, ttl) {
                driver.drain().await;
            }
        }
    }
    pub fn new(configs: Vec<ProfileConfig>, epoch: String) -> Result<Self, String> {
        Self::with_plugins(configs, epoch, HarnessPlugins::default())
    }
    pub fn with_plugins(
        configs: Vec<ProfileConfig>,
        epoch: String,
        plugins: HarnessPlugins,
    ) -> Result<Self, String> {
        let receipts = Receipts::new()?;
        for config in &configs {
            super::execution_state::recover_all(&config.home, &epoch)?;
        }
        let profiles = configs
            .clone()
            .into_iter()
            .map(|config| {
                let scope = receipts.scoped(json!(["installation", config.id]).to_string());
                let context_id = super::context_identity::load(&config)?;
                let executions = super::execution_state::ExecutionState::open(
                    &config.home,
                    &json!(["installation", config.id]).to_string(),
                    &epoch,
                )?;
                let driver = DriverSlot::new(plugins.clone(), config.clone(), None)?;
                let archive = open_archive(archive::managed(&driver.descriptor()), &config, json!(["installation", config.id]))?;
                Ok((
                    config.id.clone(),
                    Arc::new(Profile {
                        driver,
                        receipts: scope,
                        archive,
                        mutations: MutationQueues::default(),
                        context_id,
                        executions,
                        activity_scope: None,
                    }),
                ))
            })
            .collect::<Result<BTreeMap<_, _>, String>>()?;
        Ok(Self {
            profiles,
            configs,
            scoped: Mutex::new(BTreeMap::new()),
            epoch,
            closed: AtomicBool::new(false),
            plugins,
            receipts,
        })
    }
    pub fn enabled(&self) -> bool {
        !self.profiles.is_empty()
    }
    pub async fn node_activity(&self, client: &crate::auth::Client) -> Value {
        let mut drivers = self
            .profiles
            .iter()
            .filter(|(id, _)| client.may_harness(id))
            .filter_map(|(_, p)| p.driver.peek())
            .collect::<Vec<_>>();
        {
            let scoped = self.scoped.lock().await;
            drivers.extend(
                scoped
                    .values()
                    .filter(|p| {
                        p.activity_scope
                            .as_ref()
                            .is_some_and(|(owner, profile, aliases)| {
                                owner == client.id()
                                    && client.may_harness(profile)
                                    && aliases.iter().all(|a| client.may_read(a))
                            })
                    })
                    .filter_map(|p| p.driver.peek()),
            );
        }
        let active = drivers
            .iter()
            .map(|driver| driver.active_sessions())
            .collect::<Option<Vec<_>>>()
            .map(|counts| counts.iter().sum::<usize>());
        json!({"activeSessions":active,"loadedRuntimes":drivers.len()})
    }
    pub fn private_homes(&self) -> impl Iterator<Item = &std::path::Path> {
        self.configs.iter().map(|profile| profile.home.as_path())
    }
    pub fn profiles(&self) -> Value {
        let profiles = self
            .configs
            .iter()
            .map(|config| {
                let mut descriptor = self.profiles[&config.id].driver.descriptor();
                if self.profiles[&config.id].archive.is_some() {
                    descriptor["capabilities"]["archive"] = json!(true);
                    descriptor["capabilities"]["unarchive"] = json!(true);
                }
                descriptor["capabilities"]["manageSessions"] = json!(true);
                descriptor["contextId"] = json!(self.profiles[&config.id].context_id);
                if descriptor["capabilities"]["slashCommands"] == true {
                    descriptor["capabilities"]["commandOutputs"] = json!(true);
                }
                descriptor["capabilities"]["sessionDigest"] =
                    json!(descriptor["capabilities"]["history"] == true);
                if !config.aliases.is_empty() {
                    descriptor["aliases"] = json!(config.aliases);
                }
                descriptor
            })
            .collect::<Vec<_>>();
        json!({"epoch":self.epoch,"profiles":profiles})
    }
    pub(crate) fn workspaces(&self, client: &crate::auth::Client) -> Vec<Value> {
        self.configs
            .iter()
            .filter(|profile| client.may_harness(&profile.id))
            .flat_map(|profile| {
                profile.workspaces.iter().map(|workspace| {
                    json!({"profileId":profile.id,"workspaceId":workspace.id,
                        "capabilities":{"sessionCreate":true}})
                })
            })
            .collect()
    }
    fn canonical_args(&self, mut args: Value) -> Result<Value, Error> {
        let id = string(&args, "profileId")?;
        let profile = self
            .configs
            .iter()
            .find(|p| p.id == id || p.aliases.iter().any(|alias| alias == id))
            .ok_or_else(|| Error::not_found("ENOENT"))?;
        args["profileId"] = json!(profile.id);
        args.as_object_mut().ok_or_else(Error::invalid)?.remove("_cellsArchive");
        Ok(args)
    }
    pub async fn authorized_call(
        &self,
        state: &State,
        identity: usize,
        name: &str,
        args: Value,
    ) -> Result<Value, Error> {
        let client = state.auth.try_client(identity)?;
        if name == "harness_profiles" {
            let mut result = self.profiles();
            let channels = state.plugins.enabled("mcp")
                && state
                    .services
                    .get::<crate::projects::ProjectService>()
                    .is_some_and(|service| service.channels_enabled);
            constrain_session_channels(&mut result, channels);
            result["profiles"]
                .as_array_mut()
                .unwrap()
                .retain(|p| p["id"].as_str().is_some_and(|id| client.may_harness(id)));
            return Ok(result);
        }
        if !client.legacy() {
            return Err(Error::forbidden("PROJECT_CONTEXT_REQUIRED"));
        }
        let args = self.canonical_args(args)?;
        if !client.may_harness(string(&args, "profileId")?) {
            return Err(Error::forbidden("EACCES"));
        }
        self.call(name, args).await
    }
    pub async fn call(&self, name: &str, args: Value) -> Result<Value, Error> {
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::unavailable());
        }
        if name == "harness_profiles" {
            return Ok(self.profiles());
        }
        let args = self.canonical_args(args)?;
        let profile = self
            .profiles
            .get(string(&args, "profileId")?)
            .ok_or_else(|| Error::not_found("ENOENT"))?;
        self.profile_call(profile, name, args).await
    }
    async fn profile_call(
        &self,
        profile: &Arc<Profile>,
        name: &str,
        args: Value,
    ) -> Result<Value, Error> {
        if name == "harness_session_digest" {
            let operation_id = super::digest::operation_id();
            let mut read_args = args.clone();
            read_args["requestId"] = json!(operation_id);
            read_args["toolDetail"] = json!("summary");
            read_args["digestProjection"] = json!(true);
            let started = std::time::Instant::now();
            let metadata_only = args["metadataOnly"] == true;
            let result = profile
                .read(
                    if metadata_only {
                        "harness_session_info"
                    } else {
                        "harness_session_read"
                    },
                    read_args,
                )
                .await
                .and_then(|mut history| {
                    if metadata_only {
                        history["turns"] = json!([]);
                        history["nextCursor"] = Value::Null;
                    }
                    super::digest::project(history, &args)
                });
            crate::core::events::emit(
                crate::core::events::Level::Info,
                "harness.digest.result",
                json!({"operation":"harness.session.digest","operationId":operation_id,"stage":"project","result":if result.is_ok(){"success"}else{"failure"},
                    "sessionId":args["sessionId"],"code":result.as_ref().err().map(|e|e.code),"durationMs":started.elapsed().as_millis()}),
            );
            return result;
        }
        let referenced = output_mode(name, &args)?;
        if name == "harness_operation" {
            self.check_epoch(&args)?;
            return profile
                .operation(string(&args, "requestId")?)
                .await
                .map(|value| self.project_receipt(name, value, referenced));
        }
        if name == "harness_command_output" {
            self.check_epoch(&args)?;
            return profile.receipts.output(args, self.epoch.clone()).await;
        }
        if name == "harness_manage_sessions" {
            self.check_epoch(&args)?;
            return profile.manage_sessions(args).await;
        }
        if is_mutation(name) {
            self.check_epoch(&args)?;
            return profile
                .mutate(name, args)
                .await
                .map(|value| self.project_receipt(name, value, referenced));
        }
        profile.read(name, args).await
    }
    fn project_receipt(&self, name: &str, receipt: Value, referenced: bool) -> Value {
        if matches!(name, "harness_operation" | "harness_command") {
            super::command_outputs::project(receipt, &self.epoch, referenced)
        } else {
            super::command_outputs::public_receipt(receipt)
        }
    }
    fn project_context(
        &self,
        state: &Arc<State>,
        identity: usize,
        args: &Value,
    ) -> Result<(crate::projects::model::Project, ProfileConfig, ReceiptScope), Error> {
        let client = state.auth.try_client(identity)?;
        if !client.may_harness(string(args, "profileId")?) {
            return Err(Error::forbidden("EACCES"));
        }
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::unavailable());
        }
        let project = state
            .services
            .require::<crate::projects::ProjectService>()?
            .get(identity, string(args, "projectId")?)?;
        crate::projects::service::authorize(state, identity, &project)?;
        let project = crate::projects::service::effective(state, identity, &project);
        let config = self
            .configs
            .iter()
            .find(|p| p.id == string(args, "profileId").unwrap_or("") && p.projects)
            .ok_or_else(Error::unsupported)?
            .clone();
        let receipts = self
            .receipts
            .scoped(json!(["project", project.owner, project.id, args["profileId"]]).to_string());
        Ok((project, config, receipts))
    }
    fn project_access(
        &self,
        state: &State,
        identity: usize,
        project: &mut crate::projects::model::Project,
        args: &Value,
        mutation: bool,
    ) -> Result<(), Error> {
        if mutation
            && crate::projects::service::mounts(project)
                .iter()
                .any(|m| !state.auth.client(identity).may_execute(&m.alias))
        {
            return Err(Error::forbidden("EACCES"));
        }
        if args["revision"].as_u64() != Some(project.revision) {
            return Err(Error::conflict("PROJECT_REVISION_CHANGED"));
        }
        if args["readOnly"].as_bool() == Some(true) {
            project.access = "ro".into();
            for mount in &mut project.mounts {
                mount.access = "ro".into();
            }
        }
        Ok(())
    }
    async fn project_profile(
        &self,
        state: &Arc<State>,
        identity: usize,
        project: crate::projects::model::Project,
        config: ProfileConfig,
        receipts: ReceiptScope,
        read_only: bool,
        context: Vec<crate::projects::model::Project>,
    ) -> Result<Arc<Profile>, Error> {
        let key = format!(
            "{}:{}:{}:{}:{}",
            project.id,
            project.revision,
            config.id,
            read_only,
            context
                .iter()
                .map(|p| format!("{}@{}", p.id, p.revision))
                .collect::<Vec<_>>()
                .join(",")
        );
        let mut scoped = self.scoped.lock().await;
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::unavailable());
        }
        if !scoped.contains_key(&key) {
            if scoped.len() >= 128 {
                return Err(Error::too_many("PROJECT_HARNESS_LIMIT"));
            }
            let activity_scope = Some((
                project.owner.clone(),
                config.id.clone(),
                project.mounts.iter().map(|m| m.alias.clone()).collect(),
            ));
            let runtime = Arc::new(
                crate::projects::runtime::ProjectRuntime::new(state, identity, project)?
                    .with_context(context),
            );
            scoped.insert(
                key.clone(),
                Arc::new(Profile {
                    activity_scope,
                    archive: open_archive(self.profiles[&config.id].archive.is_some(), &config, json!(["project", runtime.project.owner, runtime.project.id, config.id]))
                        .map_err(|_| Error::unavailable())?,
                    executions: super::execution_state::ExecutionState::open(
                        &config.home,
                        &json!([
                            "project",
                            runtime.project.owner,
                            runtime.project.id,
                            config.id
                        ])
                        .to_string(),
                        &self.epoch,
                    )
                    .map_err(|_| Error::unavailable())?,
                    context_id: self.profiles[&config.id].context_id.clone(),
                    driver: DriverSlot::new(self.plugins.clone(), config, Some(runtime))
                        .map_err(|_| Error::unsupported())?,
                    receipts,
                    mutations: MutationQueues::default(),
                }),
            );
        }
        Ok(scoped[&key].clone())
    }
    pub(crate) async fn admitted_project_turn(
        &self,
        state: &Arc<State>,
        identity: usize,
        args: Value,
    ) -> Result<Option<String>, Error> {
        let args = self.canonical_args(args)?;
        let (mut project, config, receipts) = self.project_context(state, identity, &args)?;
        self.project_access(state, identity, &mut project, &args, false)?;
        let context = crate::projects::context::for_harness(state, identity, &project, &args)?;
        let profile = self
            .project_profile(state, identity, project, config, receipts, false, context)
            .await?;
        profile
            .executions
            .admitted_turn(string(&args, "requestId")?, string(&args, "sessionId")?)
    }
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
    pub(crate) async fn recovery_guard(
        &self,
        state: &Arc<State>,
        identity: usize,
        args: Value,
    ) -> Result<super::mutation_queue::MutationGuard, Error> {
        let args = self.canonical_args(args)?;
        let (mut project, config, receipts) = self.project_context(state, identity, &args)?;
        self.project_access(state, identity, &mut project, &args, true)?;
        let context = crate::projects::context::for_harness(state, identity, &project, &args)?;
        let profile = self
            .project_profile(state, identity, project, config, receipts, false, context)
            .await?;
        profile.mutations.try_recovery(&args)
    }
    pub async fn project_call(
        &self,
        state: &Arc<State>,
        identity: usize,
        name: &str,
        args: Value,
    ) -> Result<Value, Error> {
        let args = self.canonical_args(args)?;
        let (mut project, config, receipts) = self.project_context(state, identity, &args)?;
        if name == "harness_command_output" {
            self.project_access(state, identity, &mut project, &args, false)?;
        }
        if let Some(receipt) = self.retained(name, &args, &receipts).await? {
            return Ok(receipt);
        }
        self.project_access(state, identity, &mut project, &args,
            is_mutation(name) || name == "harness_manage_sessions")?;
        let context = crate::projects::context::for_harness(state, identity, &project, &args)?;
        let profile = self
            .project_profile(
                state,
                identity,
                project,
                config,
                receipts,
                args["readOnly"].as_bool().unwrap_or(false),
                context,
            )
            .await?;
        self.profile_call(&profile, name, args).await
    }
    async fn retained(
        &self,
        name: &str,
        args: &Value,
        receipts: &ReceiptScope,
    ) -> Result<Option<Value>, Error> {
        let referenced = output_mode(name, args)?;
        if name == "harness_operation" {
            self.check_epoch(args)?;
            return self
                .scoped_operation(receipts, args, referenced)
                .await
                .map(Some);
        }
        if name == "harness_command_output" {
            self.check_epoch(args)?;
            return receipts
                .output(args.clone(), self.epoch.clone())
                .await
                .map(Some);
        }
        if is_mutation(name) {
            self.check_epoch(args)?;
            return receipts
                .existing(string(args, "requestId")?, fingerprint(name, args))
                .await
                .map(|value| value.map(|receipt| self.project_receipt(name, receipt, referenced)));
        }
        Ok(None)
    }
    async fn scoped_operation(
        &self,
        receipts: &ReceiptScope,
        args: &Value,
        referenced: bool,
    ) -> Result<Value, Error> {
        let profiles = self
            .scoped
            .lock()
            .await
            .values()
            .filter(|profile| profile.receipts.same_scope(receipts))
            .cloned()
            .collect::<Vec<_>>();
        let drivers = profiles
            .iter()
            .filter_map(|profile| profile.driver.peek())
            .collect();
        let id = string(args, "requestId")?;
        let receipt = reconcile_receipt(receipts, id, drivers).await?;
        for profile in profiles {
            profile.executions.admitted(id, &receipt)?;
        }
        Ok(self.project_receipt("harness_operation", receipt, referenced))
    }

    pub async fn subscribe(
        &self,
        state: &Arc<State>,
        identity: usize,
        args: Value,
    ) -> Result<crate::plugin::common::EventStream, Error> {
        let args = self.canonical_args(args)?;
        let profile = if args.get("projectId").is_some() {
            let (mut project, config, receipts) = self.project_context(state, identity, &args)?;
            self.project_access(state, identity, &mut project, &args, false)?;
            let context = crate::projects::context::for_harness(state, identity, &project, &args)?;
            self.project_profile(
                state,
                identity,
                project,
                config,
                receipts,
                args["readOnly"].as_bool().unwrap_or(false),
                context,
            )
            .await?
        } else {
            let client = state.auth.try_client(identity)?;
            if !client.legacy() || !client.may_harness(string(&args, "profileId")?) {
                return Err(Error::forbidden("EACCES"));
            }
            self.profiles
                .get(string(&args, "profileId")?)
                .ok_or_else(Error::unsupported)?
                .clone()
        };
        let driver = profile.driver.get()?;
        let source = driver.subscribe(args.clone()).await?;
        drop(driver);
        let generation = profile.driver.changes();
        Ok(super::subscription::stream(
            profile, generation, args, source,
        ))
    }
    pub async fn close_project(&self, id: &str) {
        let profiles = {
            let scoped = self.scoped.lock().await;
            let profiles = scoped
                .iter()
                .filter(|(key, _)| key.starts_with(&format!("{id}:")))
                .map(|(key, profile)| (key.clone(), profile.clone()))
                .collect::<Vec<_>>();
            for (_, profile) in &profiles {
                profile.driver.stop();
            }
            profiles
        };
        // Keep fenced entries visible until cleanup ends, without locking other projects.
        futures_util::future::join_all(profiles.iter().map(|(_, p)| p.driver.drain())).await;
        let mut scoped = self.scoped.lock().await;
        for (key, profile) in profiles {
            if scoped
                .get(&key)
                .is_some_and(|current| Arc::ptr_eq(current, &profile))
            {
                scoped.remove(&key);
            }
        }
    }
    fn check_epoch(&self, args: &Value) -> Result<(), Error> {
        if string(args, "epoch")? != self.epoch {
            return Err(Error::conflict("HARNESS_EPOCH_CHANGED"));
        }
        Ok(())
    }
    pub async fn close(&self) {
        self.closed.store(true, Ordering::Release);
        let profiles = {
            let scoped = self.scoped.lock().await;
            let profiles = scoped.values().cloned().collect::<Vec<_>>();
            for profile in &profiles {
                profile.driver.stop();
            }
            profiles
        };
        futures_util::future::join_all(profiles.iter().map(|profile| profile.driver.drain())).await;
        self.scoped.lock().await.clear();
        // Fence every driver before waiting so queued mutations cannot start another child.
        for profile in self.profiles.values() {
            profile.driver.stop();
        }
        for profile in self.profiles.values() {
            profile.driver.drain().await;
        }
    }
}

impl Profile {
    async fn read(&self, name: &str, args: Value) -> Result<Value, Error> {
        let started = std::time::Instant::now();
        let context = super::diagnostics::read_context(name, &args);
        let result = match self.driver.get() {
            Ok(driver) => {
                super::diagnostics::scope(context.clone(), self.read_driver(&*driver, name, args.clone())).await
            }
            Err(error) => Err(error),
        };
        let result = result.and_then(|mut value| {
            self.executions.project(&mut value)?;
            Ok(value)
        });
        super::diagnostics::read_result(&context, &result, &args, started.elapsed());
        result
    }
    async fn read_driver(&self, driver: &dyn super::driver::HarnessDriver, name: &str, args: Value) -> Result<Value, Error> {
        match &self.archive {
            Some(archive) => archive.read(driver, name, args).await,
            None => driver.read(name, args).await,
        }
    }
    async fn manage_sessions(self: &Arc<Self>, mut args: Value) -> Result<Value, Error> {
        use futures_util::{stream, StreamExt};
        if args["readOnly"] == true {
            return Err(Error::forbidden("EACCES"));
        }
        let (name, items) = super::management_batch::parse(&mut args)?;
        let context = super::diagnostics::operation_context("harness_manage_sessions", &args);
        let started = std::time::Instant::now();
        let jobs = stream::iter(items.into_iter().map(|item| {
            let args = args.clone();
            async move { self.manage_item(name, args, item).await }
        }));
        // Native deletes can cascade. Keep a profile's requested deletes in order.
        let count = if name == "harness_delete" { 1 } else { 4 };
        let rows: Vec<_> = jobs.buffered(count).collect().await;
        let result = json!({"items": rows});
        super::diagnostics::operation_result(&context, &json!({"outcome":"completed"}), started.elapsed());
        Ok(result)
    }

    async fn manage_item(self: &Arc<Self>, name: &str, mut args: Value, item: Value) -> Value {
        args["sessionId"] = item["sessionId"].clone();
        args["requestId"] = item["requestId"].clone();
        let result = self.mutate(name, args).await.unwrap_or_else(|error| {
            json!({"requestId":item["requestId"],"outcome":error.outcome.unwrap_or("not-committed"),"code":error.code})
        });
        json!({"sessionId": item["sessionId"], "receipt": result})
    }
    async fn mutate(self: &Arc<Self>, name: &str, args: Value) -> Result<Value, Error> {
        let id = string(&args, "requestId")?.to_owned();
        if !crate::core::ids::is_identifier_within(&id, 128) {
            return Err(Error::invalid());
        }
        let permit = match self.receipts.reserve(&id, fingerprint(name, &args)).await? {
            Reservation::Existing(receipt) => return Ok(receipt),
            Reservation::New(permit) => permit,
        };
        // Execution outlives an HTTP disconnect; queries can confirm a later result.
        let context = super::diagnostics::operation_context(name, &args);
        let work = crate::core::trace::spawn(super::diagnostics::scope(
            context,
            self.clone()
                .execute(name.to_owned(), args, id.clone(), permit),
        ));
        match tokio::time::timeout(std::time::Duration::from_secs(25), work).await {
            Ok(Ok(value)) => Ok(value),
            _ => Ok(json!({"outcome":"unknown","requestId":id})),
        }
    }
    async fn operation(&self, id: &str) -> Result<Value, Error> {
        let receipt =
            reconcile_receipt(&self.receipts, id, self.driver.peek().into_iter().collect()).await?;
        self.executions.admitted(id, &receipt)?;
        Ok(receipt)
    }
    async fn execute(
        self: Arc<Self>,
        name: String,
        args: Value,
        id: String,
        _permit: tokio::sync::OwnedSemaphorePermit,
    ) -> Value {
        let started = std::time::Instant::now();
        let context = super::diagnostics::operation_context(&name, &args);
        super::diagnostics::operation_started(&context);
        let mut dispatched = false;
        // Keep serialization through receipt persistence and the driver's settlement callback.
        let (result, _serial) = self.execute_native(&name, &args, &mut dispatched).await;
        if !dispatched {
            report_preparation_failure(&id, &name, &result, started);
        }
        if name == "harness_fork" && args.get("lastTurnId").is_some() {
            checkpoint_diagnostic(&id, &args, &result, started.elapsed());
        }
        report_command_result(&name, &id, &args, &result, dispatched, started);
        let receipt = self.commit(&id, result, dispatched).await;
        super::diagnostics::operation_result(&context, &receipt, started.elapsed());
        receipt
    }
    async fn commit(&self, id: &str, result: Result<Value, Error>, dispatched: bool) -> Value {
        let mut receipt = receipt(id, result, dispatched);
        if let Err(error) = self.executions.admitted(id, &receipt) {
            crate::core::events::emit(
                crate::core::events::Level::Warn,
                "harness.execution.persist",
                json!({"operation":"harness.execution.persist","operationId":id,"stage":"admission","result":"failure","code":error.code}),
            );
            receipt = json!({"outcome":"unknown","requestId":id,"code":error.code});
        }
        let receipt = self.receipts.finish(id, receipt).await.unwrap_or_else(
            |_| json!({"outcome":"unknown","requestId":id,"code":"HARNESS_RECEIPT_STORAGE"}),
        );
        if let Some(driver) = self.driver.peek() {
            driver.operation_settled(id, &receipt);
        }
        receipt
    }
    async fn execute_native(
        &self,
        name: &str,
        args: &Value,
        dispatched: &mut bool,
    ) -> (Result<Value, Error>, Option<MutationGuard>) {
        let args = execution_args(name, args);
        let (args, serial) = match self.prepare_native(name, &args).await {
            Ok(prepared) => prepared,
            Err(error) => return (Err(error), None),
        };
        let result = self.dispatch(name, &args, dispatched).await;
        (result, serial)
    }
    async fn dispatch(
        &self,
        name: &str,
        args: &Value,
        dispatched: &mut bool,
    ) -> Result<Value, Error> {
        let driver = self.driver.get()?;
        if let Some(archive) = &self.archive {
            if matches!(name, "harness_archive" | "harness_unarchive") {
                return archive.change(&*driver, args, name == "harness_archive", dispatched).await;
            }
        }
        self.executions.begin(name, args)?;
        match driver.execute_checked(name, &args).await {
            super::driver::NativeExecution::NotStarted(error) => Err(error),
            super::driver::NativeExecution::Dispatched(result) => {
                *dispatched = true;
                if result.is_ok() && matches!(name, "harness_resume" | "harness_turn" | "harness_steer" | "harness_command") {
                    if let (Some(archive), Some(id)) = (&self.archive, args["sessionId"].as_str()) {
                        archive.resume(id).await?;
                    }
                }
                if name == "harness_create"
                    && args.get("approvalPolicy").and_then(Value::as_str) == Some(super::approval_policy::ALLOW_SESSION)
                {
                    if let Ok(value) = &result {
                        if let Some(session_id) = value["session"]["id"].as_str() {
                            driver.grant_session_approval(session_id).await?;
                        }
                    }
                }
                result
            }
        }
    }
    async fn prepare_native(
        &self,
        name: &str,
        args: &Value,
    ) -> Result<(Value, Option<MutationGuard>), Error> {
        if name == "harness_create"
            && args.get("approvalPolicy").is_some_and(|value| {
                value.as_str() != Some(super::approval_policy::ALLOW_SESSION)
            })
        {
            return Err(Error::invalid());
        }
        if name == "harness_steer"
            && self.driver.get()?.descriptor()["capabilities"]["steer"] != true
        {
            return Err(Error::unsupported());
        }
        if name == "harness_fork"
            && args.get("lastTurnId").is_some()
            && self.driver.get()?.descriptor()["capabilities"]["checkpointFork"] != true
        {
            return Err(Error::unsupported());
        }
        // Replies and interruption must pass a start/resume waiting on native approval.
        let descriptor = self.command_descriptor(name, args).await?;
        let query = descriptor
            .as_ref()
            .is_some_and(|row| row["execution"] == "query");
        let serial = if matches!(
            name,
            "harness_respond" | "harness_interrupt" | "harness_steer"
        ) || query
        {
            None
        } else {
            let driver = self.driver.get()?;
            let mut resources = driver.mutation_resources(name, args).await?;
            resources.sort();
            resources.dedup();
            let serial = self.mutations.acquire(name, args, &resources).await?;
            if matches!(name, "harness_delete" | "harness_archive") {
                let mut current = driver.mutation_resources(name, args).await?;
                current.sort();
                current.dedup();
                if current != resources {
                    return Err(Error::conflict("HARNESS_MUTATION_SCOPE_CHANGED"));
                }
            }
            Some(serial)
        };
        if name == "harness_delete" && args["emptyOnly"] == true {
            let history=self.driver.get()?.read("harness_session_read",args.clone()).await?;
            if history["turns"].as_array().is_none_or(|rows|!rows.is_empty()) || !history["nextCursor"].is_null()
                || !history["recovery"].is_null() || history["session"]["activeTurnId"].is_string() {
                return Err(Error::conflict("HARNESS_EMPTY_SESSION_UNCONFIRMED"));
            }
        }
        let mut args = args.clone();
        if let Some(descriptor) = descriptor {
            super::commands::verify(&args, &descriptor)?;
            args["expectedCommand"] =
                json!({"id":descriptor["id"],"revision":descriptor["revision"]});
        }
        Ok((args, serial))
    }
    async fn command_descriptor(&self, name: &str, args: &Value) -> Result<Option<Value>, Error> {
        if name != "harness_command" {
            return Ok(None);
        }
        let catalog = self
            .driver
            .get()?
            .read("harness_commands", args.clone())
            .await?;
        catalog["commands"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|row| row["name"] == args["command"])
            .cloned()
            .map(Some)
            .ok_or_else(Error::unsupported)
    }
}

async fn reconcile_receipt(
    receipts: &ReceiptScope,
    id: &str,
    drivers: Vec<Arc<dyn super::driver::HarnessDriver>>,
) -> Result<Value, Error> {
    let mut receipt = receipts.operation(id).await?;
    for driver in drivers {
        if receipt["outcome"] == "unknown" {
            if let Some(result) = driver.reconcile_operation(id).await? {
                receipt = persist_reconciliation(receipts, id, result).await?;
            }
        }
        driver.operation_settled(id, &receipt);
    }
    Ok(receipt)
}

async fn persist_reconciliation(
    receipts: &ReceiptScope,
    id: &str,
    native: Value,
) -> Result<Value, Error> {
    let started = std::time::Instant::now();
    let result = receipts
        .finish(
            id,
            json!({"outcome":"committed","requestId":id,"result":native}),
        )
        .await;
    let confirmed = result
        .as_ref()
        .is_ok_and(|receipt| receipt["outcome"] == "committed");
    crate::core::events::emit(
        if confirmed {
            crate::core::events::Level::Info
        } else {
            crate::core::events::Level::Warn
        },
        "harness.operation.reconcile",
        json!({"operation":"harness.operation.reconcile","operationId":id,"stage":"receipt_persistence",
            "outcome":if confirmed {"confirmed"} else {"unconfirmed"},"durationMs":started.elapsed().as_millis(),
            "code":result.as_ref().err().map(|error| error.code)}),
    );
    result
}

fn checkpoint_diagnostic(
    id: &str,
    args: &Value,
    result: &Result<Value, Error>,
    elapsed: std::time::Duration,
) {
    let verified = result
        .as_ref()
        .is_ok_and(|value| value["checkpoint"]["verified"] == true);
    let code = match result {
        Err(error) => Some(error.code),
        Ok(value) => value["checkpoint"]["code"].as_str().filter(|code| {
            code.len() <= 80
                && code
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
        }),
    };
    let session = args["sessionId"]
        .as_str()
        .filter(|id| crate::core::ids::is_identifier_within(id, 256));
    crate::core::events::emit(
        if verified {
            crate::core::events::Level::Info
        } else {
            crate::core::events::Level::Warn
        },
        "harness.fork.result",
        json!({"operation":"harness.fork","operationId":id,"sessionId":session,
            "stage":"checkpoint","outcome":if verified {"verified"} else if result.is_err() {"rejected"} else {"unconfirmed"},
            "code":code,"durationMs":elapsed.as_millis()}),
    );
}

fn report_command_result(
    name: &str,
    id: &str,
    args: &Value,
    result: &Result<Value, Error>,
    dispatched: bool,
    started: std::time::Instant,
) {
    if name != "harness_command" {
        return;
    }
    let failed = result
        .as_ref()
        .map(|value| value["failed"] == true)
        .unwrap_or(true);
    crate::core::events::emit(
        if failed {
            crate::core::events::Level::Warn
        } else {
            crate::core::events::Level::Info
        },
        "harness.command.result",
        json!({"operation":"harness.command","operationId":id,"sessionId":args["sessionId"],
            "stage":if dispatched {"native"} else {"prepare"},"outcome":if failed {"failed"} else {"accepted"},
            "code":result.as_ref().err().map(|error|error.code),"durationMs":started.elapsed().as_millis()}),
    );
}

fn report_preparation_failure(
    id: &str,
    name: &str,
    result: &Result<Value, Error>,
    started: std::time::Instant,
) {
    if let Err(error) = result {
        crate::core::events::emit(
            crate::core::events::Level::Warn,
            "harness.operation.preparation_failed",
            json!({"operation":name,"operationId":id,"stage":"prepare","outcome":"not-committed",
                "code":error.code,"executionStarted":false,"durationMs":started.elapsed().as_millis()}),
        );
    }
}

fn receipt(id: &str, result: Result<Value, Error>, dispatched: bool) -> Value {
    match result {
        Ok(result) => json!({"outcome":"committed","requestId":id,"result":result}),
        // Read-only discovery and admission can fail with the same transport code
        // as a lost write response. Only a dispatched execution can be unknown.
        Err(error) if !dispatched => json!({"outcome":"not-committed","requestId":id,
            "code":error.code,"stage":"prepare","executionStarted":false}),
        Err(error) => {
            json!({"outcome":if error.code == "ETIMEDOUT" || error.code == "EIO" {"unknown"} else {"not-committed"},
                "requestId":id,"code":error.code})
        }
    }
}
fn fingerprint(name: &str, args: &Value) -> String {
    format!(
        "{:x}",
        Sha256::digest(
            json!([name, execution_args(name, args)])
                .to_string()
                .as_bytes()
        )
    )
}
fn open_archive(enabled: bool, config: &ProfileConfig, scope: Value) -> Result<Option<Archive>, String> {
    enabled
        .then(|| Archive::open(&config.home, scope.to_string()).map_err(|_| "Harness archive storage unavailable".into()))
        .transpose()
}

fn execution_args(name: &str, args: &Value) -> Value {
    let mut value = args.clone();
    if name == "harness_command" {
        if let Some(object) = value.as_object_mut() {
            object.remove("outputMode");
        }
    }
    value
}
fn output_mode(name: &str, args: &Value) -> Result<bool, Error> {
    let started = std::time::Instant::now();
    let result = if matches!(name, "harness_command" | "harness_operation") {
        super::command_outputs::reference_requested(args)
    } else {
        Ok(false)
    };
    if let Err(error) = result {
        let id = args["requestId"]
            .as_str()
            .filter(|id| crate::core::ids::is_identifier_within(id, 128));
        crate::core::events::emit(
            crate::core::events::Level::Warn,
            "harness.command.output_mode",
            json!({"operation":"harness.command.output_mode","operationId":id,"stage":"request-validation",
                "outcome":"failure","code":error.code,"durationMs":started.elapsed().as_millis()}),
        );
    }
    result
}

pub(super) fn string<'a>(value: &'a Value, key: &str) -> Result<&'a str, Error> {
    value[key]
        .as_str()
        .filter(|s| !s.is_empty() && s.len() <= 128 * 1024)
        .ok_or_else(Error::invalid)
}

fn is_mutation(name: &str) -> bool {
    matches!(
        name,
        "harness_create"
            | "harness_resume"
            | "harness_fork"
            | "harness_rename"
            | "harness_archive"
            | "harness_unarchive"
            | "harness_delete"
            | "harness_steer"
            | "harness_turn"
            | "harness_command"
            | "harness_interrupt"
            | "harness_respond"
    )
}

/// Driver support is intersected with node availability without starting a project runtime.
fn constrain_session_channels(result: &mut Value, available: bool) {
    if let Some(profiles) = result["profiles"].as_array_mut() {
        for profile in profiles {
            if profile["capabilities"]["sessionChannels"] == true {
                profile["capabilities"]["sessionChannels"] = json!(available);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn configured_codex_channels_do_not_require_an_active_project_runtime() {
        let home = tempfile::tempdir().unwrap();
        let config = serde_json::from_value(
            serde_json::json!({"id":"codex","kind":"codex","home":home.path(),"projects":true}),
        )
        .unwrap();
        let harness = super::Harnesses::new(vec![config], "epoch".into()).unwrap();
        assert_eq!(
            harness.profiles()["profiles"][0]["capabilities"]["sessionChannels"],
            true
        );
    }
    #[test]
    fn channel_availability_never_grants_support_to_an_unsupported_driver() {
        let mut profiles = serde_json::json!({"profiles":[{"capabilities":{"sessionChannels":true}},{"capabilities":{}},{"capabilities":{"sessionChannels":false}}]});
        super::constrain_session_channels(&mut profiles, false);
        assert_eq!(
            profiles["profiles"][0]["capabilities"]["sessionChannels"],
            false
        );
        super::constrain_session_channels(&mut profiles, true);
        assert_eq!(
            profiles["profiles"][2]["capabilities"]["sessionChannels"],
            false
        );
        assert!(profiles["profiles"][1]["capabilities"]
            .get("sessionChannels")
            .is_none());
    }

    use super::*;
    use crate::harness::driver::HarnessDriver;
    use futures_util::future::BoxFuture;
    use tokio::sync::Notify;

    #[test]
    fn output_mode_changes_only_command_presentation_not_other_mutation_identities() {
        let original = json!({"requestId":"same","sessionId":"native","command":"compact"});
        let mut referenced = original.clone();
        referenced["outputMode"] = json!("reference");
        assert_eq!(
            fingerprint("harness_command", &original),
            fingerprint("harness_command", &referenced)
        );
        assert_ne!(
            fingerprint("harness_turn", &original),
            fingerprint("harness_turn", &referenced)
        );
        assert_eq!(execution_args("harness_command", &referenced), original);
        for mode in [Value::Null, json!("raw"), json!("invalid"), json!(false)] {
            let mut invalid = original.clone();
            invalid["outputMode"] = mode;
            assert!(output_mode("harness_command", &invalid).is_err());
            assert!(output_mode("harness_operation", &invalid).is_err());
        }
    }

    struct SlowDrain {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }
    impl HarnessDriver for SlowDrain {
        fn descriptor(&self) -> Value {
            json!({})
        }
        fn read<'a>(&'a self, _: &'a str, _: Value) -> BoxFuture<'a, Result<Value, Error>> {
            Box::pin(async { Ok(json!({})) })
        }
        fn execute<'a>(&'a self, _: &'a str, _: &'a Value) -> BoxFuture<'a, Result<Value, Error>> {
            Box::pin(async { Ok(json!({})) })
        }
        fn stop(&self) {}
        fn drain(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {
                self.entered.notify_one();
                self.release.notified().await;
            })
        }
    }

    #[tokio::test]
    async fn node_activity_hides_other_principals_and_revoked_exports() {
        let storage = tempfile::tempdir().unwrap();
        let harness = Harnesses::new(Vec::new(), "epoch".into()).unwrap();
        harness.scoped.lock().await.insert(
            "private".into(),
            Arc::new(Profile {
                driver: DriverSlot::testing(Box::new(SlowDrain {
                    entered: Arc::new(Notify::new()),
                    release: Arc::new(Notify::new()),
                })),
                executions: super::super::execution_state::ExecutionState::open(
                    storage.path(),
                    "private",
                    "test",
                )
                .unwrap(),
                context_id: "private".into(),
                receipts: harness.receipts.scoped("private".into()),
                mutations: MutationQueues::default(),
                activity_scope: Some(("alice".into(), "codex".into(), vec!["docs".into()])),
            }),
        );
        let client = |owner: &str, grants: Vec<String>| {
            crate::auth::Client::new("fixture".into(), None, grants, vec![]).scoped(
                owner.into(),
                vec![],
                vec!["codex".into()],
            )
        };
        let visible = harness
            .node_activity(&client("alice", vec!["docs".into()]))
            .await;
        assert_eq!(visible["loadedRuntimes"], 1);
        assert!(visible["activeSessions"].is_null());
        assert_eq!(
            harness
                .node_activity(&client("bob", vec!["docs".into()]))
                .await["loadedRuntimes"],
            0
        );
        assert_eq!(
            harness.node_activity(&client("alice", vec![])).await["loadedRuntimes"],
            0
        );
    }

    #[tokio::test]
    async fn draining_a_project_does_not_hold_the_registry_lock() {
        let storage = tempfile::tempdir().unwrap();
        let harness = Arc::new(Harnesses::new(Vec::new(), "epoch".into()).unwrap());
        let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        harness.scoped.lock().await.insert(
            "slow:1:codex:false".into(),
            Arc::new(Profile {
                driver: DriverSlot::testing(Box::new(SlowDrain {
                    entered: entered.clone(),
                    release: release.clone(),
                })),
                context_id: "test-context".into(),
                executions: super::super::execution_state::ExecutionState::open(
                    storage.path(),
                    "slow",
                    "test",
                )
                .unwrap(),
                activity_scope: None,
                receipts: harness.receipts.scoped("slow-test".into()),
                mutations: MutationQueues::default(),
            }),
        );
        let closing = harness.clone();
        let work = tokio::spawn(async move {
            closing.close_project("slow").await;
        });
        entered.notified().await;
        let available =
            tokio::time::timeout(std::time::Duration::from_secs(1), harness.scoped.lock()).await;
        // Release cleanup before asserting so a regression cannot strand the test task.
        release.notify_one();
        let registry = available.expect("unrelated project requests must not wait for shutdown");
        assert!(registry.contains_key("slow:1:codex:false"));
        drop(registry);
        work.await.unwrap();
        assert!(harness.scoped.lock().await.is_empty());
    }
}
