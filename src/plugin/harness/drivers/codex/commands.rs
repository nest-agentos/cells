use super::super::{approval_policy::{self, Driver}, commands as descriptors};
use super::*;
use sha2::{Digest, Sha256};

fn skill_descriptor(skill: &Value, skills: &[Value]) -> Value {
    let name = skill["name"].as_str().unwrap();
    let identity = format!(
        "{:x}",
        Sha256::digest(skill["path"].as_str().unwrap().as_bytes())
    );
    let duplicate = skills
        .iter()
        .filter(|row| row["name"] == name)
        .take(2)
        .count()
        > 1;
    let command = if duplicate || name.len() > 122 {
        format!(
            "skill:{}:{}",
            name.chars().take(96).collect::<String>(),
            &identity[..16]
        )
    } else {
        format!("skill:{name}")
    };
    json!({"name":command,"id":identity,"description":skill["description"].as_str().unwrap_or(""),"kind":"prompt","argumentHint":"[instructions]"})
}

fn base_commands() -> Vec<Value> {
    vec![
        json!({"name":"compact","description":"Compact this conversation's context","argumentHint":"","kind":"action"}),
        json!({"name":"review","description":"Review working changes or the supplied instructions","argumentHint":"[instructions]","kind":"action"}),
        descriptors::query(
            "models",
            "Read available models and this session's selection",
        ),
        descriptors::query("mcp", "Read MCP server connection status"),
        descriptors::query("skills", "Read available skills"),
        descriptors::query("permissions", "Read this session's approval state"),
        approval_policy::reset_command(),
        descriptors::query("goal:status", "Read this session's Codex goal"),
        json!({"name":"goal","description":"Manage this session's Codex goal","argumentHint":"[objective | edit <objective> | pause | resume | clear]","kind":"action"}),
    ]
}

impl Codex {
    pub(super) async fn query(&self, bridge: &Bridge, args: &Value) -> Result<Value, Error> {
        let catalog = json!({"commands":descriptors::with_status(json!(base_commands()))});
        let name = descriptors::verify_query(args, &catalog)?;
        self.query_command(bridge, args, name)
            .await?
            .ok_or_else(Error::unsupported)
    }
    pub(super) async fn commands(&self, bridge: &Bridge, args: &Value) -> Result<Value, Error> {
        let mut rows = base_commands();
        if let Some(tool) = self.runtime.as_deref().and_then(crate::projects::verification::descriptor) {
            rows.push(tool);
        }
        match self.skills(bridge, args).await {
            Ok(skills) => rows.extend(skills.iter().map(|skill| skill_descriptor(skill, &skills))),
            Err(error) if error.code == "ECAPABILITY" => (),
            Err(error) => return Err(error),
        }
        Ok(json!({"commands":descriptors::with_status(json!(rows))}))
    }
    async fn skills(&self, bridge: &Bridge, args: &Value) -> Result<Vec<Value>, Error> {
        let cwd = if let Some(id) = args["sessionId"].as_str() {
            self.summary(bridge, id).await?["cwd"].clone()
        } else {
            json!(
                self.config
                    .workspaces
                    .first()
                    .ok_or_else(Error::unsupported)?
                    .path
            )
        };
        let result = bridge
            .call("skills/list", json!({"cwds":[cwd],"forceReload":true}))
            .await?;
        let groups = result["data"].as_array().ok_or_else(Error::unsupported)?;
        Ok(groups
            .iter()
            .flat_map(|group| group["skills"].as_array().into_iter().flatten())
            .filter(|skill| {
                skill["enabled"] != false
                    && skill["path"].is_string()
                    && skill["name"].as_str().is_some_and(descriptors::valid_name)
            })
            .take(240)
            .cloned()
            .collect())
    }
    async fn query_command(
        &self,
        bridge: &Bridge,
        args: &Value,
        name: &str,
    ) -> Result<Option<Value>, Error> {
        let value = match name {
            "status" | "session:status" => {
                let thread = self.summary(bridge, string(args, "sessionId")?).await?;
                let mut session = self.session(&thread);
                session["modelSelection"] = self
                    .selections
                    .lock()
                    .await
                    .get(string(args, "sessionId")?)
                    .cloned()
                    .unwrap_or(Value::Null);
                return descriptors::status(args, &session).map(Some);
            }
            "permissions" => {
                let id = string(args, "sessionId")?;
                let thread = self.summary(bridge, id).await?;
                let owned = self.session(&thread)["owned"] == true;
                let mut status = approval_policy::status(&bridge.events.lock().unwrap(), Driver::Codex, id);
                status["scope"] = json!(if owned {"controlled"} else {"external"});
                status["reset"] = json!("/permissions:reset");
                status
            }
            "goal:status" => self.read_goal(bridge, args).await?,
            "models" => self.models(bridge, args).await?,
            "skills" => json!(self
                .skills(bridge, args)
                .await?
                .iter()
                .map(|skill| json!({"name":skill["name"],"description":skill["description"]}))
                .collect::<Vec<_>>()),
            "mcp" => self.mcp_status(bridge).await?,
            _ => return Ok(None),
        };
        descriptors::result(args, value).map(Some)
    }
    async fn mcp_status(&self, bridge: &Bridge) -> Result<Value, Error> {
        let result = bridge
            .call("mcpServerStatus/list", json!({"limit":100}))
            .await?;
        let rows = result["data"].as_array().ok_or_else(Error::unsupported)?;
        Ok(json!(rows.iter().map(|row| json!({"name":row["name"],"authStatus":row["authStatus"],"toolCount":row["tools"].as_object().map(|tools|tools.len())})).collect::<Vec<_>>()))
    }
    pub(super) async fn command(&self, bridge: &Bridge, args: &Value) -> Result<Value, Error> {
        let name = string(args, "command")?;
        let catalog = self.commands(bridge, args).await?;
        let descriptor = catalog["commands"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["name"] == name)
            .ok_or_else(Error::unsupported)?;
        descriptors::verify(args, descriptor)?;
        if let Some(result) = self.query_command(bridge, args, name).await? {
            return Ok(result);
        }
        if name == "goal" {
            return self.goal(bridge, args).await;
        }
        let id = string(args, "sessionId")?;
        self.require_owned(id).await?;
        if name == "permissions:reset" {
            return approval_policy::reset(&mut bridge.events.lock().unwrap(), id, args);
        }
        if self.summary(bridge, id).await?["status"]["type"] == "active" {
            return Err(Error::busy());
        }
        let input = descriptors::arguments(args)?;
        if name.starts_with("skill:") {
            return self.skill(bridge, args, name, input).await;
        }
        if args.get("selection").is_some() {
            return Err(Error::unsupported());
        }
        match name {
            crate::projects::verification::COMMAND => {
                let runtime = self.runtime.as_deref().ok_or_else(Error::unsupported)?;
                let tool = descriptor["id"].as_str().ok_or_else(Error::invalid)?;
                crate::projects::verification::execute(runtime, string(args, "requestId")?, tool, input).await
            }
            "compact" if input.trim().is_empty() => self.compact(bridge, args).await,
            "review" => self.review(bridge, args, input).await,
            _ => Err(Error::unsupported()),
        }
    }
    async fn read_goal(&self, bridge: &Bridge, args: &Value) -> Result<Value, Error> {
        let id = string(args, "sessionId")?;
        self.summary(bridge, id).await?;
        bridge.call("thread/goal/get", json!({"threadId":id})).await
    }

    async fn goal(&self, bridge: &Bridge, args: &Value) -> Result<Value, Error> {
        let id = string(args, "sessionId")?;
        let input = descriptors::arguments(args)?.trim();
        if args.get("selection").is_some() {
            return Err(Error::invalid());
        }
        if input.is_empty() {
            return descriptors::result(args, self.read_goal(bridge, args).await?);
        }
        self.require_owned(id).await?;
        let (method, params) = goal_mutation(id, input)?;
        if self.runtime.is_some() && method == "thread/goal/set" && params["status"] != "paused" {
            return Err(Error::conflict("HARNESS_PROJECT_GOAL_CONTINUATION_UNAVAILABLE"));
        }
        let result = bridge.call(method, params).await?;
        let mut output_args = args.clone();
        output_args.as_object_mut().unwrap().remove("arguments");
        descriptors::result(&output_args, result)
    }

    async fn compact(&self, bridge: &Bridge, args: &Value) -> Result<Value, Error> {
        let id = string(args, "sessionId")?;
        let operation = string(args, "requestId")?;
        if let Some(runtime) = &self.runtime {
            runtime.begin(id, operation).await?;
        }
        if let Err(error) = bridge
            .events
            .lock()
            .unwrap()
            .register_command(id, operation)
        {
            if let Some(runtime) = &self.runtime {
                runtime.reject(id, operation);
            }
            return Err(error);
        }
        match bridge
            .persistent_call("thread/compact/start", json!({"threadId":id}))
            .await
        {
            Ok(_) => Ok(json!({"commandId":operation,"status":"running"})),
            Err(error) => {
                if let Some(runtime) = &self.runtime {
                    runtime.submission_failed(id, operation, &error);
                }
                if !matches!(error.code, "EIO" | "ETIMEDOUT") {
                    bridge.events.lock().unwrap().forget_command(id, operation);
                }
                Err(error)
            }
        }
    }
    async fn skill(
        &self,
        bridge: &Bridge,
        args: &Value,
        name: &str,
        input: &str,
    ) -> Result<Value, Error> {
        let skills = self.skills(bridge, args).await?;
        let skill = skills
            .iter()
            .find(|skill| skill_descriptor(skill, &skills)["name"] == name)
            .ok_or_else(Error::unsupported)?;
        let descriptor = descriptors::normalize(&json!([skill_descriptor(skill, &skills)]));
        descriptors::verify(args, &descriptor[0])?;
        self.start_input(bridge,args,json!([{"type":"skill","name":skill["name"],"path":skill["path"]},{"type":"text","text":input}])).await
    }
    async fn review(&self, bridge: &Bridge, args: &Value, input: &str) -> Result<Value, Error> {
        let id = string(args, "sessionId")?;
        let operation = string(args, "requestId")?;
        if let Some(runtime) = &self.runtime {
            runtime.begin(id, operation).await?;
        }
        let target = if input.trim().is_empty() {
            json!({"type":"uncommittedChanges"})
        } else {
            json!({"type":"custom","instructions":input})
        };
        let result = bridge
            .persistent_call(
                "review/start",
                json!({"threadId":id,"delivery":"inline","target":target}),
            )
            .await;
        if let (Err(error), Some(runtime)) = (&result, &self.runtime) {
            runtime.submission_failed(id, operation, error);
        }
        let result = result?;
        let turn = string(&result["turn"], "id").map_err(|_| Error::internal())?;
        if let Some(runtime) = &self.runtime {
            runtime.bind_turn(id, operation, turn);
        }
        Ok(json!({"turnId":turn}))
    }
}

fn goal_mutation(id: &str, input: &str) -> Result<(&'static str, Value), Error> {
    let mut params = json!({"threadId":id,"origin":"user"});
    match input.to_ascii_lowercase().as_str() {
        "clear" => return Ok(("thread/goal/clear", params)),
        "pause" => params["status"] = json!("paused"),
        "resume" => params["status"] = json!("active"),
        "edit" => return Err(Error::invalid()),
        _ => {
            if let Some(objective) = input.strip_prefix("edit ") {
                params["objective"] = json!(objective.trim());
            } else {
                params["objective"] = json!(input);
                params["status"] = json!("active");
            }
        }
    }
    Ok(("thread/goal/set", params))
}
