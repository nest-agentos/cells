//! Translate the scoped Cells MCP endpoint into an invocation-private agy home.
use super::{json, process::failure, Error, ProfileConfig, ProjectRuntime, Value};
use crate::harness::{config::AGY_DATA_DIRECTORY, session_channel};
use std::{
    fs,
    io::Write,
    os::unix::fs::{symlink, OpenOptionsExt},
    path::Path,
};
use tempfile::TempDir;

pub(super) struct ChannelHome {
    directory: TempDir,
    pub settings: Value,
}

impl ChannelHome {
    pub fn path(&self) -> &Path {
        self.directory.path()
    }

    pub fn close(self) -> Result<(), Error> {
        self.directory
            .close()
            .map_err(|_| failure("AGY_CHANNEL_CLEANUP_FAILED"))
    }

    pub fn prepare(
        config: &ProfileConfig,
        runtime: &ProjectRuntime,
        cwd: &str,
        session: &str,
    ) -> Result<Option<Self>, Error> {
        let started = std::time::Instant::now();
        let result = (|| {
            let scoped = session_channel::configuration(runtime, cwd, session)?;
            let servers = session_channel::http_servers(scoped.as_ref());
            servers
                .get("cells_session")
                .map(|server| Self::create(config, server))
                .transpose()
        })();
        let success = result.is_ok();
        crate::core::events::emit(
            if success {
                crate::core::events::Level::Info
            } else {
                crate::core::events::Level::Warn
            },
            "channel.native.configure",
            json!({"operation":"channel.configure","operationId":session,"harness":"agy",
                "stage":"mcp.configure","result":if success {"success"} else {"failure"},
                "configured":result.as_ref().is_ok_and(Option::is_some),
                "code":result.as_ref().err().map(|error|error.code),
                "elapsedMs":started.elapsed().as_millis()}),
        );
        result
    }

    fn create(config: &ProfileConfig, server: &Value) -> Result<Self, Error> {
        let directory = tempfile::Builder::new()
            .prefix("channel-")
            .tempdir_in(&config.home)
            .map_err(|_| failure("AGY_CHANNEL_HOME_FAILED"))?;
        let gemini = directory.path().join(".gemini");
        fs::create_dir_all(gemini.join("config"))
            .map_err(|_| failure("AGY_CHANNEL_HOME_FAILED"))?;
        symlink(
            config.agy_home().join(AGY_DATA_DIRECTORY),
            directory.path().join(AGY_DATA_DIRECTORY),
        )
        .map_err(|_| failure("AGY_CHANNEL_HOME_FAILED"))?;
        let tools: Vec<String> = crate::projects::channel::definitions()
            .into_iter()
            .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
            .collect();
        let mcp = json!({"mcpServers":{"cells_session":{
            "serverUrl":server["url"],"headers":server["headers"],"timeoutSeconds":20,
            "enabledTools":tools,"tools":tools.iter().map(|name| (name.clone(), json!({"eager":true}))).collect::<serde_json::Map<_,_>>()
        }}});
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(gemini.join("config/mcp_config.json"))
            .and_then(|mut file| file.write_all(mcp.to_string().as_bytes()))
            .map_err(|_| failure("AGY_CHANNEL_HOME_FAILED"))?;
        let settings = json!({"agentMode":"","allowNonWorkspaceAccess":false,
            "permissions":{"allow":tools.iter().map(|tool|format!("mcp(cells_session/{tool})")).collect::<Vec<_>>()}});
        Ok(Self {
            directory,
            settings,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn creates_private_session_home_without_overwriting_shared_settings() {
        let root = tempfile::tempdir().unwrap();
        let state = root.path().join("native");
        let home = root.path().join("private");
        fs::create_dir_all(state.join(AGY_DATA_DIRECTORY)).unwrap();
        fs::create_dir(&home).unwrap();
        let config: ProfileConfig = toml::from_str(&format!(
            "id='agy'\nkind='agy'\ncommand='/bin/false'\nhome={home:?}\nagy_home={state:?}"
        ))
        .unwrap();
        let native_config = state.join(".gemini/config");
        fs::create_dir(&native_config).unwrap();
        fs::write(native_config.join("mcp_config.json"), "{}").unwrap();
        let first = ChannelHome::create(
            &config,
            &json!({"url":"http://localhost/channel",
            "headers":{"Authorization":"Bearer fixture"}}),
        )
        .unwrap();
        let second = ChannelHome::create(
            &config,
            &json!({"url":"http://localhost/channel",
            "headers":{"Authorization":"Bearer other"}}),
        )
        .unwrap();
        assert_ne!(first.path(), second.path());
        let temp_path = first.path().to_owned();
        let path = temp_path.join(".gemini/config/mcp_config.json");
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let settings: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        assert_eq!(
            settings["mcpServers"]["cells_session"]["enabledTools"]
                .as_array()
                .unwrap()
                .len(),
            5
        );
        assert!(!first.settings.to_string().contains("fixture"));
        assert_eq!(
            fs::read_link(temp_path.join(AGY_DATA_DIRECTORY)).unwrap(),
            state.join(AGY_DATA_DIRECTORY)
        );
        assert_eq!(
            fs::read_to_string(native_config.join("mcp_config.json")).unwrap(),
            "{}"
        );
        drop(first);
        assert!(!temp_path.exists());
        assert!(second.path().exists());
    }
}
