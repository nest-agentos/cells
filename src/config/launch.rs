//! Configuration file discovery and parsing.
//!
//! An explicit path always wins. Otherwise the working directory and the
//! executable's directory are searched, in that order, for `config.toml`.

use crate::config::model::Config;
use std::path::{Path, PathBuf};

const DEFAULT_NAME: &str = "config.toml";

pub fn resolve(explicit: Option<&str>) -> Result<PathBuf, String> {
    if let Some(path) = explicit {
        return Ok(PathBuf::from(path));
    }
    let directories = search_directories()?;
    find_config(&directories).ok_or_else(|| missing(&directories))
}

pub fn load(path: &Path) -> Result<Config, Box<dyn std::error::Error>> {
    let text = std::fs::read_to_string(path)
        .map_err(|error| format!("Cannot read {}: {error}", path.display()))?;
    Ok(toml::from_str(&text)?)
}

pub fn check_policy(path: &Path) -> Result<(), Box<dyn std::error::Error>> {
    check_deployment_policy(&load(path).map_err(|_| "CELLS_CONFIG_INVALID")?)?;
    Ok(())
}

pub fn check_deployment_policy(config: &Config) -> Result<(), String> {
    super::inspect::policy(config).map(|_| ())
}

fn search_directories() -> Result<Vec<PathBuf>, String> {
    let working =
        std::env::current_dir().map_err(|_| "Cannot resolve the working directory".to_owned())?;
    let mut directories = vec![working];
    if let Some(directory) = std::env::current_exe()
        .ok()
        .and_then(|path| path.parent().map(Path::to_path_buf))
    {
        if !directories.contains(&directory) {
            directories.push(directory);
        }
    }
    Ok(directories)
}

fn find_config(directories: &[PathBuf]) -> Option<PathBuf> {
    directories
        .iter()
        .map(|directory| directory.join(DEFAULT_NAME))
        .find(|candidate| candidate.is_file())
}

fn missing(directories: &[PathBuf]) -> String {
    let searched: Vec<String> = directories
        .iter()
        .map(|directory| directory.join(DEFAULT_NAME).display().to_string())
        .collect();
    format!("No config file found; searched {}", searched.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_path_wins() {
        assert_eq!(
            resolve(Some("custom.toml")).unwrap(),
            PathBuf::from("custom.toml")
        );
    }

    #[test]
    fn first_directory_with_a_config_wins() {
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        std::fs::write(second.path().join(DEFAULT_NAME), "").unwrap();
        let directories = vec![first.path().to_path_buf(), second.path().to_path_buf()];
        assert_eq!(
            find_config(&directories),
            Some(second.path().join(DEFAULT_NAME))
        );
        std::fs::write(first.path().join(DEFAULT_NAME), "").unwrap();
        assert_eq!(
            find_config(&directories),
            Some(first.path().join(DEFAULT_NAME))
        );
    }

    #[test]
    fn loads_toml_config_and_builds_state() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("docs");
        std::fs::create_dir(&root).unwrap();
        let path = directory.path().join(DEFAULT_NAME);
        std::fs::write(
            &path,
            format!(
                "listen = \"127.0.0.1:0\"\nusername = \"li\"\npassword = \"password-at-least-8-bytes\"\n[[exports]]\npath = \"{}\"\n",
                root.display()
            ),
        )
        .unwrap();
        let config = load(&path).unwrap();
        assert!(crate::app::State::from_config(&config).is_ok());
    }

    #[test]
    fn rejects_invalid_toml() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join(DEFAULT_NAME);
        std::fs::write(&path, "listen = [unterminated").unwrap();
        assert!(load(&path).is_err());
    }

    #[test]
    fn checks_shared_agy_policy_without_creating_cells_state() {
        let directory = tempfile::tempdir().unwrap();
        let home = directory.path().join("user");
        let state = home.join(".cells-agy");
        let native = home.join(".gemini/antigravity-cli");
        let project = home.join("projects");
        for dir in [&state, &native, &project] {
            std::fs::create_dir_all(dir).unwrap();
        }
        let config_path = directory.path().join(DEFAULT_NAME);
        let config = |private: &Path, exported: &Path| {
            format!(
            "listen='127.0.0.1:0'\nserver_id='agy-policy-test'\n[[principals]]\nid='owner'\ntoken='fixture-token-0123456789abcdef'\n\
            [[exports]]\nalias='source'\npath={exported:?}\naccess='ro'\n\
            [[harnesses]]\nid='agy'\nkind='agy'\ncommand='/bin/false'\nprincipal_id='owner'\nprojects=true\n\
            home={private:?}\nagy_home={home:?}\n"
        )
        };
        std::fs::write(&config_path, config(&state, &project)).unwrap();
        check_policy(&config_path).unwrap();
        assert!(!state.join(".cells").exists());
        std::fs::write(&config_path, config(&home, &project)).unwrap();
        assert!(check_policy(&config_path)
            .unwrap_err()
            .to_string()
            .contains("Harness homes"));
        std::fs::write(&config_path, config(&state, &native)).unwrap();
        assert!(check_policy(&config_path)
            .unwrap_err()
            .to_string()
            .contains("agy data"));
    }
}
