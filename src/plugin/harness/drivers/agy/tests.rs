use super::*;
use std::{os::unix::fs::PermissionsExt, path::Path, time::Duration};

const PEER: &str = r#"#!/bin/sh
set -eu
conversation=12345678-1234-4234-8234-123456789abc
IFS= read -r frame
case "$frame" in
    *"unauthenticated"*) echo 'authentication required' >&2; exit 1 ;;
    *"second"*) case " $* " in *" --conversation $conversation "*) ;; *) exit 2 ;; esac ;;
esac
printf '{"event":"init","conversation_id":"%s"}\n' "$conversation"
printf '{"event":"step_update","step_update":{"conversation_id":"%s","step_type":"user_input","state":"DONE"}}\n' "$conversation"
case "$frame" in *"long-turn"*) sleep 60 ;; esac
printf '{"event":"step_update","step_update":{"conversation_id":"%s","step_type":"agent_response","text_delta":"hel"}}\n' "$conversation"
printf '{"event":"result","result":{"conversation_id":"%s","status":"SUCCESS","response":"hello"}}\n' "$conversation"
IFS= read -r unused || exit 0
"#;

fn profile(root: &Path) -> ProfileConfig {
    let executable = root.join("agy-fixture");
    std::fs::write(&executable, PEER).unwrap();
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
    let source = format!(
        "id='agy'\nkind='agy'\ncommand={executable:?}\nhome={root:?}\n[[workspaces]]\nid='project'\npath={root:?}"
    );
    toml::from_str(&source).unwrap()
}

fn driver(root: &Path) -> Box<dyn HarnessDriver> {
    crate::harness::HarnessPlugins::default()
        .create(profile(root), None)
        .unwrap()
}

#[test]
fn agy_profile_discovers_without_claiming_slash_command_outputs() {
    let home = tempfile::tempdir().unwrap();
    let service = crate::harness::Harnesses::new(vec![profile(home.path())], "fixture".into())
        .unwrap();
    let descriptor = &service.profiles()["profiles"][0];
    assert_eq!(descriptor["kind"], "agy");
    assert_eq!(descriptor["capabilities"]["create"], true);
    assert!(descriptor["capabilities"]["commandOutputs"].is_null());
}

async fn settled(driver: &dyn HarnessDriver, id: &Value, turn: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let result = driver
                .read("harness_session_read", json!({"sessionId":id}))
                .await
                .unwrap();
            if result["session"]["lastTurnId"] == turn {
                return result;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn agy_profile_streams_resumes_and_interrupts() {
    let home = tempfile::tempdir().unwrap();
    let driver = driver(home.path());
    assert_eq!(driver.descriptor()["kind"], "agy");
    let args = json!({"workspaceId":"project","requestId":"create"});
    let session = driver.execute("harness_create", &args).await.unwrap();
    let id = &session["session"]["id"];
    assert_eq!(
        driver.execute("harness_create", &args).await.unwrap()["session"]["id"],
        *id
    );
    for turn in ["first", "second"] {
        let args = json!({"sessionId":id,"requestId":turn,"prompt":turn});
        assert_eq!(
            driver.execute("harness_turn", &args).await.unwrap()["turnId"],
            turn
        );
        let history = settled(driver.as_ref(), id, turn).await;
        assert_eq!(history["session"]["lastTurnResult"], "completed");
        assert_eq!(
            history["turns"].as_array().unwrap().last().unwrap()["items"][1]["text"],
            "hello"
        );
    }
    let args = json!({"sessionId":id,"requestId":"long-turn","prompt":"long-turn"});
    driver.execute("harness_turn", &args).await.unwrap();
    driver
        .execute(
            "harness_interrupt",
            &json!({"sessionId":id,"turnId":"long-turn"}),
        )
        .await
        .unwrap();
    assert_eq!(
        settled(driver.as_ref(), id, "long-turn").await["session"]["lastTurnResult"],
        "cancelled"
    );
    driver.drain().await;
}

#[tokio::test]
async fn agy_missing_auth_is_not_native_acceptance() {
    let home = tempfile::tempdir().unwrap();
    let driver = driver(home.path());
    let session = driver
        .execute(
            "harness_create",
            &json!({"workspaceId":"project","requestId":"create"}),
        )
        .await
        .unwrap();
    let args =
        json!({"sessionId":session["session"]["id"],"requestId":"auth","prompt":"unauthenticated"});
    match driver.execute_checked("harness_turn", &args).await {
        NativeExecution::Dispatched(Err(error)) => assert_eq!(error.code, "AGY_AUTH_REQUIRED"),
        _ => panic!("expected a classified native authentication failure"),
    }
    driver.drain().await;
}
