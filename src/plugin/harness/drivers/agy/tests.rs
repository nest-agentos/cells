use super::*;
use rusqlite::{params, Connection};
use std::{os::unix::fs::PermissionsExt, path::Path, time::Duration};

const NATIVE_ID: &str = "12345678-1234-4234-8234-123456789abc";
const FOREIGN_ID: &str = "12345678-1234-4234-8234-123456789abd";

const PEER: &str = r#"#!/bin/sh
set -eu
if [ "${1:-}" = models ]; then
    printf 'Fetching available models...\nfixture-3.8-high\tFixture (High)\nfixture-3.8-low\tFixture (Low)\nfixed\tFixed\n'
    exit 0
fi
conversation=12345678-1234-4234-8234-123456789abc
IFS= read -r frame
case "$frame" in
    *"unauthenticated"*) echo 'authentication required' >&2; exit 1 ;;
    *"second"*) case " $* " in *" --conversation $conversation "*) ;; *) exit 2 ;; esac ;;
    *"selection"*) case " $* " in *" --model fixture-3.8 --effort high "*) ;; *) exit 2 ;; esac ;;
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
        "id='agy'\nkind='agy'\nagy_stream_json=true\ncommand={executable:?}\nhome={root:?}\n[[workspaces]]\nid='project'\npath={root:?}"
    );
    toml::from_str(&source).unwrap()
}

fn driver(root: &Path) -> Box<dyn HarnessDriver> {
    crate::harness::HarnessPlugins::default()
        .create(profile(root), None)
        .unwrap()
}

fn native_index(profile: &ProfileConfig) -> Connection {
    let path = profile.agy_data();
    std::fs::create_dir_all(&path).unwrap();
    let db = Connection::open(path.join("conversation_summaries.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE conversation_summaries(conversation_id TEXT PRIMARY KEY,
        title TEXT, last_modified_time TEXT, workspace_uris TEXT, not_fully_idle INTEGER,
        nesting_depth INTEGER, killed INTEGER)",
    )
    .unwrap();
    db
}

fn native_row(db: &Connection, id: &str, cwd: &Path, busy: bool) {
    let workspace = json!([format!("file://{}", cwd.display()).replace(' ', "%20")]);
    db.execute(
        "INSERT INTO conversation_summaries VALUES (?1, 'Existing agy session',
        '2026-11-27 12:15:00.123456789+00:00', ?2, ?3, 0, 0)",
        params![id, workspace.to_string(), busy],
    )
    .unwrap();
}

fn history_fixture(profile: &ProfileConfig, native_id: &str, stored_id: &str) -> Connection {
    let path = profile.agy_data().join("conversations");
    std::fs::create_dir_all(&path).unwrap();
    let db = Connection::open(path.join(format!("{native_id}.db"))).unwrap();
    db.execute_batch("CREATE TABLE trajectory_meta(cascade_id TEXT);
        CREATE TABLE steps(idx INTEGER PRIMARY KEY,step_type INTEGER,step_format INTEGER,step_payload BLOB);
        CREATE TABLE gen_metadata(idx INTEGER PRIMARY KEY,data BLOB);")
        .unwrap();
    db.execute("INSERT INTO trajectory_meta VALUES (?1)", [stored_id]).unwrap();
    db
}

fn history_step(db: &Connection, index: i64, user: bool, text: &str) {
    let (kind, field, text_tag) = if user {(14, 0x9a, 0x12)} else {(15, 0xa2, 0x0a)};
    let mut body = vec![text_tag, text.len() as u8];
    body.extend_from_slice(text.as_bytes());
    if !user {
        body.extend_from_slice(b"\x1a\x06hidden\x32\x06opaque");
    }
    let step = [&[field, 1, body.len() as u8], body.as_slice()].concat();
    db.execute("INSERT INTO steps VALUES (?1,?2,0,?3)", params![index, kind, step]).unwrap();
}

#[tokio::test]
async fn cold_history_restores_a_bound_session_and_keeps_pagination_stable_on_append() {
    let root = tempfile::tempdir().unwrap();
    let profile = profile(root.path());
    let id = format!("agy-{}", "a".repeat(64));
    bindings::save(&profile, &id, NATIVE_ID).unwrap();
    native_row(&native_index(&profile), NATIVE_ID, root.path(), false);
    let db = history_fixture(&profile, NATIVE_ID, NATIVE_ID);
    let generation = b"\x0a\x10\x9a\x01\x0dfixture-model";
    db.execute("INSERT INTO gen_metadata VALUES (1,?1)", [generation.as_slice()]).unwrap();
    history_step(&db, 0, true, "original prompt");
    history_step(&db, 3, false, "original answer");
    let agy = Agy::new(profile, None);
    let first = agy.read("harness_session_read", json!({"sessionId":id,"limit":1})).await.unwrap();
    assert_eq!(first["turns"][0]["items"][0]["text"], "original answer");
    assert_eq!(first["session"]["executedModel"]["modelId"], "fixture-model");
    history_step(&db, 6, false, "newer answer");
    let earlier = agy.read("harness_session_read", json!({"sessionId":id,"cursor":first["nextCursor"]})).await.unwrap();
    assert_eq!(earlier["turns"][0]["items"][0]["content"][0]["text"], "original prompt");
    assert!(earlier["nextCursor"].is_null());
    agy.execute("harness_turn", &json!({"sessionId":id,"requestId":"after-refresh","prompt":"another prompt"})).await.unwrap();
    let combined = settled(&agy, &json!(id), "after-refresh").await;
    assert_eq!(combined["turns"][0]["items"].as_array().unwrap().len(), 3);
    assert_eq!(combined["turns"][1]["items"][1]["text"], "hello");
}

#[tokio::test]
async fn cold_history_denies_a_database_for_a_different_conversation() {
    let root = tempfile::tempdir().unwrap();
    let profile = profile(root.path());
    native_row(&native_index(&profile), NATIVE_ID, root.path(), false);
    history_fixture(&profile, NATIVE_ID, FOREIGN_ID);
    let agy = Agy::new(profile, None);
    let result = agy.read("harness_session_read", json!({"sessionId":NATIVE_ID})).await;
    assert_eq!(result.unwrap_err().code, "AGY_HISTORY_IDENTITY_MISMATCH");
}

#[tokio::test]
#[ignore = "Read-only smoke with an explicitly supplied AGY account and authorized workspace"]
async fn agy_real_profile_history() {
    let home = std::env::var("CELLS_AGY_SMOKE_HOME").unwrap();
    let agy_home = std::env::var("CELLS_AGY_SMOKE_NATIVE_HOME").unwrap();
    let workspace = std::env::var("CELLS_AGY_SMOKE_WORKSPACE").unwrap();
    let id = std::env::var("CELLS_AGY_SMOKE_SESSION").unwrap();
    let config = toml::from_str(&format!("id='agy'\nkind='agy'\ncommand='/bin/false'\nhome={home:?}\nagy_home={agy_home:?}\n[[workspaces]]\nid='p'\npath={workspace:?}")).unwrap();
    let agy = Agy::new(config, None);
    let started = std::time::Instant::now();
    let first = agy.read("harness_session_read", json!({"sessionId":id})).await.unwrap();
    let items = first["turns"][0]["items"].as_array().unwrap();
    let users = items.iter().filter(|item| item["type"] == "userMessage").count();
    let responses = items.iter().filter(|item| item["type"] == "agentMessage").count();
    println!("agy history users={users} responses={responses} model={} elapsed_ms={}",
        first["session"]["executedModel"]["modelId"], started.elapsed().as_millis());
    assert_eq!(first["session"]["id"], id);
    assert!(users > 0 && responses > 0);
}

#[tokio::test]
async fn agy_reads_the_shared_index_and_keeps_id_bindings_in_cells_home() {
    let private = tempfile::tempdir().unwrap();
    let user = tempfile::tempdir().unwrap();
    let mut profile = profile(private.path());
    profile.agy_home = Some(user.path().into());
    let db = native_index(&profile);
    native_row(&db, NATIVE_ID, private.path(), false);
    let agy = Agy::new(profile, None);
    let list = agy.read("harness_sessions", json!({})).await.unwrap();
    assert_eq!(list["sessions"][0]["id"], NATIVE_ID);
    let created = agy
        .execute(
            "harness_create",
            &json!({"workspaceId":"project","requestId":"create"}),
        )
        .await
        .unwrap();
    let id = &created["session"]["id"];
    let args = json!({"sessionId":id,"requestId":"first","prompt":"first"});
    agy.execute("harness_turn", &args).await.unwrap();
    assert_eq!(
        settled(&agy, id, "first").await["session"]["lastTurnResult"],
        "completed"
    );
    assert!(private
        .path()
        .join(".cells-agy-session-bindings.sqlite")
        .is_file());
    assert!(!user
        .path()
        .join(".cells-agy-session-bindings.sqlite")
        .exists());
    agy.drain().await;
}

#[tokio::test]
async fn agy_shared_project_draft_uses_the_terminal_working_directory() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    let nested = workspace.join("nested");
    std::fs::create_dir_all(&nested).unwrap();
    let path = root.path().join("project-index");
    let config = toml::from_str(&format!(
        "listen='127.0.0.1:0'\nserver_id='agy-project-test'\ntoken='fixture-token-0123456789abcdef'\n\
        [projects]\nroot={path:?}\n[[exports]]\nalias='work'\npath={workspace:?}\naccess='rw'\n"
    ))
    .unwrap();
    let state = crate::app::State::from_config(&config).unwrap();
    let project = crate::projects::call(
        &state,
        0,
        "project_register",
        json!({"name":"Shared AGY fixture","alias":"work","path":"","access":"rw"}),
    )
    .await
    .unwrap();
    let id = project["project"]["id"].as_str().unwrap();
    let service = state
        .services
        .require::<crate::projects::ProjectService>()
        .unwrap();
    let runtime = ProjectRuntime::new(&state, 0, service.get(0, id).unwrap()).unwrap();
    let mut profile = profile(root.path());
    profile.agy_home = Some(root.path().into());
    let driver = Agy::new(profile, Some(Arc::new(runtime)));
    let draft = driver
        .create(&json!({"workspaceId":id,"requestId":"draft","directory":"nested"}))
        .unwrap();
    assert_eq!(draft["session"]["cwd"], nested.to_str().unwrap());
}

#[test]
fn agy_profile_discovers_without_claiming_slash_command_outputs() {
    let home = tempfile::tempdir().unwrap();
    let service =
        crate::harness::Harnesses::new(vec![profile(home.path())], "fixture".into()).unwrap();
    let descriptor = &service.profiles()["profiles"][0];
    assert_eq!(descriptor["kind"], "agy");
    assert_eq!(descriptor["capabilities"]["create"], true);
    assert_eq!(descriptor["capabilities"]["models"], true);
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
    let active = driver
        .read("harness_session_read", json!({"sessionId":id}))
        .await
        .unwrap();
    let input = active["turns"].as_array().unwrap().last().unwrap();
    assert_eq!(input["id"], "long-turn");
    assert_eq!(input["status"], "inProgress");
    assert_eq!(input["items"][0]["content"][0]["text"], "long-turn");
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

#[tokio::test]
async fn agy_lists_authorized_native_sessions_without_loading_and_resumes_the_same_id() {
    let home = tempfile::tempdir().unwrap();
    let foreign = tempfile::tempdir().unwrap();
    let nested = home.path().join("working path");
    std::fs::create_dir(&nested).unwrap();
    let config = profile(home.path());
    let db = native_index(&config);
    native_row(&db, NATIVE_ID, &nested, true);
    native_row(&db, FOREIGN_ID, foreign.path(), false);
    let agy = Agy::new(config, None);
    let page = agy
        .read("harness_sessions", json!({"limit":1}))
        .await
        .unwrap();
    assert_eq!(page["sessions"].as_array().unwrap().len(), 1);
    assert!(page["nextCursor"].is_null());
    let args = json!({"sessionId":NATIVE_ID,"requestId":"second","prompt":"second"});
    assert_eq!(page["sessions"][0]["cwd"], nested.to_str().unwrap());
    assert_eq!(page["sessions"][0]["loaded"], false);
    assert_eq!(
        agy.execute("harness_turn", &args).await.unwrap_err(),
        Error::busy()
    );
    assert_eq!(
        agy.read("harness_session_info", json!({"sessionId":FOREIGN_ID}))
            .await
            .unwrap_err()
            .code,
        "ENOENT"
    );
    db.execute("UPDATE conversation_summaries SET not_fully_idle = 0", [])
        .unwrap();
    assert!(agy
        .read("harness_session_read", args.clone())
        .await
        .unwrap()["turns"]
        .is_null());
    assert!(agy.sessions.lock().unwrap().is_empty());
    agy.execute("harness_turn", &args).await.unwrap();
    assert_eq!(
        settled(&agy, &json!(NATIVE_ID), "second").await["session"]["lastTurnResult"],
        "completed"
    );
    agy.drain().await;
}

#[tokio::test]
async fn agy_model_selection_is_checked_before_launch_and_binding_survives_restart() {
    let home = tempfile::tempdir().unwrap();
    let config = profile(home.path());
    let db = native_index(&config);
    let agy = Agy::new(config.clone(), None);
    let catalog = agy.read("harness_models", json!({})).await.unwrap();
    assert_eq!(
        catalog["models"][0]["reasoningEfforts"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    assert_eq!(catalog["models"][1]["reasoningEfforts"][1]["id"], "high");
    let created = agy
        .execute(
            "harness_create",
            &json!({"workspaceId":"project","requestId":"create"}),
        )
        .await
        .unwrap();
    let id = &created["session"]["id"];
    let mut args = json!({"sessionId":id,"requestId":"select","prompt":"selection",
        "selection":{"modelId":"fixed","reasoningEffort":"high"}});
    assert_eq!(
        agy.execute("harness_turn", &args).await.unwrap_err().code,
        "ECAPABILITY"
    );
    args["selection"]["modelId"] = json!("fixture-3.8");
    let turn = agy.execute("harness_turn", &args).await.unwrap();
    assert_eq!(turn["turnId"], "select");
    assert_eq!(
        settled(&agy, id, "select").await["session"]["lastTurnResult"],
        "completed"
    );
    assert_eq!(
        agy.read("harness_models", json!({"sessionId":id}))
            .await
            .unwrap()["current"],
        args["selection"]
    );
    native_row(&db, NATIVE_ID, home.path(), false);
    agy.drain().await;
    let restarted = Agy::new(config, None);
    let listed = restarted.read("harness_sessions", json!({})).await.unwrap();
    assert_eq!(listed["sessions"][0]["id"], *id);
    assert_eq!(
        restarted
            .read("harness_session_info", json!({"sessionId":id}))
            .await
            .unwrap()["session"]["id"],
        *id
    );
}

#[tokio::test]
#[ignore = "Uses an explicitly supplied real agy account; reads metadata only"]
async fn agy_real_profile_metadata() {
    let home = std::env::var("CELLS_AGY_SMOKE_HOME").unwrap();
    let workspace = std::env::var("CELLS_AGY_SMOKE_WORKSPACE").unwrap();
    let command = std::env::var("CELLS_AGY_SMOKE_COMMAND").unwrap();
    let config: ProfileConfig = toml::from_str(&format!("id='agy'\nkind='agy'\ncommand={command:?}\nhome={home:?}\n[[workspaces]]\nid='p'\npath={workspace:?}")).unwrap();
    let agy = Agy::new(config, None);
    for operation in ["harness_sessions", "harness_models", "harness_models"] {
        let started = std::time::Instant::now();
        let data = agy.read(operation, json!({"limit":50})).await.unwrap();
        let count = data[if operation == "harness_models" {
            "models"
        } else {
            "sessions"
        }]
        .as_array()
        .unwrap()
        .len();
        println!(
            "{operation} count={count} elapsed_ms={}",
            started.elapsed().as_millis()
        );
        assert!(count > 0);
    }
    agy.drain().await;
}

const ACP_PEER: &str = r#"#!/bin/sh
set -eu
[ "$1" = acp ]
session=12345678-1234-4234-8234-123456789abc
config='[{"id":"model","currentValue":"gemini-3.1-pro"},{"id":"thought_level","currentValue":"high"}]'
reply() { printf '{"jsonrpc":"2.0","id":%s,"result":%s}\n' "$id" "$1"; }
while IFS= read -r frame; do
    id=$(printf %s "$frame" | sed -n 's/.*"id":\([0-9]*\),.*/\1/p')
    case "$frame" in
        *'"method":"initialize"'*) reply '{"protocolVersion":1}' ;;
        *'"method":"session/new"'*) reply "{\"sessionId\":\"$session\",\"configOptions\":$config}" ;;
        *'"method":"session/resume"'*) case "$frame" in *"\"sessionId\":\"$session\""*) ;; *) exit 2;; esac
            reply "{\"sessionId\":\"$session\",\"configOptions\":$config}" ;;
        *'"method":"session/prompt"'*)
            case "$frame" in *denial*)
                printf '{"jsonrpc":"2.0","id":"approval","method":"session/request_permission","params":{"sessionId":"%s"}}\n' "$session"
                IFS= read -r permission
                case "$permission" in *'"outcome":"cancelled"'*) ;; *) exit 2;; esac ;;
            *approve*)
                printf '{"jsonrpc":"2.0","id":44,"method":"session/request_permission","params":{"sessionId":"%s","toolCall":{"title":"Fixture","kind":"edit"},"options":[{"kind":"allow_once","optionId":"one"},{"kind":"allow_always","optionId":"always"}]}}\n' "$session"
                IFS= read -r permission
                case "$permission" in *'"optionId":"one"'*) ;; *) exit 2;; esac ;;
            esac
            printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"usage_update","used":9470,"size":1048576}}}\n' "$session"
            printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"hello"}}}}\n' "$session"
            reply '{"stopReason":"end_turn"}' ;;
        *'"method":"session/close"'*) reply '{}' ;;
        *) exit 2 ;;
    esac
done
"#;

#[tokio::test]
async fn acp_reuses_the_bound_session_and_projects_native_context() {
    let root = tempfile::tempdir().unwrap();
    let mut config = profile(root.path());
    config.agy_stream_json = false;
    std::fs::write(&config.command, ACP_PEER).unwrap();
    let agy = Agy::new(config, None);
    let created = agy
        .execute(
            "harness_create",
            &json!({"workspaceId":"project","requestId":"create"}),
        )
        .await
        .unwrap();
    let id = &created["session"]["id"];
    for turn in ["first", "second", "denial", "approve"] {
        agy.execute(
            "harness_turn",
            &json!({"sessionId":id,"requestId":turn,"prompt":turn}),
        )
        .await
        .unwrap();
        if turn == "approve" {
            let native = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if let Some(value) = agy
                        .sessions
                        .lock()
                        .unwrap()
                        .get(id.as_str().unwrap())
                        .and_then(|session| session.approval.as_ref())
                        .map(|approval| approval.id.clone())
                    {
                        break value;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            let invalid =
                json!({"nativeRequestId":native,"response":{"decision":"acceptForSession"}});
            assert!(agy.execute("harness_respond", &invalid).await.is_err());
            let valid = json!({"nativeRequestId":native,"response":{"decision":"accept"}});
            agy.execute("harness_respond", &valid).await.unwrap();
        }
        let expected = if turn == "denial" {
            "failed"
        } else {
            "completed"
        };
        let history = settled(&agy, id, turn).await;
        assert_eq!(history["session"]["lastTurnResult"], expected);
        assert_eq!(history["session"]["executedModel"], if expected == "completed" {
            json!({"modelId":"gemini-3.1-pro","reasoningEffort":"high"})
        } else {
            Value::Null
        });
    }
    let metrics = agy
        .read("harness_session_metrics", json!({"sessionId":id}))
        .await
        .unwrap();
    assert_eq!(metrics["metrics"]["contextWindow"]["usedTokens"], 9470);
    assert_eq!(metrics["metrics"]["contextWindow"]["limitTokens"], 1048576);
    let history = agy
        .read("harness_session_read", json!({"sessionId":id}))
        .await
        .unwrap();
    assert_eq!(history["turns"][1]["items"][1]["text"], "hello");
    assert_eq!(
        history["turns"][2]["error"]["code"],
        "AGY_PERMISSION_DENIED"
    );
}

#[tokio::test]
async fn acp_projects_thought_and_tool_updates_and_honors_unified_edit_policy() {
    let root = tempfile::tempdir().unwrap();
    let workspace = root.path().join("workspace");
    std::fs::create_dir_all(&workspace).unwrap();
    let path = root.path().join("project-index");
    let config: crate::config::Config = toml::from_str(&format!(
        "listen='127.0.0.1:0'\nserver_id='agy-acp-policy-test'\ntoken='fixture-token-0123456789abcdef'\n\
        [projects]\nisolation='none'\nroot={path:?}\n[[exports]]\nalias='work'\npath={workspace:?}\naccess='rw'\n"
    ))
    .unwrap();
    let state = crate::app::State::from_config(&config).unwrap();
    let project = crate::projects::call(
        &state,
        0,
        "project_register",
        json!({"name":"AGY ACP Policy","alias":"work","path":"","access":"rw"}),
    )
    .await
    .unwrap();
    let project_id = project["project"]["id"].as_str().unwrap();
    crate::projects::call(
        &state,
        0,
        "project_set_harness_approvals",
        json!({"projectId":project_id,"revision":0,"defaults":{"agy":"allowAll"}}),
    )
    .await
    .unwrap();
    let service = state
        .services
        .require::<crate::projects::ProjectService>()
        .unwrap();
    let runtime = Arc::new(
        ProjectRuntime::new(&state, 0, service.get(0, project_id).unwrap()).unwrap(),
    );
    let mut events = Events::new();
    events.runtime = Some(runtime);
    let edit_tool = json!({
        "name": "edit_file",
        "title": "File shared/common/src/i18n/icons.ts",
        "kind": "edit",
        "locations": [{"path": "shared/common/src/i18n/icons.ts"}]
    });
    assert!(acp_approval::native_tool(&edit_tool));
    assert_eq!(
        crate::harness::approval_policy::consider(
            &events,
            crate::harness::approval_policy::Driver::Agy,
            "s",
            false
        ),
        Some(crate::harness::approval_policy::Decision::ProjectAllow)
    );

    let mut agy_config = profile(root.path());
    agy_config.agy_stream_json = false;
    std::fs::write(
        &agy_config.command,
        r#"#!/bin/sh
set -eu
[ "$1" = acp ]
session=12345678-1234-4234-8234-123456789abc
reply() { printf '{"jsonrpc":"2.0","id":%s,"result":%s}\n' "$id" "$1"; }
while IFS= read -r frame; do
    id=$(printf %s "$frame" | sed -n 's/.*"id":\([0-9]*\),.*/\1/p')
    case "$frame" in
        *'"method":"initialize"'*) reply '{"protocolVersion":1}' ;;
        *'"method":"session/new"'*) reply "{\"sessionId\":\"$session\"}" ;;
        *'"method":"session/prompt"'*)
            printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":"thinking..."}}}}\n' "$session"
            printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"tool_call","toolCallId":"call-1","title":"File icons.ts","kind":"edit","status":"in_progress","locations":[{"path":"shared/common/src/i18n/icons.ts"}]}}}\n' "$session"
            printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"tool_call_update","toolCallId":"call-1","status":"completed"}}}\n' "$session"
            printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"done"}}}}\n' "$session"
            reply '{"stopReason":"end_turn"}' ;;
        *'"method":"session/close"'*) reply '{}' ;;
        *) exit 2 ;;
    esac
done
"#,
    )
    .unwrap();
    let agy = Agy::new(agy_config, None);
    let created = agy
        .execute(
            "harness_create",
            &json!({"workspaceId":"project","requestId":"create"}),
        )
        .await
        .unwrap();
    let id = &created["session"]["id"];
    agy.execute(
        "harness_turn",
        &json!({"sessionId":id,"requestId":"t1","prompt":"edit icons"}),
    )
    .await
    .unwrap();
    assert_eq!(
        settled(&agy, id, "t1").await["session"]["lastTurnResult"],
        "completed"
    );
    let history = agy
        .read("harness_session_read", json!({"sessionId":id}))
        .await
        .unwrap();
    let items = history["turns"][0]["items"].as_array().unwrap();
    assert_eq!(items[1]["type"], "reasoning");
    assert_eq!(items[1]["text"], "thinking...");
    assert_eq!(items[2]["type"], "fileChange");
    assert_eq!(items[2]["status"], "completed");
    assert_eq!(items[3]["type"], "agentMessage");
    assert_eq!(items[3]["text"], "done");
    agy.drain().await;
}

#[test]
fn acp_approval_recognizes_edit_file_and_populates_context() {
    let tool = json!({
        "name": "edit_file",
        "title": "File shared/common/src/i18n/icons.ts",
        "kind": "edit",
        "locations": [{"path": "shared/common/src/i18n/icons.ts"}]
    });
    assert!(acp_approval::native_tool(&tool));
    assert!(!acp_approval::native_tool(&json!({"name": "mcp__github__edit", "kind": "edit"})));
    assert_eq!(
        acp_approval::tool_path(&tool),
        Some("shared/common/src/i18n/icons.ts")
    );
}

#[tokio::test]
async fn metrics_queries_agy_usage_coalesces_concurrent_reads_and_keeps_last_quota_on_failure() {
    let root = tempfile::tempdir().unwrap();
    let mut config = profile(root.path());
    config.agy_stream_json = false;
    let count_file = root.path().join("calls.txt");
    let fail_flag = root.path().join("fail.flag");
    let refresh_gate = root.path().join("refresh.gate");
    let script = format!(
        r#"#!/bin/sh
if [ "$1" = "-p" ] && [ "$2" = "/usage" ]; then
  printf 'x\n' >> "{count}"
  sleep 0.1
  if [ -f "{fail}" ]; then
    echo "rate limited" >&2
    exit 1
  fi
  remaining=0.52
  if [ -f "{gate}" ]; then
    until [ "$(cat "{gate}")" = "open" ]; do sleep 0.02; done
    remaining=0.25
  fi
  printf '%s\n' '{{"status":"SUCCESS","command":{{"name":"usage","data":{{"groups":[{{"name":"Gemini Models","buckets":[{{"id":"gemini-5h","window":"5h","remaining_fraction":'"$remaining"',"reset_time":"2026-11-28T12:39:56Z"}}]}}]}}}}}}'
  exit 0
fi
exit 2
"#,
        count = count_file.display(),
        fail = fail_flag.display(),
        gate = refresh_gate.display(),
    );
    std::fs::write(&config.command, script).unwrap();
    let agy = Agy::new(config.clone(), None);
    let created = agy
        .execute(
            "harness_create",
            &json!({"workspaceId":"project","requestId":"create"}),
        )
        .await
        .unwrap();
    let id = created["session"]["id"].as_str().unwrap();

    let (first, second) = tokio::join!(
        agy.read("harness_session_metrics", json!({"sessionId": id})),
        agy.read("harness_session_metrics", json!({"sessionId": id})),
    );
    let first = first.unwrap();
    let second = second.unwrap();
    assert_eq!(
        first["metrics"]["quota"]["windows"][0]["id"],
        "gemini-5h"
    );
    assert_eq!(second["metrics"]["quota"]["windows"][0]["id"], "gemini-5h");
    assert_eq!(
        std::fs::read_to_string(&count_file).unwrap().lines().count(),
        1
    );

    std::fs::write(&refresh_gate, "closed").unwrap();
    quota::age_cache_for_test(&config, Duration::from_secs(15));
    let stale = tokio::time::timeout(
        Duration::from_secs(2),
        agy.read("harness_session_metrics", json!({"sessionId": id, "fresh":true})),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(stale["metrics"]["quota"], first["metrics"]["quota"]);
    std::fs::write(&refresh_gate, "open").unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let next = agy
                .read("harness_session_metrics", json!({"sessionId": id}))
                .await
                .unwrap();
            if next["metrics"]["quota"]["windows"][0]["usedPercent"] == 75.0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(std::fs::read_to_string(&count_file).unwrap().lines().count(), 2);

    std::fs::write(&fail_flag, "1").unwrap();
    quota::expire_cache_for_test(&config);
    let fallback = agy
        .read("harness_session_metrics", json!({"sessionId": id}))
        .await
        .unwrap();
    assert_eq!(
        fallback["metrics"]["quota"]["windows"][0]["id"],
        "gemini-5h"
    );
    assert!(quota::worker_state_for_test(&config).0);
    agy.drain().await;
}

#[tokio::test]
async fn metrics_selects_gemini_or_third_party_quota_by_session_model() {
    let root = tempfile::tempdir().unwrap();
    let mut config = profile(root.path());
    config.agy_stream_json = false;
    let usage_calls = root.path().join("usage-calls.txt");
    let seq_file = root.path().join("session-seq.txt");
    let script = format!(
        r#"#!/bin/sh
set -eu
if [ "$1" = "models" ]; then
  printf 'gemini-4-hydrogen-high\tGemini 4 Hydrogen (High)\n'
  printf 'claude-opus-5-5-high\tClaude Opus 5.5 (High)\n'
  exit 0
fi
if [ "$1" = "-p" ] && [ "$2" = "/usage" ]; then
  printf 'x\n' >> "{usage_calls}"
  printf '%s\n' '{{"status":"SUCCESS","command":{{"name":"usage","data":{{"groups":[{{"name":"Gemini Models","buckets":[{{"id":"gemini-weekly","window":"weekly","remaining_fraction":0.56,"reset_time":"2026-12-04T04:24:32Z"}},{{"id":"gemini-5h","window":"5h","remaining_fraction":0.91,"reset_time":"2026-11-28T17:39:56Z"}}]}},{{"name":"Claude and GPT models","buckets":[{{"id":"3p-weekly","window":"weekly","remaining_fraction":0.50,"reset_time":"2026-12-04T05:43:00Z"}},{{"id":"3p-5h","window":"5h","remaining_fraction":1.0,"reset_time":"1970-01-01T00:00:00Z"}}]}}]}}}}}}'
  exit 0
fi
[ "$1" = "acp" ]
printf '1\n' >> "{seq_file}"
n=$(wc -l < "{seq_file}" | tr -d ' ')
session="12345678-1234-4234-8234-12345678900$n"
model="gemini-4-hydrogen"
effort="high"
config_json() {{
  printf '[{{"id":"model","currentValue":"%s"}},{{"id":"thought_level","currentValue":"%s"}}]' "$model" "$effort"
}}
reply() {{ printf '{{"jsonrpc":"2.0","id":%s,"result":%s}}\n' "$id" "$1"; }}
while IFS= read -r frame; do
  id=$(printf %s "$frame" | sed -n 's/.*"id":\([0-9]*\),.*/\1/p')
  case "$frame" in
    *'"method":"initialize"'*) reply '{{"protocolVersion":1}}' ;;
    *'"method":"session/new"'*) reply "{{\"sessionId\":\"$session\",\"configOptions\":$(config_json)}}" ;;
    *'"method":"session/set_config_option"'*)
      case "$frame" in
        *'"configId":"model"'*)
          model=$(printf %s "$frame" | sed -n 's/.*"value":"\([^"]*\)".*/\1/p') ;;
        *'"configId":"thought_level"'*)
          effort=$(printf %s "$frame" | sed -n 's/.*"value":"\([^"]*\)".*/\1/p') ;;
      esac
      reply "{{\"configOptions\":$(config_json)}}" ;;
    *'"method":"session/prompt"'*)
      printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"%s","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"ok"}}}}}}}}\n' "$session"
      reply '{{"stopReason":"end_turn"}}' ;;
    *'"method":"session/close"'*) reply '{{}}' ;;
    *) exit 2 ;;
  esac
done
"#,
        usage_calls = usage_calls.display(),
        seq_file = seq_file.display(),
    );
    std::fs::write(&config.command, script).unwrap();
    let agy = Agy::new(config, None);

    let s1 = agy
        .execute("harness_create", &json!({"workspaceId":"project","requestId":"c1"}))
        .await
        .unwrap()["session"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let s2 = agy
        .execute("harness_create", &json!({"workspaceId":"project","requestId":"c2"}))
        .await
        .unwrap()["session"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let s3 = agy
        .execute("harness_create", &json!({"workspaceId":"project","requestId":"c3"}))
        .await
        .unwrap()["session"]["id"]
        .as_str()
        .unwrap()
        .to_owned();

    agy.execute(
        "harness_turn",
        &json!({"sessionId":s1,"requestId":"t1","prompt":"hi","selection":{"modelId":"gemini-4-hydrogen","reasoningEffort":"high"}}),
    )
    .await
    .unwrap();
    assert_eq!(settled(&agy, &json!(s1), "t1").await["session"]["lastTurnResult"], "completed");

    agy.execute(
        "harness_turn",
        &json!({"sessionId":s2,"requestId":"t2","prompt":"hi","selection":{"modelId":"claude-opus-5-5","reasoningEffort":"high"}}),
    )
    .await
    .unwrap();
    assert_eq!(settled(&agy, &json!(s2), "t2").await["session"]["lastTurnResult"], "completed");

    let m1 = agy.read("harness_session_metrics", json!({"sessionId": s1})).await.unwrap();
    let ids1: Vec<_> = m1["metrics"]["quota"]["windows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|w| w["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids1, vec!["gemini-weekly", "gemini-5h"]);

    let m2 = agy.read("harness_session_metrics", json!({"sessionId": s2})).await.unwrap();
    let ids2: Vec<_> = m2["metrics"]["quota"]["windows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|w| w["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids2, vec!["3p-weekly", "3p-5h"]);

    let m3 = agy.read("harness_session_metrics", json!({"sessionId": s3})).await.unwrap();
    assert!(m3["metrics"]["quota"].is_null());

    assert_eq!(
        std::fs::read_to_string(&usage_calls).unwrap().lines().count(),
        1
    );
    agy.drain().await;
}

#[tokio::test]
async fn acp_discovers_and_dispatches_native_slash_commands() {
    let root = tempfile::tempdir().unwrap();
    let mut config = profile(root.path());
    config.agy_stream_json = false;
    let prompts_file = root.path().join("prompts.txt");
    let script = format!(
        r#"#!/bin/sh
set -eu
[ "$1" = "acp" ]
session=12345678-1234-4234-8234-123456789abc
reply() {{ printf '{{"jsonrpc":"2.0","id":%s,"result":%s}}\n' "$id" "$1"; }}
while IFS= read -r frame; do
  id=$(printf %s "$frame" | sed -n 's/.*"id":\([0-9]*\),.*/\1/p')
  case "$frame" in
    *'"method":"initialize"'*) reply '{{"protocolVersion":1}}' ;;
    *'"method":"session/new"'*)
      printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"%s","update":{{"sessionUpdate":"available_commands_update","availableCommands":[{{"name":"compact","description":"Compact context","input":{{"hint":"focus"}}}},{{"name":"goal","input":{{"hint":"objective"}}}},{{"name":"clear","description":"Clear screen"}},{{"name":"usage","description":"Show usage"}}]}}}}}}\n' "$session"
      reply "{{\"sessionId\":\"$session\",\"configOptions\":[]}}" ;;
    *'"method":"session/resume"'*) reply "{{\"sessionId\":\"$session\",\"configOptions\":[]}}" ;;
    *'"method":"session/prompt"'*)
      printf '%s\n' "$frame" >> "{prompts_file}"
      printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"%s","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"done"}}}}}}}}\n' "$session"
      reply '{{"stopReason":"end_turn"}}' ;;
    *'"method":"session/close"'*) reply '{{}}' ;;
    *) exit 2 ;;
  esac
done
"#,
        prompts_file = prompts_file.display(),
    );
    std::fs::write(&config.command, script).unwrap();
    let agy = Agy::new(config, None);

    let id = agy
        .execute("harness_create", &json!({"workspaceId":"project","requestId":"create"}))
        .await
        .unwrap()["session"]["id"]
        .as_str()
        .unwrap()
        .to_owned();

    agy.execute("harness_turn", &json!({"sessionId":id,"requestId":"t1","prompt":"hello"}))
        .await
        .unwrap();
    assert_eq!(settled(&agy, &json!(id), "t1").await["session"]["lastTurnResult"], "completed");

    let catalog = agy.read("harness_commands", json!({"sessionId": id})).await.unwrap();
    let commands = catalog["commands"].as_array().unwrap();
    let names: Vec<_> = commands.iter().map(|c| c["name"].as_str().unwrap()).collect();
    assert!(names.contains(&"compact"));
    assert!(names.contains(&"goal"));
    let other = agy.execute("harness_create", &json!({"workspaceId":"project","requestId":"other"}))
        .await.unwrap();
    let other_catalog = agy.read("harness_commands", json!({"sessionId":other["session"]["id"]}))
        .await.unwrap();
    assert!(!other_catalog["commands"].as_array().unwrap().iter().any(|row| row["name"] == "goal"));
    assert!(names.contains(&"permissions"));
    assert!(names.contains(&"permissions:reset"));
    assert!(names.contains(&"status"));
    assert!(names.contains(&"session:status"));
    assert!(!names.contains(&"clear"));
    assert!(!names.contains(&"usage"));
    let compact = commands.iter().find(|c| c["name"] == "compact").unwrap();
    assert_eq!(compact["argumentHint"], "focus");
    assert_eq!(compact["kind"], "prompt");

    let status = agy
        .read("harness_query", json!({"sessionId":id,"command":"status","requestId":"q1"}))
        .await
        .unwrap();
    assert_eq!(status["status"], "completed");
    assert_eq!(status["commandId"], "q1");

    agy.execute(
        "harness_command",
        &json!({"sessionId":id,"command":"goal","arguments":"verify native commands","requestId":"t2"}),
    )
    .await
    .unwrap();
    assert_eq!(settled(&agy, &json!(id), "t2").await["session"]["lastTurnResult"], "completed");
    let prompts = std::fs::read_to_string(&prompts_file).unwrap();
    assert!(prompts.contains("/goal verify native commands"));

    assert!(agy
        .execute("harness_command", &json!({"sessionId":id,"command":"unknown","requestId":"t3"}))
        .await
        .is_err());

    agy.drain().await;
}
