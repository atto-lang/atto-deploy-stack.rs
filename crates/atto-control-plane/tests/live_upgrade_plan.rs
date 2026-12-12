use std::{
    io::Write,
    process::Command,
    sync::{Arc, Mutex},
    time::Duration,
};

use atto_control_plane::{
    AppState, api,
    ledger::OperationLedger,
    runtime::{HttpRuntimeClient, RuntimeRegistry, RuntimeTarget},
    runtime_inventory::{self, InventoryReadError, SupervisorInventorySource},
};
use atto_control_protocol::{
    API_VERSION, ActorRef, ProcessId,
    upgrade::{
        ImageIdentity, UpgradeMode,
        plan::{
            ChildKind, LiveUpgradePlanRequest, PlanSource, RestartStrategy, SupervisorChild,
            SupervisorInventory, SupervisorSnapshot, UpgradePlan,
        },
    },
};
use axum::{Json, Router, routing::get};
use reqwest::{Client, StatusCode};
use serde_json::Value;
use tokio::{net::TcpListener, task::JoinHandle};
use url::Url;
use uuid::Uuid;

const OPERATOR_TOKEN: &str = "fixture-operator-token-0123456789";
const RUNTIME_TOKEN: &str = "fixture-runtime-token-01234567890";
const RUNTIME_PATH: &str = "/__atto/control/v2/groups/{group}/supervisor-snapshot";

fn actor(id: u128) -> ActorRef {
    ActorRef {
        id: Uuid::from_u128(id),
        generation: 1,
    }
}

fn snapshot() -> SupervisorSnapshot {
    SupervisorSnapshot {
        process_id: ProcessId(Uuid::from_u128(1)),
        process_generation: Uuid::from_u128(2),
        group: "payments".into(),
        group_generation: 7,
        code_revision: 12,
        epoch: 8,
        current_child: actor(23),
        current: ImageIdentity {
            artifact_sha256: "a".repeat(64),
            state_schema_sha256: "b".repeat(64),
            message_abi_sha256: "c".repeat(64),
            control_abi_sha256: "d".repeat(64),
            capability_sha256: "e".repeat(64),
        },
        supervisor: actor(4),
        supervision_epoch: 9,
        restart_strategy: RestartStrategy::RestForOne,
        children: vec![
            SupervisorChild {
                child: actor(41),
                kind: ChildKind::Actor,
            },
            SupervisorChild {
                child: actor(23),
                kind: ChildKind::Actor,
            },
            SupervisorChild {
                child: actor(15),
                kind: ChildKind::Supervisor,
            },
        ],
    }
}

fn request(snapshot: &SupervisorSnapshot) -> LiveUpgradePlanRequest {
    let mut target = snapshot.current.clone();
    target.artifact_sha256 = "f".repeat(64);
    LiveUpgradePlanRequest {
        api_version: API_VERSION,
        process_id: snapshot.process_id.clone(),
        expected_process_generation: snapshot.process_generation,
        group: snapshot.group.clone(),
        target_child: snapshot.current_child.clone(),
        mode: UpgradeMode::HotSwap,
        target,
        migration_sha256: None,
    }
}

struct DirectorFixture(Mutex<SupervisorSnapshot>);

impl SupervisorInventorySource for DirectorFixture {
    fn snapshot(
        &self,
        group: &str,
        actor: &ActorRef,
    ) -> Result<SupervisorSnapshot, InventoryReadError> {
        let current = self.0.lock().unwrap();
        if current.group != group || current.current_child.id != actor.id {
            return Err(InventoryReadError::UnknownChild);
        }
        if current.current_child.generation != actor.generation {
            return Err(InventoryReadError::StaleActor);
        }
        Ok(current.clone())
    }
}

struct Server {
    origin: Url,
    task: JoinHandle<()>,
}

impl Server {
    async fn start(router: Router) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        Self { origin, task }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn control(runtime: &Server, process_id: &ProcessId) -> (Server, AppState) {
    let mut registry = RuntimeRegistry::default();
    registry
        .insert(RuntimeTarget::new(
            process_id.0,
            runtime.origin.clone(),
            RUNTIME_TOKEN.into(),
        ))
        .unwrap();
    let state = AppState::new(
        registry,
        HttpRuntimeClient::new(Duration::from_secs(5)).unwrap(),
        OperationLedger::open_in_memory().unwrap(),
    );
    (
        Server::start(api::router(state.clone(), Arc::from(OPERATOR_TOKEN))).await,
        state,
    )
}

async fn assert_rejected(response: reqwest::Response, status: StatusCode, code: &str) {
    assert_eq!(response.status(), status);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["error"]["code"], code);
}

#[tokio::test]
async fn live_cli_and_control_plane_use_fresh_inventory_without_writes() {
    let snapshot = snapshot();
    let request = request(&snapshot);
    let director = Arc::new(DirectorFixture(Mutex::new(snapshot)));
    let runtime = Server::start(
        runtime_inventory::router(
            request.process_id.clone(),
            request.expected_process_generation,
            Arc::from(RUNTIME_TOKEN),
            director.clone(),
        )
        .unwrap(),
    )
    .await;
    let (control, state) = control(&runtime, &request.process_id).await;

    let client = Client::new();
    let url = control.origin.join("api/v2/upgrade-plans").unwrap();
    let path = format!(
        "api/v2/processes/{}/groups/{}/supervisor-snapshot",
        request.process_id.0, request.group
    );
    let get_inventory = || {
        client
            .get(control.origin.join(&path).unwrap())
            .query(&request.query())
    };
    let post_plan = || client.post(url.clone()).bearer_auth(OPERATOR_TOKEN);

    assert_eq!(
        get_inventory().send().await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    let raw_runtime = runtime
        .origin
        .join("__atto/control/v2/groups/payments/supervisor-snapshot")
        .unwrap();
    assert_eq!(
        client
            .get(raw_runtime)
            .query(&request.query())
            .bearer_auth(OPERATOR_TOKEN)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );

    let response = get_inventory()
        .bearer_auth(OPERATOR_TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(response.headers()["cache-control"], "no-store");
    let inventory: SupervisorInventory = response.error_for_status().unwrap().json().await.unwrap();
    assert_eq!(inventory.snapshot.supervision_epoch, 9);

    let mut input = tempfile::NamedTempFile::new().unwrap();
    input
        .write_all(&serde_json::to_vec(&request).unwrap())
        .unwrap();
    let origin = control.origin.clone();
    let output = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_atto-topology"))
            .arg("upgrade-plan-live")
            .arg(input.path())
            .env("ATTO_CONTROL_URL", origin.as_str())
            .env("ATTO_CONTROL_TOKEN", OPERATOR_TOKEN)
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let first: UpgradePlan = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(first.status, PlanSource::AdvisoryFromLiveInventory);
    assert_eq!(
        first
            .restart_scope
            .iter()
            .map(|child| child.child.clone())
            .collect::<Vec<_>>(),
        vec![actor(23), actor(15)]
    );

    {
        let mut current = director.0.lock().unwrap();
        current.restart_strategy = RestartStrategy::OneForOne;
        current.supervision_epoch += 1;
        current.code_revision += 1;
        current.current.artifact_sha256 = "1".repeat(64);
    }
    let second: UpgradePlan = post_plan()
        .json(&request)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(second.supervision_epoch, 10);
    assert_eq!(second.code_revision, 13);
    assert_eq!(second.current_artifact_sha256, "1".repeat(64));
    assert_eq!(second.restart_scope.len(), 1);

    let mut stale_or_incompatible = serde_json::to_value(&request).unwrap();
    stale_or_incompatible["target"]["control_abi_sha256"] = Value::String("2".repeat(64));
    assert_rejected(
        post_plan()
            .json(&stale_or_incompatible)
            .send()
            .await
            .unwrap(),
        StatusCode::UNPROCESSABLE_ENTITY,
        "upgrade_plan_rejected",
    )
    .await;

    let mut stale = serde_json::to_value(&request).unwrap();
    stale["expected_process_generation"] = serde_json::json!(Uuid::from_u128(75));
    assert_rejected(
        post_plan().json(&stale).send().await.unwrap(),
        StatusCode::CONFLICT,
        "stale_process_generation",
    )
    .await;
    stale["expected_process_generation"] = serde_json::json!(request.expected_process_generation);
    stale["target_child"]["generation"] = serde_json::json!(2);
    assert_rejected(
        post_plan().json(&stale).send().await.unwrap(),
        StatusCode::CONFLICT,
        "stale_actor_generation",
    )
    .await;
    assert!(state.ledger.list_audit(None, 10).unwrap().events.is_empty());
}

#[tokio::test]
async fn rejects_mismatched_oversized_and_unsupported_runtime_inventory() {
    let request = request(&snapshot());
    let wrong_identity = Router::new().route(
        RUNTIME_PATH,
        get(|| async {
            let mut snapshot = snapshot();
            snapshot.process_id = ProcessId(Uuid::from_u128(55));
            Json(SupervisorInventory {
                api_version: API_VERSION,
                snapshot,
            })
        }),
    );
    let oversized = Router::new().route(RUNTIME_PATH, get(|| async { "x".repeat(70 * 1024) }));
    for (runtime, status, code) in [
        (
            wrong_identity,
            StatusCode::BAD_GATEWAY,
            "invalid_runtime_supervisor_inventory",
        ),
        (oversized, StatusCode::BAD_GATEWAY, "runtime_unavailable"),
        (
            Router::new(),
            StatusCode::NOT_FOUND,
            "supervisor_inventory_unsupported",
        ),
    ] {
        let runtime = Server::start(runtime).await;
        let (control, _) = control(&runtime, &request.process_id).await;
        let response = Client::new()
            .post(control.origin.join("api/v2/upgrade-plans").unwrap())
            .bearer_auth(OPERATOR_TOKEN)
            .json(&request)
            .send()
            .await
            .unwrap();
        assert_rejected(response, status, code).await;
    }
}
