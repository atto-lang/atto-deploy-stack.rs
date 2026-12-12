//! Read-only process-local adapter for runtimes exposing Director inventory.

use std::sync::Arc;

use atto_control_protocol::{
    API_VERSION, ActorRef, ProcessGeneration, ProcessId, RuntimeError,
    upgrade::plan::{SupervisorInventory, SupervisorQuery, SupervisorSnapshot},
    validate_resource_name,
};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    middleware,
    routing::get,
};

use crate::{api::harden_api_response, auth::require_bearer};

#[derive(Debug, Clone, Copy)]
pub enum InventoryReadError {
    UnknownChild,
    StaleActor,
    Unavailable,
}

/// Capture the current image, deployment epochs and ordered children together
/// under the runtime's existing lifecycle authority. Implementations must
/// bound this read and must never substitute a replacement incarnation.
pub trait SupervisorInventorySource: Send + Sync + 'static {
    fn snapshot(
        &self,
        group: &str,
        actor: &ActorRef,
    ) -> Result<SupervisorSnapshot, InventoryReadError>;
}

#[derive(Clone)]
struct InventoryState {
    process: ProcessId,
    boot: ProcessGeneration,
    source: Arc<dyn SupervisorInventorySource>,
}

pub fn router(
    process: ProcessId,
    boot: ProcessGeneration,
    token: Arc<str>,
    source: Arc<dyn SupervisorInventorySource>,
) -> anyhow::Result<Router> {
    anyhow::ensure!(
        !process.0.is_nil() && !boot.is_nil(),
        "invalid runtime process identity"
    );
    anyhow::ensure!(
        token.len() >= 32 && token.bytes().all(|byte| (33..=126).contains(&byte)),
        "invalid runtime inventory token"
    );
    Ok(Router::new()
        .route(
            "/__atto/control/v2/groups/{group}/supervisor-snapshot",
            get(inventory),
        )
        .layer(middleware::map_response(harden_api_response))
        .layer(middleware::from_fn_with_state(token, require_bearer))
        .with_state(InventoryState {
            process,
            boot,
            source,
        }))
}

type Rejection = (StatusCode, Json<RuntimeError>);

fn reject(status: StatusCode, code: &str, message: &str) -> Rejection {
    (
        status,
        Json(RuntimeError {
            code: code.into(),
            message: message.into(),
            retryable: status.is_server_error(),
        }),
    )
}

async fn inventory(
    State(state): State<InventoryState>,
    Path(group): Path<String>,
    Query(query): Query<SupervisorQuery>,
) -> Result<Json<SupervisorInventory>, Rejection> {
    if validate_resource_name(&group).is_err() || query.validate().is_err() {
        return Err(reject(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "invalid group or actor identity",
        ));
    }
    if state.boot != query.process_generation {
        return Err(reject(
            StatusCode::CONFLICT,
            "stale_process_generation",
            "runtime process boot changed",
        ));
    }
    let snapshot = state
        .source
        .snapshot(&group, &query.actor())
        .map_err(|error| match error {
            InventoryReadError::UnknownChild => reject(
                StatusCode::NOT_FOUND,
                "unknown_supervised_child",
                "actor is absent from this group",
            ),
            InventoryReadError::StaleActor => reject(
                StatusCode::CONFLICT,
                "stale_actor_generation",
                "target actor incarnation changed",
            ),
            InventoryReadError::Unavailable => reject(
                StatusCode::SERVICE_UNAVAILABLE,
                "inventory_unavailable",
                "runtime inventory is unavailable",
            ),
        })?;
    let inventory = SupervisorInventory {
        api_version: API_VERSION,
        snapshot,
    };
    inventory
        .validate(&state.process, &group, &query)
        .map_err(|_| {
            reject(
                StatusCode::INTERNAL_SERVER_ERROR,
                "invalid_supervisor_inventory",
                "runtime could not produce a consistent supervisor snapshot",
            )
        })?;
    Ok(Json(inventory))
}
