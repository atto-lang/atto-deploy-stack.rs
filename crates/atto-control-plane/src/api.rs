use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::StatusCode,
    middleware,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use atto_control_protocol::{
    API_VERSION, ActorPage, ActorRef, DeployRequest, OperationAccepted, ProcessId, ProcessSnapshot,
    RestartActorRequest, RuntimeError, ScaleGroupRequest, validate_api_version,
    validate_replica_count, validate_resource_name,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    AppState,
    auth::require_bearer,
    ledger::{AuditPage, OperationIntent, OperationRecord, OperationStatus},
    runtime::{RuntimeCommandError, RuntimeOperations, RuntimeTarget},
};

#[derive(Serialize)]
struct ErrorBody {
    error: RuntimeError,
}

struct ApiError(StatusCode, String, bool);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = Json(ErrorBody {
            error: RuntimeError {
                code: format!("http_{}", self.0.as_u16()),
                message: self.1,
                retryable: self.2,
            },
        });
        (self.0, body).into_response()
    }
}

fn bad_request(message: impl Into<String>) -> ApiError {
    ApiError(StatusCode::BAD_REQUEST, message.into(), false)
}

fn ledger_failure(error: anyhow::Error) -> ApiError {
    tracing::error!(error = %error, "durable operation ledger failure");
    ApiError(
        StatusCode::SERVICE_UNAVAILABLE,
        "durable audit ledger unavailable; mutation was not acknowledged".into(),
        true,
    )
}

fn command_fingerprint<T: Serialize>(value: &T) -> Result<String, ApiError> {
    let bytes = serde_json::to_vec(value)
        .map_err(|error| {
            ApiError(
                StatusCode::BAD_REQUEST,
                format!("cannot normalize command: {error}"),
                false,
            )
        })?;
    let digest = Sha256::digest(bytes);
    let mut encoded = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut encoded, "{byte:02x}");
    }
    Ok(encoded)
}

async fn record_intent(
    state: &AppState,
    intent: OperationIntent,
) -> Result<(OperationRecord, bool), ApiError> {
    let ledger = state.ledger.clone();
    let result = tokio::task::spawn_blocking(move || ledger.record_intent(&intent))
        .await
        .map_err(|error| ledger_failure(anyhow::anyhow!("ledger worker failed: {error}")))?;
    result.map_err(|error| {
        if error.to_string().contains("idempotency key was already used for a different command") {
            ApiError(
                StatusCode::CONFLICT,
                "idempotency key already identifies a different command".into(),
                false,
            )
        } else {
            ledger_failure(error)
        }
    })
}

fn accepted_from_record(
    operation: &OperationRecord,
) -> Result<Option<OperationAccepted>, ApiError> {
    if !matches!(
        &operation.status,
        OperationStatus::Accepted | OperationStatus::Running | OperationStatus::Converged
    ) {
        return Ok(None);
    }
    let operation_id = operation.runtime_operation_id.ok_or_else(|| {
        ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            "accepted operation is missing its runtime receipt".into(),
            false,
        )
    })?;
    let accepted_at_unix_ms = operation.runtime_accepted_at_unix_ms.ok_or_else(|| {
        ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            "accepted operation is missing its runtime timestamp".into(),
            false,
        )
    })?;
    Ok(Some(OperationAccepted {
        api_version: API_VERSION,
        operation_id,
        accepted_at_unix_ms,
        message: operation
            .runtime_message
            .clone()
            .unwrap_or_else(|| "Runtime accepted the operation".into()),
    }))
}

async fn record_runtime_acceptance(
    state: &AppState,
    operation_id: Uuid,
    accepted: &OperationAccepted,
) -> Result<(), ApiError> {
    let ledger = state.ledger.clone();
    let runtime_id = accepted.operation_id;
    let accepted_at = accepted.accepted_at_unix_ms;
    if accepted.api_version != API_VERSION {
        return Err(ApiError(
            StatusCode::BAD_GATEWAY,
            "runtime returned an unsupported operation receipt version".into(),
            false,
        ));
    }
    let message = "Runtime accepted the operation".to_owned();
    tokio::task::spawn_blocking(move || {
        ledger.accept_runtime_operation(operation_id, runtime_id, accepted_at, &message)
    })
    .await
    .map_err(|error| ledger_failure(anyhow::anyhow!("ledger worker failed: {error}")))?
    .map(|_| ())
    .map_err(ledger_failure)
}

async fn record_dispatch_unknown(
    state: &AppState,
    operation_id: Uuid,
    summary: &'static str,
) -> Result<(), ApiError> {
    let ledger = state.ledger.clone();
    tokio::task::spawn_blocking(move || {
        ledger.record_dispatch_unknown(
            operation_id,
            "runtime_outcome_unknown",
            summary,
        )
    })
    .await
    .map_err(|error| ledger_failure(anyhow::anyhow!("ledger worker failed: {error}")))?
    .map(|_| ())
    .map_err(ledger_failure)
}

async fn record_runtime_rejection(
    state: &AppState,
    operation_id: Uuid,
    status: reqwest::StatusCode,
    summary: &'static str,
) -> Result<(), ApiError> {
    let ledger = state.ledger.clone();
    let reason_code = format!("runtime_http_{}", status.as_u16());
    tokio::task::spawn_blocking(move || {
        ledger.record_runtime_rejection(operation_id, &reason_code, summary)
    })
    .await
    .map_err(|error| ledger_failure(anyhow::anyhow!("ledger worker failed: {error}")))?
    .map(|_| ())
    .map_err(ledger_failure)
}

fn runtime_command_failure(error: RuntimeCommandError) -> ApiError {
    match &error {
        RuntimeCommandError::Rejected { status, .. } => ApiError(
            StatusCode::BAD_GATEWAY,
            format!("runtime definitively rejected the command (HTTP {status})"),
            false,
        ),
        RuntimeCommandError::OutcomeUnknown(_) => ApiError(
            StatusCode::BAD_GATEWAY,
            "runtime command outcome is unknown; retry with the same idempotency key".into(),
            true,
        ),
    }
}

async fn target(state: &AppState, process_id: Uuid) -> Result<RuntimeTarget, ApiError> {
    state.registry.get(process_id).await.ok_or_else(|| {
        ApiError(StatusCode::NOT_FOUND, "unknown process ID".into(), false)
    })
}

fn runtime_failure(error: anyhow::Error) -> ApiError {
    ApiError(StatusCode::BAD_GATEWAY, format!("{error:#}"), true)
}

fn validate_snapshot(
    target: &RuntimeTarget,
    snapshot: ProcessSnapshot,
) -> Result<ProcessSnapshot, String> {
    if snapshot.api_version != API_VERSION {
        return Err("runtime returned an unsupported snapshot API version".into());
    }
    if snapshot.process_id != target.process_id {
        return Err("runtime process identity does not match its registered endpoint".into());
    }
    Ok(snapshot)
}

#[derive(Serialize)]
struct ProcessListEntry {
    process_id: ProcessId,
    snapshot: Option<ProcessSnapshot>,
    error: Option<String>,
}

async fn list_processes(State(state): State<AppState>) -> Json<Vec<ProcessListEntry>> {
    let mut result = Vec::new();
    for process in state.registry.list().await {
        match state.runtime.snapshot(&process).await {
            Ok(snapshot) => match validate_snapshot(&process, snapshot) {
                Ok(snapshot) => result.push(ProcessListEntry {
                    process_id: process.process_id.clone(),
                    snapshot: Some(snapshot),
                    error: None,
                }),
                Err(error) => result.push(ProcessListEntry {
                    process_id: process.process_id.clone(),
                    snapshot: None,
                    error: Some(error),
                }),
            },
            Err(error) => result.push(ProcessListEntry {
                process_id: process.process_id.clone(),
                snapshot: None,
                error: Some(format!("{error:#}")),
            }),
        }
    }
    Json(result)
}

async fn process_snapshot(
    State(state): State<AppState>,
    Path(process_id): Path<Uuid>,
) -> Result<Json<ProcessSnapshot>, ApiError> {
    let process = target(&state, process_id).await?;
    let snapshot = state.runtime.snapshot(&process).await.map_err(runtime_failure)?;
    let snapshot = validate_snapshot(&process, snapshot)
        .map_err(|message| ApiError(StatusCode::BAD_GATEWAY, message, false))?;
    Ok(Json(snapshot))
}

#[derive(Deserialize)]
struct ActorListQuery {
    cursor: Option<String>,
    limit: Option<u16>,
    sort: Option<String>,
}

async fn process_actors(
    State(state): State<AppState>,
    Path(process_id): Path<Uuid>,
    Query(query): Query<ActorListQuery>,
) -> Result<Json<ActorPage>, ApiError> {
    let limit = query.limit.unwrap_or(100);
    if !(1..=500).contains(&limit) {
        return Err(bad_request("actor page limit must be between 1 and 500"));
    }
    if query.cursor.as_ref().is_some_and(|cursor| cursor.len() > 1024) {
        return Err(bad_request("actor cursor exceeds 1024 bytes"));
    }
    let sort = query.sort.as_deref().unwrap_or("retained_bytes");
    if !matches!(sort, "retained_bytes" | "cpu_time_ns" | "mailbox_bytes" | "recent") {
        return Err(bad_request(
            "sort must be retained_bytes, cpu_time_ns, mailbox_bytes, or recent",
        ));
    }
    let process = target(&state, process_id).await?;
    let page = state.runtime.actors(&process, query.cursor.as_deref(), limit, sort)
        .await.map_err(runtime_failure)?;
    if page.api_version != API_VERSION
        || page.actors.len() > usize::from(limit)
        || page.next_cursor.as_ref().is_some_and(|cursor| cursor.len() > 1024)
    {
        return Err(ApiError(
            StatusCode::BAD_GATEWAY,
            "runtime returned an invalid actor page".into(),
            false,
        ));
    }
    Ok(Json(page))
}

async fn scale_group(
    State(state): State<AppState>,
    Path((process_id, group)): Path<(Uuid, String)>,
    Json(request): Json<ScaleGroupRequest>,
) -> Result<Json<OperationAccepted>, ApiError> {
    validate_api_version(request.api_version).map_err(|e| bad_request(e.to_string()))?;
    validate_resource_name(&group).map_err(|e| bad_request(e.to_string()))?;
    validate_replica_count(request.desired_replicas).map_err(|e| bad_request(e.to_string()))?;
    let process = target(&state, process_id).await?;
    let (operation, duplicate) = record_intent(&state, OperationIntent {
        idempotency_key: request.idempotency_key,
        kind: "scale_group".into(),
        target: format!("process:{process_id}/group:{group}"),
        // Until principal-aware RBAC lands, this identifies the shared local
        // operator credential without pretending to identify an individual.
        principal: "shared-token:local-operator".into(),
        request_fingerprint: command_fingerprint(&request)?,
        safe_summary: format!("Set group {group} desired replicas to {}", request.desired_replicas),
        correlation_id: None,
    }).await?;
    if duplicate {
        if let Some(accepted) = accepted_from_record(&operation)? {
            return Ok(Json(accepted));
        }
        if operation.status == OperationStatus::Failed {
            return Err(ApiError(
                StatusCode::CONFLICT,
                "operation already failed; use a new idempotency key for a new attempt".into(),
                false,
            ));
        }
    }
    match state.runtime.scale_group(&process, &group, &request).await {
        Ok(accepted) => {
            record_runtime_acceptance(&state, operation.operation_id, &accepted).await?;
            Ok(Json(OperationAccepted {
                api_version: API_VERSION,
                operation_id: accepted.operation_id,
                accepted_at_unix_ms: accepted.accepted_at_unix_ms,
                message: "Runtime accepted the operation".into(),
            }))
        }
        Err(error @ RuntimeCommandError::Rejected { status, .. }) => {
            record_runtime_rejection(
                &state,
                operation.operation_id,
                status,
                "Runtime definitively rejected the command",
            )
            .await?;
            Err(runtime_command_failure(error))
        }
        Err(error @ RuntimeCommandError::OutcomeUnknown(_)) => {
            record_dispatch_unknown(
                &state,
                operation.operation_id,
                "Runtime response was not received; retry only with the same idempotency key",
            )
            .await?;
            Err(runtime_command_failure(error))
        }
    }
}

async fn deploy(
    State(state): State<AppState>,
    Path(process_id): Path<Uuid>,
    Json(request): Json<DeployRequest>,
) -> Result<Json<OperationAccepted>, ApiError> {
    validate_api_version(request.api_version).map_err(|e| bad_request(e.to_string()))?;
    validate_resource_name(&request.application).map_err(|e| bad_request(e.to_string()))?;
    validate_resource_name(&request.actor_type).map_err(|e| bad_request(e.to_string()))?;
    validate_resource_name(&request.group).map_err(|e| bad_request(e.to_string()))?;
    validate_resource_name(&request.version).map_err(|e| bad_request(e.to_string()))?;
    validate_replica_count(request.replicas).map_err(|e| bad_request(e.to_string()))?;
    let process = target(&state, process_id).await?;
    let (operation, duplicate) = record_intent(&state, OperationIntent {
        idempotency_key: request.idempotency_key,
        kind: "deploy".into(),
        target: format!(
            "process:{process_id}/application:{}/group:{}",
            request.application, request.group
        ),
        principal: "shared-token:local-operator".into(),
        request_fingerprint: command_fingerprint(&request)?,
        safe_summary: format!(
            "Deploy {} version {} with {} replicas",
            request.application, request.version, request.replicas
        ),
        correlation_id: None,
    }).await?;
    if duplicate {
        if let Some(accepted) = accepted_from_record(&operation)? {
            return Ok(Json(accepted));
        }
        if operation.status == OperationStatus::Failed {
            return Err(ApiError(StatusCode::CONFLICT, "operation already failed; use a new idempotency key for a new attempt".into(), false));
        }
    }
    match state.runtime.deploy(&process, &request).await {
        Ok(accepted) => {
            record_runtime_acceptance(&state, operation.operation_id, &accepted).await?;
            Ok(Json(OperationAccepted {
                api_version: API_VERSION,
                operation_id: accepted.operation_id,
                accepted_at_unix_ms: accepted.accepted_at_unix_ms,
                message: "Runtime accepted the operation".into(),
            }))
        }
        Err(error @ RuntimeCommandError::Rejected { .. }) => {
            record_runtime_rejection(
                &state,
                operation.operation_id,
                "Runtime definitively rejected the command",
            )
            .await?;
            Err(runtime_command_failure(error))
        }
        Err(error @ RuntimeCommandError::OutcomeUnknown(_)) => {
            record_dispatch_unknown(
                &state,
                operation.operation_id,
                "Runtime response was not received; retry only with the same idempotency key",
            )
            .await?;
            Err(runtime_command_failure(error))
        }
    }
}

#[derive(Deserialize)]
struct AuditEventsQuery {
    before_sequence: Option<i64>,
    limit: Option<u16>,
}

async fn get_operation(
    State(state): State<AppState>,
    Path(operation_id): Path<Uuid>,
) -> Result<Json<OperationRecord>, ApiError> {
    let ledger = state.ledger.clone();
    let operation = tokio::task::spawn_blocking(move || ledger.get_operation(operation_id))
        .await
        .map_err(|error| ledger_failure(anyhow::anyhow!("ledger worker failed: {error}")))?
        .map_err(ledger_failure)?;
    operation.map(Json).ok_or_else(|| {
        ApiError(StatusCode::NOT_FOUND, "unknown operation ID".into(), false)
    })
}

async fn list_audit_events(
    State(state): State<AppState>,
    Query(query): Query<AuditEventsQuery>,
) -> Result<Json<AuditPage>, ApiError> {
    let limit = query.limit.unwrap_or(100);
    if !(1..=500).contains(&limit) {
        return Err(bad_request("audit page limit must be between 1 and 500"));
    }
    if query.before_sequence.is_some_and(|sequence| sequence <= 0) {
        return Err(bad_request("before_sequence must be a positive sequence"));
    }
    let ledger = state.ledger.clone();
    let page = tokio::task::spawn_blocking(move || {
        ledger.list_audit(query.before_sequence, limit)
    })
    .await
    .map_err(|error| ledger_failure(anyhow::anyhow!("ledger worker failed: {error}")))?
    .map_err(ledger_failure)?;
    Ok(Json(page))
}

async fn restart_actor(
    State(state): State<AppState>,
    Path((process_id, actor_id)): Path<(Uuid, Uuid)>,
    Json(request): Json<RestartActorRequest>,
) -> Result<Json<OperationAccepted>, ApiError> {
    validate_api_version(request.api_version).map_err(|e| bad_request(e.to_string()))?;
    if request.actor.id != actor_id || request.actor.generation == 0 {
        return Err(bad_request("actor reference does not match path or has generation zero"));
    }
    if request.reason.trim().is_empty() || request.reason.len() > 512 {
        return Err(bad_request("reason must contain 1 to 512 bytes"));
    }
    let process = target(&state, process_id).await?;
    let actor: ActorRef = request.actor.clone();
    let (operation, duplicate) = record_intent(&state, OperationIntent {
        idempotency_key: request.idempotency_key,
        kind: "restart_actor".into(),
        target: format!("process:{process_id}/actor:{}/generation:{}", actor.id, actor.generation),
        principal: "shared-token:local-operator".into(),
        request_fingerprint: command_fingerprint(&request)?,
        safe_summary: format!(
            "Request restart for actor {} generation {}",
            actor.id, actor.generation
        ),
        correlation_id: None,
    }).await?;
    if duplicate {
        if let Some(accepted) = accepted_from_record(&operation)? {
            return Ok(Json(accepted));
        }
        if operation.status == OperationStatus::Failed {
            return Err(ApiError(StatusCode::CONFLICT, "operation already failed; use a new idempotency key for a new attempt".into(), false));
        }
    }
    match state.runtime.restart_actor(&process, &actor, &request).await {
        Ok(accepted) => {
            record_runtime_acceptance(&state, operation.operation_id, &accepted).await?;
            Ok(Json(OperationAccepted {
                api_version: API_VERSION,
                operation_id: accepted.operation_id,
                accepted_at_unix_ms: accepted.accepted_at_unix_ms,
                message: "Runtime accepted the operation".into(),
            }))
        }
        Err(error @ RuntimeCommandError::Rejected { .. }) => {
            record_runtime_rejection(
                &state,
                operation.operation_id,
                "Runtime definitively rejected the command",
            )
            .await?;
            Err(runtime_command_failure(error))
        }
        Err(error @ RuntimeCommandError::OutcomeUnknown(_)) => {
            record_dispatch_unknown(
                &state,
                operation.operation_id,
                "Runtime response was not received; retry only with the same idempotency key",
            )
            .await?;
            Err(runtime_command_failure(error))
        }
    }
}

fn harden_api_response(mut response: Response) -> Response {
    response.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    response.headers_mut().insert(
        axum::http::HeaderName::from_static("x-content-type-options"),
        axum::http::HeaderValue::from_static("nosniff"),
    );
    response
}

pub fn router(state: AppState, token: std::sync::Arc<str>) -> Router {
    let api = Router::new()
        .route("/processes", get(list_processes))
        .route("/processes/{process_id}/snapshot", get(process_snapshot))
        .route("/processes/{process_id}/actors", get(process_actors))
        .route("/processes/{process_id}/groups/{group}/scale", post(scale_group))
        .route("/processes/{process_id}/deployments", post(deploy))
        .route("/processes/{process_id}/actors/{actor_id}/restart", post(restart_actor))
        .route("/operations/{operation_id}", get(get_operation))
        .route("/audit/events", get(list_audit_events))
        .layer(DefaultBodyLimit::max(64 * 1024))
        .layer(middleware::from_fn_with_state(token, require_bearer))
        .layer(middleware::map_response(harden_api_response));

    Router::new()
        .route("/healthz", get(|| async { StatusCode::NO_CONTENT }))
        .route("/", get(crate::ui::index))
        .route("/assets/app.js", get(crate::ui::app_js))
        .nest("/api/v1", api)
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protocol_version_mismatch_is_rejected_before_runtime_dispatch() {
        assert!(validate_api_version(API_VERSION + 1).is_err());
    }
    #[test]
    fn authenticated_api_responses_disable_caching_and_sniffing() {
        let response = harden_api_response(Response::new(axum::body::Body::empty()));
        assert_eq!(response.headers()[axum::http::header::CACHE_CONTROL], "no-store");
        assert_eq!(
            response.headers()[axum::http::HeaderName::from_static("x-content-type-options")],
            "nosniff"
        );
    }

}
