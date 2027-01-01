use std::{collections::HashSet, fmt::Write as _};

use atto_control_protocol::{
    API_VERSION, ActorPage, ActorRef, DeployRequest, OperationAccepted, ProcessGeneration,
    ProcessId, ProcessSnapshot, RestartActorRequest, RuntimeError, ScaleGroupRequest,
    upgrade::plan::{LiveUpgradePlanRequest, SupervisorInventory, SupervisorQuery, UpgradePlan},
    validate_api_version, validate_idempotency_key, validate_memory_limit,
    validate_process_generation, validate_replica_count, validate_resource_name,
};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::StatusCode,
    middleware,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    AppState,
    auth::require_bearer,
    ledger::{
        AuditPage, OperationIntent, OperationRecord, OperationStatus,
        desired_scale::{
            Decision, DesiredAdmissionError, DesiredScale, validate_dispatch_snapshot,
        },
    },
    runtime::{RuntimeHttpError, RuntimeOperations, RuntimeTarget},
};

#[derive(Serialize)]
struct ErrorBody {
    error: RuntimeError,
}

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    code: String,
    message: String,
    retryable: bool,
}

impl ApiError {
    fn new(
        status: StatusCode,
        code: impl Into<String>,
        message: impl Into<String>,
        retryable: bool,
    ) -> Self {
        Self {
            status,
            code: code.into(),
            message: message.into(),
            retryable,
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = Json(ErrorBody {
            error: RuntimeError {
                code: self.code,
                message: self.message,
                retryable: self.retryable,
            },
        });
        (self.status, body).into_response()
    }
}

fn bad_request(message: impl Into<String>) -> ApiError {
    ApiError::new(StatusCode::BAD_REQUEST, "invalid_request", message, false)
}

pub(crate) async fn harden_api_response(mut response: Response) -> Response {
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

async fn target(state: &AppState, process_id: Uuid) -> Result<RuntimeTarget, ApiError> {
    state.registry.get(process_id).await.ok_or_else(|| {
        ApiError::new(
            StatusCode::NOT_FOUND,
            "unknown_process",
            "unknown process ID",
            false,
        )
    })
}

fn runtime_failure(error: anyhow::Error) -> ApiError {
    if let Some(runtime_error) = error.downcast_ref::<crate::runtime::RuntimeHttpError>() {
        let status = if (400..500).contains(&runtime_error.status) {
            StatusCode::from_u16(runtime_error.status).unwrap_or(StatusCode::BAD_GATEWAY)
        } else {
            StatusCode::BAD_GATEWAY
        };
        return ApiError::new(
            status,
            runtime_error.code.clone(),
            runtime_error.message.clone(),
            runtime_error.retryable,
        );
    }
    ApiError::new(
        StatusCode::BAD_GATEWAY,
        "runtime_unavailable",
        format!("{error:#}"),
        true,
    )
}

fn ledger_failure(error: impl std::fmt::Display) -> ApiError {
    tracing::error!(error = %error, "durable operation ledger failure");
    ApiError::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "operation_ledger_unavailable",
        "durable operation ledger unavailable; mutation was not acknowledged",
        true,
    )
}

fn command_fingerprint<T: Serialize>(value: &T) -> Result<String, ApiError> {
    let bytes = serde_json::to_vec(value)
        .map_err(|_| bad_request("command could not be normalized for idempotency"))?;
    let digest = Sha256::digest(bytes);
    let mut encoded = String::with_capacity(64);
    for byte in digest {
        let _ = write!(&mut encoded, "{byte:02x}");
    }
    Ok(encoded)
}

async fn record_intent(
    state: &AppState,
    intent: OperationIntent,
) -> Result<(OperationRecord, bool), ApiError> {
    let ledger = state.ledger.clone();
    tokio::task::spawn_blocking(move || ledger.record_intent(&intent))
        .await
        .map_err(ledger_failure)?
        .map_err(|error| {
            if error
                .to_string()
                .contains("idempotency key was already used for a different command")
            {
                ApiError::new(
                    StatusCode::CONFLICT,
                    "idempotency_key_conflict",
                    "idempotency key already identifies a different command",
                    false,
                )
            } else {
                ledger_failure(error)
            }
        })
}

fn accepted_from_record(record: &OperationRecord) -> Result<Option<OperationAccepted>, ApiError> {
    if !matches!(
        &record.status,
        OperationStatus::Accepted | OperationStatus::Running | OperationStatus::Converged
    ) {
        return Ok(None);
    }
    let operation_id = record.runtime_operation_id.ok_or_else(|| {
        ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "missing_runtime_receipt",
            "accepted operation is missing its runtime receipt",
            false,
        )
    })?;
    let accepted_at_unix_ms = record.runtime_accepted_at_unix_ms.ok_or_else(|| {
        ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "missing_runtime_timestamp",
            "accepted operation is missing its runtime timestamp",
            false,
        )
    })?;
    Ok(Some(OperationAccepted {
        api_version: API_VERSION,
        operation_id,
        accepted_at_unix_ms,
        message: record
            .runtime_message
            .clone()
            .unwrap_or_else(|| "Runtime accepted the operation".to_owned()),
    }))
}

// A committed intent is the only dispatch admission. Pending duplicates are
// ambiguous (including a crash before send); do not automatically resend until
// runtime-side durable deduplication and recovery are qualified.
fn replay_mutation(record: &OperationRecord) -> Result<OperationAccepted, ApiError> {
    if let Some(mut accepted) = accepted_from_record(record)? {
        accepted.message =
            "Historical runtime acceptance; inspect operation for current status".into();
        return Ok(accepted);
    }
    Err(ApiError::new(
        StatusCode::CONFLICT,
        "operation_recovery_required",
        "Existing command cannot be dispatched again; inspect its durable record",
        false,
    ))
}

async fn record_runtime_acceptance(
    state: &AppState,
    operation_id: Uuid,
    accepted: &OperationAccepted,
) -> Result<OperationAccepted, ApiError> {
    if accepted.api_version != API_VERSION
        || accepted.operation_id.is_nil()
        || accepted.accepted_at_unix_ms == 0
        || accepted.accepted_at_unix_ms > i64::MAX as u64
    {
        record_dispatch_unknown(
            state,
            operation_id,
            "Runtime receipt was invalid; inspect the durable operation before any further dispatch",
        )
        .await?;
        return Err(ApiError::new(
            StatusCode::BAD_GATEWAY,
            "invalid_runtime_receipt",
            "runtime returned an invalid operation receipt",
            true,
        ));
    }
    let ledger = state.ledger.clone();
    let runtime_id = accepted.operation_id;
    let accepted_at = accepted.accepted_at_unix_ms;
    let message = "Runtime accepted the operation".to_owned();
    let record = tokio::task::spawn_blocking(move || {
        ledger.accept_runtime_operation(operation_id, runtime_id, accepted_at, &message)
    })
    .await
    .map_err(ledger_failure)?
    .map_err(ledger_failure)?;
    accepted_from_record(&record)?.ok_or_else(|| {
        ApiError::new(
            StatusCode::CONFLICT,
            "runtime_receipt_not_accepted",
            "operation is no longer in an accepted state",
            false,
        )
    })
}

async fn record_dispatch_unknown(
    state: &AppState,
    operation_id: Uuid,
    summary: &'static str,
) -> Result<(), ApiError> {
    let ledger = state.ledger.clone();
    tokio::task::spawn_blocking(move || {
        ledger.record_dispatch_unknown(operation_id, "runtime_outcome_unknown", summary)
    })
    .await
    .map_err(ledger_failure)?
    .map(|_| ())
    .map_err(ledger_failure)
}

async fn record_runtime_rejection(
    state: &AppState,
    operation_id: Uuid,
    status: u16,
    summary: &'static str,
) -> Result<(), ApiError> {
    let ledger = state.ledger.clone();
    let reason_code = format!("runtime_http_{status}");
    tokio::task::spawn_blocking(move || {
        ledger.record_runtime_rejection(operation_id, &reason_code, summary)
    })
    .await
    .map_err(ledger_failure)?
    .map(|_| ())
    .map_err(ledger_failure)
}

fn is_definitive_runtime_rejection(error: &anyhow::Error) -> Option<u16> {
    error
        .downcast_ref::<RuntimeHttpError>()
        .filter(|runtime| {
            (400..500).contains(&runtime.status)
                && !matches!(runtime.status, 408 | 429)
                && !runtime.retryable
                && !runtime.code.trim().is_empty()
                && runtime.code != "invalid_runtime_error"
        })
        .map(|runtime| runtime.status)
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
    validate_process_generation(snapshot.process_generation)
        .map_err(|_| "runtime returned a nil process generation".to_owned())?;
    if snapshot.memory.freed_total_bytes > snapshot.memory.allocated_total_bytes {
        return Err("runtime process freed-byte counter exceeds cumulative allocations".into());
    }
    if !atto_control_protocol::observability::valid_state_counts(
        snapshot.actor_count,
        snapshot.running_actor_count,
        snapshot.suspended_actor_count,
    ) {
        return Err("runtime process state counts exceed total actor count".into());
    }
    if snapshot
        .cpu
        .utilization_percent
        .is_some_and(|value| !value.is_finite() || value < 0.0)
    {
        return Err("runtime process CPU utilization is not a finite non-negative value".into());
    }
    let mut group_names = HashSet::new();
    for group in &snapshot.groups {
        validate_resource_name(&group.name)
            .map_err(|_| "runtime returned an invalid actor-group name".to_owned())?;
        if !group_names.insert(group.name.as_str()) {
            return Err("runtime returned duplicate actor-group names".into());
        }
    }
    Ok(snapshot)
}

#[derive(Serialize)]
struct ProcessListEntry {
    process_id: ProcessId,
    snapshot: Option<ProcessSnapshot>,
    error: Option<String>,
}

async fn inspect_process(state: AppState, process: RuntimeTarget) -> ProcessListEntry {
    match state.runtime.snapshot(&process).await {
        Ok(snapshot) => match validate_snapshot(&process, snapshot) {
            Ok(snapshot) => ProcessListEntry {
                process_id: process.process_id.clone(),
                snapshot: Some(snapshot),
                error: None,
            },
            Err(error) => ProcessListEntry {
                process_id: process.process_id.clone(),
                snapshot: None,
                error: Some(error),
            },
        },
        Err(error) => ProcessListEntry {
            process_id: process.process_id.clone(),
            snapshot: None,
            error: Some(format!("{error:#}")),
        },
    }
}

async fn list_processes(State(state): State<AppState>) -> Json<Vec<ProcessListEntry>> {
    // Bounded fan-out avoids serial timeout multiplication while limiting
    // concurrent probes against a large runtime fleet.
    const MAX_IN_FLIGHT: usize = 16;
    let mut pending = state.registry.list().await.into_iter();
    let mut tasks = tokio::task::JoinSet::new();

    for _ in 0..MAX_IN_FLIGHT {
        if let Some(process) = pending.next() {
            let state = state.clone();
            tasks.spawn(async move { inspect_process(state, process).await });
        }
    }

    let mut result = Vec::new();
    while let Some(joined) = tasks.join_next().await {
        match joined {
            Ok(entry) => result.push(entry),
            Err(error) => tracing::error!(%error, "process snapshot task failed"),
        }
        if let Some(process) = pending.next() {
            let state = state.clone();
            tasks.spawn(async move { inspect_process(state, process).await });
        }
    }
    result.sort_by_key(|entry| entry.process_id.0);
    Json(result)
}

async fn process_snapshot(
    State(state): State<AppState>,
    Path(process_id): Path<Uuid>,
) -> Result<Json<ProcessSnapshot>, ApiError> {
    let process = target(&state, process_id).await?;
    let snapshot = state
        .runtime
        .snapshot(&process)
        .await
        .map_err(runtime_failure)?;
    let snapshot = validate_snapshot(&process, snapshot).map_err(|message| {
        ApiError::new(
            StatusCode::BAD_GATEWAY,
            "invalid_runtime_snapshot",
            message,
            false,
        )
    })?;
    Ok(Json(snapshot))
}

async fn read_supervisor_inventory(
    state: &AppState,
    process_id: Uuid,
    group: &str,
    query: &SupervisorQuery,
) -> Result<SupervisorInventory, ApiError> {
    validate_resource_name(group).map_err(|e| bad_request(e.to_string()))?;
    if process_id.is_nil() {
        return Err(bad_request("process ID must not be nil"));
    }
    query.validate().map_err(|e| bad_request(e.to_string()))?;
    let process = target(state, process_id).await?;
    let inventory = state
        .runtime
        .supervisor_inventory(&process, group, query)
        .await
        .map_err(runtime_failure)?;
    inventory
        .validate(&process.process_id, group, query)
        .map_err(|error| {
            ApiError::new(
                StatusCode::BAD_GATEWAY,
                "invalid_runtime_supervisor_inventory",
                error.to_string(),
                false,
            )
        })?;
    Ok(inventory)
}

async fn supervisor_inventory(
    State(state): State<AppState>,
    Path((process_id, group)): Path<(Uuid, String)>,
    Query(query): Query<SupervisorQuery>,
) -> Result<Json<SupervisorInventory>, ApiError> {
    Ok(Json(
        read_supervisor_inventory(&state, process_id, &group, &query).await?,
    ))
}

// POST keeps the candidate descriptor in the request body. Planning only reads
// inventory and computes an advisory response, with no operation or audit intent.
async fn live_upgrade_plan(
    State(state): State<AppState>,
    Json(request): Json<LiveUpgradePlanRequest>,
) -> Result<Json<UpgradePlan>, ApiError> {
    request.validate().map_err(|e| bad_request(e.to_string()))?;
    let inventory = read_supervisor_inventory(
        &state,
        request.process_id.0,
        &request.group,
        &request.query(),
    )
    .await?;
    let plan = request.plan(&inventory).map_err(|error| {
        ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "upgrade_plan_rejected",
            error.to_string(),
            false,
        )
    })?;
    Ok(Json(plan))
}

#[derive(Deserialize)]
struct ActorListQuery {
    process_generation: Option<Uuid>,
    cursor: Option<String>,
    limit: Option<u16>,
    sort: Option<String>,
}

fn validate_actor_page(
    target: &RuntimeTarget,
    expected_process_generation: ProcessGeneration,
    page: ActorPage,
    limit: u16,
) -> Result<ActorPage, String> {
    if page.api_version != API_VERSION {
        return Err("runtime returned an unsupported actor-page API version".into());
    }
    if page.process_id != target.process_id {
        return Err(
            "runtime actor page process identity does not match its registered endpoint".into(),
        );
    }
    validate_process_generation(page.process_generation)
        .map_err(|_| "runtime returned a nil actor-page process generation".to_owned())?;
    if page.process_generation != expected_process_generation {
        return Err("runtime actor page belongs to a different process incarnation".into());
    }
    if page.actors.len() > usize::from(limit) {
        return Err("runtime returned more actors than the requested page limit".into());
    }
    if page
        .next_cursor
        .as_ref()
        .is_some_and(|cursor| cursor.is_empty() || cursor.len() > 1024)
    {
        return Err("runtime returned an invalid next-page cursor".into());
    }
    let mut actor_refs = HashSet::new();
    for actor in &page.actors {
        if actor.actor.id.is_nil() || actor.actor.generation == 0 {
            return Err("runtime returned an actor without a valid generation identity".into());
        }
        if !actor_refs.insert((actor.actor.id, actor.actor.generation)) {
            return Err("runtime returned a duplicate actor generation in one page".into());
        }
        validate_resource_name(&actor.group)
            .map_err(|_| "runtime returned an invalid actor-group name".to_owned())?;
        if actor.memory.freed_total_bytes > actor.memory.allocated_total_bytes {
            return Err("actor freed-byte counter exceeds cumulative allocations".into());
        }
        if actor.mailbox.messages_processed_total > actor.mailbox.messages_received_total {
            return Err("actor mailbox processed count exceeds received count".into());
        }
    }
    Ok(page)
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
    if query
        .cursor
        .as_ref()
        .is_some_and(|cursor| cursor.len() > 1024)
    {
        return Err(bad_request("actor cursor exceeds 1024 bytes"));
    }
    let process_generation = query
        .process_generation
        .ok_or_else(|| bad_request("process_generation is required"))?;
    validate_process_generation(process_generation).map_err(|e| bad_request(e.to_string()))?;
    let sort = query.sort.as_deref().unwrap_or("retained_bytes");
    if !matches!(
        sort,
        "retained_bytes" | "cpu_time_ns" | "mailbox_bytes" | "recent"
    ) {
        return Err(bad_request(
            "sort must be retained_bytes, cpu_time_ns, mailbox_bytes, or recent",
        ));
    }
    let process = target(&state, process_id).await?;
    let page = state
        .runtime
        .actors(
            &process,
            process_generation,
            query.cursor.as_deref(),
            limit,
            sort,
        )
        .await
        .map_err(runtime_failure)?;
    let page =
        validate_actor_page(&process, process_generation, page, limit).map_err(|message| {
            ApiError::new(
                StatusCode::BAD_GATEWAY,
                "invalid_runtime_actor_page",
                message,
                false,
            )
        })?;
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
    atto_control_protocol::validate_scale_generation(request.expected_generation)
        .map_err(|e| bad_request(e.to_string()))?;
    validate_idempotency_key(request.idempotency_key).map_err(|e| bad_request(e.to_string()))?;
    validate_process_generation(request.expected_process_generation)
        .map_err(|e| bad_request(e.to_string()))?;
    let process = target(&state, process_id).await?;
    let permit = state
        .reconciliation_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| {
            ApiError::new(
                StatusCode::TOO_MANY_REQUESTS,
                "mutation_busy",
                "mutation capacity exhausted",
                true,
            )
        })?;
    // The worker owns capacity before intent admission and until the single
    // attempt and its ledger result finish, regardless of HTTP cancellation.
    tokio::spawn(async move {
        let _permit = permit;
        let (operation, duplicate) = record_intent(
            &state,
            OperationIntent {
                idempotency_key: request.idempotency_key,
                kind: "scale_group".into(),
                target: format!(
                    "process:{process_id}/process-generation:{}/group:{group}",
                    request.expected_process_generation
                ),
                principal: "shared-token:local-operator".into(),
                request_fingerprint: command_fingerprint(&request)?,
                safe_summary: format!(
                    "Set group {group} desired replicas to {}",
                    request.desired_replicas
                ),
                correlation_id: None,
            },
        )
        .await?;
        if duplicate {
            return replay_mutation(&operation).map(Json);
        }
        send_scale_intent(&state, &process, &group, &request, operation).await
    })
    .await
    .map_err(ledger_failure)?
}

async fn send_scale_intent(
    state: &AppState,
    process: &RuntimeTarget,
    group: &str,
    request: &ScaleGroupRequest,
    operation: OperationRecord,
) -> Result<Json<OperationAccepted>, ApiError> {
    match state.runtime.scale_group(process, group, request).await {
        Ok(accepted) => {
            let receipt =
                record_runtime_acceptance(state, operation.operation_id, &accepted).await?;
            Ok(Json(receipt))
        }
        Err(error) => {
            if let Some(status) = is_definitive_runtime_rejection(&error) {
                record_runtime_rejection(
                    state,
                    operation.operation_id,
                    status,
                    "Runtime definitively rejected the scale request",
                )
                .await?;
            } else {
                record_dispatch_unknown(
                    state,
                    operation.operation_id,
                    "Runtime outcome is unknown; inspect the durable operation before any further dispatch",
                )
                .await?;
            }
            Err(runtime_failure(error))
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
    validate_idempotency_key(request.idempotency_key).map_err(|e| bad_request(e.to_string()))?;
    validate_process_generation(request.expected_process_generation)
        .map_err(|e| bad_request(e.to_string()))?;
    validate_memory_limit(request.memory_limit_bytes_per_actor)
        .map_err(|e| bad_request(e.to_string()))?;
    if matches!(
        &request.state_model,
        atto_control_protocol::GroupStateModel::Singleton
            | atto_control_protocol::GroupStateModel::StatefulUnmanaged
    ) && request.replicas != 1
    {
        return Err(bad_request(
            "singleton and stateful-unmanaged groups must be deployed with exactly one replica",
        ));
    }
    let process = target(&state, process_id).await?;
    let permit = state
        .reconciliation_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| {
            ApiError::new(
                StatusCode::TOO_MANY_REQUESTS,
                "mutation_busy",
                "mutation capacity exhausted",
                true,
            )
        })?;
    // The worker owns capacity before intent admission and until the single
    // attempt and its ledger result finish, regardless of HTTP cancellation.
    tokio::spawn(async move {
        let _permit = permit;
        let (operation, duplicate) = record_intent(
            &state,
            OperationIntent {
                idempotency_key: request.idempotency_key,
                kind: "deploy".into(),
                target: format!(
                    "process:{process_id}/process-generation:{}/application:{}/group:{}",
                    request.expected_process_generation, request.application, request.group
                ),
                principal: "shared-token:local-operator".into(),
                request_fingerprint: command_fingerprint(&request)?,
                safe_summary: format!(
                    "Deploy {} version {} with {} replicas",
                    request.application, request.version, request.replicas
                ),
                correlation_id: None,
            },
        )
        .await?;
        if duplicate {
            return replay_mutation(&operation).map(Json);
        }
        match state.runtime.deploy(&process, &request).await {
            Ok(accepted) => {
                let receipt = record_runtime_acceptance(&state, operation.operation_id, &accepted).await?;
                Ok(Json(receipt))
            }
            Err(error) => {
                if let Some(status) = is_definitive_runtime_rejection(&error) {
                    record_runtime_rejection(
                        &state,
                        operation.operation_id,
                        status,
                        "Runtime definitively rejected the deployment request",
                    )
                    .await?;
                } else {
                    record_dispatch_unknown(
                        &state,
                        operation.operation_id,
                        "Runtime outcome is unknown; inspect the durable operation before any further dispatch",
                    )
                    .await?;
                }
                Err(runtime_failure(error))
            }
        }
    }).await.map_err(ledger_failure)?
}

async fn restart_actor(
    State(state): State<AppState>,
    Path((process_id, actor_id)): Path<(Uuid, Uuid)>,
    Json(request): Json<RestartActorRequest>,
) -> Result<Json<OperationAccepted>, ApiError> {
    validate_api_version(request.api_version).map_err(|e| bad_request(e.to_string()))?;
    validate_idempotency_key(request.idempotency_key).map_err(|e| bad_request(e.to_string()))?;
    validate_process_generation(request.expected_process_generation)
        .map_err(|e| bad_request(e.to_string()))?;
    if request.actor.id.is_nil() || request.actor.id != actor_id || request.actor.generation == 0 {
        return Err(bad_request(
            "actor reference does not match path or has generation zero",
        ));
    }
    if request.reason.trim().is_empty() || request.reason.len() > 512 {
        return Err(bad_request("reason must contain 1 to 512 bytes"));
    }
    let process = target(&state, process_id).await?;
    let actor: ActorRef = request.actor.clone();
    let permit = state
        .reconciliation_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| {
            ApiError::new(
                StatusCode::TOO_MANY_REQUESTS,
                "mutation_busy",
                "mutation capacity exhausted",
                true,
            )
        })?;
    // The worker owns capacity before intent admission and until the single
    // attempt and its ledger result finish, regardless of HTTP cancellation.
    tokio::spawn(async move {
        let _permit = permit;
        let (operation, duplicate) = record_intent(
            &state,
            OperationIntent {
                idempotency_key: request.idempotency_key,
                kind: "restart_actor".into(),
                target: format!(
                    "process:{process_id}/process-generation:{}/actor:{}/generation:{}",
                    request.expected_process_generation, actor.id, actor.generation
                ),
                principal: "shared-token:local-operator".into(),
                request_fingerprint: command_fingerprint(&request)?,
                safe_summary: format!(
                    "Request restart for actor {} generation {}",
                    actor.id, actor.generation
                ),
                correlation_id: None,
            },
        )
        .await?;
        if duplicate {
            return replay_mutation(&operation).map(Json);
        }
        match state
            .runtime
            .restart_actor(&process, &actor, &request)
            .await
        {
            Ok(accepted) => {
                let receipt = record_runtime_acceptance(&state, operation.operation_id, &accepted).await?;
                Ok(Json(receipt))
            }
            Err(error) => {
                if let Some(status) = is_definitive_runtime_rejection(&error) {
                    record_runtime_rejection(
                        &state,
                        operation.operation_id,
                        status,
                        "Runtime definitively rejected the actor restart request",
                    )
                    .await?;
                } else {
                    record_dispatch_unknown(
                        &state,
                        operation.operation_id,
                        "Runtime outcome is unknown; inspect the durable operation before any further dispatch",
                    )
                    .await?;
                }
                Err(runtime_failure(error))
            }
        }
    }).await.map_err(ledger_failure)?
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
    let result = tokio::task::spawn_blocking(move || ledger.get_operation(operation_id))
        .await
        .map_err(ledger_failure)?
        .map_err(ledger_failure)?;
    result.map(Json).ok_or_else(|| {
        ApiError::new(
            StatusCode::NOT_FOUND,
            "unknown_operation",
            "unknown operation ID",
            false,
        )
    })
}

// Blocking work retains its permit even if the waiting HTTP future is dropped.
async fn slot_blocking<T: Send + 'static>(
    permit: tokio::sync::OwnedSemaphorePermit,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<(tokio::sync::OwnedSemaphorePermit, T), ApiError> {
    tokio::task::spawn_blocking(move || {
        let result = work();
        (permit, result)
    })
    .await
    .map_err(ledger_failure)
}

/// Explicit authenticated poll; ordinary GET remains read-only.
async fn reconcile_operation(
    State(state): State<AppState>,
    Path(operation_id): Path<Uuid>,
) -> Result<Json<OperationRecord>, ApiError> {
    let permit = state
        .reconciliation_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| {
            ApiError::new(
                StatusCode::TOO_MANY_REQUESTS,
                "reconciliation_busy",
                "reconciliation capacity exhausted",
                true,
            )
        })?;
    let ledger = state.ledger.clone();
    let (permit, lookup) =
        slot_blocking(permit, move || ledger.get_operation(operation_id)).await?;
    let current = lookup.map_err(ledger_failure)?.ok_or_else(|| {
        ApiError::new(
            StatusCode::NOT_FOUND,
            "unknown_operation",
            "unknown operation ID",
            false,
        )
    })?;
    if matches!(
        &current.status,
        OperationStatus::Converged | OperationStatus::Failed
    ) {
        return Ok(Json(current));
    }
    let expected = current.receipt_identity().map_err(|_| {
        ApiError::new(
            StatusCode::CONFLICT,
            "receipt_required",
            "durable runtime receipt required",
            false,
        )
    })?;
    let process = target(&state, expected.process_id).await?;
    // Authentication is provided by the configured runtime client (HTTPS or
    // operator-trusted loopback). The operator cannot submit an observation.
    let report = state
        .runtime
        .operation_observation(&process, expected)
        .await
        .map_err(|_| {
            ApiError::new(
                StatusCode::BAD_GATEWAY,
                "runtime_observation_unavailable",
                "runtime observation unavailable or invalid",
                true,
            )
        })?;
    let ledger = state.ledger.clone();
    let updated = tokio::task::spawn_blocking(move || {
        // Keep the slot until the blocking transaction finishes, even if the
        // HTTP caller disconnects while the commit is in progress.
        let _permit = permit;
        ledger.reconcile_observation(operation_id, true, report)
    })
    .await
    .map_err(ledger_failure)?
    .map_err(ledger_failure)?;
    Ok(Json(updated))
}

/// Recovery accepts no caller receipt and never reissues a pending command.
async fn recover_operation(
    State(state): State<AppState>,
    Path(operation_id): Path<Uuid>,
) -> Result<Json<OperationRecord>, ApiError> {
    let permit = state
        .reconciliation_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| {
            ApiError::new(
                StatusCode::TOO_MANY_REQUESTS,
                "reconciliation_busy",
                "reconciliation capacity exhausted",
                true,
            )
        })?;
    let ledger = state.ledger.clone();
    let (permit, lookup) =
        slot_blocking(permit, move || ledger.get_operation(operation_id)).await?;
    let current = lookup.map_err(ledger_failure)?.ok_or_else(|| {
        ApiError::new(
            StatusCode::NOT_FOUND,
            "unknown_operation",
            "unknown operation ID",
            false,
        )
    })?;
    if current.status != OperationStatus::Pending {
        return Ok(Json(current));
    }
    let expected = current.recovery_identity().map_err(|_| {
        ApiError::new(
            StatusCode::CONFLICT,
            "recovery_identity_required",
            "durable command identity required",
            false,
        )
    })?;
    let process = target(&state, expected.process_id).await?;
    let receipt = state
        .runtime
        .recover_operation(&process, &expected)
        .await
        .map_err(|_| {
            // Even an authenticated 404 does not prove nonexecution.
            ApiError::new(
                StatusCode::BAD_GATEWAY,
                "runtime_receipt_unavailable",
                "authoritative receipt unavailable; do not redispatch",
                true,
            )
        })?;
    let ledger = state.ledger.clone();
    let updated = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        ledger.accept_runtime_operation(
            operation_id,
            receipt.operation_id,
            receipt.accepted_at_unix_ms,
            "Runtime accepted the operation",
        )
    })
    .await
    .map_err(ledger_failure)?
    .map_err(ledger_failure)?;
    Ok(Json(updated))
}

async fn get_operation_by_key(
    State(state): State<AppState>,
    Path(key): Path<Uuid>,
) -> Result<Json<OperationRecord>, ApiError> {
    validate_idempotency_key(key).map_err(|e| bad_request(e.to_string()))?;
    let ledger = state.ledger.clone();
    let result = tokio::task::spawn_blocking(move || ledger.get_operation_by_key(key))
        .await
        .map_err(ledger_failure)?
        .map_err(ledger_failure)?;
    result.map(Json).ok_or_else(|| {
        ApiError::new(
            StatusCode::NOT_FOUND,
            "unknown_operation",
            "unknown idempotency key",
            false,
        )
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DesiredScaleUpdate {
    api_version: u16,
    expected_revision: i64,
    replicas: u32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DesiredScaleReserve {
    api_version: u16,
}

fn desired_failure(error: anyhow::Error) -> ApiError {
    match error.downcast_ref::<DesiredAdmissionError>() {
        Some(DesiredAdmissionError::RevisionConflict) => ApiError::new(
            StatusCode::CONFLICT,
            "desired_revision_conflict",
            "desired revision changed; inspect before updating",
            false,
        ),
        Some(DesiredAdmissionError::CapacityExhausted) => ApiError::new(
            StatusCode::CONFLICT,
            "desired_capacity_exhausted",
            "desired group capacity exhausted",
            false,
        ),
        None => ledger_failure(error),
    }
}

async fn get_desired_scale(
    State(state): State<AppState>,
    Path((process_id, group)): Path<(Uuid, String)>,
) -> Result<Json<DesiredScale>, ApiError> {
    validate_resource_name(&group).map_err(|e| bad_request(e.to_string()))?;
    target(&state, process_id).await?;
    let ledger = state.ledger.clone();
    let row = tokio::task::spawn_blocking(move || ledger.desired_scale(process_id, &group))
        .await
        .map_err(ledger_failure)?
        .map_err(desired_failure)?;
    row.map(Json).ok_or_else(|| {
        ApiError::new(
            StatusCode::NOT_FOUND,
            "unknown_desired_scale",
            "desired scale has not been configured",
            false,
        )
    })
}

async fn put_desired_scale(
    State(state): State<AppState>,
    Path((process_id, group)): Path<(Uuid, String)>,
    Json(request): Json<DesiredScaleUpdate>,
) -> Result<Json<DesiredScale>, ApiError> {
    validate_api_version(request.api_version).map_err(|e| bad_request(e.to_string()))?;
    validate_resource_name(&group).map_err(|e| bad_request(e.to_string()))?;
    validate_replica_count(request.replicas).map_err(|e| bad_request(e.to_string()))?;
    if request.expected_revision < 0 {
        return Err(bad_request("expected revision must be non-negative"));
    }
    target(&state, process_id).await?;
    let ledger = state.ledger.clone();
    let row = tokio::task::spawn_blocking(move || {
        ledger.set_desired_scale(
            process_id,
            &group,
            request.expected_revision,
            request.replicas,
        )
    })
    .await
    .map_err(ledger_failure)?
    .map_err(desired_failure)?;
    Ok(Json(row))
}

// The operator supplies no snapshot, endpoint, generation or timestamp.
// Fetch directly from the registered TLS runtime using the configured token.
async fn reserve_desired_scale(
    State(state): State<AppState>,
    Path((process_id, group)): Path<(Uuid, String)>,
    Json(request): Json<DesiredScaleReserve>,
) -> Result<Json<Decision>, ApiError> {
    validate_api_version(request.api_version).map_err(|e| bad_request(e.to_string()))?;
    validate_resource_name(&group).map_err(|e| bad_request(e.to_string()))?;
    let process = target(&state, process_id).await?;
    if process.endpoint.scheme() != "https"
        || process.endpoint.host_str().is_none()
        || !process.endpoint.username().is_empty()
        || process.endpoint.password().is_some()
        || process.endpoint.query().is_some()
        || process.endpoint.fragment().is_some()
    {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "authenticated_runtime_required",
            "reservation requires a registered HTTPS runtime",
            false,
        ));
    }
    let permit = state
        .reconciliation_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| {
            ApiError::new(
                StatusCode::TOO_MANY_REQUESTS,
                "reconciliation_busy",
                "reconciliation capacity exhausted",
                true,
            )
        })?;
    let snapshot = state.runtime.snapshot(&process).await.map_err(|_| {
        ApiError::new(
            StatusCode::BAD_GATEWAY,
            "runtime_snapshot_unavailable",
            "runtime snapshot unavailable",
            true,
        )
    })?;
    let snapshot = validate_snapshot(&process, snapshot).map_err(|message| {
        ApiError::new(
            StatusCode::BAD_GATEWAY,
            "invalid_runtime_snapshot",
            message,
            false,
        )
    })?;
    let ledger = state.ledger.clone();
    let decision = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        ledger.reserve_desired_scale(process_id, &group, &snapshot)
    })
    .await
    .map_err(ledger_failure)?
    .map_err(desired_failure)?;
    Ok(Json(decision))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DesiredScaleDispatch {
    api_version: u16,
    idempotency_key: Uuid,
}

// Explicit operator-triggered first attempt only. No caller-supplied command,
// endpoint or snapshot. A previously committed intent cannot authorize resend.
async fn dispatch_desired_scale(
    State(state): State<AppState>,
    Path((process_id, group)): Path<(Uuid, String)>,
    Json(request): Json<DesiredScaleDispatch>,
) -> Result<Json<OperationAccepted>, ApiError> {
    validate_api_version(request.api_version).map_err(|e| bad_request(e.to_string()))?;
    validate_resource_name(&group).map_err(|e| bad_request(e.to_string()))?;
    validate_idempotency_key(request.idempotency_key).map_err(|e| bad_request(e.to_string()))?;
    let process = target(&state, process_id).await?;
    if process.endpoint.scheme() != "https"
        || process.endpoint.host_str().is_none()
        || !process.endpoint.username().is_empty()
        || process.endpoint.password().is_some()
        || process.endpoint.query().is_some()
        || process.endpoint.fragment().is_some()
    {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "authenticated_runtime_required",
            "dispatch requires a registered HTTPS runtime",
            false,
        ));
    }
    let permit = state
        .reconciliation_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| {
            ApiError::new(
                StatusCode::TOO_MANY_REQUESTS,
                "reconciliation_busy",
                "reconciliation capacity exhausted",
                true,
            )
        })?;
    let ledger = state.ledger.clone();
    let lookup_group = group.clone();
    let (permit, lookup) = slot_blocking(permit, move || {
        ledger.desired_scale(process_id, &lookup_group)
    })
    .await?;
    let ticket = lookup
        .map_err(desired_failure)?
        .and_then(|row| row.pending)
        .filter(|ticket| ticket.request.idempotency_key == request.idempotency_key)
        .ok_or_else(|| {
            ApiError::new(
                StatusCode::CONFLICT,
                "reservation_required",
                "matching durable reservation required",
                false,
            )
        })?;
    let snapshot = state.runtime.snapshot(&process).await.map_err(|_| {
        ApiError::new(
            StatusCode::BAD_GATEWAY,
            "runtime_snapshot_unavailable",
            "runtime snapshot unavailable",
            true,
        )
    })?;
    let snapshot = validate_snapshot(&process, snapshot).map_err(|_| {
        ApiError::new(
            StatusCode::BAD_GATEWAY,
            "invalid_runtime_snapshot",
            "runtime snapshot invalid",
            false,
        )
    })?;
    validate_dispatch_snapshot(process_id, &group, &ticket, &snapshot).map_err(|_| {
        ApiError::new(
            StatusCode::CONFLICT,
            "reservation_fence_failed",
            "reserved runtime generation no longer matches observation",
            false,
        )
    })?;
    let ledger = state.ledger.clone();
    let claim_group = group.clone();
    let key = ticket.request.idempotency_key;
    let revision = ticket.revision;
    let (permit, claim) = slot_blocking(permit, move || {
        ledger.record_reserved_scale_intent(process_id, &claim_group, key, revision, &snapshot)
    })
    .await?;
    let (request, operation, duplicate) = claim.map_err(desired_failure)?;
    if duplicate {
        return replay_mutation(&operation).map(Json);
    }
    // Once admitted, complete the single network attempt and its ledger write
    // even if the HTTP client disconnects. The bounded worker owns the slot.
    tokio::spawn(async move {
        let _permit = permit;
        send_scale_intent(&state, &process, &group, &request, operation).await
    })
    .await
    .map_err(ledger_failure)?
}

/// Settle the exact durable reservation using a new server-fetched snapshot.
async fn settle_desired_scale(
    State(state): State<AppState>,
    Path((process_id, group)): Path<(Uuid, String)>,
    Json(request): Json<DesiredScaleDispatch>,
) -> Result<StatusCode, ApiError> {
    validate_api_version(request.api_version).map_err(|e| bad_request(e.to_string()))?;
    validate_resource_name(&group).map_err(|e| bad_request(e.to_string()))?;
    validate_idempotency_key(request.idempotency_key).map_err(|e| bad_request(e.to_string()))?;
    let process = target(&state, process_id).await?;
    if process.endpoint.scheme() != "https" {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "authenticated_runtime_required",
            "settlement requires a registered HTTPS runtime",
            false,
        ));
    }
    let permit = state
        .reconciliation_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| {
            ApiError::new(
                StatusCode::TOO_MANY_REQUESTS,
                "reconciliation_busy",
                "reconciliation capacity exhausted",
                true,
            )
        })?;
    let snapshot = state.runtime.snapshot(&process).await.map_err(|_| {
        ApiError::new(
            StatusCode::BAD_GATEWAY,
            "runtime_snapshot_unavailable",
            "runtime snapshot unavailable",
            true,
        )
    })?;
    let snapshot = validate_snapshot(&process, snapshot).map_err(|_| {
        ApiError::new(
            StatusCode::BAD_GATEWAY,
            "invalid_runtime_snapshot",
            "runtime snapshot invalid",
            false,
        )
    })?;
    let ledger = state.ledger.clone();
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        ledger.settle_desired_scale(process_id, &group, request.idempotency_key, &snapshot)
    })
    .await
    .map_err(ledger_failure)?
    .map_err(desired_failure)?;
    Ok(StatusCode::NO_CONTENT)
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
    let page = tokio::task::spawn_blocking(move || ledger.list_audit(query.before_sequence, limit))
        .await
        .map_err(ledger_failure)?
        .map_err(ledger_failure)?;
    Ok(Json(page))
}

pub fn router(state: AppState, token: std::sync::Arc<str>) -> Router {
    let api = Router::new()
        .route("/processes", get(list_processes))
        .route("/processes/{process_id}/snapshot", get(process_snapshot))
        .route("/processes/{process_id}/actors", get(process_actors))
        .route(
            "/processes/{process_id}/groups/{group}/supervisor-snapshot",
            get(supervisor_inventory),
        )
        .route("/upgrade-plans", post(live_upgrade_plan))
        .route(
            "/processes/{process_id}/groups/{group}/scale",
            post(scale_group),
        )
        .route("/processes/{process_id}/deployments", post(deploy))
        .route(
            "/processes/{process_id}/actors/{actor_id}/restart",
            post(restart_actor),
        )
        .route(
            "/processes/{process_id}/groups/{group}/desired-scale",
            get(get_desired_scale).put(put_desired_scale),
        )
        .route(
            "/processes/{process_id}/groups/{group}/desired-scale/reserve",
            post(reserve_desired_scale),
        )
        .route(
            "/processes/{process_id}/groups/{group}/desired-scale/dispatch",
            post(dispatch_desired_scale),
        )
        .route(
            "/processes/{process_id}/groups/{group}/desired-scale/settle",
            post(settle_desired_scale),
        )
        .route("/operations/{operation_id}", get(get_operation))
        .route(
            "/operations/{operation_id}/reconcile",
            post(reconcile_operation),
        )
        .route(
            "/operations/{operation_id}/recover",
            post(recover_operation),
        )
        .route("/operations/by-key/{key}", get(get_operation_by_key))
        .route("/audit/events", get(list_audit_events))
        .layer(DefaultBodyLimit::max(64 * 1024))
        .layer(middleware::map_response(harden_api_response))
        .layer(middleware::from_fn_with_state(token, require_bearer));

    Router::new()
        .route("/healthz", get(|| async { StatusCode::NO_CONTENT }))
        .route("/", get(crate::ui::index))
        .route("/assets/console.css", get(crate::ui::console_css))
        .route("/assets/console.js", get(crate::ui::console_js))
        .nest("/api/v2", api)
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelling_lookup_does_not_release_slot_before_blocking_work_finishes() {
        let slots = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
        let permit = slots.clone().try_acquire_owned().unwrap();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let task = tokio::spawn(slot_blocking(permit, move || {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        }));
        started_rx.await.unwrap();
        task.abort();
        assert!(task.await.is_err());
        assert_eq!(slots.available_permits(), 0);
        release_tx.send(()).unwrap();
        let restored = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            slots.clone().acquire_owned(),
        )
        .await
        .unwrap()
        .unwrap();
        drop(restored);
        assert_eq!(slots.available_permits(), 1);
    }

    #[tokio::test]
    async fn saturated_mutation_slots_do_not_publish_intent() {
        use axum::{body::Body, http::Request};
        use tower::ServiceExt;
        let process = Uuid::new_v4();
        let key = Uuid::new_v4();
        let request = ScaleGroupRequest {
            api_version: API_VERSION,
            desired_replicas: 2,
            expected_generation: 1,
            expected_process_generation: Uuid::new_v4(),
            idempotency_key: key,
        };
        let mut registry = crate::runtime::RuntimeRegistry::default();
        registry
            .insert(RuntimeTarget::new(
                process,
                url::Url::parse("http://127.0.0.1:1/").unwrap(),
                "fixture-runtime-token".to_owned(),
            ))
            .unwrap();
        let state = AppState::new(
            registry,
            crate::runtime::HttpRuntimeClient::new(std::time::Duration::from_secs(1)).unwrap(),
            crate::ledger::OperationLedger::open_in_memory().unwrap(),
        );
        let permits = state
            .reconciliation_slots
            .clone()
            .try_acquire_many_owned(16)
            .unwrap();
        let response = router(state.clone(), std::sync::Arc::from("fixture-token"))
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v2/processes/{process}/groups/workers/scale"))
                    .header("authorization", "Bearer fixture-token")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&request).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(state.ledger.get_operation_by_key(key).unwrap().is_none());
        assert!(state.ledger.list_audit(None, 10).unwrap().events.is_empty());
        drop(permits);
        assert_eq!(state.reconciliation_slots.available_permits(), 16);
    }

    #[tokio::test]
    async fn pending_scale_duplicate_does_not_reach_runtime() {
        use axum::{body::Body, http::Request};
        use tower::ServiceExt;
        let process = Uuid::new_v4();
        let boot = Uuid::new_v4();
        let key = Uuid::new_v4();
        let request = ScaleGroupRequest {
            api_version: API_VERSION,
            desired_replicas: 2,
            expected_generation: 1,
            expected_process_generation: boot,
            idempotency_key: key,
        };
        let mut registry = crate::runtime::RuntimeRegistry::default();
        registry
            .insert(RuntimeTarget::new(
                process,
                url::Url::parse("http://127.0.0.1:1/").unwrap(),
                "fixture-runtime-token".to_owned(),
            ))
            .unwrap();
        let ledger = crate::ledger::OperationLedger::open_in_memory().unwrap();
        let (record, _) = ledger
            .record_intent(&OperationIntent {
                idempotency_key: key,
                kind: "scale_group".into(),
                target: format!("process:{process}/process-generation:{boot}/group:workers"),
                principal: "shared-token:local-operator".into(),
                request_fingerprint: command_fingerprint(&request).unwrap(),
                safe_summary: "fixture".into(),
                correlation_id: None,
            })
            .unwrap();
        let state = AppState::new(
            registry,
            crate::runtime::HttpRuntimeClient::new(std::time::Duration::from_secs(1)).unwrap(),
            ledger,
        );
        let response = router(state.clone(), std::sync::Arc::from("fixture-token"))
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v2/processes/{process}/groups/workers/scale"))
                    .header("authorization", "Bearer fixture-token")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&request).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert_eq!(
            state
                .ledger
                .get_operation(record.operation_id)
                .unwrap()
                .unwrap()
                .status,
            OperationStatus::Pending
        );
        assert_eq!(state.ledger.list_audit(None, 10).unwrap().events.len(), 1);
    }

    #[tokio::test]
    async fn desired_scale_api_requires_auth_and_cas_and_refuses_caller_snapshots() {
        use axum::{body::Body, http::Request};
        use tower::ServiceExt;

        let process = Uuid::new_v4();
        let mut registry = crate::runtime::RuntimeRegistry::default();
        registry
            .insert(RuntimeTarget::new(
                process,
                url::Url::parse("http://127.0.0.1:1/").unwrap(),
                "runtime-fixture-token".to_owned(),
            ))
            .unwrap();
        let state = AppState::new(
            registry,
            crate::runtime::HttpRuntimeClient::new(std::time::Duration::from_secs(1)).unwrap(),
            crate::ledger::OperationLedger::open_in_memory().unwrap(),
        );
        let app = router(state.clone(), std::sync::Arc::from("fixture-token"));
        let path = format!("/api/v2/processes/{process}/groups/workers/desired-scale");
        for (method, suffix, auth, body, expected) in [
            (
                "PUT",
                "",
                false,
                r#"{"api_version":2,"expected_revision":0,"replicas":3}"#,
                StatusCode::UNAUTHORIZED,
            ),
            ("GET", "", true, "", StatusCode::NOT_FOUND),
            (
                "PUT",
                "",
                true,
                r#"{"api_version":2,"expected_revision":0,"replicas":3}"#,
                StatusCode::OK,
            ),
            (
                "PUT",
                "",
                true,
                r#"{"api_version":2,"expected_revision":0,"replicas":4}"#,
                StatusCode::CONFLICT,
            ),
            ("GET", "", true, "", StatusCode::OK),
            (
                "POST",
                "/reserve",
                true,
                r#"{"api_version":2,"snapshot":{}}"#,
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
            (
                "POST",
                "/reserve",
                true,
                r#"{"api_version":2}"#,
                StatusCode::CONFLICT,
            ),
            (
                "POST",
                "/dispatch",
                true,
                r#"{"api_version":2,"idempotency_key":"00000000-0000-0000-0000-000000000001"}"#,
                StatusCode::CONFLICT,
            ),
            (
                "POST",
                "/settle",
                true,
                r#"{"api_version":2,"idempotency_key":"00000000-0000-0000-0000-000000000001"}"#,
                StatusCode::CONFLICT,
            ),
            (
                "POST",
                "/settle",
                false,
                r#"{"api_version":2,"idempotency_key":"00000000-0000-0000-0000-000000000001"}"#,
                StatusCode::UNAUTHORIZED,
            ),
        ] {
            let mut request = Request::builder()
                .method(method)
                .uri(format!("{path}{suffix}"))
                .header("content-type", "application/json");
            if auth {
                request = request.header("authorization", "Bearer fixture-token");
            }
            let response = app
                .clone()
                .oneshot(request.body(Body::from(body)).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), expected);
        }
        let row = state
            .ledger
            .desired_scale(process, "workers")
            .unwrap()
            .unwrap();
        assert_eq!((row.revision, row.replicas), (1, 3));
        assert!(row.pending.is_none());
        assert_eq!(state.ledger.list_audit(None, 10).unwrap().events.len(), 1);
    }

    #[tokio::test]
    async fn operation_lookup_by_key_is_authenticated_and_read_only() {
        use axum::{body::Body, http::Request};
        use tower::ServiceExt;

        let ledger = crate::ledger::OperationLedger::open_in_memory().unwrap();
        let key = Uuid::new_v4();
        let (record, _) = ledger
            .record_intent(&OperationIntent {
                idempotency_key: key,
                kind: "scale_group".into(),
                target: "fixture".into(),
                principal: "shared-token:local-operator".into(),
                request_fingerprint: "fixture".into(),
                safe_summary: "fixture".into(),
                correlation_id: None,
            })
            .unwrap();
        let state = AppState::new(
            crate::runtime::RuntimeRegistry::default(),
            crate::runtime::HttpRuntimeClient::new(std::time::Duration::from_secs(1)).unwrap(),
            ledger,
        );
        let app = router(state.clone(), std::sync::Arc::from("fixture-token"));
        for (lookup, authenticated, status) in [
            (key, false, StatusCode::UNAUTHORIZED),
            (Uuid::nil(), true, StatusCode::BAD_REQUEST),
            (Uuid::new_v4(), true, StatusCode::NOT_FOUND),
            (key, true, StatusCode::OK),
        ] {
            let mut request = Request::builder().uri(format!("/api/v2/operations/by-key/{lookup}"));
            if authenticated {
                request = request.header("authorization", "Bearer fixture-token");
            }
            let response = app
                .clone()
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), status);
            if status == StatusCode::OK {
                let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
                    .await
                    .unwrap();
                let decoded: OperationRecord = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(decoded, record);
            }
        }
        assert_eq!(state.ledger.list_audit(None, 10).unwrap().events.len(), 1);
    }

    #[tokio::test]
    async fn reconciliation_capacity_rejects_before_lookup_and_releases_slot() {
        use axum::{body::Body, http::Request};
        use tower::ServiceExt;
        let state = AppState::new(
            crate::runtime::RuntimeRegistry::default(),
            crate::runtime::HttpRuntimeClient::new(std::time::Duration::from_secs(1)).unwrap(),
            crate::ledger::OperationLedger::open_in_memory().unwrap(),
        );
        let app = router(state.clone(), std::sync::Arc::from("fixture-token"));
        let all = state
            .reconciliation_slots
            .clone()
            .try_acquire_many_owned(16)
            .unwrap();
        let request = || {
            Request::builder()
                .method("POST")
                .uri(format!("/api/v2/operations/{}/reconcile", Uuid::new_v4()))
                .header("authorization", "Bearer fixture-token")
                .body(Body::empty())
                .unwrap()
        };
        assert_eq!(
            app.clone().oneshot(request()).await.unwrap().status(),
            StatusCode::TOO_MANY_REQUESTS
        );
        drop(all);
        assert_eq!(
            app.oneshot(request()).await.unwrap().status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(state.reconciliation_slots.available_permits(), 16);
    }

    #[test]
    fn protocol_version_mismatch_is_rejected_before_runtime_dispatch() {
        assert!(validate_api_version(API_VERSION + 1).is_err());
    }

    fn sample_process_snapshot(process_id: Uuid, process_generation: Uuid) -> ProcessSnapshot {
        ProcessSnapshot {
            api_version: API_VERSION,
            process_id: ProcessId(process_id),
            process_generation,
            runtime_version: "test-runtime".to_owned(),
            sampled_at_unix_ms: 1,
            uptime_ms: 1,
            actor_count: 0,
            running_actor_count: 0,
            suspended_actor_count: 0,
            memory: atto_control_protocol::ProcessMemory {
                rss_bytes: 0,
                heap_used_bytes: 0,
                heap_reserved_bytes: 0,
                allocated_total_bytes: 0,
                freed_total_bytes: 0,
                native_bytes: 0,
                stack_bytes: 0,
                mailbox_bytes: 0,
                unattributed_bytes: 0,
            },
            cpu: atto_control_protocol::ProcessCpu {
                user_time_ns: 0,
                system_time_ns: 0,
                utilization_percent: None,
            },
            groups: Vec::new(),
            accounting_consistent: true,
        }
    }

    #[test]
    fn process_snapshots_require_a_non_nil_process_generation() {
        let process_id = Uuid::new_v4();
        let target = RuntimeTarget::new(
            process_id,
            url::Url::parse("http://127.0.0.1:7444/").unwrap(),
            "runtime-secret".to_owned(),
        );
        assert!(
            validate_snapshot(&target, sample_process_snapshot(process_id, Uuid::nil())).is_err()
        );
        assert!(
            validate_snapshot(&target, sample_process_snapshot(process_id, Uuid::new_v4())).is_ok()
        );
    }

    #[test]
    fn process_snapshots_must_match_the_registered_process_identity() {
        let process_id = Uuid::new_v4();
        let target = RuntimeTarget::new(
            process_id,
            url::Url::parse("http://127.0.0.1:7444/").unwrap(),
            "runtime-secret".to_owned(),
        );
        assert!(
            validate_snapshot(
                &target,
                sample_process_snapshot(Uuid::new_v4(), Uuid::new_v4())
            )
            .is_err()
        );
    }

    #[test]
    fn stale_runtime_incarnation_is_returned_as_http_conflict() {
        let error = anyhow::Error::new(crate::runtime::RuntimeHttpError {
            status: StatusCode::CONFLICT.as_u16(),
            code: "stale_process_generation".to_owned(),
            message: "process has restarted; refresh the snapshot".to_owned(),
            retryable: false,
        });
        let api_error = runtime_failure(error);
        assert_eq!(api_error.status, StatusCode::CONFLICT);
        assert_eq!(api_error.code, "stale_process_generation");
        assert!(!api_error.retryable);
    }

    #[test]
    fn actor_pages_must_belong_to_the_requested_process() {
        let expected_id = Uuid::new_v4();
        let other_id = Uuid::new_v4();
        let target = RuntimeTarget::new(
            expected_id,
            url::Url::parse("http://127.0.0.1:7444/").unwrap(),
            "runtime-secret".to_owned(),
        );
        let page = ActorPage {
            api_version: API_VERSION,
            process_id: ProcessId(other_id),
            process_generation: Uuid::new_v4(),
            sampled_at_unix_ms: 1,
            actors: Vec::new(),
            next_cursor: None,
            total_estimate: Some(0),
        };
        assert!(validate_actor_page(&target, page.process_generation, page, 10).is_err());
    }

    fn sample_actor(actor_id: Uuid, generation: u64) -> atto_control_protocol::ActorSnapshot {
        atto_control_protocol::ActorSnapshot {
            actor: ActorRef {
                id: actor_id,
                generation,
            },
            group: "workers".to_owned(),
            actor_type: "Worker".to_owned(),
            lifecycle: atto_control_protocol::ActorLifecycle::Running,
            memory: atto_control_protocol::MemoryUsage {
                retained_bytes: 64,
                allocated_total_bytes: 128,
                freed_total_bytes: 64,
                mailbox_bytes: 0,
                stack_bytes: 0,
                native_bytes: 0,
                shared_retained_bytes: 0,
                unattributed_bytes: 0,
            },
            mailbox: atto_control_protocol::MailboxStats {
                queued_messages: 0,
                queued_bytes: 0,
                messages_received_total: 10,
                messages_processed_total: 10,
                oldest_message_age_ms: None,
            },
            cpu_time_ns: 100,
            last_state_change_unix_ms: 1,
        }
    }

    #[test]
    fn actor_pages_reject_stale_process_incarnations() {
        let process_id = Uuid::new_v4();
        let target = RuntimeTarget::new(
            process_id,
            url::Url::parse("http://127.0.0.1:7444/").unwrap(),
            "runtime-secret".to_owned(),
        );
        let old_generation = Uuid::new_v4();
        let current_generation = Uuid::new_v4();
        let page = ActorPage {
            api_version: API_VERSION,
            process_id: ProcessId(process_id),
            process_generation: old_generation,
            sampled_at_unix_ms: 1,
            actors: Vec::new(),
            next_cursor: None,
            total_estimate: Some(0),
        };
        assert!(validate_actor_page(&target, current_generation, page, 10).is_err());
    }

    #[test]
    fn actor_pages_accept_the_current_process_incarnation() {
        let process_id = Uuid::new_v4();
        let target = RuntimeTarget::new(
            process_id,
            url::Url::parse("http://127.0.0.1:7444/").unwrap(),
            "runtime-secret".to_owned(),
        );
        let process_generation = Uuid::new_v4();
        let page = ActorPage {
            api_version: API_VERSION,
            process_id: ProcessId(process_id),
            process_generation,
            sampled_at_unix_ms: 1,
            actors: Vec::new(),
            next_cursor: None,
            total_estimate: Some(0),
        };
        assert!(validate_actor_page(&target, process_generation, page, 10).is_ok());
    }

    #[test]
    fn actor_pages_reject_duplicate_actor_generations() {
        let process_id = Uuid::new_v4();
        let target = RuntimeTarget::new(
            process_id,
            url::Url::parse("http://127.0.0.1:7444/").unwrap(),
            "runtime-secret".to_owned(),
        );
        let actor_id = Uuid::new_v4();
        let process_generation = Uuid::new_v4();
        let page = ActorPage {
            api_version: API_VERSION,
            process_id: ProcessId(process_id),
            process_generation,
            sampled_at_unix_ms: 1,
            actors: vec![sample_actor(actor_id, 1), sample_actor(actor_id, 1)],
            next_cursor: None,
            total_estimate: Some(1),
        };
        assert!(validate_actor_page(&target, process_generation, page, 10).is_err());
    }

    #[test]
    fn actor_pages_reject_impossible_memory_and_mailbox_counters() {
        let process_id = Uuid::new_v4();
        let target = RuntimeTarget::new(
            process_id,
            url::Url::parse("http://127.0.0.1:7444/").unwrap(),
            "runtime-secret".to_owned(),
        );
        let mut actor = sample_actor(Uuid::new_v4(), 1);
        actor.memory.freed_total_bytes = actor.memory.allocated_total_bytes + 1;
        let process_generation = Uuid::new_v4();
        let page = ActorPage {
            api_version: API_VERSION,
            process_id: ProcessId(process_id),
            process_generation,
            sampled_at_unix_ms: 1,
            actors: vec![actor],
            next_cursor: None,
            total_estimate: Some(1),
        };
        assert!(validate_actor_page(&target, process_generation, page, 10).is_err());
    }

    #[test]
    fn actor_pages_reject_oversized_cursors() {
        let process_id = Uuid::new_v4();
        let target = RuntimeTarget::new(
            process_id,
            url::Url::parse("http://127.0.0.1:7444/").unwrap(),
            "runtime-secret".to_owned(),
        );
        let process_generation = Uuid::new_v4();
        let page = ActorPage {
            api_version: API_VERSION,
            process_id: ProcessId(process_id),
            process_generation,
            sampled_at_unix_ms: 1,
            actors: Vec::new(),
            next_cursor: Some("x".repeat(1025)),
            total_estimate: Some(0),
        };
        assert!(validate_actor_page(&target, process_generation, page, 10).is_err());
    }

    #[test]
    fn command_fingerprint_binds_idempotency_to_process_incarnation() {
        let key = Uuid::new_v4();
        let command = |generation| ScaleGroupRequest {
            api_version: API_VERSION,
            desired_replicas: 3,
            expected_generation: 7,
            expected_process_generation: generation,
            idempotency_key: key,
        };
        let old_boot = command(Uuid::new_v4());
        let restarted_boot = command(Uuid::new_v4());
        let old_fingerprint = command_fingerprint(&old_boot).unwrap();
        let new_fingerprint = command_fingerprint(&restarted_boot).unwrap();
        assert_ne!(old_fingerprint, new_fingerprint);
    }

    #[test]
    fn stale_generation_conflict_is_definitive_but_transport_failure_is_not() {
        let stale = anyhow::Error::new(RuntimeHttpError {
            status: StatusCode::CONFLICT.as_u16(),
            code: "stale_process_generation".into(),
            message: "process restarted".into(),
            retryable: false,
        });
        let unavailable = anyhow::Error::new(RuntimeHttpError {
            status: StatusCode::SERVICE_UNAVAILABLE.as_u16(),
            code: "runtime_unavailable".into(),
            message: "runtime unavailable".into(),
            retryable: true,
        });
        assert_eq!(is_definitive_runtime_rejection(&stale), Some(409));
        assert_eq!(is_definitive_runtime_rejection(&unavailable), None);
        let transport = anyhow::anyhow!("connection reset before response");
        assert_eq!(is_definitive_runtime_rejection(&transport), None);
    }
}
