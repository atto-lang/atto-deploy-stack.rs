//! Authenticated, explicit single-operation CLI. No automatic mutation retries.
use super::read_bounded;
use anyhow::{Context, Result, bail, ensure};
use atto_control_protocol::{
    API_VERSION, DeployRequest, GroupStateModel, OperationAccepted, ProcessSnapshot,
    RestartActorRequest, RuntimeError, ScaleGroupRequest,
    upgrade::plan::{LiveUpgradePlanRequest, MAX_INVENTORY_BYTES, PlanSource, UpgradePlan},
    validate_api_version, validate_idempotency_key, validate_memory_limit,
    validate_process_generation, validate_replica_count, validate_resource_name,
};
use reqwest::{Client, Method, Response};
use serde::{Serialize, de::DeserializeOwned};
use std::{ffi::OsString, path::Path, time::Duration};
use url::{Host, Url};
use uuid::Uuid;

const MAX_RESPONSE: usize = 1024 * 1024;

fn endpoint(raw: &str) -> Result<Url> {
    let url = Url::parse(raw).context("invalid control endpoint")?;
    let loopback = match url.host() {
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        _ => false,
    };
    ensure!(
        url.scheme() == "https" || (url.scheme() == "http" && loopback),
        "control endpoint requires HTTPS or literal loopback HTTP"
    );
    ensure!(
        url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && url.path() == "/",
        "control endpoint must be an origin without credentials, path, query or fragment"
    );
    Ok(url)
}

fn id(raw: &str) -> Result<Uuid> {
    let id = Uuid::parse_str(raw).context("invalid UUID")?;
    ensure!(!id.is_nil(), "nil identity");
    Ok(id)
}

fn decode<T: DeserializeOwned + Serialize>(raw: &[u8]) -> Result<T> {
    // Typed serde decoding rejects duplicate known keys; canonical comparison rejects
    // ignored fields and requires explicit null for optional values.
    let value: T = serde_json::from_slice(raw).context("invalid typed request")?;
    let json: serde_json::Value = serde_json::from_slice(raw)?;
    ensure!(
        serde_json::to_value(&value)? == json,
        "request has unknown or noncanonical fields"
    );
    Ok(value)
}

fn common(version: u16, generation: Uuid, key: Uuid) -> Result<()> {
    validate_api_version(version)?;
    validate_process_generation(generation)?;
    validate_idempotency_key(key)?;
    Ok(())
}

fn scale_valid(group: &str, request: &ScaleGroupRequest) -> Result<()> {
    common(
        request.api_version,
        request.expected_process_generation,
        request.idempotency_key,
    )?;
    validate_resource_name(group)?;
    validate_replica_count(request.desired_replicas)?;
    Ok(())
}

fn deploy_valid(request: &DeployRequest) -> Result<()> {
    common(
        request.api_version,
        request.expected_process_generation,
        request.idempotency_key,
    )?;
    for name in [
        &request.application,
        &request.version,
        &request.actor_type,
        &request.group,
    ] {
        validate_resource_name(name)?;
    }
    validate_replica_count(request.replicas)?;
    validate_memory_limit(request.memory_limit_bytes_per_actor)?;
    if matches!(
        request.state_model,
        GroupStateModel::Singleton | GroupStateModel::StatefulUnmanaged
    ) {
        ensure!(request.replicas == 1, "stateful group requires one replica");
    }
    Ok(())
}

fn restart_valid(request: &RestartActorRequest) -> Result<()> {
    common(
        request.api_version,
        request.expected_process_generation,
        request.idempotency_key,
    )?;
    ensure!(
        !request.actor.id.is_nil() && request.actor.generation > 0,
        "invalid actor identity"
    );
    ensure!(
        !request.reason.trim().is_empty() && request.reason.len() <= 512,
        "invalid restart reason"
    );
    Ok(())
}

async fn body(response: Response) -> Result<Vec<u8>> {
    ensure!(
        response.status().is_success(),
        "control API HTTP {}; for mutations reconcile or retry the original request/key, never generate a replacement key blindly",
        response.status()
    );
    bounded_body(response, MAX_RESPONSE).await
}

async fn bounded_body(mut response: Response, limit: usize) -> Result<Vec<u8>> {
    ensure!(
        response.content_length().is_none_or(|n| n <= limit as u64),
        "response exceeds limit"
    );
    let mut data = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        ensure!(chunk.len() <= limit - data.len(), "response exceeds limit");
        data.extend_from_slice(&chunk);
    }
    Ok(data)
}

enum Command {
    Inspect(Uuid),
    Operation(Uuid),
    OperationByKey(Uuid),
    Deploy(Uuid, DeployRequest),
    Scale(Uuid, String, ScaleGroupRequest),
    Restart(Uuid, RestartActorRequest),
}

fn parse(args: &[OsString]) -> Result<Command> {
    let strings: Vec<_> = args
        .iter()
        .map(|s| s.to_str().context("arguments must be UTF-8"))
        .collect::<Result<_>>()?;
    match strings.as_slice() {
        ["inspect", process] => Ok(Command::Inspect(id(process)?)),
        ["operation", operation] => Ok(Command::Operation(id(operation)?)),
        ["operation-key", key] => Ok(Command::OperationByKey(id(key)?)),
        ["deploy", process, path] => {
            let request = decode(&read_bounded(Path::new(path))?)?;
            deploy_valid(&request)?;
            Ok(Command::Deploy(id(process)?, request))
        }
        ["scale", process, group, path] => {
            let request = decode(&read_bounded(Path::new(path))?)?;
            scale_valid(group, &request)?;
            Ok(Command::Scale(id(process)?, (*group).to_owned(), request))
        }
        ["restart", process, path] => {
            let request = decode(&read_bounded(Path::new(path))?)?;
            restart_valid(&request)?;
            Ok(Command::Restart(id(process)?, request))
        }
        _ => bail!(
            "usage: atto-topology validate|plan MANIFEST | upgrade-plan INPUT | upgrade-plan-live INPUT | inspect PROCESS | operation OPERATION | operation-key KEY | deploy PROCESS REQUEST | scale PROCESS GROUP REQUEST | restart PROCESS REQUEST"
        ),
    }
}

fn control_client() -> Result<(Client, Url, String)> {
    let origin =
        endpoint(&std::env::var("ATTO_CONTROL_URL").context("ATTO_CONTROL_URL required")?)?;
    let token = std::env::var("ATTO_CONTROL_TOKEN").context("ATTO_CONTROL_TOKEN required")?;
    ensure!(
        token.len() >= 32 && token.bytes().all(|b| (33..=126).contains(&b)),
        "invalid control token"
    );
    let client = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(10))
        .build()?;
    Ok((client, origin, token))
}

pub async fn upgrade_plan(path: &Path) -> Result<()> {
    let request: LiveUpgradePlanRequest =
        serde_json::from_slice(&read_bounded(path)?).context("invalid live upgrade plan JSON")?;
    request.validate()?;
    let (client, origin, token) = control_client()?;
    let response = client
        .post(origin.join("api/v2/upgrade-plans")?)
        .bearer_auth(token)
        .json(&request)
        .send()
        .await
        .context("request live upgrade plan")?;
    let status = response.status();
    let data = bounded_body(response, MAX_INVENTORY_BYTES).await?;
    if !status.is_success() {
        #[derive(serde::Deserialize)]
        struct ErrorBody {
            error: RuntimeError,
        }
        if let Ok(error) = serde_json::from_slice::<ErrorBody>(&data) {
            bail!(
                "control API HTTP {status}: {}: {}",
                error.error.code,
                error.error.message
            );
        }
        bail!("control API HTTP {status} while planning");
    }
    let plan: UpgradePlan =
        serde_json::from_slice(&data).context("invalid live upgrade plan response")?;
    ensure!(
        plan.status == PlanSource::AdvisoryFromLiveInventory
            && plan.process_id == request.process_id
            && plan.process_generation == request.expected_process_generation
            && plan.group == request.group
            && plan.target_child == request.target_child
            && plan.mode == request.mode
            && plan.target_artifact_sha256 == request.target.artifact_sha256
            && plan.migration_sha256 == request.migration_sha256,
        "live upgrade plan does not match the requested target or candidate"
    );
    println!("{}", serde_json::to_string_pretty(&plan)?);
    Ok(())
}

pub async fn run(args: &[OsString]) -> Result<()> {
    let command = parse(args)?;
    let (client, origin, token) = control_client()?;
    let (path, payload) = match &command {
        Command::Inspect(process) => (format!("api/v2/processes/{process}/snapshot"), None),
        Command::Operation(operation) => (format!("api/v2/operations/{operation}"), None),
        Command::OperationByKey(key) => (format!("api/v2/operations/by-key/{key}"), None),
        Command::Deploy(process, request) => (
            format!("api/v2/processes/{process}/deployments"),
            Some(serde_json::to_value(request)?),
        ),
        Command::Scale(process, group, request) => (
            format!("api/v2/processes/{process}/groups/{group}/scale"),
            Some(serde_json::to_value(request)?),
        ),
        Command::Restart(process, request) => (
            format!(
                "api/v2/processes/{process}/actors/{}/restart",
                request.actor.id
            ),
            Some(serde_json::to_value(request)?),
        ),
    };
    let mut req = client
        .request(
            if payload.is_some() {
                Method::POST
            } else {
                Method::GET
            },
            origin.join(&path)?,
        )
        .bearer_auth(token);
    if let Some(payload) = &payload {
        req = req.json(payload);
    }
    let response = req.send().await.map_err(|_| {
        anyhow::anyhow!(
            "control request failed; mutation outcome may be unknown; preserve original key"
        )
    })?;
    let data = body(response).await?;
    match command {
        Command::Inspect(process) => {
            let snapshot: ProcessSnapshot = serde_json::from_slice(&data)?;
            ensure!(
                snapshot.api_version == API_VERSION && snapshot.process_id.0 == process,
                "snapshot identity or version mismatch"
            );
            validate_process_generation(snapshot.process_generation)?;
            println!("{}", serde_json::to_string_pretty(&snapshot)?);
        }
        Command::Operation(operation) => {
            let record: atto_control_plane::ledger::OperationRecord =
                serde_json::from_slice(&data)?;
            ensure!(
                record.operation_id == operation,
                "operation identity mismatch"
            );
            println!("{}", serde_json::to_string_pretty(&record)?);
        }
        Command::OperationByKey(key) => {
            let record: atto_control_plane::ledger::OperationRecord =
                serde_json::from_slice(&data)?;
            ensure!(record.idempotency_key == key, "idempotency key mismatch");
            ensure!(!record.operation_id.is_nil(), "nil operation identity");
            println!("{}", serde_json::to_string_pretty(&record)?);
        }
        _ => {
            let accepted: OperationAccepted = serde_json::from_slice(&data)?;
            validate_api_version(accepted.api_version)?;
            ensure!(!accepted.operation_id.is_nil(), "nil runtime receipt");
            println!(
                "{}",
                serde_json::json!({"status":"runtime_accepted_not_converged","receipt":accepted})
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn endpoints_fail_closed() {
        for s in [
            "http://localhost:7331/",
            "http://example.com/",
            "https://u:p@example.com/",
            "https://example.com/path",
            "https://example.com/?x=1",
            "https://example.com/#x",
            "file:///tmp/x",
        ] {
            assert!(endpoint(s).is_err(), "{s}");
        }
        for s in [
            "http://127.0.0.1:7331/",
            "http://[::1]:7331/",
            "https://example.com/",
        ] {
            assert!(endpoint(s).is_ok(), "{s}");
        }
    }
    #[test]
    fn nil_id_rejected() {
        assert!(id("00000000-0000-0000-0000-000000000000").is_err());
    }
    #[test]
    fn strict_typed_payload() {
        let request = ScaleGroupRequest {
            api_version: API_VERSION,
            desired_replicas: 2,
            expected_generation: 1,
            expected_process_generation: Uuid::from_u128(1),
            idempotency_key: Uuid::from_u128(2),
        };
        let json = serde_json::to_vec(&request).unwrap();
        assert_eq!(decode::<ScaleGroupRequest>(&json).unwrap(), request);
        let mut value = serde_json::to_value(&request).unwrap();
        value["extra"] = serde_json::json!(true);
        assert!(decode::<ScaleGroupRequest>(&serde_json::to_vec(&value).unwrap()).is_err());
        assert!(scale_valid("..", &request).is_err());
    }
}
