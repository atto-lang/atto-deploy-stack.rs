use std::{collections::HashMap, sync::Arc, time::Duration};

use anyhow::{Context, anyhow};
use async_trait::async_trait;
use atto_control_protocol::{
    ActorPage, ActorRef, DeployRequest, OperationAccepted, ProcessGeneration, ProcessId,
    ProcessSnapshot, RestartActorRequest, RuntimeError, ScaleGroupRequest,
    upgrade::plan::{MAX_INVENTORY_BYTES, SupervisorInventory, SupervisorQuery},
    validate_api_version, validate_idempotency_key, validate_memory_limit,
    validate_process_generation, validate_replica_count, validate_resource_name,
};
use reqwest::Client;

#[derive(Debug)]
pub struct RuntimeHttpError {
    pub status: u16,
    pub code: String,
    pub message: String,
    pub retryable: bool,
}

impl std::fmt::Display for RuntimeHttpError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for RuntimeHttpError {}
use tokio::sync::RwLock;
use url::Url;
use uuid::Uuid;

#[derive(Clone)]
pub struct RuntimeTarget {
    pub process_id: ProcessId,
    pub endpoint: Url,
    token: Arc<str>,
}

impl RuntimeTarget {
    pub fn new(id: Uuid, mut endpoint: Url, token: String) -> Self {
        if !endpoint.path().ends_with('/') {
            let path = format!("{}/", endpoint.path());
            endpoint.set_path(&path);
        }
        Self {
            process_id: ProcessId(id),
            endpoint,
            token: Arc::from(token),
        }
    }
}

#[derive(Clone, Default)]
pub struct RuntimeRegistry {
    targets: Arc<RwLock<HashMap<Uuid, RuntimeTarget>>>,
}

impl RuntimeRegistry {
    pub fn insert(&mut self, target: RuntimeTarget) -> anyhow::Result<()> {
        crate::config::validate_runtime_url(&target.endpoint)?;
        // The registry is assembled before it is shared with request handlers.
        let targets = Arc::get_mut(&mut self.targets)
            .ok_or_else(|| anyhow!("cannot mutate a shared runtime registry"))?
            .get_mut();
        if target.process_id.0.is_nil() {
            return Err(anyhow!("runtime process ID must not be nil"));
        }
        if targets.len() >= 128 {
            return Err(anyhow!("runtime registry supports at most 128 processes"));
        }
        if targets.contains_key(&target.process_id.0) {
            return Err(anyhow!(
                "duplicate runtime process ID {}",
                target.process_id.0
            ));
        }
        targets.insert(target.process_id.0, target);
        Ok(())
    }

    pub async fn get(&self, id: Uuid) -> Option<RuntimeTarget> {
        self.targets.read().await.get(&id).cloned()
    }

    pub async fn list(&self) -> Vec<RuntimeTarget> {
        let mut targets: Vec<_> = self.targets.read().await.values().cloned().collect();
        targets.sort_by_key(|target| target.process_id.0);
        targets
    }
}

#[derive(Clone)]
pub struct HttpRuntimeClient {
    client: Client,
}

impl HttpRuntimeClient {
    pub fn new(timeout: Duration) -> anyhow::Result<Self> {
        let client = Client::builder()
            .no_proxy()
            .timeout(timeout)
            .connect_timeout(timeout)
            // Runtime endpoints are configured by operators, but a redirect
            // must never forward a runtime bearer credential to another host.
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .context("build runtime HTTP client")?;
        Ok(Self { client })
    }

    fn endpoint(target: &RuntimeTarget, suffix: &str) -> anyhow::Result<Url> {
        crate::config::validate_runtime_url(&target.endpoint)?;
        anyhow::ensure!(
            !target.process_id.0.is_nil(),
            "runtime process ID must not be nil"
        );
        target
            .endpoint
            .join(&format!("__atto/control/v2/{suffix}"))
            .context("construct runtime control URL")
    }

    pub(crate) async fn supervisor_inventory(
        &self,
        target: &RuntimeTarget,
        group: &str,
        query: &SupervisorQuery,
    ) -> anyhow::Result<SupervisorInventory> {
        validate_resource_name(group)?;
        query.validate()?;
        let mut response = self
            .client
            .get(Self::endpoint(
                target,
                &format!("groups/{group}/supervisor-snapshot"),
            )?)
            .query(query)
            .bearer_auth(target.token.as_ref())
            .send()
            .await
            .context("connect to runtime inventory")?;
        let status = response.status();
        let mut bytes = Vec::new();
        anyhow::ensure!(
            response
                .content_length()
                .is_none_or(|length| length <= MAX_INVENTORY_BYTES as u64),
            "runtime inventory response exceeds its limit"
        );
        while let Some(chunk) = response.chunk().await? {
            anyhow::ensure!(
                chunk.len() <= MAX_INVENTORY_BYTES - bytes.len(),
                "runtime inventory response exceeds its limit"
            );
            bytes.extend_from_slice(&chunk);
        }
        if !status.is_success() {
            let code = serde_json::from_slice::<RuntimeError>(&bytes)
                .ok()
                .map(|error| error.code);
            let (public_code, message) = match (status.as_u16(), code.as_deref()) {
                (409, Some("stale_process_generation")) => {
                    ("stale_process_generation", "runtime process boot changed")
                }
                (409, Some("stale_actor_generation")) => {
                    ("stale_actor_generation", "target actor incarnation changed")
                }
                (404, Some("unknown_supervised_child")) => (
                    "unknown_supervised_child",
                    "actor is absent from this group",
                ),
                (404 | 501, _) => (
                    "supervisor_inventory_unsupported",
                    "runtime has no supervisor inventory endpoint",
                ),
                _ => return Err(anyhow!("runtime inventory request returned HTTP {status}")),
            };
            let public_status = if status.as_u16() == 501 {
                404
            } else {
                status.as_u16()
            };
            return Err(anyhow::Error::new(RuntimeHttpError {
                status: public_status,
                code: public_code.into(),
                message: message.into(),
                retryable: false,
            }));
        }
        serde_json::from_slice(&bytes).context("decode runtime supervisor inventory")
    }

    async fn get_json<T: serde::de::DeserializeOwned>(
        &self,
        target: &RuntimeTarget,
        suffix: &str,
    ) -> anyhow::Result<T> {
        let response = self
            .client
            .get(Self::endpoint(target, suffix)?)
            .bearer_auth(target.token.as_ref())
            .send()
            .await
            .context("connect to Atto runtime process")?;
        decode_response(response).await
    }

    /// Query the registered runtime only, using its original boot and receipt.
    pub async fn operation_observation(
        &self,
        target: &RuntimeTarget,
        expected: atto_control_protocol::reconciliation::ReceiptIdentity,
    ) -> anyhow::Result<atto_control_protocol::reconciliation::Observation> {
        anyhow::ensure!(
            target.process_id.0 == expected.process_id
                && !expected.process_id.is_nil()
                && !expected.process_generation.is_nil()
                && !expected.runtime_operation_id.is_nil()
                && !expected.idempotency_key.is_nil(),
            "invalid runtime receipt identity"
        );
        let mut endpoint = Self::endpoint(
            target,
            &format!("operations/{}", expected.runtime_operation_id),
        )?;
        endpoint
            .query_pairs_mut()
            .append_pair(
                "process_generation",
                &expected.process_generation.to_string(),
            )
            .append_pair("idempotency_key", &expected.idempotency_key.to_string());
        let response = self
            .client
            .get(endpoint)
            .bearer_auth(target.token.as_ref())
            .send()
            .await
            .context("poll registered runtime operation")?;
        let wire: atto_control_protocol::reconciliation::ObservationResponse =
            decode_response(response).await?;
        wire.validate(expected)
            .ok_or_else(|| anyhow!("invalid runtime operation observation"))
    }

    /// Lookup existing authoritative acceptance only; never issue a mutation.
    pub async fn recover_operation(
        &self,
        target: &RuntimeTarget,
        expected: &atto_control_protocol::reconciliation::RecoveryIdentity,
    ) -> anyhow::Result<OperationAccepted> {
        anyhow::ensure!(
            target.endpoint.scheme() == "https"
                && target.process_id.0 == expected.process_id
                && expected.valid(),
            "invalid recovery target"
        );
        let mut endpoint = Self::endpoint(
            target,
            &format!("operations/by-key/{}", expected.idempotency_key),
        )?;
        endpoint
            .query_pairs_mut()
            .append_pair(
                "process_generation",
                &expected.process_generation.to_string(),
            )
            .append_pair("kind", &expected.kind)
            .append_pair("target", &expected.target)
            .append_pair("request_fingerprint", &expected.request_fingerprint);
        let response = self
            .client
            .get(endpoint)
            .bearer_auth(target.token.as_ref())
            .send()
            .await
            .context("recover registered runtime receipt")?;
        let wire: atto_control_protocol::reconciliation::RecoveryResponse =
            decode_response(response).await?;
        wire.validate(expected)
            .ok_or_else(|| anyhow!("invalid recovery receipt"))
    }

    async fn post_json<B: serde::Serialize + Sync, T: serde::de::DeserializeOwned>(
        &self,
        target: &RuntimeTarget,
        suffix: &str,
        body: &B,
    ) -> anyhow::Result<T> {
        let response = self
            .client
            .post(Self::endpoint(target, suffix)?)
            .bearer_auth(target.token.as_ref())
            .json(body)
            .send()
            .await
            .context("send command to Atto runtime process")?;
        decode_response(response).await
    }
}

/// Upper bound on bytes accumulated from a runtime response, including errors.
const MAX_RUNTIME_RESPONSE_BYTES: usize = 4 * 1024 * 1024;

fn append_bounded(body: &mut Vec<u8>, chunk: &[u8], limit: usize) -> anyhow::Result<()> {
    let remaining = limit
        .checked_sub(body.len())
        .ok_or_else(|| anyhow!("runtime response exceeds byte limit"))?;
    if chunk.len() > remaining {
        return Err(anyhow!("runtime response exceeds byte limit"));
    }
    body.extend_from_slice(chunk);
    Ok(())
}

async fn read_bounded_response(mut response: reqwest::Response) -> anyhow::Result<Vec<u8>> {
    if response
        .content_length()
        .is_some_and(|length| length > MAX_RUNTIME_RESPONSE_BYTES as u64)
    {
        return Err(anyhow!("runtime response exceeds byte limit"));
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.context("read runtime response")? {
        append_bounded(&mut body, &chunk, MAX_RUNTIME_RESPONSE_BYTES)?;
    }
    Ok(body)
}

fn decode_runtime_error(status: reqwest::StatusCode, body: &[u8]) -> RuntimeHttpError {
    let error = serde_json::from_slice::<RuntimeError>(body)
        .ok()
        .filter(|error| !error.code.trim().is_empty());
    match error {
        Some(error) => RuntimeHttpError {
            status: status.as_u16(),
            code: error.code,
            message: error.message,
            retryable: error.retryable
                || !status.is_client_error()
                || matches!(status.as_u16(), 408 | 429),
        },
        None => RuntimeHttpError {
            status: status.as_u16(),
            code: "invalid_runtime_error".to_owned(),
            message: format!("runtime returned HTTP {status} without a valid error body"),
            retryable: true,
        },
    }
}

async fn decode_response<T: serde::de::DeserializeOwned>(
    response: reqwest::Response,
) -> anyhow::Result<T> {
    let status = response.status();
    let body = read_bounded_response(response).await?;
    if !status.is_success() {
        return Err(anyhow::Error::new(decode_runtime_error(status, &body)));
    }
    serde_json::from_slice::<T>(&body).context("decode runtime response")
}

// Public runtime clients may be used outside the HTTP control-plane router.
fn validate_mutation(version: u16, generation: ProcessGeneration, key: Uuid) -> anyhow::Result<()> {
    validate_api_version(version)?;
    validate_process_generation(generation)?;
    validate_idempotency_key(key)?;
    Ok(())
}

#[async_trait]
pub trait RuntimeOperations: Send + Sync {
    async fn snapshot(&self, target: &RuntimeTarget) -> anyhow::Result<ProcessSnapshot>;
    async fn actors(
        &self,
        target: &RuntimeTarget,
        process_generation: ProcessGeneration,
        cursor: Option<&str>,
        limit: u16,
        sort: &str,
    ) -> anyhow::Result<ActorPage>;
    async fn scale_group(
        &self,
        target: &RuntimeTarget,
        group: &str,
        request: &ScaleGroupRequest,
    ) -> anyhow::Result<OperationAccepted>;
    async fn deploy(
        &self,
        target: &RuntimeTarget,
        request: &DeployRequest,
    ) -> anyhow::Result<OperationAccepted>;
    async fn restart_actor(
        &self,
        target: &RuntimeTarget,
        actor: &ActorRef,
        request: &RestartActorRequest,
    ) -> anyhow::Result<OperationAccepted>;
}

#[async_trait]
impl RuntimeOperations for HttpRuntimeClient {
    async fn snapshot(&self, target: &RuntimeTarget) -> anyhow::Result<ProcessSnapshot> {
        self.get_json(target, "snapshot").await
    }

    async fn actors(
        &self,
        target: &RuntimeTarget,
        process_generation: ProcessGeneration,
        cursor: Option<&str>,
        limit: u16,
        sort: &str,
    ) -> anyhow::Result<ActorPage> {
        validate_process_generation(process_generation)?;
        if !(1..=500).contains(&limit) {
            return Err(anyhow!("actor page limit must be between 1 and 500"));
        }
        if cursor.is_some_and(|value| value.len() > 1024) {
            return Err(anyhow!("actor cursor exceeds 1024 bytes"));
        }
        if !matches!(
            sort,
            "retained_bytes" | "cpu_time_ns" | "mailbox_bytes" | "recent"
        ) {
            return Err(anyhow!("invalid actor page sort"));
        }
        let mut endpoint = Self::endpoint(target, "actors")?;
        {
            let mut query = endpoint.query_pairs_mut();
            query.append_pair("process_generation", &process_generation.to_string());
            query.append_pair("limit", &limit.to_string());
            query.append_pair("sort", sort);
            if let Some(cursor) = cursor {
                query.append_pair("cursor", cursor);
            }
        }
        let response = self
            .client
            .get(endpoint)
            .bearer_auth(target.token.as_ref())
            .send()
            .await
            .context("list actors from Atto runtime process")?;
        decode_response(response).await
    }

    async fn scale_group(
        &self,
        target: &RuntimeTarget,
        group: &str,
        request: &ScaleGroupRequest,
    ) -> anyhow::Result<OperationAccepted> {
        // Direct client callers (including CLI tools) must not bypass route admission.
        validate_resource_name(group).context("invalid supervisor group name")?;
        validate_mutation(
            request.api_version,
            request.expected_process_generation,
            request.idempotency_key,
        )?;
        validate_replica_count(request.desired_replicas)?;
        atto_control_protocol::validate_scale_generation(request.expected_generation)?;
        self.post_json(target, &format!("groups/{group}/scale"), request)
            .await
    }

    async fn deploy(
        &self,
        target: &RuntimeTarget,
        request: &DeployRequest,
    ) -> anyhow::Result<OperationAccepted> {
        validate_mutation(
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
            &request.state_model,
            atto_control_protocol::GroupStateModel::Singleton
                | atto_control_protocol::GroupStateModel::StatefulUnmanaged
        ) && request.replicas != 1
        {
            anyhow::bail!("unsafe replica count for stateful deployment");
        }
        self.post_json(target, "deployments", request).await
    }

    async fn restart_actor(
        &self,
        target: &RuntimeTarget,
        actor: &ActorRef,
        request: &RestartActorRequest,
    ) -> anyhow::Result<OperationAccepted> {
        validate_mutation(
            request.api_version,
            request.expected_process_generation,
            request.idempotency_key,
        )?;
        if actor.id.is_nil() || actor.generation == 0 || actor != &request.actor {
            anyhow::bail!("restart actor reference does not match a valid request identity");
        }
        if request.reason.trim().is_empty() || request.reason.len() > 512 {
            anyhow::bail!("reason must contain 1 to 512 bytes");
        }
        self.post_json(target, &format!("actors/{}/restart", actor.id), request)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_and_direct_endpoint_reject_unsafe_transport() {
        for endpoint in [
            "http://runtime.example/",
            "https://user:password@runtime.example/",
            "https://runtime.example/?query=secret",
            "https://runtime.example/#fragment",
        ] {
            let target = RuntimeTarget::new(
                Uuid::new_v4(),
                Url::parse(endpoint).unwrap(),
                "fixture-token".to_owned(),
            );
            assert!(HttpRuntimeClient::endpoint(&target, "snapshot").is_err());
            let mut registry = RuntimeRegistry::default();
            assert!(registry.insert(target).is_err());
        }
        let target = RuntimeTarget::new(
            Uuid::new_v4(),
            Url::parse("http://[::1]:7444/").unwrap(),
            "fixture-token".to_owned(),
        );
        assert!(HttpRuntimeClient::endpoint(&target, "snapshot").is_ok());
        assert!(RuntimeRegistry::default().insert(target).is_ok());
    }

    #[tokio::test]
    async fn direct_actor_page_client_rejects_invalid_query_before_io() {
        let client = HttpRuntimeClient::new(Duration::from_secs(1)).unwrap();
        let target = RuntimeTarget::new(
            Uuid::new_v4(),
            Url::parse("http://127.0.0.1:1/").unwrap(),
            "fixture-token".to_owned(),
        );
        let generation = Uuid::new_v4();
        let oversized = "x".repeat(1025);
        for (boot, cursor, limit, sort) in [
            (Uuid::nil(), None, 1, "recent"),
            (generation, None, 0, "recent"),
            (generation, None, 501, "recent"),
            (generation, Some(oversized.as_str()), 1, "recent"),
            (generation, None, 1, "unknown"),
        ] {
            let error = client
                .actors(&target, boot, cursor, limit, sort)
                .await
                .unwrap_err();
            assert!(
                !error
                    .to_string()
                    .contains("list actors from Atto runtime process")
            );
        }
    }

    #[tokio::test]
    async fn direct_restart_rejects_mismatched_generation_before_io() {
        let client = HttpRuntimeClient::new(Duration::from_secs(1)).unwrap();
        let target = RuntimeTarget::new(
            Uuid::new_v4(),
            Url::parse("http://127.0.0.1:1/").unwrap(),
            "test-token".to_owned(),
        );
        let actor = ActorRef {
            id: Uuid::new_v4(),
            generation: 2,
        };
        let request = RestartActorRequest {
            api_version: atto_control_protocol::API_VERSION,
            actor: ActorRef {
                id: actor.id,
                generation: 1,
            },
            reason: "test restart".to_owned(),
            expected_process_generation: Uuid::new_v4(),
            idempotency_key: Uuid::new_v4(),
        };
        let error = client
            .restart_actor(&target, &actor, &request)
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "restart actor reference does not match a valid request identity"
        );
    }

    #[test]
    fn common_mutation_admission_rejects_nil_identity_and_unknown_version() {
        let version = atto_control_protocol::API_VERSION;
        let id = Uuid::new_v4();
        assert!(validate_mutation(version, id, id).is_ok());
        assert!(validate_mutation(version + 1, id, id).is_err());
        assert!(validate_mutation(version, Uuid::nil(), id).is_err());
        assert!(validate_mutation(version, id, Uuid::nil()).is_err());
    }

    #[test]
    fn malformed_client_errors_never_establish_non_admission() {
        for status in [400, 401, 403, 404, 409, 422] {
            for body in [
                b"".as_slice(),
                b"<html>proxy error</html>",
                b"{}",
                b"{\"code\":\"\",\"message\":\"empty\",\"retryable\":false}",
            ] {
                let error =
                    decode_runtime_error(reqwest::StatusCode::from_u16(status).unwrap(), body);
                assert!(error.retryable);
                assert_eq!(error.code, "invalid_runtime_error");
            }
        }
    }

    #[test]
    fn timeout_and_throttling_remain_retryable_even_with_terminal_hint() {
        let body = br#"{"code":"rejected","message":"not accepted","retryable":false}"#;
        for status in [408, 429] {
            let error = decode_runtime_error(reqwest::StatusCode::from_u16(status).unwrap(), body);
            assert!(error.retryable);
        }
        let conflict = decode_runtime_error(reqwest::StatusCode::CONFLICT, body);
        assert!(!conflict.retryable);
        assert_eq!(conflict.code, "rejected");
    }

    #[test]
    fn malformed_error_does_not_prove_nonapplication() {
        for status in [400, 401, 403, 404, 409, 408, 429, 500, 502] {
            let status = reqwest::StatusCode::from_u16(status).unwrap();
            for body in [
                b"<html>proxy error</html>".as_slice(),
                b"{}".as_slice(),
                b"{\"code\":\"\",\"message\":\"bad\",\"retryable\":false}".as_slice(),
            ] {
                assert!(decode_runtime_error(status, body).retryable);
            }
        }
    }

    #[test]
    fn only_valid_nonretryable_client_errors_can_be_definitive() {
        for status in 300..600 {
            let http_status = reqwest::StatusCode::from_u16(status).unwrap();
            for retryable in [false, true] {
                let body = serde_json::to_vec(&RuntimeError {
                    code: "stale_process_generation".to_owned(),
                    message: "rejected".to_owned(),
                    retryable,
                })
                .unwrap();
                let error = decode_runtime_error(http_status, &body);
                let definitive = (400..500).contains(&status) && !error.retryable;
                assert_eq!(
                    definitive,
                    (400..500).contains(&status) && !retryable && !matches!(status, 408 | 429)
                );
            }
        }
    }

    #[test]
    fn response_byte_limit_is_inclusive_and_failure_atomic() {
        let mut body = vec![0; MAX_RUNTIME_RESPONSE_BYTES - 1];
        append_bounded(&mut body, &[1], MAX_RUNTIME_RESPONSE_BYTES).unwrap();
        assert_eq!(body.len(), MAX_RUNTIME_RESPONSE_BYTES);
        assert!(append_bounded(&mut body, &[2], MAX_RUNTIME_RESPONSE_BYTES).is_err());
        assert_eq!(body.len(), MAX_RUNTIME_RESPONSE_BYTES);
        assert_eq!(body.last(), Some(&1));
    }

    #[tokio::test]
    async fn registry_rejects_nil_and_over_capacity_without_mutation() {
        let mut registry = RuntimeRegistry::default();
        let endpoint = Url::parse("http://127.0.0.1:7444/").unwrap();
        let target = |id| RuntimeTarget::new(id, endpoint.clone(), "test-token".to_owned());
        assert!(registry.insert(target(Uuid::nil())).is_err());
        assert!(registry.list().await.is_empty());
        for i in 1..=128 {
            registry.insert(target(Uuid::from_u128(i))).unwrap();
        }
        assert!(registry.insert(target(Uuid::from_u128(129))).is_err());
        assert_eq!(registry.list().await.len(), 128);
        assert!(registry.get(Uuid::from_u128(129)).await.is_none());
    }

    #[tokio::test]
    async fn direct_scale_client_rejects_ambiguous_group_paths_before_io() {
        let client = HttpRuntimeClient::new(Duration::from_secs(1)).unwrap();
        let target = RuntimeTarget::new(
            Uuid::new_v4(),
            Url::parse("http://127.0.0.1:1/").unwrap(),
            "test-token".to_owned(),
        );
        let request = ScaleGroupRequest {
            api_version: atto_control_protocol::API_VERSION,
            desired_replicas: 2,
            expected_generation: 1,
            expected_process_generation: Uuid::new_v4(),
            idempotency_key: Uuid::new_v4(),
        };
        for group in ["", ".", "..", "../actors", "a/b", "a?b", "a#b", "%2e%2e"] {
            let error = client
                .scale_group(&target, group, &request)
                .await
                .unwrap_err();
            assert_eq!(error.to_string(), "invalid supervisor group name");
        }
    }

    #[test]
    fn registry_rejects_duplicate_process_identity() {
        let process_id = Uuid::new_v4();
        let endpoint = Url::parse("http://127.0.0.1:7444/").unwrap();
        let mut registry = RuntimeRegistry::default();

        assert!(
            registry
                .insert(RuntimeTarget::new(
                    process_id,
                    endpoint.clone(),
                    "runtime-secret-one".to_owned(),
                ))
                .is_ok()
        );

        let duplicate = registry.insert(RuntimeTarget::new(
            process_id,
            endpoint,
            "runtime-secret-two".to_owned(),
        ));
        assert!(duplicate.is_err());
    }

    #[tokio::test]
    async fn registry_returns_only_the_registered_target() {
        let process_id = Uuid::new_v4();
        let endpoint = Url::parse("http://127.0.0.1:7444/").unwrap();
        let mut registry = RuntimeRegistry::default();
        registry
            .insert(RuntimeTarget::new(
                process_id,
                endpoint.clone(),
                "runtime-secret".to_owned(),
            ))
            .unwrap();

        let target = registry.get(process_id).await.unwrap();
        assert_eq!(target.process_id.0, process_id);
        assert_eq!(target.endpoint, endpoint);
        assert_eq!(registry.list().await.len(), 1);
    }

    #[test]
    fn response_accumulation_is_bounded_and_failure_atomic() {
        let mut body = vec![1, 2];
        append_bounded(&mut body, &[3, 4], 4).unwrap();
        assert_eq!(body, vec![1, 2, 3, 4]);
        assert!(append_bounded(&mut body, &[5], 4).is_err());
        assert_eq!(body, vec![1, 2, 3, 4]);
        append_bounded(&mut body, &[], 4).unwrap();
        assert!(append_bounded(&mut body, &[], 3).is_err());
    }

    #[test]
    fn exhaustive_small_response_admission() {
        for limit in 0..=16 {
            for initial in 0..=16 {
                for incoming in 0..=16 {
                    let mut body = vec![1; initial];
                    let before = body.clone();
                    let result = append_bounded(&mut body, &vec![2; incoming], limit);
                    assert_eq!(result.is_ok(), initial + incoming <= limit);
                    if result.is_err() {
                        assert_eq!(body, before);
                    } else {
                        assert_eq!(body.len(), initial + incoming);
                    }
                }
            }
        }
    }
}
