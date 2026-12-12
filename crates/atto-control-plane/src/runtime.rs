use std::{collections::HashMap, sync::Arc, time::Duration};

use anyhow::{Context, anyhow};
use async_trait::async_trait;
use atto_control_protocol::{
    ActorPage, ActorRef, DeployRequest, OperationAccepted, ProcessGeneration, ProcessId,
    ProcessSnapshot, RestartActorRequest, RuntimeError, ScaleGroupRequest,
    upgrade::plan::{MAX_INVENTORY_BYTES, SupervisorInventory, SupervisorQuery},
    validate_resource_name,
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
        // The registry is assembled before it is shared with request handlers.
        let targets = Arc::get_mut(&mut self.targets)
            .ok_or_else(|| anyhow!("cannot mutate a shared runtime registry"))?
            .get_mut();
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

async fn decode_response<T: serde::de::DeserializeOwned>(
    response: reqwest::Response,
) -> anyhow::Result<T> {
    let status = response.status();
    if !status.is_success() {
        let error = response
            .json::<RuntimeError>()
            .await
            .unwrap_or_else(|_| RuntimeError {
                code: "invalid_runtime_error".to_owned(),
                message: format!("runtime returned HTTP {status} without a valid error body"),
                retryable: status.is_server_error(),
            });
        return Err(anyhow::Error::new(RuntimeHttpError {
            status: status.as_u16(),
            code: error.code,
            message: error.message,
            retryable: error.retryable,
        }));
    }
    response
        .json::<T>()
        .await
        .context("decode runtime response")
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
        self.post_json(target, &format!("groups/{group}/scale"), request)
            .await
    }

    async fn deploy(
        &self,
        target: &RuntimeTarget,
        request: &DeployRequest,
    ) -> anyhow::Result<OperationAccepted> {
        self.post_json(target, "deployments", request).await
    }

    async fn restart_actor(
        &self,
        target: &RuntimeTarget,
        actor: &ActorRef,
        request: &RestartActorRequest,
    ) -> anyhow::Result<OperationAccepted> {
        self.post_json(target, &format!("actors/{}/restart", actor.id), request)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
