use std::{collections::HashMap, fmt, sync::Arc, time::Duration};

use anyhow::{Context, anyhow};
use async_trait::async_trait;
use atto_control_protocol::{
    ActorPage, ActorRef, DeployRequest, OperationAccepted, ProcessId, ProcessSnapshot,
    RestartActorRequest, RuntimeError, ScaleGroupRequest,
};
use reqwest::Client;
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
            return Err(anyhow!("duplicate runtime process ID {}", target.process_id.0));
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

fn is_definitive_command_rejection(status: reqwest::StatusCode) -> bool {
    status.is_client_error()
}

#[derive(Debug)]
pub enum RuntimeCommandError {
    Rejected { status: reqwest::StatusCode, code: String, message: String },
    OutcomeUnknown(anyhow::Error),
}

impl fmt::Display for RuntimeCommandError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected { status, code, message } => {
                write!(formatter, "runtime rejected command with HTTP {status} ({code}): {message}")
            }
            Self::OutcomeUnknown(error) => write!(formatter, "runtime command outcome unknown: {error:#}"),
        }
    }
}

impl std::error::Error for RuntimeCommandError {}

impl RuntimeCommandError {
    pub fn is_definitive_rejection(&self) -> bool {
        matches!(self, Self::Rejected { .. })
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
            // Never forward runtime bearer credentials to redirect destinations.
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .context("build runtime HTTP client")?;
        Ok(Self { client })
    }

    fn endpoint(target: &RuntimeTarget, suffix: &str) -> anyhow::Result<Url> {
        target.endpoint.join(&format!("__atto/control/v1/{suffix}"))
            .context("construct runtime control URL")
    }

    async fn get_json<T: serde::de::DeserializeOwned>(
        &self,
        target: &RuntimeTarget,
        suffix: &str,
    ) -> anyhow::Result<T> {
        let response = self.client.get(Self::endpoint(target, suffix)?)
            .bearer_auth(target.token.as_ref())
            .send().await.context("connect to Atto runtime process")?;
        decode_response(response).await
    }

    async fn post_json<B: serde::Serialize + Sync, T: serde::de::DeserializeOwned>(
        &self,
        target: &RuntimeTarget,
        suffix: &str,
        body: &B,
    ) -> Result<T, RuntimeCommandError> {
        let endpoint = Self::endpoint(target, suffix)
            .map_err(RuntimeCommandError::OutcomeUnknown)?;
        let response = self.client.post(endpoint)
            .bearer_auth(target.token.as_ref())
            .json(body)
            .send()
            .await
            .map_err(|error| RuntimeCommandError::OutcomeUnknown(
                anyhow!(error).context("send command to Atto runtime process")
            ))?;
        decode_command_response(response).await
    }
}

async fn decode_command_response<T: serde::de::DeserializeOwned>(
    response: reqwest::Response,
) -> Result<T, RuntimeCommandError> {
    let status = response.status();
    if !status.is_success() {
        if is_definitive_command_rejection(status) {
            let error = response.json::<RuntimeError>().await.ok();
            let (code, message) = error
                .map(|error| (error.code, error.message))
                .unwrap_or_else(|| (format!("http_{status}"), "runtime rejected the command".into()));
            return Err(RuntimeCommandError::Rejected { status, code, message });
        }
        return Err(RuntimeCommandError::OutcomeUnknown(anyhow!(
            "runtime returned HTTP {status}; command may have been applied"
        )));
    }
    response.json::<T>().await.map_err(|error| {
        RuntimeCommandError::OutcomeUnknown(
            anyhow!(error).context("runtime returned success but receipt could not be decoded")
        )
    })
}

async fn decode_response<T: serde::de::DeserializeOwned>(
    response: reqwest::Response,
) -> anyhow::Result<T> {
    let status = response.status();
    if !status.is_success() {
        let error = response.json::<RuntimeError>().await.ok();
        let detail = error.map(|e| format!("{}: {}", e.code, e.message))
            .unwrap_or_else(|| format!("runtime returned HTTP {status}"));
        return Err(anyhow!(detail).context(if status.is_server_error() {
            "runtime rejected or failed the operation"
        } else {
            "runtime rejected the request"
        }));
    }
    response.json::<T>().await.context("decode runtime response")
}

#[async_trait]
pub trait RuntimeOperations: Send + Sync {
    async fn snapshot(&self, target: &RuntimeTarget) -> anyhow::Result<ProcessSnapshot>;
    async fn actors(
        &self,
        target: &RuntimeTarget,
        cursor: Option<&str>,
        limit: u16,
        sort: &str,
    ) -> anyhow::Result<ActorPage>;
    async fn scale_group(&self, target: &RuntimeTarget, group: &str, request: &ScaleGroupRequest)
        -> Result<OperationAccepted, RuntimeCommandError>;
    async fn deploy(&self, target: &RuntimeTarget, request: &DeployRequest)
        -> Result<OperationAccepted, RuntimeCommandError>;
    async fn restart_actor(&self, target: &RuntimeTarget, actor: &ActorRef, request: &RestartActorRequest)
        -> Result<OperationAccepted, RuntimeCommandError>;
}

#[async_trait]
impl RuntimeOperations for HttpRuntimeClient {
    async fn snapshot(&self, target: &RuntimeTarget) -> anyhow::Result<ProcessSnapshot> {
        self.get_json(target, "snapshot").await
    }

    async fn actors(
        &self,
        target: &RuntimeTarget,
        cursor: Option<&str>,
        limit: u16,
        sort: &str,
    ) -> anyhow::Result<ActorPage> {
        let mut endpoint = Self::endpoint(target, "actors")?;
        {
            let mut query = endpoint.query_pairs_mut();
            query.append_pair("limit", &limit.to_string());
            query.append_pair("sort", sort);
            if let Some(cursor) = cursor {
                query.append_pair("cursor", cursor);
            }
        }
        let response = self.client.get(endpoint)
            .bearer_auth(target.token.as_ref())
            .send().await.context("list actors from Atto runtime process")?;
        decode_response(response).await
    }

    async fn scale_group(&self, target: &RuntimeTarget, group: &str, request: &ScaleGroupRequest)
        -> Result<OperationAccepted, RuntimeCommandError> {
        self.post_json(target, &format!("groups/{group}/scale"), request).await
    }

    async fn deploy(&self, target: &RuntimeTarget, request: &DeployRequest)
        -> Result<OperationAccepted, RuntimeCommandError> {
        self.post_json(target, "deployments", request).await
    }

    async fn restart_actor(&self, target: &RuntimeTarget, actor: &ActorRef, request: &RestartActorRequest)
        -> Result<OperationAccepted, RuntimeCommandError> {
        self.post_json(target, &format!("actors/{}/restart", actor.id), request).await
    }
}

#[cfg(test)]
mod command_error_tests {
    use super::*;


    #[test]
    fn runtime_registry_rejects_duplicate_process_ids() {
        let process_id = Uuid::new_v4();
        let endpoint = Url::parse("http://127.0.0.1:7444/").unwrap();
        let mut registry = RuntimeRegistry::default();
        registry
            .insert(RuntimeTarget::new(
                process_id,
                endpoint.clone(),
                "runtime-token-one".to_owned(),
            ))
            .unwrap();
        assert!(
            registry
                .insert(RuntimeTarget::new(
                    process_id,
                    endpoint,
                    "runtime-token-two".to_owned(),
                ))
                .is_err()
        );
        assert_eq!(registry.list().len(), 1);
    }

    #[test]
    fn only_client_error_statuses_are_definitive_rejections() {
        assert!(is_definitive_command_rejection(reqwest::StatusCode::BAD_REQUEST));
        assert!(is_definitive_command_rejection(reqwest::StatusCode::CONFLICT));
        assert!(is_definitive_command_rejection(reqwest::StatusCode::UNPROCESSABLE_ENTITY));
        assert!(!is_definitive_command_rejection(reqwest::StatusCode::INTERNAL_SERVER_ERROR));
        assert!(!is_definitive_command_rejection(reqwest::StatusCode::BAD_GATEWAY));
        assert!(!is_definitive_command_rejection(reqwest::StatusCode::SERVICE_UNAVAILABLE));
    }
}
