//! Stable wire types shared by Atto runtimes and the deploy control plane.
//!
//! Wire compatibility is explicit: clients send `api_version`, and runtimes
//! reject unsupported versions rather than silently misinterpreting commands.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const API_VERSION: u16 = 2;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(transparent)]
pub struct ProcessId(pub Uuid);

/// Random UUID generated once per process start and never reused across restarts.
pub type ProcessGeneration = Uuid;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct ActorRef {
    pub id: Uuid,
    /// Increments whenever an actor ID is reused or a fresh incarnation starts.
    pub generation: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ActorLifecycle {
    Starting,
    Running,
    Suspended,
    Stopping,
    Stopped,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryUsage {
    /// Bytes currently retained by allocations directly owned by this actor.
    pub retained_bytes: u64,
    /// Cumulative bytes allocated over the actor generation's lifetime.
    pub allocated_total_bytes: u64,
    /// Cumulative bytes released over the actor generation's lifetime.
    pub freed_total_bytes: u64,
    pub mailbox_bytes: u64,
    pub stack_bytes: u64,
    pub native_bytes: u64,
    /// Shared allocations retained by this actor, reported separately and
    /// never added to directly-owned retained bytes.
    pub shared_retained_bytes: u64,
    /// Runtime accounting that cannot currently be attributed to an actor.
    pub unattributed_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MailboxStats {
    pub queued_messages: u64,
    pub queued_bytes: u64,
    pub messages_received_total: u64,
    pub messages_processed_total: u64,
    pub oldest_message_age_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ActorSnapshot {
    pub actor: ActorRef,
    pub group: String,
    pub actor_type: String,
    pub lifecycle: ActorLifecycle,
    pub memory: MemoryUsage,
    pub mailbox: MailboxStats,
    pub cpu_time_ns: u64,
    pub last_state_change_unix_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ActorGroupSnapshot {
    pub name: String,
    pub desired_replicas: u32,
    pub ready_replicas: u32,
    pub starting_replicas: u32,
    pub failed_replicas: u32,
    pub generation: u64,
    pub state_model: GroupStateModel,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GroupStateModel {
    Stateless,
    Partitioned,
    Singleton,
    StatefulUnmanaged,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ProcessMemory {
    pub rss_bytes: u64,
    pub heap_used_bytes: u64,
    pub heap_reserved_bytes: u64,
    pub allocated_total_bytes: u64,
    pub freed_total_bytes: u64,
    pub native_bytes: u64,
    pub stack_bytes: u64,
    pub mailbox_bytes: u64,
    pub unattributed_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ProcessCpu {
    pub user_time_ns: u64,
    pub system_time_ns: u64,
    pub utilization_percent: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ProcessSnapshot {
    pub api_version: u16,
    pub process_id: ProcessId,
    /// New random value on every process start; invalidates stale control requests.
    pub process_generation: ProcessGeneration,
    pub runtime_version: String,
    pub sampled_at_unix_ms: u64,
    pub uptime_ms: u64,
    pub actor_count: u64,
    pub running_actor_count: u64,
    pub suspended_actor_count: u64,
    pub memory: ProcessMemory,
    pub cpu: ProcessCpu,
    pub groups: Vec<ActorGroupSnapshot>,
    /// False means counters may have been sampled across concurrent updates.
    pub accounting_consistent: bool,
}

/// Bounded page of actors. The cursor is opaque to clients and bound to the
/// process snapshot generation by the runtime implementation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ActorPage {
    pub api_version: u16,
    /// Process identity prevents a misrouted adapter response from being attributed to another process.
    pub process_id: ProcessId,
    pub process_generation: ProcessGeneration,
    pub sampled_at_unix_ms: u64,
    pub actors: Vec<ActorSnapshot>,
    pub next_cursor: Option<String>,
    pub total_estimate: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScaleGroupRequest {
    pub api_version: u16,
    pub desired_replicas: u32,
    /// Optimistic concurrency guard against scaling from a stale console view.
    pub expected_generation: u64,
    /// Must match the current runtime process boot generation.
    pub expected_process_generation: ProcessGeneration,
    /// Runtime durably records the operation receipt before side effects.
    /// Same-key/same-command retries return that original receipt; same-key
    /// requests with a different command are rejected without side effects.
    pub idempotency_key: Uuid,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DeployRequest {
    pub api_version: u16,
    pub application: String,
    pub version: String,
    pub actor_type: String,
    pub group: String,
    pub replicas: u32,
    pub state_model: GroupStateModel,
    pub memory_limit_bytes_per_actor: Option<u64>,
    /// Must match the current runtime process boot generation.
    pub expected_process_generation: ProcessGeneration,
    /// Runtime durably records the operation receipt before side effects.
    /// Same-key/same-command retries return that original receipt; same-key
    /// requests with a different command are rejected without side effects.
    pub idempotency_key: Uuid,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RestartActorRequest {
    pub api_version: u16,
    pub actor: ActorRef,
    pub reason: String,
    /// Must match the current runtime process boot generation.
    pub expected_process_generation: ProcessGeneration,
    /// Runtime durably records the operation receipt before side effects.
    /// Same-key/same-command retries return that original receipt; same-key
    /// requests with a different command are rejected without side effects.
    pub idempotency_key: Uuid,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
/// Durable runtime-side operation receipt. The runtime must persist this
/// receipt before acknowledging admission and return the same identity and
/// acceptance time for every retry of the original idempotency key.
pub struct OperationAccepted {
    pub api_version: u16,
    pub operation_id: Uuid,
    pub accepted_at_unix_ms: u64,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RuntimeError {
    pub code: String,
    pub message: String,
    pub retryable: bool,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ProtocolError {
    #[error("unsupported API version {0}")]
    UnsupportedVersion(u16),
    #[error("invalid resource name")]
    InvalidResourceName,
    #[error("replica count must be between 1 and 100000")]
    InvalidReplicaCount,
    #[error("idempotency key must not be the nil UUID")]
    InvalidIdempotencyKey,
    #[error("memory limit must be greater than zero")]
    InvalidMemoryLimit,
    #[error("process generation must not be the nil UUID")]
    InvalidProcessGeneration,
}

pub fn validate_api_version(version: u16) -> Result<(), ProtocolError> {
    if version == API_VERSION {
        Ok(())
    } else {
        Err(ProtocolError::UnsupportedVersion(version))
    }
}

/// Keep path segments unambiguous and safe for runtime endpoint routing.
pub fn validate_resource_name(value: &str) -> Result<(), ProtocolError> {
    if value.is_empty()
        || value == "."
        || value == ".."
        || value.len() > 128
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(ProtocolError::InvalidResourceName);
    }
    Ok(())
}

pub fn validate_replica_count(replicas: u32) -> Result<(), ProtocolError> {
    if (1..=100_000).contains(&replicas) {
        Ok(())
    } else {
        Err(ProtocolError::InvalidReplicaCount)
    }
}

pub fn validate_idempotency_key(key: Uuid) -> Result<(), ProtocolError> {
    if key.is_nil() {
        Err(ProtocolError::InvalidIdempotencyKey)
    } else {
        Ok(())
    }
}

pub fn validate_memory_limit(limit: Option<u64>) -> Result<(), ProtocolError> {
    if limit == Some(0) {
        Err(ProtocolError::InvalidMemoryLimit)
    } else {
        Ok(())
    }
}

pub fn validate_process_generation(generation: ProcessGeneration) -> Result<(), ProtocolError> {
    if generation.is_nil() {
        Err(ProtocolError::InvalidProcessGeneration)
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scale_request_round_trips_with_idempotency_and_generation() {
        let value = ScaleGroupRequest {
            api_version: API_VERSION,
            desired_replicas: 12,
            expected_generation: 7,
            expected_process_generation: Uuid::new_v4(),
            idempotency_key: Uuid::new_v4(),
        };
        let encoded = serde_json::to_string(&value).unwrap();
        let decoded: ScaleGroupRequest = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, value);
    }

    #[test]
    fn old_generation_is_part_of_actor_identity() {
        let id = Uuid::new_v4();
        let old = ActorRef { id, generation: 1 };
        let new = ActorRef { id, generation: 2 };
        assert_ne!(old, new, "actor ID reuse must not inherit old accounting");
    }

    #[test]
    fn resource_names_cannot_inject_path_segments() {
        assert!(validate_resource_name("http-workers.v2").is_ok());
        assert!(validate_resource_name("../admin").is_err());
        assert!(validate_resource_name(".").is_err());
        assert!(validate_resource_name("..").is_err());
        assert!(validate_resource_name("group/name").is_err());
        assert!(validate_resource_name("").is_err());
    }

    #[test]
    fn replica_bounds_are_enforced() {
        assert!(validate_replica_count(1).is_ok());
        assert!(validate_replica_count(100_000).is_ok());
        assert!(validate_replica_count(0).is_err());
        assert!(validate_replica_count(100_001).is_err());
    }

    #[test]
    fn rejects_nil_idempotency_keys() {
        assert!(validate_idempotency_key(Uuid::nil()).is_err());
        assert!(validate_idempotency_key(Uuid::new_v4()).is_ok());
    }

    #[test]
    fn rejects_zero_memory_limits() {
        assert!(validate_memory_limit(Some(0)).is_err());
        assert!(validate_memory_limit(Some(1)).is_ok());
        assert!(validate_memory_limit(None).is_ok());
    }

    #[test]
    fn process_generation_is_required_and_cannot_be_reused_as_nil() {
        assert!(validate_process_generation(Uuid::nil()).is_err());
        assert!(validate_process_generation(Uuid::new_v4()).is_ok());
    }
}

// Proposed, opt-in upgrade protocol; no live control route yet.
pub mod upgrade;
