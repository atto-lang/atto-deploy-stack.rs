//! Read-only preflight over offline or runtime-supplied supervisor inventory.

use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    ImageIdentity, UpgradeMode, UpgradeRequest, digest, valid_generation, valid_image,
    validate_upgrade_images,
};
use crate::{API_VERSION, ActorRef, ProcessGeneration, ProcessId, validate_resource_name};

const MAX_CHILDREN: usize = 256;
pub const MAX_INVENTORY_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RestartStrategy {
    OneForOne,
    OneForAll,
    RestForOne,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChildKind {
    Actor,
    Supervisor,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SupervisorChild {
    pub child: ActorRef,
    pub kind: ChildKind,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SupervisorSnapshot {
    pub process_id: ProcessId,
    pub process_generation: ProcessGeneration,
    pub group: String,
    pub group_generation: u64,
    pub code_revision: u64,
    pub epoch: u64,
    /// The observed incarnation to which `current` belongs.
    pub current_child: ActorRef,
    pub current: ImageIdentity,
    pub supervisor: ActorRef,
    pub supervision_epoch: u64,
    pub restart_strategy: RestartStrategy,
    /// Complete direct-child list in the supervisor's registration order.
    pub children: Vec<SupervisorChild>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct UpgradePlanInput {
    pub request: UpgradeRequest,
    pub snapshot: SupervisorSnapshot,
    pub target_child: ActorRef,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SupervisorQuery {
    pub process_generation: ProcessGeneration,
    pub actor_id: Uuid,
    pub actor_generation: u64,
}

impl SupervisorQuery {
    pub fn actor(&self) -> ActorRef {
        ActorRef {
            id: self.actor_id,
            generation: self.actor_generation,
        }
    }

    pub fn validate(&self) -> Result<(), PlanError> {
        if self.process_generation.is_nil() || !valid_actor(&self.actor()) {
            return Err(PlanError::Request(
                "invalid process boot or actor incarnation",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SupervisorInventory {
    pub api_version: u16,
    pub snapshot: SupervisorSnapshot,
}

impl SupervisorInventory {
    pub fn validate(
        &self,
        process_id: &ProcessId,
        group: &str,
        query: &SupervisorQuery,
    ) -> Result<(), PlanError> {
        if self.api_version != API_VERSION {
            return Err(PlanError::InvalidSnapshot(
                "unsupported supervisor inventory version",
            ));
        }
        validate_resource_name(group).map_err(|_| PlanError::Request("invalid group"))?;
        query.validate()?;
        let snapshot = &self.snapshot;
        if snapshot.process_id != *process_id
            || snapshot.process_generation != query.process_generation
            || snapshot.group != group
        {
            return Err(PlanError::StaleSnapshot);
        }
        snapshot.target_index(&query.actor())?;
        Ok(())
    }
}

/// The operator supplies the candidate and exact target, while the runtime
/// supplies current image, supervision policy and observed epochs.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LiveUpgradePlanRequest {
    pub api_version: u16,
    pub process_id: ProcessId,
    pub expected_process_generation: ProcessGeneration,
    pub group: String,
    pub target_child: ActorRef,
    pub mode: UpgradeMode,
    pub target: ImageIdentity,
    pub migration_sha256: Option<String>,
}

impl LiveUpgradePlanRequest {
    pub fn query(&self) -> SupervisorQuery {
        SupervisorQuery {
            process_generation: self.expected_process_generation,
            actor_id: self.target_child.id,
            actor_generation: self.target_child.generation,
        }
    }

    pub fn validate(&self) -> Result<(), PlanError> {
        if self.api_version != API_VERSION
            || self.process_id.0.is_nil()
            || validate_resource_name(&self.group).is_err()
        {
            return Err(PlanError::Request(
                "unsupported version or invalid process or group",
            ));
        }
        self.query().validate()?;
        if !valid_image(&self.target)
            || self
                .migration_sha256
                .as_deref()
                .is_some_and(|hash| !digest(hash))
        {
            return Err(PlanError::Request(
                "invalid candidate image or migration digest",
            ));
        }
        Ok(())
    }

    pub fn plan(&self, inventory: &SupervisorInventory) -> Result<UpgradePlan, PlanError> {
        self.validate()?;
        inventory.validate(&self.process_id, &self.group, &self.query())?;
        inventory.snapshot.plan(
            PlanSource::AdvisoryFromLiveInventory,
            &self.target_child,
            self.mode,
            &self.target,
            self.migration_sha256.as_deref(),
        )
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PlanSource {
    AdvisoryFromSuppliedSnapshot,
    AdvisoryFromLiveInventory,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct UpgradePlan {
    pub status: PlanSource,
    pub mode: UpgradeMode,
    pub process_id: ProcessId,
    pub process_generation: ProcessGeneration,
    pub group: String,
    pub group_generation: u64,
    pub code_revision: u64,
    pub epoch: u64,
    pub current_artifact_sha256: String,
    pub target_artifact_sha256: String,
    pub migration_sha256: Option<String>,
    pub target_child: ActorRef,
    pub supervisor: ActorRef,
    pub supervision_epoch: u64,
    pub restart_strategy: RestartStrategy,
    /// Affected direct-child roots if the supervisor restarts the target
    /// after a terminal failure. Supervisor roots include their subtrees.
    pub restart_scope: Vec<SupervisorChild>,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum PlanError {
    #[error("{0}")]
    Request(&'static str),
    #[error("snapshot does not match the request's process, group, revisions or current image")]
    StaleSnapshot,
    #[error("invalid supervisor identity, epoch or child count")]
    InvalidSupervisor,
    #[error("{0}")]
    InvalidSnapshot(&'static str),
    #[error("invalid, duplicate or self-referential child identity")]
    InvalidChild,
    #[error("target incarnation is absent from the supervisor snapshot")]
    MissingTarget,
    #[error("snapshot's current image belongs to a different child incarnation")]
    ImageChildMismatch,
    #[error("supervisor replacement requires a subtree handoff")]
    SupervisorTarget,
}

fn valid_actor(actor: &ActorRef) -> bool {
    !actor.id.is_nil() && valid_generation(actor.generation)
}

impl UpgradePlanInput {
    pub fn plan(&self) -> Result<UpgradePlan, PlanError> {
        let Self {
            request,
            snapshot,
            target_child,
        } = self;
        request.validate().map_err(PlanError::Request)?;
        if snapshot.process_id != request.process_id
            || snapshot.process_generation != request.expected_process_generation
            || snapshot.group != request.group
            || snapshot.group_generation != request.expected_group_generation
            || snapshot.code_revision != request.expected_code_revision
            || snapshot.epoch != request.expected_epoch
            || snapshot.current != request.current
        {
            return Err(PlanError::StaleSnapshot);
        }
        snapshot.plan(
            PlanSource::AdvisoryFromSuppliedSnapshot,
            target_child,
            request.mode,
            &request.target,
            request.migration_sha256.as_deref(),
        )
    }
}

impl SupervisorSnapshot {
    fn target_index(&self, target_child: &ActorRef) -> Result<usize, PlanError> {
        if !valid_image(&self.current)
            || [self.group_generation, self.code_revision, self.epoch]
                .into_iter()
                .any(|n| !valid_generation(n))
        {
            return Err(PlanError::InvalidSnapshot(
                "invalid observed image or revision",
            ));
        }
        if !valid_actor(&self.supervisor)
            || !valid_generation(self.supervision_epoch)
            || !(1..=MAX_CHILDREN).contains(&self.children.len())
        {
            return Err(PlanError::InvalidSupervisor);
        }
        let mut ids = HashSet::with_capacity(self.children.len());
        for entry in &self.children {
            if !valid_actor(&entry.child)
                || entry.child.id == self.supervisor.id
                || !ids.insert(entry.child.id)
            {
                return Err(PlanError::InvalidChild);
            }
        }
        let index = self
            .children
            .iter()
            .position(|entry| entry.child == *target_child)
            .ok_or(PlanError::MissingTarget)?;
        if self.current_child != *target_child {
            return Err(PlanError::ImageChildMismatch);
        }
        Ok(index)
    }

    fn plan(
        &self,
        source: PlanSource,
        target_child: &ActorRef,
        mode: UpgradeMode,
        target: &ImageIdentity,
        migration_sha256: Option<&str>,
    ) -> Result<UpgradePlan, PlanError> {
        let index = self.target_index(target_child)?;
        if self.children[index].kind == ChildKind::Supervisor {
            return Err(PlanError::SupervisorTarget);
        }
        validate_upgrade_images(mode, &self.current, target, migration_sha256)
            .map_err(PlanError::Request)?;
        let restart_scope = match self.restart_strategy {
            RestartStrategy::OneForOne => &self.children[index..=index],
            RestartStrategy::OneForAll => &self.children,
            RestartStrategy::RestForOne => &self.children[index..],
        };
        Ok(UpgradePlan {
            status: source,
            mode,
            process_id: self.process_id.clone(),
            process_generation: self.process_generation,
            group: self.group.clone(),
            group_generation: self.group_generation,
            code_revision: self.code_revision,
            epoch: self.epoch,
            current_artifact_sha256: self.current.artifact_sha256.clone(),
            target_artifact_sha256: target.artifact_sha256.clone(),
            migration_sha256: migration_sha256.map(str::to_owned),
            target_child: target_child.clone(),
            supervisor: self.supervisor.clone(),
            supervision_epoch: self.supervision_epoch,
            restart_strategy: self.restart_strategy,
            restart_scope: restart_scope.to_vec(),
        })
    }
}
