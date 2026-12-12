//! Read-only preflight over a supplied supervisor snapshot.

use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use super::{ImageIdentity, UpgradeMode, UpgradeRequest};
use crate::{ActorRef, ProcessGeneration, ProcessId};

const MAX_CHILDREN: usize = 256;

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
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

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SupervisorChild {
    pub child: ActorRef,
    pub kind: ChildKind,
}

#[derive(Debug, Deserialize, Serialize)]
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

#[derive(Debug, Serialize)]
pub struct UpgradePlan<'a> {
    pub status: &'static str,
    pub mode: UpgradeMode,
    pub process_id: &'a ProcessId,
    pub process_generation: ProcessGeneration,
    pub group: &'a str,
    pub group_generation: u64,
    pub code_revision: u64,
    pub epoch: u64,
    pub current_artifact_sha256: &'a str,
    pub target_artifact_sha256: &'a str,
    pub migration_sha256: Option<&'a str>,
    pub target_child: &'a ActorRef,
    pub supervisor: &'a ActorRef,
    pub supervision_epoch: u64,
    pub restart_strategy: RestartStrategy,
    /// Affected direct-child roots if the supervisor restarts the target
    /// after a terminal failure. Supervisor roots include their subtrees.
    pub restart_scope: &'a [SupervisorChild],
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum PlanError {
    #[error("{0}")]
    Request(&'static str),
    #[error("snapshot does not match the request's process, group, revisions or current image")]
    StaleSnapshot,
    #[error("invalid supervisor identity, epoch or child count")]
    InvalidSupervisor,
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
    !actor.id.is_nil() && (1..i64::MAX as u64).contains(&actor.generation)
}

impl UpgradePlanInput {
    pub fn plan(&self) -> Result<UpgradePlan<'_>, PlanError> {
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
        if !valid_actor(&snapshot.supervisor)
            || !(1..i64::MAX as u64).contains(&snapshot.supervision_epoch)
            || !(1..=MAX_CHILDREN).contains(&snapshot.children.len())
        {
            return Err(PlanError::InvalidSupervisor);
        }
        let mut ids = HashSet::with_capacity(snapshot.children.len());
        for entry in &snapshot.children {
            if !valid_actor(&entry.child)
                || entry.child.id == snapshot.supervisor.id
                || !ids.insert(entry.child.id)
            {
                return Err(PlanError::InvalidChild);
            }
        }
        let index = snapshot
            .children
            .iter()
            .position(|entry| entry.child == *target_child)
            .ok_or(PlanError::MissingTarget)?;
        if snapshot.current_child != *target_child {
            return Err(PlanError::ImageChildMismatch);
        }
        if snapshot.children[index].kind == ChildKind::Supervisor {
            return Err(PlanError::SupervisorTarget);
        }
        let restart_scope = match snapshot.restart_strategy {
            RestartStrategy::OneForOne => &snapshot.children[index..=index],
            RestartStrategy::OneForAll => &snapshot.children,
            RestartStrategy::RestForOne => &snapshot.children[index..],
        };
        Ok(UpgradePlan {
            status: "advisory_from_supplied_snapshot",
            mode: request.mode,
            process_id: &snapshot.process_id,
            process_generation: snapshot.process_generation,
            group: &snapshot.group,
            group_generation: snapshot.group_generation,
            code_revision: snapshot.code_revision,
            epoch: snapshot.epoch,
            current_artifact_sha256: &snapshot.current.artifact_sha256,
            target_artifact_sha256: &request.target.artifact_sha256,
            migration_sha256: request.migration_sha256.as_deref(),
            target_child,
            supervisor: &snapshot.supervisor,
            supervision_epoch: snapshot.supervision_epoch,
            restart_strategy: snapshot.restart_strategy,
            restart_scope,
        })
    }
}
