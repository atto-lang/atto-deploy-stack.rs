//! Proposed upgrade contract v1. Validation is structural and cannot grant
//! permission to load code or change live state.
use super::{
    ProcessGeneration, ProcessId, validate_api_version, validate_idempotency_key,
    validate_process_generation, validate_resource_name,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const UPGRADE_CONTRACT_VERSION: u16 = 1;

pub mod plan;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum UpgradeMode {
    HotSwap,
    HotUpgrade,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ImageIdentity {
    pub artifact_sha256: String,
    pub state_schema_sha256: String,
    pub message_abi_sha256: String,
    pub control_abi_sha256: String,
    pub capability_sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct UpgradeRequest {
    pub api_version: u16,
    pub upgrade_contract_version: u16,
    pub process_id: ProcessId,
    pub expected_process_generation: ProcessGeneration,
    pub group: String,
    pub expected_group_generation: u64,
    pub expected_code_revision: u64,
    pub expected_epoch: u64,
    pub idempotency_key: Uuid,
    pub mode: UpgradeMode,
    pub current: ImageIdentity,
    pub target: ImageIdentity,
    pub migration_sha256: Option<String>,
}

fn digest(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        && s.bytes().any(|b| b != b'0')
}
fn valid_image(i: &ImageIdentity) -> bool {
    [
        &i.artifact_sha256,
        &i.state_schema_sha256,
        &i.message_abi_sha256,
        &i.control_abi_sha256,
        &i.capability_sha256,
    ]
    .into_iter()
    .all(|s| digest(s))
}

impl UpgradeRequest {
    /// V1 is drain-first and keeps message/CONTROL/capability ABI unchanged.
    /// Cross-version schema migration needs an independently verified artifact.
    /// Rollback is a fresh forward transition using the current authority.
    pub fn validate(&self) -> Result<(), &'static str> {
        if validate_api_version(self.api_version).is_err()
            || self.upgrade_contract_version != UPGRADE_CONTRACT_VERSION
        {
            return Err("unsupported upgrade protocol");
        }
        if self.process_id.0.is_nil()
            || validate_process_generation(self.expected_process_generation).is_err()
            || validate_idempotency_key(self.idempotency_key).is_err()
            || validate_resource_name(&self.group).is_err()
        {
            return Err("invalid upgrade identity");
        }
        // Use signed-64 interop bounds shared with JVM host authorities.
        if [
            self.expected_group_generation,
            self.expected_code_revision,
            self.expected_epoch,
        ]
        .into_iter()
        .any(|n| !valid_generation(n))
        {
            return Err("invalid or exhausted generation");
        }
        validate_upgrade_images(
            self.mode,
            &self.current,
            &self.target,
            self.migration_sha256.as_deref(),
        )
    }
}

fn valid_generation(generation: u64) -> bool {
    (1..i64::MAX as u64).contains(&generation)
}

fn validate_upgrade_images(
    mode: UpgradeMode,
    current: &ImageIdentity,
    target: &ImageIdentity,
    migration_sha256: Option<&str>,
) -> Result<(), &'static str> {
    if !valid_image(current)
        || !valid_image(target)
        || current.artifact_sha256 == target.artifact_sha256
    {
        return Err("invalid or unchanged image");
    }
    if current.message_abi_sha256 != target.message_abi_sha256 {
        return Err("incompatible actor DATA ABI");
    }
    if current.control_abi_sha256 != target.control_abi_sha256 {
        return Err("incompatible parent-child CONTROL ABI");
    }
    if current.capability_sha256 != target.capability_sha256 {
        return Err("incompatible capabilities");
    }
    match mode {
        UpgradeMode::HotSwap
            if current.state_schema_sha256 == target.state_schema_sha256
                && migration_sha256.is_none() =>
        {
            Ok(())
        }
        UpgradeMode::HotUpgrade if migration_sha256.is_some_and(digest) => Ok(()),
        _ => Err("incompatible schema or missing migration"),
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::API_VERSION;
    fn image(c: char) -> ImageIdentity {
        ImageIdentity {
            artifact_sha256: c.to_string().repeat(64),
            state_schema_sha256: "2".repeat(64),
            message_abi_sha256: "3".repeat(64),
            control_abi_sha256: "4".repeat(64),
            capability_sha256: "5".repeat(64),
        }
    }
    fn request() -> UpgradeRequest {
        UpgradeRequest {
            api_version: API_VERSION,
            upgrade_contract_version: 1,
            process_id: ProcessId(Uuid::new_v4()),
            expected_process_generation: Uuid::new_v4(),
            group: "payments".into(),
            expected_group_generation: 1,
            expected_code_revision: 1,
            expected_epoch: 1,
            idempotency_key: Uuid::new_v4(),
            mode: UpgradeMode::HotSwap,
            current: image('a'),
            target: image('b'),
            migration_sha256: None,
        }
    }
    #[test]
    fn validates_swap_and_migration_profiles() {
        let mut r = request();
        assert!(r.validate().is_ok());
        let wire = serde_json::to_string(&r).unwrap();
        assert_eq!(serde_json::from_str::<UpgradeRequest>(&wire).unwrap(), r);
        r.target.state_schema_sha256 = "6".repeat(64);
        assert!(r.validate().is_err());
        r.mode = UpgradeMode::HotUpgrade;
        assert!(r.validate().is_err());
        r.migration_sha256 = Some("7".repeat(64));
        assert!(r.validate().is_ok());
        r.target.capability_sha256 = "8".repeat(64);
        assert!(r.validate().is_err());
    }
    #[test]
    fn stale_and_exhausted_identity_shapes_fail() {
        let mut r = request();
        r.expected_epoch = i64::MAX as u64;
        assert!(r.validate().is_err());
        r.expected_epoch = 1;
        r.expected_process_generation = Uuid::nil();
        assert!(r.validate().is_err());
        r.expected_process_generation = Uuid::new_v4();
        r.target = r.current.clone();
        assert!(r.validate().is_err());
    }
}
