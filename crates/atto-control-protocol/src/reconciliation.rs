//! Receipt-bound operation observation admission.
//! The caller must authenticate the runtime and compare/commit within one transaction.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReceiptIdentity {
    pub process_id: Uuid,
    pub process_generation: Uuid,
    pub runtime_operation_id: Uuid,
    pub idempotency_key: Uuid,
}

impl ReceiptIdentity {
    fn valid(self) -> bool {
        !self.process_id.is_nil()
            && !self.process_generation.is_nil()
            && !self.runtime_operation_id.is_nil()
            && !self.idempotency_key.is_nil()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Progress {
    Pending,
    Accepted,
    Running,
    Converged,
    Failed,
}

/// Evidence supplied by the authenticated runtime; sequence is monotonic per receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Observation {
    pub identity: ReceiptIdentity,
    pub sequence: u64,
    pub progress: Progress,
}

/// Optional v2 status route. Decimal text preserves every u64 in JSON/JS.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObservationResponse {
    pub api_version: u16,
    pub identity: ReceiptIdentity,
    pub sequence: String,
    pub progress: Progress,
}

impl ObservationResponse {
    pub fn validate(self, expected: ReceiptIdentity) -> Option<Observation> {
        if self.api_version != crate::API_VERSION
            || !expected.valid()
            || self.identity != expected
            || self.sequence.len() > 20
        {
            return None;
        }
        let sequence = self.sequence.parse::<u64>().ok()?;
        if sequence == 0
            || sequence.to_string() != self.sequence
            || !matches!(
                self.progress,
                Progress::Running | Progress::Converged | Progress::Failed
            )
        {
            return None;
        }
        Some(Observation {
            identity: self.identity,
            sequence,
            progress: self.progress,
        })
    }
}

/// Recovery lookup is read-only at the runtime and binds the original command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryIdentity {
    pub process_id: Uuid,
    pub process_generation: Uuid,
    pub idempotency_key: Uuid,
    pub kind: String,
    pub target: String,
    pub request_fingerprint: String,
}

impl RecoveryIdentity {
    pub fn valid(&self) -> bool {
        !self.process_id.is_nil()
            && !self.process_generation.is_nil()
            && !self.idempotency_key.is_nil()
            && matches!(
                self.kind.as_str(),
                "scale_group" | "deploy" | "restart_actor"
            )
            && self.target.len() <= 512
            && self.target.starts_with(&format!(
                "process:{}/process-generation:{}/",
                self.process_id, self.process_generation
            ))
            && self.request_fingerprint.len() == 64
            && self
                .request_fingerprint
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryResponse {
    pub api_version: u16,
    pub identity: RecoveryIdentity,
    pub runtime_operation_id: Uuid,
    pub accepted_at_unix_ms: String,
}

impl RecoveryResponse {
    pub fn validate(self, expected: &RecoveryIdentity) -> Option<crate::OperationAccepted> {
        if self.api_version != crate::API_VERSION
            || !expected.valid()
            || &self.identity != expected
            || self.runtime_operation_id.is_nil()
            || self.accepted_at_unix_ms.len() > 19
        {
            return None;
        }
        let timestamp = self.accepted_at_unix_ms.parse::<u64>().ok()?;
        if timestamp == 0
            || timestamp > i64::MAX as u64
            || timestamp.to_string() != self.accepted_at_unix_ms
        {
            return None;
        }
        Some(crate::OperationAccepted {
            api_version: crate::API_VERSION,
            operation_id: self.runtime_operation_id,
            accepted_at_unix_ms: timestamp,
            message: "Runtime accepted the operation".into(),
        })
    }
}

/// Pure admission predicate. Unknown, stale, foreign, and contradictory reports
/// must not modify durable state. A snapshot alone is never a completion receipt.
pub fn admit_observation(
    authenticated: bool,
    expected: ReceiptIdentity,
    current: Progress,
    last_sequence: u64,
    report: Observation,
) -> bool {
    authenticated
        && expected.valid()
        && expected == report.identity
        && report.sequence > last_sequence
        && matches!(
            (current, report.progress),
            (
                Progress::Accepted,
                Progress::Running | Progress::Converged | Progress::Failed
            ) | (Progress::Running, Progress::Converged | Progress::Failed)
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovery_binds_original_command_and_canonical_timestamp() {
        let process = Uuid::new_v4();
        let boot = Uuid::new_v4();
        let identity = RecoveryIdentity {
            process_id: process,
            process_generation: boot,
            idempotency_key: Uuid::new_v4(),
            kind: "scale_group".into(),
            target: format!("process:{process}/process-generation:{boot}/group:workers"),
            request_fingerprint: "a".repeat(64),
        };
        let valid = RecoveryResponse {
            api_version: crate::API_VERSION,
            identity: identity.clone(),
            runtime_operation_id: Uuid::new_v4(),
            accepted_at_unix_ms: "1".into(),
        };
        assert!(valid.clone().validate(&identity).is_some());
        for bad in ["0", "01", "+1", "-1", " 1", "9223372036854775808", "١", ""] {
            let mut wire = valid.clone();
            wire.accepted_at_unix_ms = bad.into();
            assert!(wire.validate(&identity).is_none());
        }
        let mut foreign = valid.clone();
        foreign.identity.request_fingerprint = "b".repeat(64);
        assert!(foreign.validate(&identity).is_none());
        let mut foreign = valid.clone();
        foreign.identity.process_generation = Uuid::new_v4();
        assert!(foreign.validate(&identity).is_none());
        let mut foreign = valid.clone();
        foreign.identity.target.push_str("-other");
        assert!(foreign.validate(&identity).is_none());
        let mut foreign = valid;
        foreign.runtime_operation_id = Uuid::nil();
        assert!(foreign.validate(&identity).is_none());
    }

    #[test]
    fn wire_observation_requires_canonical_unsigned_decimal_and_exact_identity() {
        let identity = ReceiptIdentity {
            process_id: Uuid::new_v4(),
            process_generation: Uuid::new_v4(),
            runtime_operation_id: Uuid::new_v4(),
            idempotency_key: Uuid::new_v4(),
        };
        for (value, expected) in [
            ("0", None),
            ("1", Some(1)),
            ("01", None),
            ("+1", None),
            (" 1", None),
            ("1\n", None),
            ("-1", None),
            ("1e3", None),
            ("9007199254740993", Some(9007199254740993)),
            ("18446744073709551615", Some(u64::MAX)),
            ("18446744073709551616", None),
            ("", None),
            ("١", None),
        ] {
            let response = ObservationResponse {
                api_version: crate::API_VERSION,
                identity,
                sequence: value.to_owned(),
                progress: Progress::Running,
            };
            assert_eq!(
                response.validate(identity).map(|report| report.sequence),
                expected
            );
        }
        let mut response = ObservationResponse {
            api_version: crate::API_VERSION,
            identity,
            sequence: "1".to_owned(),
            progress: Progress::Converged,
        };
        assert!(response.clone().validate(identity).is_some());
        response.identity.process_generation = Uuid::new_v4();
        assert!(response.clone().validate(identity).is_none());
        response.identity = identity;
        response.api_version += 1;
        assert!(response.clone().validate(identity).is_none());
        response.api_version = crate::API_VERSION;
        response.progress = Progress::Pending;
        assert!(response.validate(identity).is_none());
    }

    #[test]
    fn exact_receipt_and_monotonic_sequence_are_required() {
        let identity = ReceiptIdentity {
            process_id: Uuid::new_v4(),
            process_generation: Uuid::new_v4(),
            runtime_operation_id: Uuid::new_v4(),
            idempotency_key: Uuid::new_v4(),
        };
        let states = [
            Progress::Pending,
            Progress::Accepted,
            Progress::Running,
            Progress::Converged,
            Progress::Failed,
        ];
        let reports = [Progress::Running, Progress::Converged, Progress::Failed];
        for current in states {
            for progress in reports {
                for authenticated in [false, true] {
                    for foreign in [false, true] {
                        let mut observed = identity;
                        if foreign {
                            observed.process_generation = Uuid::nil();
                        }
                        for last_sequence in 0..4 {
                            for sequence in 0..4 {
                                let expected = authenticated
                                    && !foreign
                                    && sequence > last_sequence
                                    && (current == Progress::Accepted
                                        || (current == Progress::Running
                                            && progress != Progress::Running));
                                assert_eq!(
                                    admit_observation(
                                        authenticated,
                                        identity,
                                        current,
                                        last_sequence,
                                        Observation {
                                            identity: observed,
                                            sequence,
                                            progress,
                                        },
                                    ),
                                    expected
                                );
                            }
                        }
                    }
                }
            }
        }
        for field in 0..4 {
            let mut foreign = identity;
            match field {
                0 => foreign.process_id = Uuid::new_v4(),
                1 => foreign.process_generation = Uuid::new_v4(),
                2 => foreign.runtime_operation_id = Uuid::new_v4(),
                _ => foreign.idempotency_key = Uuid::new_v4(),
            }
            assert!(!admit_observation(
                true,
                identity,
                Progress::Accepted,
                0,
                Observation {
                    identity: foreign,
                    sequence: 1,
                    progress: Progress::Converged,
                },
            ));
        }
        assert!(!admit_observation(
            true,
            identity,
            Progress::Running,
            u64::MAX,
            Observation {
                identity,
                sequence: 0,
                progress: Progress::Converged,
            },
        ));
    }
}
