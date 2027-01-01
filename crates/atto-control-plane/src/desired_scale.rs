//! Durable single-group scale reservation; no autonomous provider dispatch.
use super::{OperationLedger, OperationStatus};
use anyhow::{Context, Result, ensure};
use atto_control_protocol::{
    API_VERSION, GroupStateModel, ProcessSnapshot, ScaleGroupRequest, validate_replica_count,
    validate_resource_name,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reservation {
    pub revision: i64,
    pub observed_at_unix_ms: u64,
    pub request: ScaleGroupRequest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DesiredScale {
    pub revision: i64,
    pub replicas: u32,
    pub pending: Option<Reservation>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "decision", content = "reservation", rename_all = "snake_case")]
pub enum Decision {
    ObserveOnly,
    Recover(Reservation),
    Reserved(Reservation),
}

pub const MAX_DESIRED_GROUPS: i64 = 4096;
/// Limit metadata amplification by any one registered process.
pub const MAX_DESIRED_GROUPS_PER_PROCESS: i64 = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DesiredAdmissionError {
    RevisionConflict,
    CapacityExhausted,
}

impl std::fmt::Display for DesiredAdmissionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RevisionConflict => f.write_str("desired revision conflict"),
            Self::CapacityExhausted => f.write_str("desired group capacity exhausted"),
        }
    }
}

impl std::error::Error for DesiredAdmissionError {}

pub(super) fn initialize(connection: &Connection) -> Result<()> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS desired_scale_v1 (
            process_id TEXT NOT NULL,
            group_name TEXT NOT NULL,
            revision INTEGER NOT NULL CHECK(revision > 0),
            replicas INTEGER NOT NULL CHECK(replicas BETWEEN 1 AND 100000),
            pending_json TEXT,
            PRIMARY KEY(process_id,group_name)
        );",
    )?;
    Ok(())
}

fn validate_target(process: Uuid, group: &str) -> Result<()> {
    ensure!(!process.is_nil(), "nil process");
    validate_resource_name(group)?;
    Ok(())
}

fn load(connection: &Connection, process: Uuid, group: &str) -> Result<Option<DesiredScale>> {
    let row = connection
        .query_row(
            "SELECT revision,replicas,pending_json FROM desired_scale_v1
             WHERE process_id=?1 AND group_name=?2",
            params![process.to_string(), group],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, u32>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        )
        .optional()?;
    row.map(|(revision, replicas, pending)| {
        let pending: Option<Reservation> = pending
            .map(|json| serde_json::from_str(&json))
            .transpose()?;
        ensure!(revision > 0, "invalid stored desired revision");
        validate_replica_count(replicas)?;
        if let Some(ticket) = &pending {
            ensure!(
                ticket.revision > 0
                    && ticket.revision <= revision
                    && ticket.observed_at_unix_ms > 0
                    && ticket.request.api_version == API_VERSION
                    && !ticket.request.idempotency_key.is_nil()
                    && !ticket.request.expected_process_generation.is_nil()
                    && ticket.request.expected_generation > 0
                    && ticket.request.expected_generation < u64::MAX
                    && (ticket.revision != revision || ticket.request.desired_replicas == replicas),
                "invalid stored reservation"
            );
            validate_replica_count(ticket.request.desired_replicas)?;
        }
        Ok(DesiredScale {
            revision,
            replicas,
            pending,
        })
    })
    .transpose()
}

const MAX_OBSERVATION_AGE_MS: u64 = 5_000;

fn fresh(sample: u64, now: u64) -> bool {
    sample > 0
        && now
            .checked_sub(sample)
            .is_some_and(|age| age <= MAX_OBSERVATION_AGE_MS)
}

fn observed_group<'a>(
    process: Uuid,
    group: &str,
    snapshot: &'a ProcessSnapshot,
) -> Result<&'a atto_control_protocol::ActorGroupSnapshot> {
    ensure!(
        snapshot.api_version == API_VERSION
            && snapshot.process_id.0 == process
            && !snapshot.process_generation.is_nil()
            && snapshot.accounting_consistent,
        "untrusted or inconsistent observation"
    );
    ensure!(
        fresh(snapshot.sampled_at_unix_ms, super::now_ms()?),
        "observation timestamp is stale or in the future"
    );
    let mut matching = snapshot.groups.iter().filter(|g| g.name == group);
    let entry = matching.next().context("group not observed")?;
    ensure!(matching.next().is_none(), "duplicate group observation");
    ensure!(
        entry.generation > 0 && entry.state_model == GroupStateModel::Stateless,
        "only generation-fenced stateless scale is supported"
    );
    validate_replica_count(entry.desired_replicas)?;
    Ok(entry)
}

/// Preflight only. The supervisor must repeat boot/generation checks atomically
/// with the actual mutation; a local snapshot is not a distributed lock.
pub(crate) fn validate_dispatch_snapshot(
    process: Uuid,
    group: &str,
    ticket: &Reservation,
    snapshot: &ProcessSnapshot,
) -> Result<()> {
    let observed = observed_group(process, group, snapshot)?;
    ensure!(
        snapshot.process_generation == ticket.request.expected_process_generation
            && snapshot.sampled_at_unix_ms >= ticket.observed_at_unix_ms
            && observed.generation == ticket.request.expected_generation
            && observed.ready_replicas <= observed.desired_replicas
            && observed.starting_replicas <= observed.desired_replicas
            && observed.failed_replicas <= observed.desired_replicas,
        "reservation preflight fence failed"
    );
    Ok(())
}

// These are internal reference operations, not authenticated user actions.
const AUDIT_PRINCIPAL: &str = "control-plane:desired-scale-reference";

impl OperationLedger {
    pub fn desired_scale(&self, process: Uuid, group: &str) -> Result<Option<DesiredScale>> {
        validate_target(process, group)?;
        let connection = self.lock()?;
        load(&connection, process, group)
    }

    /// CAS on the desired revision. A newer desired target never overwrites an
    /// unresolved reservation. Revision zero means create a previously absent row.
    pub fn set_desired_scale(
        &self,
        process: Uuid,
        group: &str,
        expected_revision: i64,
        replicas: u32,
    ) -> Result<DesiredScale> {
        validate_target(process, group)?;
        validate_replica_count(replicas)?;
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current = load(&tx, process, group)?;
        let revision = current.as_ref().map_or(0, |row| row.revision);

        if revision != expected_revision {
            return Err(DesiredAdmissionError::RevisionConflict.into());
        }
        if current.is_none() {
            let count: i64 = tx.query_row("SELECT COUNT(*) FROM desired_scale_v1", [], |row| {
                row.get(0)
            })?;
            let process_count: i64 = tx.query_row(
                "SELECT COUNT(*) FROM desired_scale_v1 WHERE process_id=?1",
                [process.to_string()],
                |row| row.get(0),
            )?;
            if count >= MAX_DESIRED_GROUPS || process_count >= MAX_DESIRED_GROUPS_PER_PROCESS {
                return Err(DesiredAdmissionError::CapacityExhausted.into());
            }
        }
        let next = revision
            .checked_add(1)
            .context("desired revision exhausted")?;
        let changed = tx.execute(
            "INSERT INTO desired_scale_v1(process_id,group_name,revision,replicas)
             VALUES(?1,?2,?3,?4)
             ON CONFLICT(process_id,group_name) DO UPDATE SET
             revision=excluded.revision, replicas=excluded.replicas",
            params![process.to_string(), group, next, replicas],
        )?;
        ensure!(changed == 1, "desired revision publication conflict");
        let row = load(&tx, process, group)?.context("desired row missing")?;
        super::insert_event(
            &tx,
            None,
            AUDIT_PRINCIPAL,
            "desired_scale.set",
            &format!("process:{process}/group:{group}"),
            "recorded",
            None,
            None,
            None,
            &format!("Desired revision {next}, replicas {replicas}"),
            super::now_ms()?,
        )?;
        tx.commit()?;
        Ok(row)
    }

    /// A reservation is not authorization to dispatch. The caller must use the
    /// authenticated v2 scale endpoint with this exact request and key, and
    /// resolve existing reservations before starting another attempt.
    pub fn reserve_desired_scale(
        &self,
        process: Uuid,
        group: &str,
        snapshot: &ProcessSnapshot,
    ) -> Result<Decision> {
        validate_target(process, group)?;
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let row = load(&tx, process, group)?.context("desired row missing")?;
        if let Some(ticket) = row.pending {
            return Ok(Decision::Recover(ticket));
        }
        let observed = observed_group(process, group, snapshot)?;
        ensure!(
            observed.ready_replicas <= observed.desired_replicas
                && observed.starting_replicas <= observed.desired_replicas
                && observed.failed_replicas <= observed.desired_replicas,
            "invalid group replica accounting"
        );
        if observed.desired_replicas == row.replicas {
            return Ok(Decision::ObserveOnly);
        }
        ensure!(observed.generation < u64::MAX, "group generation exhausted");
        let ticket = Reservation {
            revision: row.revision,
            observed_at_unix_ms: snapshot.sampled_at_unix_ms,
            request: ScaleGroupRequest {
                api_version: API_VERSION,
                desired_replicas: row.replicas,
                expected_generation: observed.generation,
                expected_process_generation: snapshot.process_generation,
                idempotency_key: Uuid::new_v4(),
            },
        };
        let changed = tx.execute(
            "UPDATE desired_scale_v1 SET pending_json=?1
             WHERE process_id=?2 AND group_name=?3 AND pending_json IS NULL",
            params![serde_json::to_string(&ticket)?, process.to_string(), group],
        )?;
        ensure!(changed == 1, "reservation publication conflict");
        super::insert_event(
            &tx,
            None,
            AUDIT_PRINCIPAL,
            "desired_scale.reserve",
            &format!("process:{process}/group:{group}"),
            "reserved",
            None,
            None,
            None,
            &format!("Reserved desired revision {}", ticket.revision),
            super::now_ms()?,
        )?;
        tx.commit()?;
        Ok(Decision::Reserved(ticket))
    }

    /// Atomically bind a caller's exact reservation identity to a durable
    /// operation intent. This only records intent; it does not send a command.
    /// A newer desired revision cannot replace the unresolved ticket.
    pub fn record_reserved_scale_intent(
        &self,
        process: Uuid,
        group: &str,
        key: Uuid,
        revision: i64,
        snapshot: &ProcessSnapshot,
    ) -> Result<(ScaleGroupRequest, super::OperationRecord, bool)> {
        validate_target(process, group)?;
        ensure!(
            !key.is_nil() && revision > 0,
            "invalid reservation identity"
        );
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let row = load(&tx, process, group)?.context("desired row missing")?;
        let ticket = row.pending.context("no pending reservation")?;
        ensure!(
            ticket.revision == revision && ticket.request.idempotency_key == key,
            "reservation identity mismatch"
        );
        validate_dispatch_snapshot(process, group, &ticket, snapshot)?;
        let request = ticket.request;
        let intent = super::OperationIntent {
            idempotency_key: key,
            kind: "scale_group".into(),
            target: format!(
                "process:{process}/process-generation:{}/group:{group}",
                request.expected_process_generation
            ),
            principal: "shared-token:local-operator".into(),
            request_fingerprint: format!("{:x}", Sha256::digest(serde_json::to_vec(&request)?)),
            safe_summary: format!(
                "Set group {group} desired replicas to {}",
                request.desired_replicas
            ),
            correlation_id: None,
        };
        let (record, duplicate) = Self::record_intent_in_transaction(&tx, &intent)?;
        tx.commit()?;
        Ok((request, record, duplicate))
    }

    /// Settle only from a matching converged ledger record plus a consistent
    /// observation of the exact process boot and a strictly newer group
    /// generation. Failed/unknown/accepted operations remain reserved.
    pub fn settle_desired_scale(
        &self,
        process: Uuid,
        group: &str,
        key: Uuid,
        snapshot: &ProcessSnapshot,
    ) -> Result<()> {
        validate_target(process, group)?;
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let observed = observed_group(process, group, snapshot)?;
        let row = load(&tx, process, group)?.context("desired row missing")?;
        let ticket = row.pending.context("no pending reservation")?;
        let request = &ticket.request;
        ensure!(
            request.idempotency_key == key,
            "reservation identity mismatch"
        );
        ensure!(
            snapshot.process_generation == request.expected_process_generation
                && snapshot.sampled_at_unix_ms > ticket.observed_at_unix_ms
                && observed.generation > request.expected_generation
                && observed.desired_replicas == request.desired_replicas
                && observed.ready_replicas == request.desired_replicas
                && observed.starting_replicas == 0
                && observed.failed_replicas == 0,
            "convergence not observed"
        );
        let record = tx
            .query_row(
                "SELECT operation_id,idempotency_key,kind,target,principal,request_fingerprint,
                    status,created_at_unix_ms,updated_at_unix_ms,failure_code,
                    runtime_operation_id,runtime_accepted_at_unix_ms,runtime_message
                 FROM operations WHERE idempotency_key=?1",
                [key.to_string()],
                super::row_to_operation,
            )
            .optional()?
            .context("operation receipt missing")?;
        let sequence: Option<Vec<u8>> = tx
            .query_row(
                "SELECT last_sequence FROM operation_observations WHERE operation_id=?1",
                [record.operation_id.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        ensure!(
            sequence.is_some_and(|bytes| bytes.len() == 8 && bytes.iter().any(|byte| *byte != 0)),
            "durable reconciled observation required"
        );
        let fingerprint = format!("{:x}", Sha256::digest(serde_json::to_vec(request)?));
        let target = format!(
            "process:{process}/process-generation:{}/group:{group}",
            request.expected_process_generation
        );
        ensure!(
            record.status == OperationStatus::Converged
                && record.runtime_operation_id.is_some_and(|id| !id.is_nil())
                && record
                    .runtime_accepted_at_unix_ms
                    .is_some_and(|at| { at > 0 && at <= snapshot.sampled_at_unix_ms })
                && record.updated_at_unix_ms <= snapshot.sampled_at_unix_ms
                && record.principal == "shared-token:local-operator"
                && record.kind == "scale_group"
                && record.target == target
                && record.request_fingerprint == fingerprint,
            "matching converged receipt required"
        );
        let changed = tx.execute(
            "UPDATE desired_scale_v1 SET pending_json=NULL
             WHERE process_id=?1 AND group_name=?2 AND pending_json=?3",
            params![process.to_string(), group, serde_json::to_string(&ticket)?],
        )?;
        ensure!(changed == 1, "reservation settlement conflict");
        super::insert_event(
            &tx,
            Some(record.operation_id),
            AUDIT_PRINCIPAL,
            "desired_scale.settle",
            &format!("process:{process}/group:{group}"),
            "settled",
            None,
            None,
            None,
            &format!("Settled desired revision {}", ticket.revision),
            super::now_ms()?,
        )?;
        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use atto_control_protocol::{ActorGroupSnapshot, ProcessCpu, ProcessId, ProcessMemory};

    fn snapshot(process: Uuid, boot: Uuid) -> ProcessSnapshot {
        ProcessSnapshot {
            api_version: API_VERSION,
            process_id: ProcessId(process),
            process_generation: boot,
            runtime_version: "fixture".into(),
            sampled_at_unix_ms: super::super::now_ms().unwrap(),
            uptime_ms: 1,
            actor_count: 1,
            running_actor_count: 1,
            suspended_actor_count: 0,
            memory: ProcessMemory {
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
            cpu: ProcessCpu {
                user_time_ns: 0,
                system_time_ns: 0,
                utilization_percent: None,
            },
            groups: vec![ActorGroupSnapshot {
                name: "workers".into(),
                desired_replicas: 1,
                ready_replicas: 1,
                starting_replicas: 0,
                failed_replicas: 0,
                generation: 1,
                state_model: GroupStateModel::Stateless,
            }],
            accounting_consistent: true,
        }
    }

    #[test]
    fn per_process_capacity_preserves_other_process_admission() {
        let ledger = OperationLedger::open_in_memory().unwrap();
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        for i in 0..MAX_DESIRED_GROUPS_PER_PROCESS {
            ledger
                .set_desired_scale(first, &format!("group-{i}"), 0, 1)
                .unwrap();
        }
        let error = ledger
            .set_desired_scale(first, "overflow", 0, 2)
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<DesiredAdmissionError>(),
            Some(&DesiredAdmissionError::CapacityExhausted)
        );
        assert_eq!(
            ledger
                .set_desired_scale(first, "group-0", 1, 2)
                .unwrap()
                .revision,
            2
        );
        assert_eq!(
            ledger
                .set_desired_scale(second, "group-0", 0, 2)
                .unwrap()
                .revision,
            1
        );
        assert!(ledger.desired_scale(first, "overflow").unwrap().is_none());
    }

    #[test]
    fn capacity_refuses_new_rows_but_allows_existing_revision_updates() {
        let ledger = OperationLedger::open_in_memory().unwrap();
        let process = Uuid::new_v4();
        {
            let mut connection = ledger.lock().unwrap();
            let tx = connection.transaction().unwrap();
            for i in 0..MAX_DESIRED_GROUPS {
                tx.execute(
                    "INSERT INTO desired_scale_v1(process_id,group_name,revision,replicas)
                     VALUES(?1,?2,1,1)",
                    params![process.to_string(), format!("group-{i}")],
                )
                .unwrap();
            }
            tx.commit().unwrap();
        }
        let error = ledger
            .set_desired_scale(process, "overflow", 0, 2)
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<DesiredAdmissionError>(),
            Some(&DesiredAdmissionError::CapacityExhausted)
        );
        assert!(ledger.desired_scale(process, "overflow").unwrap().is_none());
        assert_eq!(
            ledger
                .set_desired_scale(process, "group-0", 1, 2)
                .unwrap()
                .revision,
            2
        );
        assert_eq!(ledger.list_audit(None, 10).unwrap().events.len(), 1);
    }

    #[test]
    fn corrupt_current_revision_ticket_fails_closed() {
        let ledger = OperationLedger::open_in_memory().unwrap();
        let process = Uuid::new_v4();
        let observed = snapshot(process, Uuid::new_v4());
        ledger.set_desired_scale(process, "workers", 0, 2).unwrap();
        let Decision::Reserved(mut ticket) = ledger
            .reserve_desired_scale(process, "workers", &observed)
            .unwrap()
        else {
            panic!("missing reservation");
        };
        ticket.request.desired_replicas = 3;
        {
            let connection = ledger.lock().unwrap();
            connection
                .execute(
                    "UPDATE desired_scale_v1 SET pending_json=?1
                     WHERE process_id=?2 AND group_name=?3",
                    params![
                        serde_json::to_string(&ticket).unwrap(),
                        process.to_string(),
                        "workers"
                    ],
                )
                .unwrap();
        }
        assert!(ledger.desired_scale(process, "workers").is_err());
        assert!(
            ledger
                .reserve_desired_scale(process, "workers", &observed)
                .is_err()
        );
    }

    #[test]
    fn audit_failure_rolls_back_desired_revision_and_reservation() {
        let ledger = OperationLedger::open_in_memory().unwrap();
        let process = Uuid::new_v4();
        let observed = snapshot(process, Uuid::new_v4());
        ledger.set_desired_scale(process, "workers", 0, 2).unwrap();
        {
            let connection = ledger.lock().unwrap();
            connection
                .execute_batch(
                    "CREATE TRIGGER reject_desired_audit BEFORE INSERT ON audit_events
                 WHEN NEW.action LIKE 'desired_scale.%'
                 BEGIN SELECT RAISE(ABORT, 'injected audit failure'); END;",
                )
                .unwrap();
        }
        assert!(ledger.set_desired_scale(process, "workers", 1, 3).is_err());
        assert!(
            ledger
                .reserve_desired_scale(process, "workers", &observed)
                .is_err()
        );
        let row = ledger.desired_scale(process, "workers").unwrap().unwrap();
        assert_eq!(row.revision, 1);
        assert_eq!(row.replicas, 2);
        assert!(row.pending.is_none());
        assert_eq!(ledger.list_audit(None, 10).unwrap().events.len(), 1);
        ledger
            .lock()
            .unwrap()
            .execute_batch("DROP TRIGGER reject_desired_audit")
            .unwrap();
        assert!(matches!(
            ledger
                .reserve_desired_scale(process, "workers", &observed)
                .unwrap(),
            Decision::Reserved(_)
        ));
        assert!(matches!(
            ledger
                .reserve_desired_scale(process, "workers", &observed)
                .unwrap(),
            Decision::Recover(_)
        ));
        assert_eq!(ledger.list_audit(None, 10).unwrap().events.len(), 2);
    }

    #[test]
    fn reserved_intent_binds_ticket_and_preserves_newer_desired_revision() {
        let ledger = OperationLedger::open_in_memory().unwrap();
        let process = Uuid::new_v4();
        let observed = snapshot(process, Uuid::new_v4());
        ledger.set_desired_scale(process, "workers", 0, 2).unwrap();
        let Decision::Reserved(ticket) = ledger
            .reserve_desired_scale(process, "workers", &observed)
            .unwrap()
        else {
            panic!("missing reservation");
        };
        ledger.set_desired_scale(process, "workers", 1, 3).unwrap();
        let key = ticket.request.idempotency_key;
        assert!(
            ledger
                .record_reserved_scale_intent(process, "workers", key, 2, &observed)
                .is_err()
        );
        assert!(
            ledger
                .record_reserved_scale_intent(process, "workers", Uuid::new_v4(), 1, &observed)
                .is_err()
        );
        assert!(ledger.get_operation_by_key(key).unwrap().is_none());
        let (request, record, duplicate) = ledger
            .record_reserved_scale_intent(process, "workers", key, 1, &observed)
            .unwrap();
        assert!(!duplicate);
        assert_eq!(request, ticket.request);
        let (again, replay, duplicate) = ledger
            .record_reserved_scale_intent(process, "workers", key, 1, &observed)
            .unwrap();
        assert!(duplicate);
        assert_eq!(again, request);
        assert_eq!(replay.operation_id, record.operation_id);
        let row = ledger.desired_scale(process, "workers").unwrap().unwrap();
        assert_eq!(row.revision, 2);
        assert_eq!(row.replicas, 3);
        assert_eq!(row.pending, Some(ticket));
    }

    #[test]
    fn dispatch_preflight_rejects_changed_generation_and_boot() {
        let ledger = OperationLedger::open_in_memory().unwrap();
        let process = Uuid::new_v4();
        let mut observed = snapshot(process, Uuid::new_v4());
        ledger.set_desired_scale(process, "workers", 0, 2).unwrap();
        let Decision::Reserved(ticket) = ledger
            .reserve_desired_scale(process, "workers", &observed)
            .unwrap()
        else {
            panic!("expected reservation");
        };
        assert!(validate_dispatch_snapshot(process, "workers", &ticket, &observed).is_ok());
        observed.groups[0].generation += 1;
        assert!(validate_dispatch_snapshot(process, "workers", &ticket, &observed).is_err());
        observed.groups[0].generation -= 1;
        observed.process_generation = Uuid::new_v4();
        assert!(validate_dispatch_snapshot(process, "workers", &ticket, &observed).is_err());
    }

    #[test]
    fn freshness_boundaries_fail_closed() {
        assert!(!fresh(0, 0));
        assert!(!fresh(10, 9));
        assert!(fresh(10, 10));
        assert!(fresh(10, 5_010));
        assert!(!fresh(10, 5_011));
        assert!(fresh(u64::MAX, u64::MAX));
        assert!(!fresh(u64::MAX, 1));
    }

    #[test]
    fn competing_connections_reserve_only_one_key() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger.sqlite");
        let process = Uuid::new_v4();
        let observed = snapshot(process, Uuid::new_v4());
        let first = OperationLedger::open(&path).unwrap();
        first.set_desired_scale(process, "workers", 0, 2).unwrap();
        let second = OperationLedger::open(&path).unwrap();
        let barrier = std::sync::Barrier::new(2);
        let (a, b) = std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                barrier.wait();
                first.reserve_desired_scale(process, "workers", &observed)
            });
            barrier.wait();
            let b = second.reserve_desired_scale(process, "workers", &observed);
            (worker.join().unwrap().unwrap(), b.unwrap())
        });
        match (a, b) {
            (Decision::Reserved(x), Decision::Recover(y))
            | (Decision::Recover(x), Decision::Reserved(y)) => assert_eq!(x, y),
            _ => panic!("expected exactly one reservation"),
        }
    }

    #[test]
    fn reopen_and_new_revision_preserve_reservation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger.sqlite");
        let process = Uuid::new_v4();
        let boot = Uuid::new_v4();
        let observed = snapshot(process, boot);
        let ticket = {
            let ledger = OperationLedger::open(&path).unwrap();
            let row = ledger.set_desired_scale(process, "workers", 0, 2).unwrap();
            assert_eq!(row.revision, 1);
            let Decision::Reserved(ticket) = ledger
                .reserve_desired_scale(process, "workers", &observed)
                .unwrap()
            else {
                panic!("missing reservation");
            };
            ticket
        };
        let ledger = OperationLedger::open(&path).unwrap();
        assert!(ledger.set_desired_scale(process, "workers", 0, 3).is_err());
        let row = ledger.set_desired_scale(process, "workers", 1, 3).unwrap();
        assert_eq!(row.revision, 2);
        assert_eq!(row.pending, Some(ticket.clone()));
        assert_eq!(
            ledger
                .reserve_desired_scale(process, "workers", &observed)
                .unwrap(),
            Decision::Recover(ticket)
        );
    }

    #[test]
    fn no_reservation_on_invalid_or_already_desired_observation() {
        let ledger = OperationLedger::open_in_memory().unwrap();
        let process = Uuid::new_v4();
        let mut observed = snapshot(process, Uuid::new_v4());
        ledger.set_desired_scale(process, "workers", 0, 1).unwrap();
        assert_eq!(
            ledger
                .reserve_desired_scale(process, "workers", &observed)
                .unwrap(),
            Decision::ObserveOnly
        );
        ledger.set_desired_scale(process, "workers", 1, 2).unwrap();
        observed.accounting_consistent = false;
        assert!(
            ledger
                .reserve_desired_scale(process, "workers", &observed)
                .is_err()
        );
        observed.accounting_consistent = true;
        observed.groups[0].state_model = GroupStateModel::Singleton;
        assert!(
            ledger
                .reserve_desired_scale(process, "workers", &observed)
                .is_err()
        );
        assert!(
            ledger
                .desired_scale(process, "workers")
                .unwrap()
                .unwrap()
                .pending
                .is_none()
        );
    }

    #[test]
    fn exhausted_group_generation_cannot_reserve_a_mutation() {
        let ledger = OperationLedger::open_in_memory().unwrap();
        let process = Uuid::new_v4();
        let mut observed = snapshot(process, Uuid::new_v4());
        observed.groups[0].generation = u64::MAX;
        ledger.set_desired_scale(process, "workers", 0, 2).unwrap();
        assert!(
            ledger
                .reserve_desired_scale(process, "workers", &observed)
                .is_err()
        );
        assert!(
            ledger
                .desired_scale(process, "workers")
                .unwrap()
                .unwrap()
                .pending
                .is_none()
        );
    }

    #[test]
    fn settlement_preserves_newer_desired_revision() {
        let ledger = OperationLedger::open_in_memory().unwrap();
        let process = Uuid::new_v4();
        let boot = Uuid::new_v4();
        let mut observed = snapshot(process, boot);
        ledger.set_desired_scale(process, "workers", 0, 2).unwrap();
        let Decision::Reserved(ticket) = ledger
            .reserve_desired_scale(process, "workers", &observed)
            .unwrap()
        else {
            panic!("missing reservation");
        };
        ledger.set_desired_scale(process, "workers", 1, 3).unwrap();
        let key = ticket.request.idempotency_key;
        let (record, _) = ledger
            .record_intent(&super::super::OperationIntent {
                idempotency_key: key,
                kind: "scale_group".into(),
                target: format!("process:{process}/process-generation:{boot}/group:workers"),
                principal: "shared-token:local-operator".into(),
                request_fingerprint: format!(
                    "{:x}",
                    Sha256::digest(serde_json::to_vec(&ticket.request).unwrap())
                ),
                safe_summary: "fixture scale".into(),
                correlation_id: None,
            })
            .unwrap();
        ledger
            .accept_runtime_operation(
                record.operation_id,
                Uuid::new_v4(),
                ticket.observed_at_unix_ms,
                "accepted",
            )
            .unwrap();
        observed.groups[0].desired_replicas = 2;
        observed.groups[0].ready_replicas = 2;
        observed.groups[0].generation = 2;
        assert!(
            ledger
                .settle_desired_scale(process, "workers", key, &observed)
                .is_err()
        );
        let accepted = ledger.get_operation(record.operation_id).unwrap().unwrap();
        let converged = ledger
            .reconcile_observation(
                record.operation_id,
                true,
                atto_control_protocol::reconciliation::Observation {
                    identity: accepted.receipt_identity().unwrap(),
                    sequence: 1,
                    progress: atto_control_protocol::reconciliation::Progress::Converged,
                },
            )
            .unwrap();
        assert!(
            ledger
                .settle_desired_scale(process, "workers", key, &observed)
                .is_err()
        );
        // Wait only for the wall clock to advance one millisecond; the
        // reservation and acceptance timestamps are intentionally identical.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
        loop {
            observed.sampled_at_unix_ms = super::super::now_ms().unwrap();
            if observed.sampled_at_unix_ms > ticket.observed_at_unix_ms
                && observed.sampled_at_unix_ms >= converged.updated_at_unix_ms
            {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "clock did not advance"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        ledger
            .settle_desired_scale(process, "workers", key, &observed)
            .unwrap();
        let row = ledger.desired_scale(process, "workers").unwrap().unwrap();
        assert_eq!(row.revision, 2);
        assert_eq!(row.replicas, 3);
        assert!(row.pending.is_none());
        let Decision::Reserved(next) = ledger
            .reserve_desired_scale(process, "workers", &observed)
            .unwrap()
        else {
            panic!("missing next reservation");
        };
        assert_ne!(next.request.idempotency_key, key);
        assert_eq!(next.request.desired_replicas, 3);
        assert_eq!(next.request.expected_generation, 2);
    }

    #[test]
    fn cannot_settle_without_receipt_or_with_wrong_key() {
        let ledger = OperationLedger::open_in_memory().unwrap();
        let process = Uuid::new_v4();
        let mut observed = snapshot(process, Uuid::new_v4());
        ledger.set_desired_scale(process, "workers", 0, 2).unwrap();
        let Decision::Reserved(ticket) = ledger
            .reserve_desired_scale(process, "workers", &observed)
            .unwrap()
        else {
            panic!("missing reservation");
        };
        observed.groups[0].desired_replicas = 2;
        observed.groups[0].ready_replicas = 2;
        observed.groups[0].generation = 2;
        assert!(
            ledger
                .settle_desired_scale(process, "workers", Uuid::new_v4(), &observed)
                .is_err()
        );
        assert!(
            ledger
                .settle_desired_scale(
                    process,
                    "workers",
                    ticket.request.idempotency_key,
                    &observed
                )
                .is_err()
        );
        assert_eq!(
            ledger
                .desired_scale(process, "workers")
                .unwrap()
                .unwrap()
                .pending,
            Some(ticket)
        );
    }
}
