//! Durable, append-only operation and audit ledger.
//!
//! SQLite writes use WAL + synchronous=FULL. Callers should use
//! `tokio::task::spawn_blocking` around this synchronous API so disk I/O never
//! blocks an async executor worker. Secrets and raw request bodies are
//! intentionally not accepted by this module; persist only reviewed summaries.

use std::{
    fs::OpenOptions,
    path::Path,
    sync::{Mutex, MutexGuard},
    time::{SystemTime, UNIX_EPOCH},
};

#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};

use anyhow::{Context, anyhow, bail};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[path = "desired_scale.rs"]
pub mod desired_scale;

const SCHEMA_VERSION: i64 = 4;

use atto_control_protocol::reconciliation::{
    Observation, Progress, ReceiptIdentity, admit_observation,
};

const MAX_SUMMARY_BYTES: usize = 512;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OperationStatus {
    Pending,
    Accepted,
    Running,
    Converged,
    Failed,
}

impl OperationStatus {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Accepted => "accepted",
            Self::Running => "running",
            Self::Converged => "converged",
            Self::Failed => "failed",
        }
    }

    fn parse(value: &str) -> anyhow::Result<Self> {
        match value {
            "pending" => Ok(Self::Pending),
            "accepted" => Ok(Self::Accepted),
            "running" => Ok(Self::Running),
            "converged" => Ok(Self::Converged),
            "failed" => Ok(Self::Failed),
            other => bail!("unknown operation status: {other}"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OperationRecord {
    pub operation_id: Uuid,
    pub idempotency_key: Uuid,
    pub kind: String,
    pub target: String,
    pub principal: String,
    pub request_fingerprint: String,
    pub status: OperationStatus,
    pub created_at_unix_ms: u64,
    pub updated_at_unix_ms: u64,
    pub failure_code: Option<String>,
    pub runtime_operation_id: Option<Uuid>,
    pub runtime_accepted_at_unix_ms: Option<u64>,
    pub runtime_message: Option<String>,
}

impl OperationRecord {
    pub fn recovery_identity(
        &self,
    ) -> anyhow::Result<atto_control_protocol::reconciliation::RecoveryIdentity> {
        let mut segments = self.target.split('/');
        let process = segments
            .next()
            .and_then(|p| p.strip_prefix("process:"))
            .context("missing durable process identity")?;
        let boot = segments
            .next()
            .and_then(|p| p.strip_prefix("process-generation:"))
            .context("missing durable process generation")?;
        let identity = atto_control_protocol::reconciliation::RecoveryIdentity {
            process_id: Uuid::parse_str(process)?,
            process_generation: Uuid::parse_str(boot)?,
            idempotency_key: self.idempotency_key,
            kind: self.kind.clone(),
            target: self.target.clone(),
            request_fingerprint: self.request_fingerprint.clone(),
        };
        anyhow::ensure!(identity.valid(), "invalid durable command identity");
        Ok(identity)
    }

    /// Recover the authoritative receipt identity from durable v2 fields.
    pub fn receipt_identity(&self) -> anyhow::Result<ReceiptIdentity> {
        anyhow::ensure!(
            self.runtime_accepted_at_unix_ms
                .is_some_and(|at| at > 0 && at <= i64::MAX as u64),
            "invalid durable receipt timestamp"
        );
        // The v2 API records canonical UUIDs in the durable target before dispatch.
        let mut segments = self.target.split('/');
        let process_id = segments
            .next()
            .and_then(|part| part.strip_prefix("process:"))
            .ok_or_else(|| anyhow!("missing durable process identity"))?;
        let process_generation = segments
            .next()
            .and_then(|part| part.strip_prefix("process-generation:"))
            .ok_or_else(|| anyhow!("missing durable process generation"))?;
        let expected = ReceiptIdentity {
            process_id: Uuid::parse_str(process_id)?,
            process_generation: Uuid::parse_str(process_generation)?,
            runtime_operation_id: self
                .runtime_operation_id
                .ok_or_else(|| anyhow!("missing durable runtime receipt"))?,
            idempotency_key: self.idempotency_key,
        };
        anyhow::ensure!(
            !expected.process_id.is_nil()
                && !expected.process_generation.is_nil()
                && !expected.runtime_operation_id.is_nil()
                && !expected.idempotency_key.is_nil(),
            "invalid durable receipt identity"
        );
        Ok(expected)
    }
}

#[derive(Debug, Clone)]
pub struct OperationIntent {
    pub idempotency_key: Uuid,
    pub kind: String,
    pub target: String,
    pub principal: String,
    /// Stable digest of the normalized, non-secret command fields.
    pub request_fingerprint: String,
    /// Human-readable allowlisted summary; never pass raw request JSON here.
    pub safe_summary: String,
    pub correlation_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AuditEvent {
    pub sequence: i64,
    pub event_id: Uuid,
    pub occurred_at_unix_ms: u64,
    pub operation_id: Option<Uuid>,
    pub principal: String,
    pub action: String,
    pub target: String,
    pub decision: String,
    pub reason_code: Option<String>,
    pub policy_revision: Option<String>,
    pub correlation_id: Option<String>,
    pub safe_summary: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AuditPage {
    pub events: Vec<AuditEvent>,
    pub next_cursor: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KubernetesPolicyKey {
    pub cluster_id: Uuid,
    pub deployment_uid: String,
    pub namespace: String,
    pub name: String,
}

impl KubernetesPolicyKey {
    fn validate(&self) -> anyhow::Result<()> {
        if self.cluster_id.is_nil() {
            bail!("missing Kubernetes cluster identity");
        }
        validate_field("deployment UID", &self.deployment_uid, 128)?;
        validate_field("namespace", &self.namespace, 253)?;
        validate_field("deployment name", &self.name, 253)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KubernetesPolicy {
    pub epoch: std::num::NonZeroU64,
    pub replicas: u32,
    pub max_replicas: u32,
}

fn validate_kubernetes_capacity(replicas: u32, max_replicas: u32) -> anyhow::Result<()> {
    if replicas > max_replicas || max_replicas > i32::MAX as u32 {
        bail!("invalid Kubernetes capacity");
    }
    Ok(())
}

fn read_kubernetes_policy(
    connection: &Connection,
    key: &KubernetesPolicyKey,
) -> anyhow::Result<KubernetesPolicy> {
    let (bytes, replicas, max_replicas): (Vec<u8>, u32, u32) = connection
        .query_row(
            "SELECT epoch,replicas,max_replicas FROM kubernetes_policy_v1
         WHERE cluster_id=?1 AND deployment_uid=?2 AND namespace=?3 AND name=?4",
            params![
                key.cluster_id.to_string(),
                key.deployment_uid,
                key.namespace,
                key.name
            ],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .context("read enrolled Kubernetes policy")?;
    let bytes: [u8; 8] = bytes
        .try_into()
        .map_err(|_| anyhow!("invalid policy epoch length"))?;
    let epoch = std::num::NonZeroU64::new(u64::from_be_bytes(bytes))
        .context("invalid zero policy epoch")?;
    validate_kubernetes_capacity(replicas, max_replicas)?;
    Ok(KubernetesPolicy {
        epoch,
        replicas,
        max_replicas,
    })
}

pub struct OperationLedger {
    connection: Mutex<Connection>,
}

impl OperationLedger {
    /// Reserve one growth operation against a current enrolled policy. This
    /// records local admission only: it does not authorize or perform remote I/O.
    /// This draft intentionally has no release path until remote outcome
    /// attribution is specified. Recovery must never automatically redispatch.
    pub fn reserve_kubernetes_growth(
        &self,
        key: &KubernetesPolicyKey,
        cluster_id: Uuid,
        operation_id: Uuid,
        seen: &crate::kubernetes::Observed<'_>,
    ) -> anyhow::Result<()> {
        key.validate()?;
        if cluster_id != key.cluster_id || operation_id.is_nil() {
            bail!("invalid Kubernetes reservation identity");
        }
        validate_field("resource version", seen.resource_version, 256)?;
        let generation =
            i64::try_from(seen.generation).context("Kubernetes generation exceeds signed range")?;
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let policy = read_kubernetes_policy(&tx, key)?;
        let desired = crate::kubernetes::Desired {
            uid: &key.deployment_uid,
            namespace: &key.namespace,
            name: &key.name,
            replicas: policy.replicas,
            max_replicas: policy.max_replicas,
        };
        let crate::kubernetes::Decision::ScaleUp { replicas, .. } =
            crate::kubernetes::reconcile(&desired, seen)
        else {
            bail!("Kubernetes observation does not admit growth");
        };
        let epoch = policy.epoch.get().to_be_bytes();
        tx.execute(
            "INSERT INTO kubernetes_growth_reservation_v1
             (cluster_id,deployment_uid,operation_id,epoch,resource_version,generation,
              previous_replicas,target_replicas,state)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,'reserved')",
            params![
                key.cluster_id.to_string(),
                key.deployment_uid,
                operation_id.to_string(),
                epoch.as_slice(),
                seen.resource_version,
                generation,
                seen.spec_replicas,
                replicas
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Mark possible dispatch as uncertain. No retry or release follows.
    pub fn mark_kubernetes_growth_uncertain(
        &self,
        key: &KubernetesPolicyKey,
        operation_id: Uuid,
    ) -> anyhow::Result<()> {
        key.validate()?;
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        read_kubernetes_policy(&tx, key)?;
        let changed = tx.execute(
            "UPDATE kubernetes_growth_reservation_v1 SET state='uncertain'
             WHERE cluster_id=?1 AND deployment_uid=?2 AND operation_id=?3",
            params![
                key.cluster_id.to_string(),
                key.deployment_uid,
                operation_id.to_string()
            ],
        )?;
        if changed != 1 {
            bail!("no matching Kubernetes reservation");
        }
        tx.commit()?;
        Ok(())
    }

    /// Explicit enrollment only. An existing identity cannot be reset to epoch one.
    pub fn enroll_kubernetes_policy(
        &self,
        key: &KubernetesPolicyKey,
        replicas: u32,
        max_replicas: u32,
    ) -> anyhow::Result<KubernetesPolicy> {
        key.validate()?;
        validate_kubernetes_capacity(replicas, max_replicas)?;
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let epoch = 1_u64.to_be_bytes();
        tx.execute(
            "INSERT INTO kubernetes_policy_v1
             (cluster_id,deployment_uid,namespace,name,epoch,replicas,max_replicas)
             VALUES (?1,?2,?3,?4,?5,?6,?7)",
            params![
                key.cluster_id.to_string(),
                key.deployment_uid,
                key.namespace,
                key.name,
                epoch.as_slice(),
                replicas,
                max_replicas
            ],
        )?;
        tx.commit()?;
        Ok(KubernetesPolicy {
            epoch: std::num::NonZeroU64::MIN,
            replicas,
            max_replicas,
        })
    }

    /// Read a previously enrolled policy. Missing or mismatched identity fails closed.
    pub fn kubernetes_policy(&self, key: &KubernetesPolicyKey) -> anyhow::Result<KubernetesPolicy> {
        key.validate()?;
        let connection = self.lock()?;
        read_kubernetes_policy(&connection, key)
    }

    /// Serialize updates across connections and commit before returning a new epoch.
    /// Even identical values consume a revision. No automatic enrollment on recovery.
    pub fn revise_kubernetes_policy(
        &self,
        key: &KubernetesPolicyKey,
        expected: std::num::NonZeroU64,
        replicas: u32,
        max_replicas: u32,
    ) -> anyhow::Result<KubernetesPolicy> {
        key.validate()?;
        validate_kubernetes_capacity(replicas, max_replicas)?;
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let reserved: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM kubernetes_growth_reservation_v1
             WHERE cluster_id=?1 AND deployment_uid=?2)",
            params![key.cluster_id.to_string(), key.deployment_uid],
            |row| row.get(0),
        )?;
        if reserved {
            bail!("Kubernetes growth reservation requires resolution before policy revision");
        }
        let current = read_kubernetes_policy(&tx, key)?;
        if current.epoch != expected {
            bail!("stale Kubernetes policy epoch");
        }
        let next = crate::kubernetes::next_policy_epoch(expected)
            .context("Kubernetes policy epoch exhausted")?;
        let old_bytes = expected.get().to_be_bytes();
        let next_bytes = next.get().to_be_bytes();
        let changed = tx.execute(
            "UPDATE kubernetes_policy_v1 SET epoch=?1,replicas=?2,max_replicas=?3
             WHERE cluster_id=?4 AND deployment_uid=?5 AND namespace=?6 AND name=?7 AND epoch=?8",
            params![
                next_bytes.as_slice(),
                replicas,
                max_replicas,
                key.cluster_id.to_string(),
                key.deployment_uid,
                key.namespace,
                key.name,
                old_bytes.as_slice()
            ],
        )?;
        if changed != 1 {
            bail!("Kubernetes policy update lost its precondition");
        }
        tx.commit()?;
        Ok(KubernetesPolicy {
            epoch: next,
            replicas,
            max_replicas,
        })
    }

    /// Open or create a durable ledger at `path`. Parent directories must
    /// already exist so deployment setup remains explicit.
    pub fn open(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let path = path.as_ref();
        if std::fs::symlink_metadata(path).is_ok_and(|metadata| metadata.file_type().is_symlink()) {
            bail!("operation ledger path must not be a symbolic link");
        }
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true);
        #[cfg(unix)]
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        let file = options
            .open(path)
            .context("create or open operation ledger file")?;
        let metadata = file.metadata().context("inspect operation ledger file")?;
        if !metadata.is_file() {
            bail!("operation ledger path must refer to a regular file");
        }
        #[cfg(unix)]
        if metadata.nlink() != 1 {
            bail!("operation ledger file must not have multiple hard links");
        }
        #[cfg(unix)]
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .context("restrict operation ledger file permissions")?;
        drop(file);

        let connection = Connection::open(path).context("open operation ledger database")?;
        Self::initialize(connection)
    }

    /// In-memory ledger for unit tests and ephemeral local development only.
    pub fn open_in_memory() -> anyhow::Result<Self> {
        Self::initialize(Connection::open_in_memory().context("open in-memory ledger")?)
    }

    fn initialize(connection: Connection) -> anyhow::Result<Self> {
        connection.busy_timeout(std::time::Duration::from_secs(3))?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.pragma_update(None, "synchronous", "FULL")?;
        connection.pragma_update(None, "foreign_keys", "ON")?;
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS ledger_meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS operations (
                operation_id TEXT PRIMARY KEY,
                idempotency_key TEXT NOT NULL UNIQUE,
                kind TEXT NOT NULL,
                target TEXT NOT NULL,
                principal TEXT NOT NULL,
                request_fingerprint TEXT NOT NULL,
                status TEXT NOT NULL CHECK(status IN
                    ('pending','accepted','running','converged','failed')),
                created_at_unix_ms INTEGER NOT NULL,
                updated_at_unix_ms INTEGER NOT NULL,
                failure_code TEXT,
                runtime_operation_id TEXT,
                runtime_accepted_at_unix_ms INTEGER,
                runtime_message TEXT
            );
            CREATE TABLE IF NOT EXISTS audit_events (
                sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL UNIQUE,
                occurred_at_unix_ms INTEGER NOT NULL,
                operation_id TEXT REFERENCES operations(operation_id),
                principal TEXT NOT NULL,
                action TEXT NOT NULL,
                target TEXT NOT NULL,
                decision TEXT NOT NULL,
                reason_code TEXT,
                policy_revision TEXT,
                correlation_id TEXT,
                safe_summary TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS operation_observations (
                operation_id TEXT PRIMARY KEY REFERENCES operations(operation_id),
                last_sequence BLOB NOT NULL CHECK(typeof(last_sequence)='blob' AND length(last_sequence)=8)
            );

            CREATE TABLE IF NOT EXISTS kubernetes_policy_v1 (
                cluster_id TEXT NOT NULL,
                deployment_uid TEXT NOT NULL,
                namespace TEXT NOT NULL,
                name TEXT NOT NULL,
                epoch BLOB NOT NULL CHECK(typeof(epoch)='blob' AND length(epoch)=8 AND epoch != X'0000000000000000'),
                replicas INTEGER NOT NULL CHECK(replicas BETWEEN 0 AND 2147483647),
                max_replicas INTEGER NOT NULL CHECK(max_replicas BETWEEN replicas AND 2147483647),
                PRIMARY KEY(cluster_id, deployment_uid)
            ) STRICT;
            CREATE TABLE IF NOT EXISTS kubernetes_growth_reservation_v1 (
                cluster_id TEXT NOT NULL,
                deployment_uid TEXT NOT NULL,
                operation_id TEXT NOT NULL UNIQUE,
                epoch BLOB NOT NULL CHECK(typeof(epoch)='blob' AND length(epoch)=8 AND epoch != X'0000000000000000'),
                resource_version TEXT NOT NULL,
                generation INTEGER NOT NULL CHECK(generation > 0),
                previous_replicas INTEGER NOT NULL CHECK(previous_replicas BETWEEN 0 AND 2147483647),
                target_replicas INTEGER NOT NULL CHECK(target_replicas > previous_replicas AND target_replicas <= 2147483647),
                state TEXT NOT NULL CHECK(state IN ('reserved','uncertain')),
                PRIMARY KEY(cluster_id,deployment_uid),
                FOREIGN KEY(cluster_id,deployment_uid) REFERENCES kubernetes_policy_v1(cluster_id,deployment_uid)
            ) STRICT;

            CREATE INDEX IF NOT EXISTS audit_events_time_idx
                ON audit_events(occurred_at_unix_ms DESC, sequence DESC);
            CREATE INDEX IF NOT EXISTS audit_events_operation_idx
                ON audit_events(operation_id, sequence);
            CREATE TRIGGER IF NOT EXISTS audit_events_no_update
                BEFORE UPDATE ON audit_events
                BEGIN SELECT RAISE(ABORT, 'audit_events is append-only'); END;
            CREATE TRIGGER IF NOT EXISTS audit_events_no_delete
                BEFORE DELETE ON audit_events
                BEGIN SELECT RAISE(ABORT, 'audit_events is append-only'); END;",
        )?;
        ensure_column(&connection, "operations", "runtime_operation_id", "TEXT")?;
        ensure_column(
            &connection,
            "operations",
            "runtime_accepted_at_unix_ms",
            "INTEGER",
        )?;
        ensure_column(&connection, "operations", "runtime_message", "TEXT")?;
        let version: Option<String> = connection
            .query_row(
                "SELECT value FROM ledger_meta WHERE key='schema_version'",
                [],
                |row| row.get(0),
            )
            .optional()?;
        match version {
            Some(value) if value.parse::<i64>()? <= SCHEMA_VERSION => {
                connection.execute(
                    "UPDATE ledger_meta SET value=?1 WHERE key='schema_version'",
                    [SCHEMA_VERSION.to_string()],
                )?;
            }
            Some(value) => bail!("unsupported ledger schema version {value}"),
            None => {
                connection.execute(
                    "INSERT INTO ledger_meta(key,value) VALUES('schema_version',?1)",
                    [SCHEMA_VERSION.to_string()],
                )?;
            }
        }
        desired_scale::initialize(&connection)?;
        Ok(Self {
            connection: Mutex::new(connection),
        })
    }

    fn lock(&self) -> anyhow::Result<MutexGuard<'_, Connection>> {
        self.connection
            .lock()
            .map_err(|_| anyhow!("operation ledger mutex poisoned"))
    }

    /// Atomically stores the operation intent and its audit event.
    /// Retrying the same idempotency key and identical command returns the
    /// original operation. Reusing the key for a different command is rejected.
    pub fn record_intent(
        &self,
        intent: &OperationIntent,
    ) -> anyhow::Result<(OperationRecord, bool)> {
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let result = Self::record_intent_in_transaction(&tx, intent)?;
        tx.commit()?;
        Ok(result)
    }

    fn record_intent_in_transaction(
        tx: &Transaction<'_>,
        intent: &OperationIntent,
    ) -> anyhow::Result<(OperationRecord, bool)> {
        if intent.idempotency_key.is_nil() {
            bail!("idempotency key must not be nil");
        }
        validate_field("kind", &intent.kind, 128)?;
        validate_field("target", &intent.target, 512)?;
        validate_field("principal", &intent.principal, 256)?;
        validate_field("request fingerprint", &intent.request_fingerprint, 128)?;
        validate_summary(&intent.safe_summary)?;
        if let Some(value) = &intent.correlation_id {
            validate_field("correlation ID", value, 128)?;
        }

        let existing: Option<OperationRecord> = tx
            .query_row(
                "SELECT operation_id,idempotency_key,kind,target,principal,request_fingerprint,
                    status,created_at_unix_ms,updated_at_unix_ms,failure_code,
                    runtime_operation_id,runtime_accepted_at_unix_ms,runtime_message
             FROM operations WHERE idempotency_key=?1",
                [intent.idempotency_key.to_string()],
                row_to_operation,
            )
            .optional()?;

        if let Some(record) = existing {
            if record.kind != intent.kind
                || record.target != intent.target
                || record.principal != intent.principal
                || record.request_fingerprint != intent.request_fingerprint
            {
                bail!("idempotency key was already used for a different command");
            }
            return Ok((record, true));
        }

        let now = now_ms()?;
        let operation_id = Uuid::new_v4();
        tx.execute(
            "INSERT INTO operations(operation_id,idempotency_key,kind,target,principal,
                request_fingerprint,status,created_at_unix_ms,updated_at_unix_ms,
                runtime_operation_id,runtime_accepted_at_unix_ms,runtime_message)
             VALUES(?1,?2,?3,?4,?5,?6,'pending',?7,?7,NULL,NULL,NULL)",
            params![
                operation_id.to_string(),
                intent.idempotency_key.to_string(),
                intent.kind,
                intent.target,
                intent.principal,
                intent.request_fingerprint,
                now as i64
            ],
        )?;
        insert_event(
            tx,
            Some(operation_id),
            &intent.principal,
            "operation.intent",
            &intent.target,
            "recorded",
            None,
            None,
            intent.correlation_id.as_deref(),
            &intent.safe_summary,
            now,
        )?;

        Ok((
            OperationRecord {
                operation_id,
                idempotency_key: intent.idempotency_key,
                kind: intent.kind.clone(),
                target: intent.target.clone(),
                principal: intent.principal.clone(),
                request_fingerprint: intent.request_fingerprint.clone(),
                status: OperationStatus::Pending,
                created_at_unix_ms: now,
                updated_at_unix_ms: now,
                failure_code: None,
                runtime_operation_id: None,
                runtime_accepted_at_unix_ms: None,
                runtime_message: None,
            },
            false,
        ))
    }

    /// Atomically stores the runtime operation receipt and the accepted transition.
    /// A retry can return this receipt without dispatching a second logical command.
    pub fn accept_runtime_operation(
        &self,
        operation_id: Uuid,
        runtime_operation_id: Uuid,
        accepted_at_unix_ms: u64,
        message: &str,
    ) -> anyhow::Result<OperationRecord> {
        validate_summary(message)?;
        if runtime_operation_id.is_nil() {
            bail!("runtime operation ID must not be nil");
        }
        if accepted_at_unix_ms == 0 {
            bail!("runtime acceptance timestamp must be positive");
        }
        let accepted_at_sql = i64::try_from(accepted_at_unix_ms)
            .context("runtime acceptance timestamp exceeds SQLite integer range")?;
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current = load_operation(&tx, operation_id)?
            .ok_or_else(|| anyhow!("unknown operation {operation_id}"))?;
        if !matches!(&current.status, OperationStatus::Pending) {
            if matches!(
                &current.status,
                OperationStatus::Accepted | OperationStatus::Running | OperationStatus::Converged
            ) && current.runtime_operation_id == Some(runtime_operation_id)
                && current.runtime_accepted_at_unix_ms == Some(accepted_at_unix_ms)
            {
                tx.commit()?;
                return Ok(current);
            }
            bail!("operation already has a different terminal or accepted runtime receipt");
        }
        let now = now_ms()?;
        tx.execute(
            "UPDATE operations
             SET status='accepted',updated_at_unix_ms=?1,failure_code=NULL,
                 runtime_operation_id=?2,runtime_accepted_at_unix_ms=?3,runtime_message=?4
             WHERE operation_id=?5",
            params![
                now as i64,
                runtime_operation_id.to_string(),
                accepted_at_sql,
                message,
                operation_id.to_string()
            ],
        )?;
        insert_event(
            &tx,
            Some(operation_id),
            &current.principal,
            "operation.transition",
            &current.target,
            "accepted",
            None,
            None,
            None,
            "Runtime acknowledged the operation",
            now,
        )?;
        tx.commit()?;

        let mut updated = current;
        updated.status = OperationStatus::Accepted;
        updated.updated_at_unix_ms = now;
        updated.failure_code = None;
        updated.runtime_operation_id = Some(runtime_operation_id);
        updated.runtime_accepted_at_unix_ms = Some(accepted_at_unix_ms);
        updated.runtime_message = Some(message.to_owned());
        Ok(updated)
    }

    /// Commit a receipt-bound runtime observation and its audit event atomically.
    /// The caller must independently authenticate the runtime transport; this
    /// method is not an externally exposed authorization endpoint.
    pub fn reconcile_observation(
        &self,
        operation_id: Uuid,
        authenticated: bool,
        report: Observation,
    ) -> anyhow::Result<OperationRecord> {
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current = load_operation(&tx, operation_id)?
            .ok_or_else(|| anyhow!("unknown operation {operation_id}"))?;
        let expected = current.receipt_identity()?;
        let previous: Option<Vec<u8>> = tx
            .query_row(
                "SELECT last_sequence FROM operation_observations WHERE operation_id=?1",
                [operation_id.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        let last_sequence = match previous {
            Some(bytes) => u64::from_be_bytes(
                bytes
                    .as_slice()
                    .try_into()
                    .map_err(|_| anyhow!("invalid durable sequence"))?,
            ),
            None => 0,
        };
        let progress = match current.status {
            OperationStatus::Pending => Progress::Pending,
            OperationStatus::Accepted => Progress::Accepted,
            OperationStatus::Running => Progress::Running,
            OperationStatus::Converged => Progress::Converged,
            OperationStatus::Failed => Progress::Failed,
        };
        // Exact authenticated replay of a previously committed observation is
        // a read-only success. Foreign, zero, stale and contradictory reports
        // still fail closed. Never append a second audit event for a replay.
        if authenticated
            && expected == report.identity
            && !expected.process_id.is_nil()
            && !expected.process_generation.is_nil()
            && !expected.runtime_operation_id.is_nil()
            && !expected.idempotency_key.is_nil()
            && last_sequence != 0
            && report.sequence == last_sequence
            && progress == report.progress
            && matches!(
                progress,
                Progress::Running | Progress::Converged | Progress::Failed
            )
        {
            tx.commit()?;
            return Ok(current);
        }
        if !admit_observation(authenticated, expected, progress, last_sequence, report) {
            bail!("runtime observation rejected");
        }
        let next = match report.progress {
            Progress::Running => OperationStatus::Running,
            Progress::Converged => OperationStatus::Converged,
            Progress::Failed => OperationStatus::Failed,
            _ => bail!("invalid runtime observation progress"),
        };
        let now = now_ms()?;
        let failure_code = (next == OperationStatus::Failed).then_some("runtime_reported_failure");
        tx.execute(
            "INSERT INTO operation_observations(operation_id,last_sequence) VALUES(?1,?2)
             ON CONFLICT(operation_id) DO UPDATE SET last_sequence=excluded.last_sequence",
            params![
                operation_id.to_string(),
                report.sequence.to_be_bytes().as_slice()
            ],
        )?;
        tx.execute(
            "UPDATE operations SET status=?1,updated_at_unix_ms=?2,failure_code=?3
             WHERE operation_id=?4",
            params![
                next.as_str(),
                now as i64,
                failure_code,
                operation_id.to_string()
            ],
        )?;
        insert_event(
            &tx,
            Some(operation_id),
            &current.principal,
            "operation.reconcile",
            &current.target,
            next.as_str(),
            failure_code,
            None,
            None,
            "Authenticated runtime progress observation",
            now,
        )?;
        tx.commit()?;
        let mut updated = current;
        updated.status = next;
        updated.updated_at_unix_ms = now;
        updated.failure_code = failure_code.map(str::to_owned);
        Ok(updated)
    }

    /// Records a transport/timeout ambiguity without declaring success or failure.
    /// The operation remains Pending so a retry can safely reuse the same key.
    pub fn record_dispatch_unknown(
        &self,
        operation_id: Uuid,
        reason_code: &str,
        safe_summary: &str,
    ) -> anyhow::Result<OperationRecord> {
        validate_field("reason code", reason_code, 128)?;
        validate_summary(safe_summary)?;
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current = load_operation(&tx, operation_id)?
            .ok_or_else(|| anyhow!("unknown operation {operation_id}"))?;
        if current.status != OperationStatus::Pending {
            // A late timeout from a concurrent retry must never regress a
            // receipt that another request has already committed.
            tx.commit()?;
            return Ok(current);
        }
        let now = now_ms()?;
        tx.execute(
            "UPDATE operations SET updated_at_unix_ms=?1,failure_code=?2 WHERE operation_id=?3",
            params![now as i64, reason_code, operation_id.to_string()],
        )?;
        insert_event(
            &tx,
            Some(operation_id),
            &current.principal,
            "operation.dispatch_unknown",
            &current.target,
            "unknown",
            Some(reason_code),
            None,
            None,
            safe_summary,
            now,
        )?;
        tx.commit()?;
        let mut updated = current;
        updated.updated_at_unix_ms = now;
        updated.failure_code = Some(reason_code.to_owned());
        Ok(updated)
    }

    /// Records a definitive runtime rejection, without allowing a late
    /// response to overwrite an already accepted or converged operation.
    pub fn record_runtime_rejection(
        &self,
        operation_id: Uuid,
        reason_code: &str,
        safe_summary: &str,
    ) -> anyhow::Result<OperationRecord> {
        validate_field("reason code", reason_code, 128)?;
        validate_summary(safe_summary)?;
        let mut connection = self.lock()?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current = load_operation(&tx, operation_id)?
            .ok_or_else(|| anyhow!("unknown operation {operation_id}"))?;
        match current.status.clone() {
            OperationStatus::Pending => {
                let now = now_ms()?;
                tx.execute(
                    "UPDATE operations
                     SET status='failed',updated_at_unix_ms=?1,failure_code=?2
                     WHERE operation_id=?3",
                    params![now as i64, reason_code, operation_id.to_string()],
                )?;
                insert_event(
                    &tx,
                    Some(operation_id),
                    &current.principal,
                    "operation.transition",
                    &current.target,
                    "rejected",
                    Some(reason_code),
                    None,
                    None,
                    safe_summary,
                    now,
                )?;
                tx.commit()?;
                let mut updated = current;
                updated.status = OperationStatus::Failed;
                updated.updated_at_unix_ms = now;
                updated.failure_code = Some(reason_code.to_owned());
                Ok(updated)
            }
            OperationStatus::Failed => {
                tx.commit()?;
                Ok(current)
            }
            _ => bail!("late runtime rejection conflicts with an already accepted operation"),
        }
    }

    /// Adds a non-operation audit event. This API accepts only curated fields,
    /// not arbitrary JSON or headers that could contain credentials.
    #[allow(clippy::too_many_arguments)]
    pub fn append_audit(
        &self,
        principal: &str,
        action: &str,
        target: &str,
        decision: &str,
        reason_code: Option<&str>,
        policy_revision: Option<&str>,
        correlation_id: Option<&str>,
        safe_summary: &str,
    ) -> anyhow::Result<()> {
        validate_field("principal", principal, 256)?;
        validate_field("action", action, 128)?;
        validate_field("target", target, 256)?;
        validate_field("decision", decision, 64)?;
        validate_summary(safe_summary)?;
        for (name, value, max) in [
            ("reason code", reason_code, 128),
            ("policy revision", policy_revision, 128),
            ("correlation ID", correlation_id, 128),
        ] {
            if let Some(value) = value {
                validate_field(name, value, max)?;
            }
        }
        let connection = self.lock()?;
        insert_event(
            &connection,
            None,
            principal,
            action,
            target,
            decision,
            reason_code,
            policy_revision,
            correlation_id,
            safe_summary,
            now_ms()?,
        )
    }

    pub fn get_operation(&self, operation_id: Uuid) -> anyhow::Result<Option<OperationRecord>> {
        let connection = self.lock()?;
        connection
            .query_row(
                "SELECT operation_id,idempotency_key,kind,target,principal,request_fingerprint,
                    status,created_at_unix_ms,updated_at_unix_ms,failure_code,
                    runtime_operation_id,runtime_accepted_at_unix_ms,runtime_message
             FROM operations WHERE operation_id=?1",
                [operation_id.to_string()],
                row_to_operation,
            )
            .optional()
            .map_err(Into::into)
    }

    /// Resolve a caller-held key even if the initial response was lost.
    pub fn get_operation_by_key(&self, key: Uuid) -> anyhow::Result<Option<OperationRecord>> {
        let connection = self.lock()?;
        connection
            .query_row(
                "SELECT operation_id,idempotency_key,kind,target,principal,request_fingerprint,
                    status,created_at_unix_ms,updated_at_unix_ms,failure_code,
                    runtime_operation_id,runtime_accepted_at_unix_ms,runtime_message
             FROM operations WHERE idempotency_key=?1",
                [key.to_string()],
                row_to_operation,
            )
            .optional()
            .map_err(Into::into)
    }

    /// Returns newest-first bounded audit events. The cursor is the last
    /// sequence returned; callers pass it as `before_sequence` for the next page.
    pub fn list_audit(
        &self,
        before_sequence: Option<i64>,
        limit: u16,
    ) -> anyhow::Result<AuditPage> {
        if !(1..=500).contains(&limit) {
            bail!("audit page limit must be between 1 and 500");
        }
        let connection = self.lock()?;
        let mut statement = connection.prepare(
            "SELECT sequence,event_id,occurred_at_unix_ms,operation_id,principal,action,
                    target,decision,reason_code,policy_revision,correlation_id,safe_summary
             FROM audit_events
             WHERE (?1 IS NULL OR sequence < ?1)
             ORDER BY sequence DESC LIMIT ?2",
        )?;
        let mut events = statement
            .query_map(params![before_sequence, i64::from(limit) + 1], row_to_event)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let has_more = events.len() > usize::from(limit);
        if has_more {
            events.pop();
        }
        let next_cursor = if has_more {
            events.last().map(|event| event.sequence)
        } else {
            None
        };
        Ok(AuditPage {
            events,
            next_cursor,
        })
    }
}

fn ensure_column(
    connection: &Connection,
    table: &str,
    column: &str,
    declaration: &str,
) -> anyhow::Result<()> {
    let mut statement = connection.prepare(&format!("PRAGMA table_info({table})"))?;
    let columns = statement
        .query_map([], |row| row.get::<_, String>(1))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if !columns.iter().any(|existing| existing == column) {
        connection.execute_batch(&format!(
            "ALTER TABLE {table} ADD COLUMN {column} {declaration}"
        ))?;
    }
    Ok(())
}

fn validate_field(name: &str, value: &str, max: usize) -> anyhow::Result<()> {
    if value.trim().is_empty() || value.len() > max || value.chars().any(char::is_control) {
        bail!("invalid {name}");
    }
    Ok(())
}

fn validate_summary(value: &str) -> anyhow::Result<()> {
    if value.len() > MAX_SUMMARY_BYTES || value.chars().any(char::is_control) {
        bail!(
            "audit summary must be at most {MAX_SUMMARY_BYTES} bytes and contain no control characters"
        );
    }
    Ok(())
}

fn now_ms() -> anyhow::Result<u64> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("system clock is before Unix epoch")?;
    u64::try_from(duration.as_millis()).context("timestamp overflow")
}

#[allow(clippy::too_many_arguments)]
fn insert_event(
    tx: &Connection,
    operation_id: Option<Uuid>,
    principal: &str,
    action: &str,
    target: &str,
    decision: &str,
    reason_code: Option<&str>,
    policy_revision: Option<&str>,
    correlation_id: Option<&str>,
    safe_summary: &str,
    occurred_at: u64,
) -> anyhow::Result<()> {
    tx.execute(
        "INSERT INTO audit_events(event_id,occurred_at_unix_ms,operation_id,principal,
            action,target,decision,reason_code,policy_revision,correlation_id,safe_summary)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
        params![
            Uuid::new_v4().to_string(),
            occurred_at as i64,
            operation_id.map(|id| id.to_string()),
            principal,
            action,
            target,
            decision,
            reason_code,
            policy_revision,
            correlation_id,
            safe_summary
        ],
    )?;
    Ok(())
}

fn load_operation(
    tx: &Transaction<'_>,
    operation_id: Uuid,
) -> anyhow::Result<Option<OperationRecord>> {
    tx.query_row(
        "SELECT operation_id,idempotency_key,kind,target,principal,request_fingerprint,
                status,created_at_unix_ms,updated_at_unix_ms,failure_code,
                runtime_operation_id,runtime_accepted_at_unix_ms,runtime_message
         FROM operations WHERE operation_id=?1",
        [operation_id.to_string()],
        row_to_operation,
    )
    .optional()
    .map_err(Into::into)
}

fn row_to_operation(row: &rusqlite::Row<'_>) -> rusqlite::Result<OperationRecord> {
    let operation_id: String = row.get(0)?;
    let idempotency_key: String = row.get(1)?;
    let status: String = row.get(6)?;
    let created_at: i64 = row.get(7)?;
    let updated_at: i64 = row.get(8)?;
    Ok(OperationRecord {
        operation_id: Uuid::parse_str(&operation_id).map_err(to_sql_error)?,
        idempotency_key: Uuid::parse_str(&idempotency_key).map_err(to_sql_error)?,
        kind: row.get(2)?,
        target: row.get(3)?,
        principal: row.get(4)?,
        request_fingerprint: row.get(5)?,
        status: OperationStatus::parse(&status).map_err(to_sql_error)?,
        created_at_unix_ms: created_at as u64,
        updated_at_unix_ms: updated_at as u64,
        failure_code: row.get(9)?,
        runtime_operation_id: row
            .get::<_, Option<String>>(10)?
            .map(|value| Uuid::parse_str(&value).map_err(to_sql_error))
            .transpose()?,
        runtime_accepted_at_unix_ms: row.get::<_, Option<i64>>(11)?.map(|value| value as u64),
        runtime_message: row.get(12)?,
    })
}

fn row_to_event(row: &rusqlite::Row<'_>) -> rusqlite::Result<AuditEvent> {
    let event_id: String = row.get(1)?;
    let operation_id: Option<String> = row.get(3)?;
    Ok(AuditEvent {
        sequence: row.get(0)?,
        event_id: Uuid::parse_str(&event_id).map_err(to_sql_error)?,
        occurred_at_unix_ms: row.get::<_, i64>(2)? as u64,
        operation_id: operation_id
            .map(|value| Uuid::parse_str(&value).map_err(to_sql_error))
            .transpose()?,
        principal: row.get(4)?,
        action: row.get(5)?,
        target: row.get(6)?,
        decision: row.get(7)?,
        reason_code: row.get(8)?,
        policy_revision: row.get(9)?,
        correlation_id: row.get(10)?,
        safe_summary: row.get(11)?,
    })
}

fn to_sql_error(error: impl std::fmt::Display) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(
        0,
        rusqlite::types::Type::Text,
        Box::new(std::io::Error::other(error.to_string())),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn intent(key: Uuid) -> OperationIntent {
        OperationIntent {
            idempotency_key: key,
            kind: "scale_group".into(),
            target: "payments-workers".into(),
            principal: "operator:test".into(),
            request_fingerprint: "sha256:fixture-command".into(),
            safe_summary: "Set payments-workers desired replicas to 4".into(),
            correlation_id: Some("trace-test-1".into()),
        }
    }

    #[test]
    fn key_lookup_is_read_only_and_survives_reopen() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("operations.sqlite");
        let key = Uuid::new_v4();
        let first = {
            let ledger = OperationLedger::open(&path).unwrap();
            assert!(ledger.get_operation_by_key(key).unwrap().is_none());
            ledger.record_intent(&intent(key)).unwrap().0
        };
        let ledger = OperationLedger::open(&path).unwrap();
        assert_eq!(
            ledger.get_operation_by_key(key).unwrap(),
            Some(first.clone())
        );
        assert_eq!(
            ledger.get_operation(first.operation_id).unwrap(),
            Some(first)
        );
        assert!(
            ledger
                .get_operation_by_key(Uuid::new_v4())
                .unwrap()
                .is_none()
        );
        assert_eq!(ledger.list_audit(None, 10).unwrap().events.len(), 1);
    }

    #[test]
    fn reconciliation_is_atomic_across_audit_failure_and_reopen() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("operations.sqlite");
        let identity = ReceiptIdentity {
            process_id: Uuid::new_v4(),
            process_generation: Uuid::new_v4(),
            runtime_operation_id: Uuid::new_v4(),
            idempotency_key: Uuid::new_v4(),
        };
        let mut command = intent(identity.idempotency_key);
        command.target = format!(
            "process:{}/process-generation:{}/group:payments",
            identity.process_id, identity.process_generation
        );
        let id;
        {
            let ledger = OperationLedger::open(&path).unwrap();
            id = ledger.record_intent(&command).unwrap().0.operation_id;
            let running = Observation {
                identity,
                sequence: u64::MAX - 1,
                progress: Progress::Running,
            };
            assert!(ledger.reconcile_observation(id, true, running).is_err());
            ledger
                .accept_runtime_operation(id, identity.runtime_operation_id, 1, "accepted")
                .unwrap();
            assert!(
                ledger
                    .accept_runtime_operation(id, identity.runtime_operation_id, 2, "accepted")
                    .is_err()
            );
            assert!(ledger.reconcile_observation(id, false, running).is_err());
            let mut foreign = running;
            foreign.identity.process_generation = Uuid::new_v4();
            assert!(ledger.reconcile_observation(id, true, foreign).is_err());
            ledger.lock().unwrap().execute_batch(
                "CREATE TRIGGER fail_reconciliation_audit BEFORE INSERT ON audit_events
                 WHEN NEW.action='operation.reconcile' BEGIN SELECT RAISE(ABORT,'fault injection'); END;"
            ).unwrap();
            assert!(ledger.reconcile_observation(id, true, running).is_err());
            assert_eq!(
                ledger.get_operation(id).unwrap().unwrap().status,
                OperationStatus::Accepted
            );
            assert_eq!(ledger.list_audit(None, 10).unwrap().events.len(), 2);
            ledger
                .lock()
                .unwrap()
                .execute_batch("DROP TRIGGER fail_reconciliation_audit")
                .unwrap();
            assert_eq!(
                ledger
                    .reconcile_observation(id, true, running)
                    .unwrap()
                    .status,
                OperationStatus::Running
            );
        }
        let ledger = OperationLedger::open(&path).unwrap();
        let stale = Observation {
            identity,
            sequence: u64::MAX - 1,
            progress: Progress::Converged,
        };
        assert!(ledger.reconcile_observation(id, true, stale).is_err());
        let final_report = Observation {
            sequence: u64::MAX,
            ..stale
        };
        assert_eq!(
            ledger
                .reconcile_observation(id, true, final_report)
                .unwrap()
                .status,
            OperationStatus::Converged
        );
        assert_eq!(
            ledger
                .reconcile_observation(id, true, final_report)
                .unwrap()
                .status,
            OperationStatus::Converged
        );
        assert!(
            ledger
                .reconcile_observation(id, false, final_report)
                .is_err()
        );
        let contradiction = Observation {
            progress: Progress::Failed,
            ..final_report
        };
        assert!(
            ledger
                .reconcile_observation(id, true, contradiction)
                .is_err()
        );
        assert_eq!(ledger.list_audit(None, 10).unwrap().events.len(), 4);
    }

    #[test]
    fn intent_is_durable_across_reopen_and_retry_is_idempotent() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("operations.sqlite");
        let key = Uuid::new_v4();
        let first_id;
        {
            let ledger = OperationLedger::open(&path).unwrap();
            let (record, duplicate) = ledger.record_intent(&intent(key)).unwrap();
            assert!(!duplicate);
            first_id = record.operation_id;
            let (_, duplicate) = ledger.record_intent(&intent(key)).unwrap();
            assert!(duplicate);
        }
        {
            let ledger = OperationLedger::open(&path).unwrap();
            let record = ledger.get_operation(first_id).unwrap().unwrap();
            assert_eq!(record.status, OperationStatus::Pending);
            assert_eq!(record.idempotency_key, key);
            let page = ledger.list_audit(None, 10).unwrap();
            assert_eq!(page.events.len(), 1);
        }
    }

    #[test]
    fn uncertain_dispatch_can_retry_and_persist_runtime_receipt() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("operations.sqlite");
        let key = Uuid::new_v4();
        let operation_id;
        let runtime_id = Uuid::new_v4();
        {
            let ledger = OperationLedger::open(&path).unwrap();
            let (record, duplicate) = ledger.record_intent(&intent(key)).unwrap();
            assert!(!duplicate);
            operation_id = record.operation_id;
            let unknown = ledger
                .record_dispatch_unknown(
                    operation_id,
                    "runtime_outcome_unknown",
                    "Runtime response was lost; retry with the same idempotency key",
                )
                .unwrap();
            assert_eq!(unknown.status, OperationStatus::Pending);
            assert_eq!(
                unknown.failure_code.as_deref(),
                Some("runtime_outcome_unknown")
            );
            let accepted = ledger
                .accept_runtime_operation(
                    operation_id,
                    runtime_id,
                    1_800_000_000_000,
                    "Runtime accepted the original idempotent command",
                )
                .unwrap();
            assert_eq!(accepted.status, OperationStatus::Accepted);
            assert_eq!(accepted.runtime_operation_id, Some(runtime_id));
        }
        {
            let ledger = OperationLedger::open(&path).unwrap();
            let (record, duplicate) = ledger.record_intent(&intent(key)).unwrap();
            assert!(duplicate);
            assert_eq!(record.operation_id, operation_id);
            assert_eq!(record.runtime_operation_id, Some(runtime_id));
            assert_eq!(record.status, OperationStatus::Accepted);
            assert_eq!(record.runtime_accepted_at_unix_ms, Some(1_800_000_000_000));
        }
    }

    #[test]
    fn v1_database_migrates_additively_without_losing_operations() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("legacy-v1.sqlite");
        let operation_id = Uuid::new_v4();
        let key = Uuid::new_v4();
        {
            let connection = Connection::open(&path).unwrap();
            connection
                .execute_batch(
                    "CREATE TABLE ledger_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                 INSERT INTO ledger_meta(key,value) VALUES('schema_version','1');
                 CREATE TABLE operations (
                    operation_id TEXT PRIMARY KEY,
                    idempotency_key TEXT NOT NULL UNIQUE,
                    kind TEXT NOT NULL,
                    target TEXT NOT NULL,
                    principal TEXT NOT NULL,
                    request_fingerprint TEXT NOT NULL,
                    status TEXT NOT NULL CHECK(status IN
                        ('pending','accepted','running','converged','failed')),
                    created_at_unix_ms INTEGER NOT NULL,
                    updated_at_unix_ms INTEGER NOT NULL,
                    failure_code TEXT
                 );
                 CREATE TABLE audit_events (
                    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_id TEXT NOT NULL UNIQUE,
                    occurred_at_unix_ms INTEGER NOT NULL,
                    operation_id TEXT REFERENCES operations(operation_id),
                    principal TEXT NOT NULL,
                    action TEXT NOT NULL,
                    target TEXT NOT NULL,
                    decision TEXT NOT NULL,
                    reason_code TEXT,
                    policy_revision TEXT,
                    correlation_id TEXT,
                    safe_summary TEXT NOT NULL
                 );",
                )
                .unwrap();
            connection
                .execute(
                    "INSERT INTO operations(operation_id,idempotency_key,kind,target,principal,
                    request_fingerprint,status,created_at_unix_ms,updated_at_unix_ms)
                 VALUES(?1,?2,'scale_group','payments-workers','operator:test',
                    'sha256:legacy','pending',10,10)",
                    params![operation_id.to_string(), key.to_string()],
                )
                .unwrap();
        }
        let ledger = OperationLedger::open(&path).unwrap();
        let record = ledger.get_operation(operation_id).unwrap().unwrap();
        assert_eq!(record.idempotency_key, key);
        assert_eq!(record.status, OperationStatus::Pending);
        assert!(record.runtime_operation_id.is_none());

        let connection = ledger.lock().unwrap();
        let version: String = connection
            .query_row(
                "SELECT value FROM ledger_meta WHERE key='schema_version'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION.to_string());
    }

    #[test]
    fn repeated_definitive_rejection_is_idempotent_and_terminal() {
        let ledger = OperationLedger::open_in_memory().unwrap();
        let (record, _) = ledger.record_intent(&intent(Uuid::new_v4())).unwrap();
        let first = ledger
            .record_runtime_rejection(
                record.operation_id,
                "runtime_http_422",
                "Runtime rejected invalid deployment parameters",
            )
            .unwrap();
        assert_eq!(first.status, OperationStatus::Failed);
        assert_eq!(first.failure_code.as_deref(), Some("runtime_http_422"));

        let second = ledger
            .record_runtime_rejection(
                record.operation_id,
                "runtime_http_422",
                "Repeated rejection response",
            )
            .unwrap();
        assert_eq!(second.status, OperationStatus::Failed);

        let after_timeout = ledger
            .record_dispatch_unknown(
                record.operation_id,
                "runtime_outcome_unknown",
                "Late timeout after definitive rejection",
            )
            .unwrap();
        assert_eq!(after_timeout.status, OperationStatus::Failed);
        assert_eq!(
            after_timeout.failure_code.as_deref(),
            Some("runtime_http_422")
        );

        let audit = ledger.list_audit(None, 10).unwrap();
        assert_eq!(audit.events.len(), 2);
    }

    #[test]
    fn late_timeout_cannot_regress_a_recorded_runtime_acceptance() {
        let ledger = OperationLedger::open_in_memory().unwrap();
        let (record, _) = ledger.record_intent(&intent(Uuid::new_v4())).unwrap();
        let runtime_id = Uuid::new_v4();
        ledger
            .accept_runtime_operation(
                record.operation_id,
                runtime_id,
                1_800_000_000_000,
                "accepted",
            )
            .unwrap();
        let after_late_timeout = ledger
            .record_dispatch_unknown(
                record.operation_id,
                "runtime_outcome_unknown",
                "Late timeout from concurrent retry",
            )
            .unwrap();
        assert_eq!(after_late_timeout.status, OperationStatus::Accepted);
        assert_eq!(after_late_timeout.runtime_operation_id, Some(runtime_id));
        assert!(
            ledger
                .record_runtime_rejection(
                    record.operation_id,
                    "runtime_http_409",
                    "Contradictory late rejection",
                )
                .is_err()
        );
        let unchanged = ledger.get_operation(record.operation_id).unwrap().unwrap();
        assert_eq!(unchanged.status, OperationStatus::Accepted);
        assert_eq!(unchanged.runtime_operation_id, Some(runtime_id));
    }

    #[test]
    fn replay_requires_original_runtime_id_and_timestamp() {
        let ledger = OperationLedger::open_in_memory().unwrap();
        let (record, _) = ledger.record_intent(&intent(Uuid::new_v4())).unwrap();
        let runtime_id = Uuid::new_v4();
        let timestamp = 1_800_000_000_000;
        ledger
            .accept_runtime_operation(record.operation_id, runtime_id, timestamp, "accepted")
            .unwrap();
        let replay = ledger
            .accept_runtime_operation(record.operation_id, runtime_id, timestamp, "replay")
            .unwrap();
        assert_eq!(replay.runtime_message.as_deref(), Some("accepted"));
        assert!(
            ledger
                .accept_runtime_operation(record.operation_id, runtime_id, timestamp + 1, "replay")
                .is_err()
        );
        assert!(
            ledger
                .accept_runtime_operation(record.operation_id, Uuid::new_v4(), timestamp, "replay")
                .is_err()
        );
        let unchanged = ledger.get_operation(record.operation_id).unwrap().unwrap();
        assert_eq!(unchanged.status, OperationStatus::Accepted);
        assert_eq!(unchanged.runtime_operation_id, Some(runtime_id));
        assert_eq!(unchanged.runtime_accepted_at_unix_ms, Some(timestamp));
        assert_eq!(ledger.list_audit(None, 10).unwrap().events.len(), 2);
    }

    #[test]
    fn receiptless_or_corrupt_legacy_row_cannot_reconcile() {
        let ledger = OperationLedger::open_in_memory().unwrap();
        let process = Uuid::new_v4();
        let boot = Uuid::new_v4();
        let key = Uuid::new_v4();
        let runtime = Uuid::new_v4();
        let mut command = intent(key);
        command.target = format!("process:{process}/process-generation:{boot}/group:workers");
        let id = ledger.record_intent(&command).unwrap().0.operation_id;
        ledger
            .accept_runtime_operation(id, runtime, 1, "accepted")
            .unwrap();
        ledger
            .lock()
            .unwrap()
            .execute(
                "UPDATE operations SET runtime_accepted_at_unix_ms=0 WHERE operation_id=?1",
                [id.to_string()],
            )
            .unwrap();
        assert!(
            ledger
                .reconcile_observation(
                    id,
                    true,
                    Observation {
                        identity: ReceiptIdentity {
                            process_id: process,
                            process_generation: boot,
                            runtime_operation_id: runtime,
                            idempotency_key: key
                        },
                        sequence: 1,
                        progress: Progress::Converged,
                    }
                )
                .is_err()
        );
        assert_eq!(
            ledger.get_operation(id).unwrap().unwrap().status,
            OperationStatus::Accepted
        );
        assert_eq!(ledger.list_audit(None, 10).unwrap().events.len(), 2);
    }

    #[test]
    fn invalid_runtime_receipt_is_rejected_without_advancing_operation() {
        let ledger = OperationLedger::open_in_memory().unwrap();
        let (record, _) = ledger.record_intent(&intent(Uuid::new_v4())).unwrap();
        assert!(
            ledger
                .accept_runtime_operation(
                    record.operation_id,
                    Uuid::nil(),
                    1_800_000_000_000,
                    "receipt",
                )
                .is_err()
        );
        assert!(
            ledger
                .accept_runtime_operation(record.operation_id, Uuid::new_v4(), 0, "receipt",)
                .is_err()
        );
        let unchanged = ledger.get_operation(record.operation_id).unwrap().unwrap();
        assert_eq!(unchanged.status, OperationStatus::Pending);
        assert!(unchanged.runtime_operation_id.is_none());
    }

    #[test]
    fn concurrent_connections_admit_one_intent_for_one_idempotency_key() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("concurrent.sqlite");
        let first = std::sync::Arc::new(OperationLedger::open(&path).unwrap());
        let second = std::sync::Arc::new(OperationLedger::open(&path).unwrap());
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let key = Uuid::new_v4();

        let first_thread = {
            let ledger = first.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                ledger.record_intent(&intent(key)).unwrap()
            })
        };
        let second_thread = {
            let ledger = second.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                ledger.record_intent(&intent(key)).unwrap()
            })
        };

        let (first_record, first_duplicate) = first_thread.join().unwrap();
        let (second_record, second_duplicate) = second_thread.join().unwrap();
        assert_ne!(first_duplicate, second_duplicate);
        assert_eq!(first_record.operation_id, second_record.operation_id);
        let audit = first.list_audit(None, 10).unwrap();
        assert_eq!(audit.events.len(), 1);
    }

    #[test]
    fn idempotency_key_cannot_be_reused_for_different_command() {
        let ledger = OperationLedger::open_in_memory().unwrap();
        let key = Uuid::new_v4();
        ledger.record_intent(&intent(key)).unwrap();
        let mut different = intent(key);
        different.request_fingerprint = "sha256:different-command".into();
        assert!(ledger.record_intent(&different).is_err());
    }

    #[test]
    fn concurrent_receipt_observations_cannot_commit_conflicting_terminal_states() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger.sqlite");
        let ledger = OperationLedger::open(&path).unwrap();
        let identity = ReceiptIdentity {
            process_id: Uuid::new_v4(),
            process_generation: Uuid::new_v4(),
            runtime_operation_id: Uuid::new_v4(),
            idempotency_key: Uuid::new_v4(),
        };
        let mut command = intent(identity.idempotency_key);
        command.target = format!(
            "process:{}/process-generation:{}/group:workers",
            identity.process_id, identity.process_generation
        );
        let id = ledger.record_intent(&command).unwrap().0.operation_id;
        ledger
            .accept_runtime_operation(id, identity.runtime_operation_id, 1, "accepted")
            .unwrap();
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let handles: Vec<_> = [Progress::Converged, Progress::Failed]
            .into_iter()
            .map(|progress| {
                let db = OperationLedger::open(&path).unwrap();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    db.reconcile_observation(
                        id,
                        true,
                        Observation {
                            identity,
                            sequence: 1,
                            progress,
                        },
                    )
                })
            })
            .collect();
        let results: Vec<_> = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect();
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        let record = ledger.get_operation(id).unwrap().unwrap();
        assert!(matches!(
            record.status,
            OperationStatus::Converged | OperationStatus::Failed
        ));
        assert_eq!(ledger.list_audit(None, 10).unwrap().events.len(), 3);
    }

    #[test]
    fn definitive_rejection_cannot_overwrite_receipt() {
        let ledger = OperationLedger::open_in_memory().unwrap();
        let (record, _) = ledger.record_intent(&intent(Uuid::new_v4())).unwrap();
        let receipt = Uuid::new_v4();
        ledger
            .accept_runtime_operation(record.operation_id, receipt, 1, "accepted")
            .unwrap();
        assert!(
            ledger
                .record_runtime_rejection(record.operation_id, "rejected", "late rejection")
                .is_err()
        );
        let after = ledger.get_operation(record.operation_id).unwrap().unwrap();
        assert_eq!(after.status, OperationStatus::Accepted);
        assert_eq!(after.runtime_operation_id, Some(receipt));
    }

    #[test]
    fn audit_pagination_is_bounded_and_newest_first() {
        let ledger = OperationLedger::open_in_memory().unwrap();
        for i in 0..3 {
            ledger
                .append_audit(
                    "operator:test",
                    "config.changed",
                    "service-a",
                    "recorded",
                    None,
                    None,
                    None,
                    &format!("change {i}"),
                )
                .unwrap();
        }
        let first = ledger.list_audit(None, 2).unwrap();
        assert_eq!(first.events.len(), 2);
        assert!(first.events[0].sequence > first.events[1].sequence);
        let second = ledger.list_audit(first.next_cursor, 2).unwrap();
        assert_eq!(second.events.len(), 1);
        assert!(second.next_cursor.is_none());
        assert!(ledger.list_audit(None, 501).is_err());
    }

    #[test]
    fn summaries_are_bounded_and_control_characters_are_rejected() {
        let ledger = OperationLedger::open_in_memory().unwrap();
        assert!(
            ledger
                .append_audit(
                    "operator:test",
                    "config.changed",
                    "service-a",
                    "recorded",
                    None,
                    None,
                    None,
                    &"x".repeat(MAX_SUMMARY_BYTES + 1),
                )
                .is_err()
        );
        assert!(
            ledger
                .append_audit(
                    "operator:test",
                    "config.changed",
                    "service-a",
                    "recorded",
                    None,
                    None,
                    None,
                    "bad\nsummary",
                )
                .is_err()
        );
    }

    #[test]
    fn audit_rows_are_append_only_at_the_database_boundary() {
        let ledger = OperationLedger::open_in_memory().unwrap();
        ledger
            .append_audit(
                "operator:test",
                "config.changed",
                "service-a",
                "recorded",
                None,
                None,
                None,
                "safe summary",
            )
            .unwrap();
        let connection = ledger.lock().unwrap();
        assert!(
            connection
                .execute(
                    "UPDATE audit_events SET decision='tampered' WHERE sequence=1",
                    [],
                )
                .is_err()
        );
        assert!(
            connection
                .execute("DELETE FROM audit_events WHERE sequence=1", [])
                .is_err()
        );
        let count: i64 = connection
            .query_row("SELECT COUNT(*) FROM audit_events", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 1);
    }
    #[cfg(unix)]
    #[test]
    fn persistent_database_file_is_owner_only() {
        use std::os::unix::fs::PermissionsExt;

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("private-ledger.sqlite");
        let ledger = OperationLedger::open(&path).unwrap();
        drop(ledger);
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    #[cfg(unix)]
    #[test]
    fn symbolic_link_database_path_is_rejected() {
        let directory = tempfile::tempdir().unwrap();
        let real_path = directory.path().join("real.sqlite");
        let link_path = directory.path().join("linked.sqlite");
        let _ledger = OperationLedger::open(&real_path).unwrap();
        std::os::unix::fs::symlink(&real_path, &link_path).unwrap();
        assert!(OperationLedger::open(&link_path).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn hard_link_database_path_is_rejected() {
        let directory = tempfile::tempdir().unwrap();
        let real_path = directory.path().join("real.sqlite");
        let linked_path = directory.path().join("linked.sqlite");
        std::fs::write(&real_path, b"not a database").unwrap();
        std::fs::hard_link(&real_path, &linked_path).unwrap();
        assert!(OperationLedger::open(&linked_path).is_err());
        assert_eq!(std::fs::read(&real_path).unwrap(), b"not a database");
    }
}

#[cfg(test)]
mod kubernetes_policy_tests {
    use super::*;

    fn key() -> KubernetesPolicyKey {
        KubernetesPolicyKey {
            cluster_id: Uuid::new_v4(),
            deployment_uid: "deployment-uid".into(),
            namespace: "default".into(),
            name: "runtime".into(),
        }
    }

    #[test]
    fn policy_revision_survives_reopen_and_rejects_aba() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger.sqlite");
        let key = key();
        let ledger = OperationLedger::open(&path).unwrap();
        let first = ledger.enroll_kubernetes_policy(&key, 2, 4).unwrap();
        assert!(ledger.enroll_kubernetes_policy(&key, 2, 4).is_err());
        let second = ledger
            .revise_kubernetes_policy(&key, first.epoch, 3, 4)
            .unwrap();
        drop(ledger);
        let ledger = OperationLedger::open(&path).unwrap();
        assert_eq!(ledger.kubernetes_policy(&key).unwrap(), second);
        let third = ledger
            .revise_kubernetes_policy(&key, second.epoch, 2, 4)
            .unwrap();
        assert_eq!(third.epoch.get(), 3);
        assert!(
            ledger
                .revise_kubernetes_policy(&key, first.epoch, 2, 4)
                .is_err()
        );
        let mut wrong = key.clone();
        wrong.namespace = "other".into();
        assert!(ledger.kubernetes_policy(&wrong).is_err());
        assert!(
            ledger
                .revise_kubernetes_policy(&key, third.epoch, 5, 4)
                .is_err()
        );
        assert_eq!(ledger.kubernetes_policy(&key).unwrap(), third);
    }

    #[test]
    fn two_connections_cannot_commit_same_expected_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger.sqlite");
        let key = key();
        let a = OperationLedger::open(&path).unwrap();
        let initial = a.enroll_kubernetes_policy(&key, 1, 4).unwrap();
        let b = OperationLedger::open(&path).unwrap();
        let barrier = std::sync::Barrier::new(2);
        let (x, y) = std::thread::scope(|scope| {
            let x = scope.spawn(|| {
                barrier.wait();
                a.revise_kubernetes_policy(&key, initial.epoch, 2, 4)
                    .is_ok()
            });
            let y = scope.spawn(|| {
                barrier.wait();
                b.revise_kubernetes_policy(&key, initial.epoch, 3, 4)
                    .is_ok()
            });
            (x.join().unwrap(), y.join().unwrap())
        });
        assert_ne!(x, y);
        assert_eq!(a.kubernetes_policy(&key).unwrap().epoch.get(), 2);
    }
}

#[cfg(test)]
mod kubernetes_reservation_tests {
    use super::*;
    use crate::kubernetes::Observed;

    #[test]
    fn reservation_blocks_replay_and_policy_change_after_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger.sqlite");
        let key = KubernetesPolicyKey {
            cluster_id: Uuid::new_v4(),
            deployment_uid: "d".into(),
            namespace: "n".into(),
            name: "app".into(),
        };
        let seen = Observed {
            uid: "d",
            namespace: "n",
            name: "app",
            resource_version: "opaque",
            generation: 1,
            observed_generation: 1,
            spec_replicas: 1,
            actual_replicas: 1,
            ready_replicas: 1,
            updated_replicas: 1,
            terminating: false,
        };
        let ledger = OperationLedger::open(&path).unwrap();
        let policy = ledger.enroll_kubernetes_policy(&key, 2, 4).unwrap();
        let op = Uuid::new_v4();
        assert!(
            ledger
                .reserve_kubernetes_growth(&key, Uuid::new_v4(), op, &seen)
                .is_err()
        );
        ledger
            .reserve_kubernetes_growth(&key, key.cluster_id, op, &seen)
            .unwrap();
        drop(ledger);
        let ledger = OperationLedger::open(&path).unwrap();
        assert!(
            ledger
                .reserve_kubernetes_growth(&key, key.cluster_id, op, &seen)
                .is_err()
        );
        assert!(
            ledger
                .reserve_kubernetes_growth(&key, key.cluster_id, Uuid::new_v4(), &seen)
                .is_err()
        );
        assert!(
            ledger
                .revise_kubernetes_policy(&key, policy.epoch, 3, 4)
                .is_err()
        );
        assert!(
            ledger
                .mark_kubernetes_growth_uncertain(&key, Uuid::new_v4())
                .is_err()
        );
        ledger.mark_kubernetes_growth_uncertain(&key, op).unwrap();
        assert!(
            ledger
                .revise_kubernetes_policy(&key, policy.epoch, 3, 4)
                .is_err()
        );
        let connection = ledger.lock().unwrap();
        let state: String = connection
            .query_row(
                "SELECT state FROM kubernetes_growth_reservation_v1 WHERE operation_id=?1",
                [op.to_string()],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(state, "uncertain");
    }
}
