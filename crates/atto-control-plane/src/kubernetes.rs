//! Pure Kubernetes process-capacity planner. No API client or actor mutations.
#[derive(Debug, PartialEq, Eq)]
pub struct Desired<'a> {
    pub uid: &'a str,
    pub namespace: &'a str,
    pub name: &'a str,
    pub replicas: u32,
    pub max_replicas: u32,
}
#[derive(Debug, PartialEq, Eq)]
pub struct Observed<'a> {
    pub uid: &'a str,
    pub namespace: &'a str,
    pub name: &'a str,
    pub resource_version: &'a str,
    pub generation: u64,
    pub observed_generation: u64,
    pub spec_replicas: u32,
    pub actual_replicas: u32,
    pub ready_replicas: u32,
    pub updated_replicas: u32,
    pub terminating: bool,
}
#[derive(Debug, PartialEq, Eq)]
pub enum Decision<'a> {
    RejectIdentity,
    RejectCapacity,
    WaitForStableObservation,
    NoChange,
    DrainRequired,
    ScaleUp {
        uid: &'a str,
        resource_version: &'a str,
        replicas: u32,
    },
}

/// Only plan increases to a pinned Deployment. A future executor must atomically
/// enforce UID and resourceVersion against the exact object on every write.
/// Scale-down is intentionally disabled: Kubernetes may choose arbitrary pods.
pub fn reconcile<'a>(desired: &Desired<'_>, seen: &Observed<'a>) -> Decision<'a> {
    if desired.uid.is_empty()
        || desired.namespace.is_empty()
        || desired.name.is_empty()
        || desired.uid != seen.uid
        || desired.namespace != seen.namespace
        || desired.name != seen.name
        || seen.resource_version.is_empty()
    {
        return Decision::RejectIdentity;
    }
    if desired.replicas > desired.max_replicas || desired.max_replicas > i32::MAX as u32 {
        return Decision::RejectCapacity;
    }
    if seen.terminating
        || seen.generation == 0
        || seen.generation != seen.observed_generation
        || seen.actual_replicas != seen.spec_replicas
        || seen.ready_replicas != seen.spec_replicas
        || seen.updated_replicas != seen.spec_replicas
    {
        return Decision::WaitForStableObservation;
    }
    match desired.replicas.cmp(&seen.spec_replicas) {
        std::cmp::Ordering::Equal => Decision::NoChange,
        std::cmp::Ordering::Less => Decision::DrainRequired,
        std::cmp::Ordering::Greater => Decision::ScaleUp {
            uid: seen.uid,
            resource_version: seen.resource_version,
            replicas: desired.replicas,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn desired(replicas: u32) -> Desired<'static> {
        Desired {
            uid: "uid-a",
            namespace: "test",
            name: "runtime",
            replicas,
            max_replicas: 4,
        }
    }
    fn seen() -> Observed<'static> {
        Observed {
            uid: "uid-a",
            namespace: "test",
            name: "runtime",
            resource_version: "opaque-17",
            generation: 2,
            observed_generation: 2,
            spec_replicas: 2,
            actual_replicas: 2,
            ready_replicas: 2,
            updated_replicas: 2,
            terminating: false,
        }
    }
    #[test]
    fn growth_preserves_fence() {
        assert_eq!(
            reconcile(&desired(3), &seen()),
            Decision::ScaleUp {
                uid: "uid-a",
                resource_version: "opaque-17",
                replicas: 3
            }
        );
    }
    #[test]
    fn shrink_never_plans_a_write() {
        for n in 0..2 {
            assert_eq!(reconcile(&desired(n), &seen()), Decision::DrainRequired);
        }
        assert_eq!(reconcile(&desired(2), &seen()), Decision::NoChange);
    }
    #[test]
    fn invalid_or_replaced_identity_is_rejected() {
        let mut s = seen();
        s.uid = "replacement";
        assert_eq!(reconcile(&desired(3), &s), Decision::RejectIdentity);
        s = seen();
        s.resource_version = "";
        assert_eq!(reconcile(&desired(3), &s), Decision::RejectIdentity);
        s = seen();
        s.namespace = "other";
        assert_eq!(reconcile(&desired(3), &s), Decision::RejectIdentity);
    }
    #[test]
    fn rollout_and_termination_block_growth() {
        let mut s = seen();
        s.observed_generation = 1;
        assert_eq!(
            reconcile(&desired(3), &s),
            Decision::WaitForStableObservation
        );
        s = seen();
        s.updated_replicas = 1;
        assert_eq!(
            reconcile(&desired(3), &s),
            Decision::WaitForStableObservation
        );
        s = seen();
        s.terminating = true;
        assert_eq!(
            reconcile(&desired(3), &s),
            Decision::WaitForStableObservation
        );
    }
    #[test]
    fn cap_is_enforced() {
        assert_eq!(reconcile(&desired(5), &seen()), Decision::RejectCapacity);
    }
}

/// Decode only a complete apps/v1 Deployment observation. Missing status
/// counters (including omitted zero counters) defer reconciliation, not growth.
/// The caller must separately establish trusted API provenance and bounded input.
pub fn decode_deployment(value: &serde_json::Value) -> Option<Observed<'_>> {
    if value.get("apiVersion")?.as_str()? != "apps/v1"
        || value.get("kind")?.as_str()? != "Deployment"
    {
        return None;
    }
    let metadata = value.get("metadata")?;
    let spec = value.get("spec")?;
    let status = value.get("status")?;
    let text = |key: &str| metadata.get(key)?.as_str().filter(|s| !s.is_empty());
    fn count(value: &serde_json::Value, key: &str) -> Option<u32> {
        let number = value.get(key)?.as_u64()?;
        u32::try_from(number).ok().filter(|n| *n <= i32::MAX as u32)
    }
    let generation = metadata.get("generation")?.as_u64()?;
    let observed_generation = status.get("observedGeneration")?.as_u64()?;
    if generation == 0 || generation > i64::MAX as u64 || observed_generation > generation {
        return None;
    }
    // A paused Deployment may not reconcile replica changes as expected.
    match spec.get("paused") {
        None | Some(serde_json::Value::Bool(false)) => {}
        _ => return None,
    }
    // Conservatively defer if the server reports any terminating replicas.
    match status.get("terminatingReplicas") {
        None => {} // optional, not proof that no pods are terminating
        Some(v) if v.as_u64() == Some(0) => {}
        _ => return None,
    }
    let terminating = metadata
        .get("deletionTimestamp")
        .is_some_and(|v| !v.is_null());
    Some(Observed {
        uid: text("uid")?,
        namespace: text("namespace")?,
        name: text("name")?,
        resource_version: text("resourceVersion")?,
        generation,
        observed_generation,
        spec_replicas: count(spec, "replicas")?,
        actual_replicas: count(status, "replicas")?,
        ready_replicas: count(status, "readyReplicas")?,
        updated_replicas: count(status, "updatedReplicas")?,
        terminating,
    })
}

#[cfg(test)]
mod decode_tests {
    use super::*;
    use serde_json::json;

    fn deployment() -> serde_json::Value {
        json!({
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"uid":"u","namespace":"n","name":"d",
                "resourceVersion":"opaque","generation":3},
            "spec":{"replicas":2},
            "status":{"observedGeneration":3,"replicas":2,
                "readyReplicas":2,"updatedReplicas":2}
        })
    }

    #[test]
    fn complete_observation_preserves_identity() {
        let v = deployment();
        let observed = decode_deployment(&v).unwrap();
        assert_eq!(observed.uid, "u");
        assert_eq!(observed.resource_version, "opaque");
        let desired = Desired {
            uid: "u",
            namespace: "n",
            name: "d",
            replicas: 3,
            max_replicas: 4,
        };
        assert_eq!(
            reconcile(&desired, &observed),
            Decision::ScaleUp {
                uid: "u",
                resource_version: "opaque",
                replicas: 3
            }
        );
    }

    #[test]
    fn missing_or_invalid_counters_fail_closed() {
        for field in [
            "replicas",
            "readyReplicas",
            "updatedReplicas",
            "observedGeneration",
        ] {
            for invalid in [
                json!(null),
                json!(-1),
                json!("2"),
                json!(2.5),
                json!(4294967296_u64),
            ] {
                let mut v = deployment();
                v["status"][field] = invalid;
                assert!(decode_deployment(&v).is_none(), "{field}");
            }
            let mut v = deployment();
            v["status"].as_object_mut().unwrap().remove(field);
            assert!(decode_deployment(&v).is_none(), "{field}");
        }
    }

    #[test]
    fn lifecycle_guards() {
        let mut v = deployment();
        v["spec"]["paused"] = json!(true);
        assert!(decode_deployment(&v).is_none());
        v = deployment();
        v["status"]["terminatingReplicas"] = json!(1);
        assert!(decode_deployment(&v).is_none());
        v = deployment();
        v["metadata"]["deletionTimestamp"] = json!("2026-12-09T00:00:00Z");
        assert!(decode_deployment(&v).unwrap().terminating);
    }

    #[test]
    fn wrong_kind_or_missing_identity_fails_closed() {
        let mut v = deployment();
        v["kind"] = json!("StatefulSet");
        assert!(decode_deployment(&v).is_none());
        for field in ["uid", "namespace", "name", "resourceVersion"] {
            let mut v = deployment();
            v["metadata"][field] = json!("");
            assert!(decode_deployment(&v).is_none(), "{field}");
        }
    }
}

/// An ownership observation is not a consistent cluster snapshot or a drain receipt.
/// This helper is read-only and requires objects from a trusted Kubernetes API.
pub fn belongs_to_deployment(
    deployment: &Observed<'_>,
    replica_set: &serde_json::Value,
    pod: &serde_json::Value,
) -> bool {
    fn metadata<'a>(
        v: &'a serde_json::Value,
        api: &str,
        kind: &str,
        namespace: &str,
    ) -> Option<&'a serde_json::Value> {
        if v.get("apiVersion")?.as_str()? != api || v.get("kind")?.as_str()? != kind {
            return None;
        }
        let m = v.get("metadata")?;
        if m.get("namespace")?.as_str()? != namespace
            || m.get("uid")?.as_str()?.is_empty()
            || m.get("name")?.as_str()?.is_empty()
            || m.get("deletionTimestamp").is_some_and(|v| !v.is_null())
        {
            return None;
        }
        Some(m)
    }
    fn owner(m: &serde_json::Value, kind: &str, name: &str, uid: &str) -> bool {
        let Some(refs) = m.get("ownerReferences").and_then(|v| v.as_array()) else {
            return false;
        };
        let mut controllers = refs
            .iter()
            .filter(|v| v.get("controller").and_then(|x| x.as_bool()) == Some(true));
        let Some(o) = controllers.next() else {
            return false;
        };
        controllers.next().is_none()
            && o.get("apiVersion").and_then(|v| v.as_str()) == Some("apps/v1")
            && o.get("kind").and_then(|v| v.as_str()) == Some(kind)
            && o.get("name").and_then(|v| v.as_str()) == Some(name)
            && o.get("uid").and_then(|v| v.as_str()) == Some(uid)
    }
    if deployment.terminating
        || deployment.uid.is_empty()
        || deployment.namespace.is_empty()
        || deployment.name.is_empty()
    {
        return false;
    }
    let Some(rs) = metadata(replica_set, "apps/v1", "ReplicaSet", deployment.namespace) else {
        return false;
    };
    let Some(p) = metadata(pod, "v1", "Pod", deployment.namespace) else {
        return false;
    };
    let (Some(rs_name), Some(rs_uid)) = (
        rs.get("name").and_then(|v| v.as_str()),
        rs.get("uid").and_then(|v| v.as_str()),
    ) else {
        return false;
    };
    owner(rs, "Deployment", deployment.name, deployment.uid)
        && owner(p, "ReplicaSet", rs_name, rs_uid)
}

#[cfg(test)]
mod ownership_tests {
    use super::*;
    use serde_json::{Value, json};

    fn fixtures() -> (Value, Value, Value) {
        let d = json!({"apiVersion":"apps/v1","kind":"Deployment",
            "metadata":{"namespace":"n","name":"d","uid":"d1","resourceVersion":"opaque","generation":1},
            "spec":{"replicas":1},"status":{"observedGeneration":1,"replicas":1,
            "readyReplicas":1,"updatedReplicas":1}});
        let rs = json!({"apiVersion":"apps/v1","kind":"ReplicaSet",
            "metadata":{"namespace":"n","name":"rs","uid":"r1","ownerReferences":[
            {"apiVersion":"apps/v1","kind":"Deployment","name":"d","uid":"d1","controller":true}]}});
        let p = json!({"apiVersion":"v1","kind":"Pod",
            "metadata":{"namespace":"n","name":"p","uid":"p1","ownerReferences":[
            {"apiVersion":"apps/v1","kind":"ReplicaSet","name":"rs","uid":"r1","controller":true}]}});
        (d, rs, p)
    }

    #[test]
    fn exact_chain_and_recreated_objects() {
        let (d, mut rs, mut p) = fixtures();
        let observed = decode_deployment(&d).unwrap();
        assert!(belongs_to_deployment(&observed, &rs, &p));
        rs["metadata"]["uid"] = json!("r2");
        assert!(!belongs_to_deployment(&observed, &rs, &p));
        p["metadata"]["ownerReferences"][0]["uid"] = json!("r2");
        assert!(belongs_to_deployment(&observed, &rs, &p));
        rs["metadata"]["ownerReferences"][0]["uid"] = json!("d2");
        assert!(!belongs_to_deployment(&observed, &rs, &p));
    }

    #[test]
    fn namespace_deletion_and_ambiguous_controller() {
        let (d, rs, p) = fixtures();
        let observed = decode_deployment(&d).unwrap();
        let mut changed = p.clone();
        changed["metadata"]["namespace"] = json!("other");
        assert!(!belongs_to_deployment(&observed, &rs, &changed));
        changed = p.clone();
        changed["metadata"]["deletionTimestamp"] = json!("2026-12-09T00:00:00Z");
        assert!(!belongs_to_deployment(&observed, &rs, &changed));
        changed = p.clone();
        let duplicate = changed["metadata"]["ownerReferences"][0].clone();
        changed["metadata"]["ownerReferences"]
            .as_array_mut()
            .unwrap()
            .push(duplicate);
        assert!(!belongs_to_deployment(&observed, &rs, &changed));
        changed = p;
        changed["metadata"]["ownerReferences"][0]["controller"] = json!(false);
        assert!(!belongs_to_deployment(&observed, &rs, &changed));
    }
}

/// Advance a trusted policy revision without wraparound. The caller must persist
/// the new epoch atomically with policy changes before issuing intents. This
/// helper alone does not provide durable allocation or distributed authority.
pub fn next_policy_epoch(epoch: std::num::NonZeroU64) -> Option<std::num::NonZeroU64> {
    std::num::NonZeroU64::new(epoch.get().checked_add(1)?)
}

/// Owned intent records the complete object identity and policy at planning time.
/// It is deliberately not a request to the Kubernetes API.
#[derive(Debug, PartialEq, Eq)]
pub struct GrowthIntent {
    uid: String,
    namespace: String,
    name: String,
    resource_version: String,
    generation: u64,
    previous_replicas: u32,
    target_replicas: u32,
    max_replicas: u32,
    policy_epoch: std::num::NonZeroU64,
}

impl GrowthIntent {
    pub fn plan(
        desired: &Desired<'_>,
        seen: &Observed<'_>,
        policy_epoch: std::num::NonZeroU64,
    ) -> Option<Self> {
        let Decision::ScaleUp { replicas, .. } = reconcile(desired, seen) else {
            return None;
        };
        Some(Self {
            uid: seen.uid.to_owned(),
            namespace: seen.namespace.to_owned(),
            name: seen.name.to_owned(),
            resource_version: seen.resource_version.to_owned(),
            generation: seen.generation,
            previous_replicas: seen.spec_replicas,
            target_replicas: replicas,
            max_replicas: desired.max_replicas,
            policy_epoch,
        })
    }

    /// Local revalidation only. A future writer must enforce preconditions
    /// atomically on the server and serialize changes to desired policy.
    pub fn still_current(
        &self,
        desired: &Desired<'_>,
        seen: &Observed<'_>,
        policy_epoch: std::num::NonZeroU64,
    ) -> bool {
        Self::plan(desired, seen, policy_epoch).as_ref() == Some(self)
    }
}

#[cfg(test)]
mod intent_tests {
    use super::*;

    fn epoch(value: u64) -> std::num::NonZeroU64 {
        std::num::NonZeroU64::new(value).unwrap()
    }

    fn desired() -> Desired<'static> {
        Desired {
            uid: "d",
            namespace: "n",
            name: "app",
            replicas: 3,
            max_replicas: 4,
        }
    }

    fn observed() -> Observed<'static> {
        Observed {
            uid: "d",
            namespace: "n",
            name: "app",
            resource_version: "v1",
            generation: 1,
            observed_generation: 1,
            spec_replicas: 2,
            actual_replicas: 2,
            ready_replicas: 2,
            updated_replicas: 2,
            terminating: false,
        }
    }

    #[test]
    fn intent_rejects_changed_object_and_policy() {
        let d = desired();
        let mut s = observed();
        let intent = GrowthIntent::plan(&d, &s, epoch(1)).unwrap();
        assert!(intent.still_current(&d, &s, epoch(1)));
        s.resource_version = "v2";
        assert!(!intent.still_current(&d, &s, epoch(1)));
        s = observed();
        s.generation = 2;
        s.observed_generation = 2;
        assert!(!intent.still_current(&d, &s, epoch(1)));
        s = observed();
        let mut changed = desired();
        changed.max_replicas = 3;
        assert!(!intent.still_current(&changed, &s, epoch(1)));
        changed = desired();
        changed.replicas = 4;
        assert!(!intent.still_current(&changed, &s, epoch(1)));
    }

    #[test]
    fn policy_aba_and_exhaustion() {
        let d = desired();
        let s = observed();
        let intent = GrowthIntent::plan(&d, &s, epoch(1)).unwrap();
        let mut intermediate = desired();
        intermediate.replicas = 4;
        assert!(!intent.still_current(&intermediate, &s, epoch(2)));
        assert!(!intent.still_current(&d, &s, epoch(3)));
        assert_eq!(next_policy_epoch(epoch(1)), Some(epoch(2)));
        assert_eq!(
            next_policy_epoch(epoch(u64::MAX - 1)),
            Some(epoch(u64::MAX))
        );
        assert_eq!(next_policy_epoch(epoch(u64::MAX)), None);
    }

    #[test]
    fn intent_cannot_be_issued_for_shrink_or_unstable_observation() {
        let mut d = desired();
        let mut s = observed();
        d.replicas = 1;
        assert!(GrowthIntent::plan(&d, &s, epoch(1)).is_none());
        d = desired();
        s.ready_replicas = 1;
        assert!(GrowthIntent::plan(&d, &s, epoch(1)).is_none());
    }
}

/// A locally planned intent bound to an independently identified cluster and
/// an enrolled durable policy. No network write is enabled by this type.
#[derive(Debug, PartialEq, Eq)]
pub struct EnrolledGrowthIntent {
    key: crate::ledger::KubernetesPolicyKey,
    intent: GrowthIntent,
}

impl EnrolledGrowthIntent {
    /// The caller must obtain cluster_id and seen from the same trusted API.
    pub fn plan(
        ledger: &crate::ledger::OperationLedger,
        key: &crate::ledger::KubernetesPolicyKey,
        cluster_id: uuid::Uuid,
        seen: &Observed<'_>,
    ) -> anyhow::Result<Option<Self>> {
        if cluster_id != key.cluster_id || cluster_id.is_nil() {
            anyhow::bail!("Kubernetes cluster identity mismatch");
        }
        let policy = ledger.kubernetes_policy(key)?;
        let desired = Desired {
            uid: &key.deployment_uid,
            namespace: &key.namespace,
            name: &key.name,
            replicas: policy.replicas,
            max_replicas: policy.max_replicas,
        };
        Ok(
            GrowthIntent::plan(&desired, seen, policy.epoch).map(|intent| Self {
                key: key.clone(),
                intent,
            }),
        )
    }

    /// Re-read the durable policy and compare the complete scoped intent.
    /// A positive result is only a point-in-time observation, not a permit
    /// to write later. Policy changes and remote writes still need coordination.
    pub fn still_current(
        &self,
        ledger: &crate::ledger::OperationLedger,
        key: &crate::ledger::KubernetesPolicyKey,
        cluster_id: uuid::Uuid,
        seen: &Observed<'_>,
    ) -> anyhow::Result<bool> {
        if &self.key != key {
            return Ok(false);
        }
        Ok(Self::plan(ledger, key, cluster_id, seen)?.as_ref() == Some(self))
    }
}

#[cfg(test)]
mod enrolled_intent_tests {
    use super::*;
    use crate::ledger::{KubernetesPolicyKey, OperationLedger};

    fn key() -> KubernetesPolicyKey {
        KubernetesPolicyKey {
            cluster_id: uuid::Uuid::new_v4(),
            deployment_uid: "d".into(),
            namespace: "n".into(),
            name: "app".into(),
        }
    }

    fn observation() -> Observed<'static> {
        Observed {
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
        }
    }

    #[test]
    fn enrolled_intent_rejects_aba_after_reopening_ledger() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger.sqlite");
        let ledger = OperationLedger::open(&path).unwrap();
        let key = key();
        let seen = observation();
        assert!(EnrolledGrowthIntent::plan(&ledger, &key, key.cluster_id, &seen).is_err());
        let first = ledger.enroll_kubernetes_policy(&key, 2, 4).unwrap();
        let intent = EnrolledGrowthIntent::plan(&ledger, &key, key.cluster_id, &seen)
            .unwrap()
            .unwrap();
        let second = ledger
            .revise_kubernetes_policy(&key, first.epoch, 3, 4)
            .unwrap();
        drop(ledger);
        let ledger = OperationLedger::open(&path).unwrap();
        ledger
            .revise_kubernetes_policy(&key, second.epoch, 2, 4)
            .unwrap();
        assert!(
            !intent
                .still_current(&ledger, &key, key.cluster_id, &seen)
                .unwrap()
        );
        let fresh = EnrolledGrowthIntent::plan(&ledger, &key, key.cluster_id, &seen)
            .unwrap()
            .unwrap();
        assert!(
            fresh
                .still_current(&ledger, &key, key.cluster_id, &seen)
                .unwrap()
        );
    }

    #[test]
    fn enrolled_intent_never_crosses_cluster_scope() {
        let ledger = OperationLedger::open_in_memory().unwrap();
        let a = key();
        let mut b = a.clone();
        b.cluster_id = uuid::Uuid::new_v4();
        let seen = observation();
        ledger.enroll_kubernetes_policy(&a, 2, 4).unwrap();
        ledger.enroll_kubernetes_policy(&b, 2, 4).unwrap();
        let intent = EnrolledGrowthIntent::plan(&ledger, &a, a.cluster_id, &seen)
            .unwrap()
            .unwrap();
        assert!(EnrolledGrowthIntent::plan(&ledger, &a, b.cluster_id, &seen).is_err());
        assert!(
            !intent
                .still_current(&ledger, &b, b.cluster_id, &seen)
                .unwrap()
        );
        let mut changed = observation();
        changed.uid = "replacement";
        assert!(
            EnrolledGrowthIntent::plan(&ledger, &a, a.cluster_id, &changed)
                .unwrap()
                .is_none()
        );
    }
}
