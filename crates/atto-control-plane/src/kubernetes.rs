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
    ScaleUp { uid: &'a str, resource_version: &'a str, replicas: u32 },
}

/// Only plan increases to a pinned Deployment. A future executor must atomically
/// enforce UID and resourceVersion against the exact object on every write.
/// Scale-down is intentionally disabled: Kubernetes may choose arbitrary pods.
pub fn reconcile<'a>(desired: &Desired<'_>, seen: &Observed<'a>) -> Decision<'a> {
    if desired.uid.is_empty() || desired.namespace.is_empty() || desired.name.is_empty()
        || desired.uid != seen.uid || desired.namespace != seen.namespace
        || desired.name != seen.name || seen.resource_version.is_empty()
    {
        return Decision::RejectIdentity;
    }
    if desired.replicas > desired.max_replicas || desired.max_replicas > i32::MAX as u32 {
        return Decision::RejectCapacity;
    }
    if seen.terminating || seen.generation == 0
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
        Desired { uid: "uid-a", namespace: "test", name: "runtime", replicas, max_replicas: 4 }
    }
    fn seen() -> Observed<'static> {
        Observed { uid: "uid-a", namespace: "test", name: "runtime",
            resource_version: "opaque-17", generation: 2, observed_generation: 2,
            spec_replicas: 2, actual_replicas: 2, ready_replicas: 2,
            updated_replicas: 2, terminating: false }
    }
    #[test]
    fn growth_preserves_fence() {
        assert_eq!(reconcile(&desired(3), &seen()), Decision::ScaleUp {
            uid: "uid-a", resource_version: "opaque-17", replicas: 3 });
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
        assert_eq!(reconcile(&desired(3), &s), Decision::WaitForStableObservation);
        s = seen();
        s.updated_replicas = 1;
        assert_eq!(reconcile(&desired(3), &s), Decision::WaitForStableObservation);
        s = seen();
        s.terminating = true;
        assert_eq!(reconcile(&desired(3), &s), Decision::WaitForStableObservation);
    }
    #[test]
    fn cap_is_enforced() {
        assert_eq!(reconcile(&desired(5), &seen()), Decision::RejectCapacity);
    }
}
