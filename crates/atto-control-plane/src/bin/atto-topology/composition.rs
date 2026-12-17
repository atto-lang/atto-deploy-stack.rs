//! Offline composition descriptor inspection and advisory convergence.
//! This module neither authenticates inventory nor authorizes runtime mutations.
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Component {
    id: String,
    repository: String,
    commit: String,
    tree: String,
    artifact: String,
    dependencies: String,
    abi: String,
    state: String,
    protocol: String,
    control: String,
    capability: String,
    profile: String,
    feature_version: String,
}

fn decimal(s: &str) -> Result<u64> {
    let n = s.parse::<u64>().context("invalid unsigned decimal")?;
    ensure!(n.to_string() == s, "noncanonical unsigned decimal");
    Ok(n)
}
fn hex(s: &str, len: usize) -> bool {
    s.len() == len
        && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        && s.bytes().any(|b| b != b'0')
}
fn label(s: &str) -> bool {
    (1..=64).contains(&s.len())
        && s.as_bytes()[0].is_ascii_lowercase()
        && s.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_.-".contains(&b))
}
impl Component {
    fn fields(&self) -> [&str; 13] {
        [
            &self.id, &self.repository, &self.commit, &self.tree, &self.artifact,
            &self.dependencies, &self.abi, &self.state, &self.protocol, &self.control,
            &self.capability, &self.profile, &self.feature_version,
        ]
    }
    fn validate(&self) -> Result<()> {
        ensure!(label(&self.id) && label(&self.profile), "invalid label");
        ensure!(decimal(&self.repository)? != 0, "zero repository ID");
        decimal(&self.feature_version)?;
        let n = self.commit.len();
        ensure!((n == 40 || n == 64) && hex(&self.commit, n) && hex(&self.tree, n), "invalid Git OID");
        for d in &self.fields()[4..11] {
            ensure!(hex(d, 64), "invalid contract digest");
        }
        Ok(())
    }
    fn equivalent(&self, other: &Self) -> bool {
        self.fields().iter().zip(other.fields()).enumerate()
            .all(|(i, (a, b))| i == 2 || i == 3 || *a == b)
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Descriptor {
    id: String,
    components: Vec<Component>,
}
impl Descriptor {
    fn new(mut components: Vec<Component>) -> Result<Self> {
        ensure!((1..=256).contains(&components.len()), "component count out of bounds");
        for c in &components {
            c.validate()?;
        }
        components.sort_by(|a, b| a.id.cmp(&b.id));
        ensure!(components.windows(2).all(|w| w[0].id != w[1].id), "duplicate component");
        let rows: Vec<_> = components.iter().map(Component::fields).collect();
        let canonical = serde_json::to_vec(&("atto-composition-v1", rows))?;
        let id = format!("{:x}", Sha256::digest(canonical));
        Ok(Self { id, components })
    }
    fn checked(self) -> Result<Self> {
        let expected = self.id;
        let d = Self::new(self.components)?;
        ensure!(d.id == expected, "descriptor digest mismatch");
        Ok(d)
    }
}
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Retained {
    epoch: String,
    composition: String,
    pins: u32,
}
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    boot: String,
    epoch: String,
    active: Descriptor,
    retained: Vec<Retained>,
    staged: bool,
}
impl Snapshot {
    fn checked(mut self) -> Result<Self> {
        ensure!(hex(&self.boot, 32), "invalid boot");
        let epoch = decimal(&self.epoch)?;
        self.active = self.active.checked()?;
        ensure!(self.retained.len() <= 64, "retained bound");
        let mut seen = BTreeSet::new();
        let mut pins = 0u32;
        for r in &self.retained {
            let e = decimal(&r.epoch)?;
            ensure!(e <= epoch && seen.insert(e), "invalid retained epoch");
            ensure!(hex(&r.composition, 64) && r.pins > 0, "invalid retained identity");
            ensure!(e != epoch || r.composition == self.active.id, "active pin identity mismatch");
            pins = pins.checked_add(r.pins).context("pin count overflow")?;
            ensure!(pins <= 4096, "pin count exceeds bound");
        }
        self.retained.sort_by_key(|r| r.epoch.parse::<u64>().unwrap_or(0));
        Ok(self)
    }
}
#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Mode { Strict, Semantic }

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kind { Requires, Conflicts }
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Rule {
    consumer: String,
    provider: String,
    when: String,
    min: String,
    max: String,
    kind: Kind,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PlanInput {
    snapshot: Snapshot,
    target: Vec<Component>,
    mode: Mode,
    pinned_ids: Vec<String>,
    bootstrap_ids: Vec<String>,
    rules: Vec<Rule>,
    // Array of pairs (not a JSON map) so duplicate floors can be rejected.
    floors: Vec<(String, String)>,
}
fn compatible(d: &Descriptor, rules: &[Rule], floors: &[(String, String)]) -> Result<bool> {
    ensure!(rules.len() <= 4096 && floors.len() <= 256, "policy bounds");
    let versions: BTreeMap<_, _> = d.components.iter()
        .map(|c| Ok((c.id.as_str(), decimal(&c.feature_version)?)))
        .collect::<Result<_>>()?;
    let mut ok = true;
    let mut seen = BTreeSet::new();
    for (id, version) in floors {
        ensure!(seen.insert(id), "duplicate floor");
        let current = versions.get(id.as_str()).context("unknown floor component")?;
        ok &= *current >= decimal(version)?;
    }
    for r in rules {
        let c = versions.get(r.consumer.as_str()).context("unknown consumer")?;
        let p = versions.get(r.provider.as_str()).context("unknown provider")?;
        let (when, min, max) = (decimal(&r.when)?, decimal(&r.min)?, decimal(&r.max)?);
        ensure!(min <= max, "inverted range");
        if *c == when {
            let inside = (min..=max).contains(p);
            ok &= match r.kind { Kind::Requires => inside, Kind::Conflicts => !inside };
        }
    }
    Ok(ok)
}
#[derive(Debug, Serialize)]
struct Action {
    id: String,
    action: &'static str,
    current_commit: String,
    target_commit: String,
}
#[derive(Debug, Serialize)]
struct Plan {
    status: &'static str,
    physical_convergence: &'static str,
    observed_boot: String,
    observed_epoch: String,
    current_composition: String,
    target_composition: String,
    proposed: Descriptor,
    actions: Vec<Action>,
    blockers: Vec<String>,
    drain_required: Vec<Retained>,
}
impl PlanInput {
    fn plan(self) -> Result<Plan> {
        let s = self.snapshot.checked()?;
        let t = Descriptor::new(self.target)?;
        ensure!(s.active.components.len() == t.components.len(), "component universe changed");
        let ids = |v: &[String]| -> Result<BTreeSet<String>> {
            let set: BTreeSet<_> = v.iter().cloned().collect();
            ensure!(v.len() == set.len() && set.iter().all(|id| s.active.components.iter().any(|c| &c.id == id)), "invalid component set");
            Ok(set)
        };
        let pinned = ids(&self.pinned_ids)?;
        let bootstrap = ids(&self.bootstrap_ids)?;
        let mut actions = Vec::new();
        let mut blockers = Vec::new();
        let mut components = Vec::new();
        let mut changes = 0;
        for (c, desired) in s.active.components.iter().zip(&t.components) {
            ensure!(c.id == desired.id && c.repository == desired.repository && c.profile == desired.profile, "component universe changed");
            let (action, selected) = if bootstrap.contains(&c.id) {
                ("excluded_bootstrap", c)
            } else if c == desired {
                ("exact", c)
            } else if self.mode == Mode::Semantic && c.equivalent(desired) {
                ("retain_equivalent", c)
            } else if pinned.contains(&c.id) {
                blockers.push(format!("pinned_component:{}", c.id));
                ("blocked_pin", c)
            } else {
                changes += 1;
                ("replace", desired)
            };
            components.push(selected.clone());
            actions.push(Action { id: c.id.clone(), action, current_commit: c.commit.clone(), target_commit: desired.commit.clone() });
        }
        let proposed = Descriptor::new(components)?;
        if !compatible(&s.active, &self.rules, &self.floors)? {
            blockers.push("active_incompatible".into());
        }
        if !compatible(&proposed, &self.rules, &self.floors)? {
            blockers.push("proposed_incompatible".into());
        }
        if s.staged { blockers.push("staged_transaction".into()); }
        // Descriptor identity can recur after rollback. Activation epochs cannot.
        // A replacement retires the current activation as well as older ones.
        let drain_required: Vec<_> = s.retained.into_iter()
            .filter(|r| changes > 0 || r.epoch != s.epoch)
            .collect();
        let status = if !blockers.is_empty() { "blocked" } else if changes > 0 { "replacements_required" }
            else if !drain_required.is_empty() { "drain_required" } else { "descriptor_converged" };
        Ok(Plan { status, physical_convergence: "not_verified", observed_boot: s.boot, observed_epoch: s.epoch,
            current_composition: s.active.id, target_composition: t.id, proposed, actions, blockers, drain_required })
    }
}
pub(super) fn status(bytes: &[u8]) -> Result<String> {
    let s: Snapshot = serde_json::from_slice(bytes).context("invalid composition snapshot")?;
    Ok(serde_json::to_string_pretty(&serde_json::json!({
        "source": "supplied_snapshot_not_live", "physical_convergence": "not_verified", "snapshot": s.checked()?
    }))?)
}
pub(super) fn plan(bytes: &[u8]) -> Result<String> {
    let p: PlanInput = serde_json::from_slice(bytes).context("invalid composition plan")?;
    Ok(serde_json::to_string_pretty(&p.plan()?)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn component(id: &str, version: &str) -> Component {
        Component { id: id.into(), repository: "42".into(), commit: "a".repeat(40), tree: "b".repeat(40),
            artifact: "1".repeat(64), dependencies: "2".repeat(64), abi: "3".repeat(64), state: "4".repeat(64),
            protocol: "5".repeat(64), control: "6".repeat(64), capability: "7".repeat(64),
            profile: "llvm-linux".into(), feature_version: version.into() }
    }
    fn input() -> PlanInput {
        let c = component("api", "1");
        let mut t = c.clone(); t.commit = "c".repeat(40);
        PlanInput { snapshot: Snapshot { boot: "a".repeat(32), epoch: "9007199254740993".into(),
            active: Descriptor::new(vec![c]).unwrap(), retained: vec![], staged: false },
            target: vec![t], mode: Mode::Strict, pinned_ids: vec![], bootstrap_ids: vec![], rules: vec![], floors: vec![] }
    }
    #[test]
    fn golden_shared_descriptor() {
        let a = component("api", "18446744073709551615");
        let mut b = a.clone(); b.id = "db".into(); b.repository = "43".into(); b.commit = "c".repeat(40); b.artifact = "8".repeat(64); b.feature_version = "2".into();
        let mut c = a.clone(); c.id = "root".into(); c.artifact = "9".repeat(64); c.feature_version = "0".into();
        assert_eq!(Descriptor::new(vec![c,b,a]).unwrap().id, "af5afa61e8069c2f449324329dca718f9b8e966c3893e3c3b32bb540d6ed177e");
    }
    #[test]
    fn semantic_does_not_rewrite_provenance() {
        let mut p = input(); p.mode = Mode::Semantic;
        let x = p.plan().unwrap();
        assert_eq!(x.status, "descriptor_converged"); assert_eq!(x.proposed.components[0].commit, "a".repeat(40));
        assert_eq!(x.observed_epoch, "9007199254740993"); assert_eq!(x.physical_convergence, "not_verified");
    }
    #[test]
    fn strict_and_pin() {
        assert_eq!(input().plan().unwrap().status, "replacements_required");
        let mut p = input(); p.pinned_ids.push("api".into());
        assert_eq!(p.plan().unwrap().status, "blocked");
    }
    #[test]
    fn stale_snapshot_and_retained_validation() {
        let mut p = input(); p.snapshot.active.id = "f".repeat(64); assert!(p.plan().is_err());
        let mut p = input(); p.snapshot.retained.push(Retained { epoch: p.snapshot.epoch.clone(), composition: "f".repeat(64), pins: 1 }); assert!(p.plan().is_err());
    }
    #[test]
    fn rollback_same_descriptor_still_requires_old_epoch_drain() {
        let mut p = input();
        p.target = p.snapshot.active.components.clone();
        let composition = p.snapshot.active.id.clone();
        p.snapshot.retained.push(Retained { epoch: "9007199254740992".into(), composition: composition.clone(), pins: 1 });
        p.snapshot.retained.push(Retained { epoch: p.snapshot.epoch.clone(), composition, pins: 2 });
        let x = p.plan().unwrap();
        assert_eq!(x.status, "drain_required");
        assert_eq!(x.drain_required.len(), 1);
        assert_eq!(x.drain_required[0].epoch, "9007199254740992");
    }
    #[test]
    fn replacement_drains_current_activation_and_older_equal_descriptor() {
        let mut p = input();
        let desired = Descriptor::new(p.target.clone()).unwrap();
        p.snapshot.retained.push(Retained { epoch: "9007199254740992".into(), composition: desired.id, pins: 1 });
        p.snapshot.retained.push(Retained { epoch: p.snapshot.epoch.clone(), composition: p.snapshot.active.id.clone(), pins: 2 });
        let x = p.plan().unwrap();
        assert_eq!(x.status, "replacements_required");
        assert_eq!(x.drain_required.len(), 2);
    }
    #[test]
    fn proposed_floor_blocks() {
        let mut p = input(); p.snapshot.active = Descriptor::new(vec![component("api", "2")]).unwrap();
        p.floors.push(("api".into(), "2".into())); assert!(p.plan().unwrap().blockers.contains(&"proposed_incompatible".into()));
    }
    #[test]
    fn duplicate_floors_and_malformed_decimal_reject() {
        let mut p = input(); p.floors = vec![("api".into(),"1".into()),("api".into(),"1".into())]; assert!(p.plan().is_err());
        let mut p = input(); p.snapshot.epoch = "01".into(); assert!(p.plan().is_err());
    }
}
