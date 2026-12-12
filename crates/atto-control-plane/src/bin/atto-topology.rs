use anyhow::{Context, Result, ensure};
use atto_control_protocol::upgrade::plan::UpgradePlanInput;
use atto_control_protocol::{GroupStateModel, validate_resource_name};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read,
    path::Path,
};
use uuid::Uuid;

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Topology {
    ModularMonolith,
    ServiceBased,
    Microservices,
    Soa,
    Hybrid,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    schema_version: u16,
    topology: Topology,
    groups: Vec<Group>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Group {
    name: String,
    process_id: Uuid,
    state_model: GroupStateModel,
    replicas: u32,
    memory_limit_bytes_per_actor: u64,
    #[serde(default)]
    dependencies: Vec<String>,
    #[serde(default)]
    integration_contract: Option<String>,
}

fn read_bounded(path: &Path) -> Result<Vec<u8>> {
    const MAX: u64 = 256 * 1024;
    let mut data = Vec::new();
    std::fs::File::open(path)?
        .take(MAX + 1)
        .read_to_end(&mut data)?;
    ensure!(data.len() as u64 <= MAX, "manifest exceeds 256 KiB");
    Ok(data)
}

fn validate(m: &Manifest) -> Result<Vec<String>> {
    ensure!(m.schema_version == 1, "unsupported manifest schema");
    ensure!(
        (1..=128).contains(&m.groups.len()),
        "group count out of bounds"
    );
    let mut groups = BTreeMap::new();
    let mut processes = BTreeSet::new();
    let mut memory_by_process = BTreeMap::<Uuid, u64>::new();
    for group in &m.groups {
        validate_resource_name(&group.name)?;
        ensure!(
            groups.insert(group.name.as_str(), group).is_none(),
            "duplicate group"
        );
        ensure!(!group.process_id.is_nil(), "nil process identity");
        processes.insert(group.process_id);
        ensure!(
            (1..=100_000).contains(&group.replicas),
            "protocol v2 requires nonzero replicas"
        );
        ensure!(
            group.memory_limit_bytes_per_actor > 0,
            "memory limit must be positive"
        );
        if matches!(
            group.state_model,
            GroupStateModel::Singleton | GroupStateModel::StatefulUnmanaged
        ) {
            ensure!(
                group.replicas == 1,
                "stateful group requires one replica until migration is supported"
            );
        }
        let bytes = group
            .memory_limit_bytes_per_actor
            .checked_mul(u64::from(group.replicas))
            .context("group memory overflow")?;
        let total = memory_by_process.entry(group.process_id).or_default();
        *total = total
            .checked_add(bytes)
            .context("process memory overflow")?;
        ensure!(group.dependencies.len() <= 128, "too many dependencies");
        if let Some(contract) = &group.integration_contract {
            validate_resource_name(contract)?;
        }
        if matches!(m.topology, Topology::Soa) {
            ensure!(
                group.integration_contract.is_some(),
                "SOA requires named integration contracts"
            );
        }
    }
    match m.topology {
        Topology::ModularMonolith => ensure!(processes.len() == 1, "monolith must use one process"),
        Topology::ServiceBased | Topology::Soa => {
            ensure!(processes.len() >= 2, "topology requires multiple processes")
        }
        Topology::Microservices => ensure!(
            processes.len() >= 2 && processes.len() == groups.len(),
            "microservice profile requires distinct process per group"
        ),
        Topology::Hybrid => ensure!(
            processes.len() >= 2 && processes.len() < groups.len(),
            "hybrid requires both colocated and remote groups"
        ),
    }
    let mut remaining = BTreeMap::new();
    for group in &m.groups {
        let mut deps = BTreeSet::new();
        for dep in &group.dependencies {
            ensure!(groups.contains_key(dep.as_str()), "unknown dependency");
            ensure!(
                dep != &group.name && deps.insert(dep.as_str()),
                "self or duplicate dependency"
            );
        }
        remaining.insert(group.name.as_str(), deps);
    }
    let mut order = Vec::new();
    while !remaining.is_empty() {
        let ready = remaining
            .iter()
            .find(|(_, deps)| deps.is_empty())
            .map(|(name, _)| *name)
            .context("dependency cycle")?;
        remaining.remove(ready);
        for deps in remaining.values_mut() {
            deps.remove(ready);
        }
        order.push(ready.to_owned());
    }
    Ok(order)
}

#[derive(Serialize)]
struct Plan<'a> {
    status: &'static str,
    startup_order: Vec<String>,
    desired_manifest: &'a Manifest,
}

#[path = "atto-topology/live.rs"]
mod live;

#[path = "atto-topology/composition.rs"]
mod composition;

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    match args.as_slice() {
        [cmd, path] if cmd == "composition-status" => {
            println!("{}", composition::status(&read_bounded(Path::new(path))?)?);
        }
        [cmd, path] if cmd == "composition-plan" => {
            println!("{}", composition::plan(&read_bounded(Path::new(path))?)?);
        }
        [cmd, path] if cmd == "upgrade-plan" => {
            let input: UpgradePlanInput = serde_json::from_slice(&read_bounded(Path::new(path))?)
                .context("invalid upgrade plan JSON")?;
            println!("{}", serde_json::to_string_pretty(&input.plan()?)?);
        }
        [cmd, path] if cmd == "upgrade-plan-live" => live::upgrade_plan(Path::new(path)).await?,
        [cmd, path] if cmd == "validate" || cmd == "plan" => {
            let manifest: Manifest = serde_json::from_slice(&read_bounded(Path::new(path))?)
                .context("invalid manifest JSON")?;
            let startup_order = validate(&manifest)?;
            if cmd == "plan" {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&Plan {
                        status: "validated_desired_state_only",
                        startup_order,
                        desired_manifest: &manifest
                    })?
                );
            } else {
                println!("valid");
            }
        }
        _ => live::run(&args).await?,
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn group(name: &str, id: u128, deps: &[&str]) -> Group {
        Group {
            name: name.into(),
            process_id: Uuid::from_u128(id),
            state_model: GroupStateModel::Stateless,
            replicas: 1,
            memory_limit_bytes_per_actor: 64,
            dependencies: deps.iter().map(|s| (*s).into()).collect(),
            integration_contract: None,
        }
    }
    fn manifest() -> Manifest {
        Manifest {
            schema_version: 1,
            topology: Topology::ModularMonolith,
            groups: vec![group("api", 1, &["db"]), group("db", 1, &[])],
        }
    }
    #[test]
    fn dependencies_start_first() {
        assert_eq!(validate(&manifest()).unwrap(), vec!["db", "api"]);
    }
    #[test]
    fn rejects_cycles() {
        let mut m = manifest();
        m.groups[1].dependencies.push("api".into());
        assert!(validate(&m).is_err());
    }
    #[test]
    fn rejects_duplicate_names() {
        let mut m = manifest();
        m.groups[1].name = "api".into();
        assert!(validate(&m).is_err());
    }
    #[test]
    fn rejects_missing_dependencies() {
        let mut m = manifest();
        m.groups[0].dependencies.push("missing".into());
        assert!(validate(&m).is_err());
    }
    #[test]
    fn rejects_duplicate_dependencies() {
        let mut m = manifest();
        m.groups[0].dependencies.push("db".into());
        assert!(validate(&m).is_err());
    }
    #[test]
    fn rejects_zero_and_stateful_replication() {
        let mut m = manifest();
        m.groups[0].replicas = 0;
        assert!(validate(&m).is_err());
        m.groups[0].replicas = 2;
        m.groups[0].state_model = GroupStateModel::Singleton;
        assert!(validate(&m).is_err());
    }
    #[test]
    fn rejects_aggregate_overflow() {
        let mut m = manifest();
        m.groups[0].memory_limit_bytes_per_actor = u64::MAX;
        assert!(validate(&m).is_err());
        m.groups[0].replicas = 2;
        assert!(validate(&m).is_err());
    }
    #[test]
    fn topology_profiles() {
        let mut m = manifest();
        m.groups[1].process_id = Uuid::from_u128(2);
        assert!(validate(&m).is_err());
        m.topology = Topology::ServiceBased;
        assert!(validate(&m).is_ok());
        m.topology = Topology::Microservices;
        assert!(validate(&m).is_ok());
        m.topology = Topology::Soa;
        assert!(validate(&m).is_err());
        for g in &mut m.groups {
            g.integration_contract = Some("v1".into());
        }
        assert!(validate(&m).is_ok());
        m.topology = Topology::Hybrid;
        assert!(validate(&m).is_err());
        m.groups.push(group("worker", 1, &[]));
        assert!(validate(&m).is_ok());
    }
    #[test]
    fn rejects_unknown_fields() {
        assert!(
            serde_json::from_str::<Manifest>(
                r#"{"schema_version":1,"topology":"modular_monolith","groups":[],"typo":1}"#
            )
            .is_err()
        );
    }
}
