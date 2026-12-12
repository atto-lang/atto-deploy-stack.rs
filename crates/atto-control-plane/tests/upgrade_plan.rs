use std::io::Write;
use std::process::{Command, Output};

use serde_json::{Value, json};
use uuid::Uuid;

fn reference(id: u128) -> Value {
    json!({"id": Uuid::from_u128(id), "generation": 1})
}

fn input() -> Value {
    let process_id = Uuid::from_u128(1);
    let boot = Uuid::from_u128(2);
    let current = json!({
        "artifact_sha256": "a".repeat(64),
        "state_schema_sha256": "b".repeat(64),
        "message_abi_sha256": "c".repeat(64),
        "control_abi_sha256": "d".repeat(64),
        "capability_sha256": "e".repeat(64),
    });
    let mut target = current.clone();
    target["artifact_sha256"] = json!("f".repeat(64));
    json!({
        "request": {
            "api_version": 2, "upgrade_contract_version": 1,
            "process_id": process_id, "expected_process_generation": boot, "group": "payments",
            "expected_group_generation": 7, "expected_code_revision": 12, "expected_epoch": 8,
            "idempotency_key": Uuid::from_u128(3), "mode": "hot_swap",
            "current": current, "target": target, "migration_sha256": null
        },
        "snapshot": {
            "process_id": process_id, "process_generation": boot, "group": "payments",
            "group_generation": 7, "code_revision": 12, "epoch": 8,
            "current_child": reference(23), "current": current,
            "supervisor": reference(4), "supervision_epoch": 9, "restart_strategy": "rest_for_one",
            "children": [
                {"child": reference(41), "kind": "actor"},
                {"child": reference(23), "kind": "actor"},
                {"child": reference(15), "kind": "supervisor"}
            ]
        },
        "target_child": reference(23)
    })
}

fn run(value: &Value) -> Output {
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(value.to_string().as_bytes()).unwrap();
    Command::new(env!("CARGO_BIN_EXE_atto-topology"))
        .arg("upgrade-plan")
        .arg(file.path())
        .env_remove("ATTO_CONTROL_URL")
        .env_remove("ATTO_CONTROL_TOKEN")
        .output()
        .unwrap()
}

fn rejected(value: &Value, error: &str) {
    let result = run(value);
    assert!(!result.status.success());
    assert!(result.stdout.is_empty());
    let stderr = String::from_utf8(result.stderr).unwrap();
    assert!(stderr.contains(error), "{stderr}");
}

#[test]
fn cli_reports_conditional_restart_scope_in_registration_order() {
    for (strategy, ids) in [
        ("one_for_one", vec![23]),
        ("one_for_all", vec![41, 23, 15]),
        ("rest_for_one", vec![23, 15]),
    ] {
        let mut value = input();
        value["snapshot"]["restart_strategy"] = json!(strategy);
        let result = run(&value);
        assert!(result.status.success(), "{:?}", result.stderr);
        let plan: Value = serde_json::from_slice(&result.stdout).unwrap();
        assert_eq!(plan["status"], "advisory_from_supplied_snapshot");
        assert_eq!(plan["supervision_epoch"], 9);
        assert_eq!(plan["target_child"], reference(23));
        assert_eq!(plan["target_artifact_sha256"], "f".repeat(64));
        let scope = plan["restart_scope"].as_array().unwrap();
        let children: Vec<_> = scope.iter().map(|entry| entry["child"].clone()).collect();
        assert_eq!(children, ids.into_iter().map(reference).collect::<Vec<_>>());
        if strategy != "one_for_one" {
            assert_eq!(scope.last().unwrap()["kind"], "supervisor");
        }
    }
}

#[test]
fn cli_rejects_stale_process_image_or_actor_incarnation() {
    for (field, stale) in [
        ("process_generation", json!(Uuid::from_u128(5))),
        ("code_revision", json!(11)),
        ("epoch", json!(7)),
    ] {
        let mut value = input();
        value["snapshot"][field] = stale;
        rejected(&value, "snapshot does not match");
    }
    let mut value = input();
    value["snapshot"]["current"]["artifact_sha256"] = json!("1".repeat(64));
    rejected(&value, "snapshot does not match");
    let mut value = input();
    value["target_child"]["generation"] = json!(2);
    rejected(&value, "target incarnation is absent");

    let mut value = input();
    value["snapshot"]["current_child"] = reference(41);
    rejected(
        &value,
        "current image belongs to a different child incarnation",
    );
}

#[test]
fn cli_refuses_ambiguous_children_supervisor_swaps_and_incompatible_control() {
    let mut value = input();
    value["snapshot"]["children"][0]["child"]["id"] = json!(Uuid::from_u128(23));
    rejected(&value, "duplicate or self-referential child identity");

    let mut value = input();
    value["target_child"] = reference(15);
    value["snapshot"]["current_child"] = reference(15);
    rejected(&value, "supervisor replacement requires a subtree handoff");

    let mut value = input();
    value["request"]["target"]["control_abi_sha256"] = json!("1".repeat(64));
    rejected(&value, "incompatible parent-child CONTROL ABI");
}
