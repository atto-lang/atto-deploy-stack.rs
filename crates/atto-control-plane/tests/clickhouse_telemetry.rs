//! Only run against an isolated, disposable ClickHouse instance.

use atto_control_plane::telemetry::{Admission, ClickHouseSink, Collector, Event, EventKind};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

const ENDPOINT: &str = "http://127.0.0.1:8123";

#[tokio::test]
#[ignore = "requires disposable ClickHouse with events-v1.sql applied"]
async fn live_clickhouse_roundtrip_and_retry() {
    let user = std::env::var("ATTO_TEST_CLICKHOUSE_USER").unwrap();
    let password = std::env::var("ATTO_TEST_CLICKHOUSE_PASSWORD").unwrap();
    let endpoint = ENDPOINT.parse().unwrap();
    let sink = ClickHouseSink::new(endpoint, Some((user.clone(), password.clone()))).unwrap();
    let rejected = ClickHouseSink::new(
        ENDPOINT.parse().unwrap(),
        Some(("nonexistent-atto-test-user".into(), password.clone())),
    )
    .unwrap();
    let generation = Uuid::new_v4();
    let event = Event {
        timestamp_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis()
            .try_into()
            .unwrap(),
        process_id: Uuid::new_v4(),
        process_generation: generation,
        sequence: 1,
        actor_id: None,
        actor_generation: None,
        kind: EventKind::MailboxDepth,
        value: 42,
        sample_weight: 1,
    };
    let mut collector = Collector::new(2, 1).unwrap();
    assert_eq!(collector.enqueue(event), Admission::Accepted);
    assert!(rejected.flush(&mut collector).await.is_err());
    assert_eq!(collector.len(), 1);
    assert_eq!(collector.counters().acknowledged, 0);
    assert_eq!(sink.flush(&mut collector).await.unwrap(), 1);
    assert!(collector.is_empty());

    // Simulate the observable consequence of an ambiguous committed insert.
    // This is not a transport-level lost-response simulation.
    assert_eq!(collector.enqueue(event), Admission::Accepted);
    assert_eq!(sink.flush(&mut collector).await.unwrap(), 1);

    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let query = format!(
        "SELECT count(), uniqExact(tuple(process_id, process_generation, sequence)),          min(value), max(value) FROM atto_telemetry.events_v1          WHERE process_generation = toUUID('{generation}') FORMAT TSV"
    );
    let result = client
        .post(ENDPOINT)
        .basic_auth(user, Some(password))
        .body(query)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(result.trim(), "2\t1\t42\t42");
}
