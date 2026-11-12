mod common;

use axum::http::StatusCode;
use axum_test::TestServer;
use common::{connect_test_node, send_events, TestNode};
use common::{MICROS_PER_MILLI, SLOT_MICROS};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::Arc;
use tart_backend::api::{create_api_router, ApiState};
use tart_backend::events::Event;
use tart_backend::feature_flags::FeatureFlags;
use tart_backend::metrics_tracker::{self, MetricsTracker};
use tart_backend::types::*;
use tart_backend::{EventStore, TelemetryServer};

async fn setup_test_api() -> (TestServer, Arc<TelemetryServer>, u16, Arc<EventStore>) {
    setup_test_api_with_tracker(None).await
}

/// Like `setup_test_api`, with `metrics_tracker` following the live chain.
async fn setup_test_api_with_tracker(
    metrics_tracker: Option<Arc<MetricsTracker>>,
) -> (TestServer, Arc<TelemetryServer>, u16, Arc<EventStore>) {
    let database_url = common::test_database_url();

    let store = Arc::new(
        EventStore::new(&database_url)
            .await
            .expect("Failed to connect to database"),
    );

    store
        .cleanup_test_data()
        .await
        .expect("Failed to cleanup test data");

    let metrics_sender = metrics_tracker.as_ref().map(|tracker| {
        let (sender, receiver) = tokio::sync::mpsc::channel(50_000);
        tokio::spawn(metrics_tracker::run(Arc::clone(tracker), receiver));
        sender
    });
    let telemetry_server = Arc::new(
        TelemetryServer::with_options_and_metrics(
            "127.0.0.1:0",
            Some(Arc::clone(&store)),
            true,
            0,
            metrics_sender,
            FeatureFlags::default(),
        )
        .await
        .unwrap(),
    );
    let telemetry_port = telemetry_server.local_addr().unwrap().port();

    let telemetry_server_clone = Arc::clone(&telemetry_server);
    tokio::spawn(async move {
        telemetry_server_clone.run().await.unwrap();
    });

    let broadcaster = telemetry_server.get_broadcaster();
    let health_monitor = Arc::new(tart_backend::health::HealthMonitor::new());

    let api_state = ApiState {
        store: Arc::clone(&store),
        telemetry_server: Arc::clone(&telemetry_server),
        broadcaster,
        health_monitor,
        jam_rpc: None,
        cache: Arc::new(tart_backend::cache::TtlCache::new(
            std::time::Duration::ZERO,
        )),
        metrics_tracker,
    };

    let app = create_api_router(api_state);
    let test_server = TestServer::new(app).unwrap();

    (test_server, telemetry_server, telemetry_port, store)
}

fn time_range_params() -> String {
    let now = chrono::Utc::now();
    let start = now - chrono::Duration::hours(1);
    let end = now + chrono::Duration::hours(1);
    // Use Rfc3339 which produces `Z` suffix for UTC (no `+` to confuse URL parsing)
    format!(
        "start={}&end={}",
        start.format("%Y-%m-%dT%H:%M:%SZ"),
        end.format("%Y-%m-%dT%H:%M:%SZ"),
    )
}

const ROTATION_SLOTS: u64 = 10;
const STAGE_MICROS: u64 = 100 * MICROS_PER_MILLI;
const BUILDER: [u8; 32] = [0x50; 32];

fn millis(count: u64) -> u64 {
    count * MICROS_PER_MILLI
}

async fn get_json(server: &TestServer, path: &str) -> Value {
    let response = server.get(path).await;
    assert_eq!(response.status_code(), StatusCode::OK, "GET {path}");
    response.json()
}

/// `endpoint` answers 400 to each of `params`: filters on a dimension its data does not have.
async fn assert_rejects_params(server: &TestServer, endpoint: &str, params: &[&str]) {
    for param in params {
        let path = format!("{endpoint}?{}&{param}", time_range_params());
        let status = server.get(&path).await.status_code();
        assert_eq!(status, StatusCode::BAD_REQUEST, "GET {path}");
    }
}

fn node_filter(node_id: u8) -> String {
    format!(
        "{}&node={}",
        time_range_params(),
        common::node_id_hex(node_id)
    )
}

#[track_caller]
fn assert_approx(actual: &Value, expected: f64) {
    let actual = actual
        .as_f64()
        .unwrap_or_else(|| panic!("expected {expected}, got {actual}"));
    assert!(
        (actual - expected).abs() < 0.001,
        "expected {expected}, got {actual}"
    );
}

/// Sum of `field` over all rows, so rows split across time buckets add up.
fn sum_field(rows: &Value, field: &str) -> i64 {
    rows.as_array()
        .unwrap()
        .iter()
        .map(|row| row[field].as_i64().unwrap())
        .sum()
}

/// Timeseries counts per value of the integer column `key`, summed over all time buckets.
fn counts_by(rows: &Value, key: &str) -> BTreeMap<i64, i64> {
    let mut counts = BTreeMap::new();
    for row in rows.as_array().unwrap() {
        *counts.entry(row[key].as_i64().unwrap()).or_default() += row["count"].as_i64().unwrap();
    }
    counts
}

/// When the 10-slot core rotation `rotations_ago` rotations before the current
/// one began. A guarantor stays on one core for a whole rotation.
fn rotation_start(rotations_ago: u64) -> u64 {
    let current_rotation = common::now_jce_micros() / SLOT_MICROS / ROTATION_SLOTS;
    (current_rotation - rotations_ago) * ROTATION_SLOTS * SLOT_MICROS
}

fn slot_at(ts: u64) -> u32 {
    (ts / SLOT_MICROS) as u32
}

fn wp_hash(id: u8) -> [u8; 32] {
    let mut hash = [0xCC; 32];
    hash[0] = id;
    hash
}

/// The hash of the work report built for the work package with hash `wp_hash`.
fn report_hash(wp_hash: [u8; 32]) -> [u8; 32] {
    let mut hash = [0xDD; 32];
    hash[0] = wp_hash[0];
    hash
}

#[derive(Clone, Copy, PartialEq, PartialOrd)]
enum Stage {
    Received,
    Authorized,
    Refined,
    ReportBuilt,
    GuaranteeBuilt,
    Distributed,
}

/// When a work package submitted at `submitted_at` reaches `stage`; stages
/// follow the submission 100 ms apart.
fn stage_at(submitted_at: u64, stage: Stage) -> u64 {
    submitted_at + (stage as u64 + 1) * STAGE_MICROS
}

/// Sends what a guarantor on `core` reports for one work package: its
/// submission at `submitted_at`, then every pipeline stage up to `last`.
/// Returns the submission's event id, which later events about the work
/// package refer to.
async fn send_work_package(
    node: &mut TestNode,
    submitted_at: u64,
    core: u16,
    hash: [u8; 32],
    last: Stage,
) -> u64 {
    let stage_millis = [STAGE_MICROS / MICROS_PER_MILLI; 6];
    send_paced_work_package(node, submitted_at, core, hash, last, stage_millis).await
}

/// Like `send_work_package`, but each stage, from reception to distribution,
/// follows the previous one after its entry in `stage_millis`.
async fn send_paced_work_package(
    node: &mut TestNode,
    submitted_at: u64,
    core: u16,
    hash: [u8; 32],
    last: Stage,
    stage_millis: [u64; 6],
) -> u64 {
    let submission_id =
        send_events(node, &[common::wp_submission_event(submitted_at, BUILDER)]).await[0];
    let at = |stage: Stage| submitted_at + millis(stage_millis[..=stage as usize].iter().sum());
    let built_at = at(Stage::GuaranteeBuilt);
    let pipeline = [
        (
            Stage::Received,
            common::wp_received_event_with_hash(at(Stage::Received), submission_id, core, hash),
        ),
        (
            Stage::Authorized,
            common::authorized_event(at(Stage::Authorized), submission_id),
        ),
        (
            Stage::Refined,
            common::refined_event(at(Stage::Refined), submission_id),
        ),
        (
            Stage::ReportBuilt,
            common::work_report_built_event_with_hash(
                at(Stage::ReportBuilt),
                submission_id,
                report_hash(hash),
            ),
        ),
        (
            Stage::GuaranteeBuilt,
            common::guarantee_built_event_with_hash(
                built_at,
                submission_id,
                report_hash(hash),
                slot_at(built_at),
            ),
        ),
        (
            Stage::Distributed,
            common::guarantees_distributed_event(at(Stage::Distributed), submission_id),
        ),
    ];
    let events: Vec<Event> = pipeline
        .into_iter()
        .filter(|(stage, _)| *stage <= last)
        .map(|(_, event)| event)
        .collect();
    send_events(node, &events).await;
    submission_id
}

/// `node`, a guarantor on `core` during the rotation starting at `rotation`,
/// receives one work package per hash id, a slot apart. Returns their
/// submission event ids.
async fn receive_work_packages(
    node: &mut TestNode,
    rotation: u64,
    core: u16,
    hash_ids: &[u8],
) -> Vec<u64> {
    let mut submission_ids = Vec::new();
    for (slot, id) in (0..).zip(hash_ids) {
        let submitted_at = rotation + slot * SLOT_MICROS;
        submission_ids
            .push(send_work_package(node, submitted_at, core, wp_hash(*id), Stage::Received).await);
    }
    submission_ids
}

/// `node` receives, at `received_at`, the guarantee that node `guarantor`
/// built at `built_at` for the work package with hash `wp_hash`.
async fn receive_guarantee(
    node: &mut TestNode,
    guarantor: u8,
    received_at: u64,
    built_at: u64,
    wp_hash: [u8; 32],
) {
    let receiving_started_at = received_at - 10 * MICROS_PER_MILLI;
    let receiving_id = send_events(
        node,
        &[common::receiving_guarantee_event(
            receiving_started_at,
            [guarantor; 32],
        )],
    )
    .await[0];
    send_events(
        node,
        &[common::guarantee_received_event_with_id(
            received_at,
            receiving_id,
            slot_at(built_at),
            report_hash(wp_hash),
        )],
    )
    .await;
}

/// `node` guarantees a work package with work items for services 10 and 20,
/// then authors a block two slots later that accumulates it: 50_000 gas for
/// service 10 and 30_000 for service 20.
async fn send_accumulated_work_package(node: &mut TestNode, submitted_at: u64) {
    send_work_package(node, submitted_at, 3, wp_hash(1), Stage::Distributed).await;
    let slot = slot_at(submitted_at) + 2;
    let authoring_at = u64::from(slot) * SLOT_MICROS;
    let authoring_id = send_events(node, &[common::authoring_event(authoring_at, slot)]).await[0];
    send_events(
        node,
        &[
            common::authored_event_with_hash(
                authoring_at + 400 * MICROS_PER_MILLI,
                authoring_id,
                common::block_hash(slot),
            ),
            common::block_executed_event(
                authoring_at + 600 * MICROS_PER_MILLI,
                authoring_id,
                &[(10, 50_000), (20, 30_000)],
            ),
        ],
    )
    .await;
}

/// Guarantors 1 (core 3) and 2 (core 5) build guarantees in the same slot;
/// validators 3 and 4 receive both. Returns the connected nodes.
async fn send_guarantees_in_one_slot(port: u16, telemetry: &Arc<TelemetryServer>) -> Vec<TestNode> {
    let submitted_at = rotation_start(1);
    let built_at = stage_at(submitted_at, Stage::GuaranteeBuilt);
    let mut nodes = Vec::new();
    for (guarantor_id, core) in [(1, 3), (2, 5)] {
        let mut guarantor = connect_test_node(port, guarantor_id, telemetry).await;
        let hash = wp_hash(guarantor_id);
        send_work_package(
            &mut guarantor,
            submitted_at,
            core,
            hash,
            Stage::GuaranteeBuilt,
        )
        .await;
        nodes.push(guarantor);
    }
    for (validator_id, delays_millis) in [(3, [100, 150]), (4, [200, 250])] {
        let mut validator = connect_test_node(port, validator_id, telemetry).await;
        for (guarantor_id, delay_millis) in [1, 2].into_iter().zip(delays_millis) {
            let received_at = built_at + delay_millis * MICROS_PER_MILLI;
            let hash = wp_hash(guarantor_id);
            receive_guarantee(&mut validator, guarantor_id, received_at, built_at, hash).await;
        }
        nodes.push(validator);
    }
    nodes
}

/// Guarantor 1 builds two guarantees on core 5 three rotations ago and one on
/// core 3 in the last rotation; validator 2 receives each 100 ms after it was
/// built. Returns the connected nodes.
async fn send_guarantees_on_two_cores(
    port: u16,
    telemetry: &Arc<TelemetryServer>,
) -> Vec<TestNode> {
    let mut guarantor = connect_test_node(port, 1, telemetry).await;
    let mut validator = connect_test_node(port, 2, telemetry).await;
    let core_5_rotation = rotation_start(3);
    let core_3_rotation = rotation_start(1);
    for (submitted_at, core, id) in [
        (core_5_rotation, 5, 1),
        (core_5_rotation + SLOT_MICROS, 5, 2),
        (core_3_rotation, 3, 3),
    ] {
        let hash = wp_hash(id);
        send_work_package(
            &mut guarantor,
            submitted_at,
            core,
            hash,
            Stage::GuaranteeBuilt,
        )
        .await;
        let built_at = stage_at(submitted_at, Stage::GuaranteeBuilt);
        receive_guarantee(&mut validator, 1, built_at + STAGE_MICROS, built_at, hash).await;
    }
    vec![guarantor, validator]
}

/// Guarantor 1 on core 3 takes work package 1 through distribution and sees
/// work package 2, submitted a slot later, fail before authorization;
/// guarantor 2 on core 5 refines work package 3. Returns the nodes and when
/// work packages 1 and 3 were submitted.
async fn send_work_packages_on_two_cores(
    port: u16,
    telemetry: &Arc<TelemetryServer>,
) -> (Vec<TestNode>, u64) {
    let submitted_at = rotation_start(1);
    let mut guarantor_3 = connect_test_node(port, 1, telemetry).await;
    let mut guarantor_5 = connect_test_node(port, 2, telemetry).await;
    send_work_package(
        &mut guarantor_3,
        submitted_at,
        3,
        wp_hash(1),
        Stage::Distributed,
    )
    .await;
    let failing_at = submitted_at + SLOT_MICROS;
    let submission_id =
        send_work_package(&mut guarantor_3, failing_at, 3, wp_hash(2), Stage::Received).await;
    send_events(
        &mut guarantor_3,
        &[common::wp_failed_event_with_reason(
            stage_at(failing_at, Stage::Authorized),
            submission_id,
            "authorization failed",
        )],
    )
    .await;
    send_work_package(
        &mut guarantor_5,
        submitted_at,
        5,
        wp_hash(3),
        Stage::Refined,
    )
    .await;
    (vec![guarantor_3, guarantor_5], submitted_at)
}

/// The `recent_work_packages` row of a work package submitted at
/// `submitted_at` whose only guarantor reported every stage up to `last`.
fn wp_timeline(hash_id: u8, submitted_at: u64, last: Stage) -> Value {
    let at = |stage: Stage| {
        if stage <= last {
            json_time(stage_at(submitted_at, stage))
        } else {
            Value::Null
        }
    };
    json!({
        "wp_hash": hex::encode(wp_hash(hash_id)),
        "first_seen": at(Stage::Received),
        "last_updated": at(last),
        "stage": last as u8,
        "received_by": 1,
        "guaranteed_by": u8::from(last >= Stage::GuaranteeBuilt),
        "service_ids": ["0x0000000a", "0x00000014"],
        "received_at": at(Stage::Received),
        "authorized_at": at(Stage::Authorized),
        "refined_at": at(Stage::Refined),
        "report_built_at": at(Stage::ReportBuilt),
        "guarantee_built_at": at(Stage::GuaranteeBuilt),
        "distributed_at": at(Stage::Distributed),
        "failed_at": null,
    })
}

// ─────────────────────────────────────────────────────────────────────────────
// Group 1: Smoke tests — all 12 endpoints return 200 on empty DB
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_all_endpoints_empty_200() {
    let (server, _telemetry, _port, _store) = setup_test_api().await;

    let paths = [
        format!(
            "/api/grafana/timeseries?{}&interval=1m",
            time_range_params()
        ),
        format!("/api/grafana/stats?{}", time_range_params()),
        format!("/api/grafana/cores?{}", time_range_params()),
        format!("/api/grafana/blocks/convergence?{}", time_range_params()),
        format!("/api/grafana/blocks/contents?{}", time_range_params()),
        format!("/api/grafana/services?{}", time_range_params()),
        format!(
            "/api/grafana/services/timeseries?{}&interval=1m",
            time_range_params()
        ),
        "/api/grafana/nodes".to_string(),
        format!("/api/grafana/node-stats?{}", time_range_params()),
        format!("/api/grafana/node-stats-aggregate?{}", time_range_params()),
        "/api/grafana/db-stats".to_string(),
        format!("/api/grafana/bottlenecks?{}", time_range_params()),
        format!("/api/grafana/wp-funnel?{}", time_range_params()),
        format!("/api/grafana/guarantee-convergence?{}", time_range_params()),
        format!(
            "/api/grafana/guarantee-convergence/detail?{}",
            time_range_params()
        ),
        format!("/api/grafana/assurance-convergence?{}", time_range_params()),
        format!(
            "/api/grafana/assurance-convergence/senders?{}",
            time_range_params()
        ),
        format!("/api/grafana/da-stats?{}", time_range_params()),
        format!(
            "/api/grafana/shard-latency?{}&interval=1m",
            time_range_params()
        ),
        format!(
            "/api/grafana/wp-funnel-timeseries?{}&interval=1m",
            time_range_params()
        ),
        format!(
            "/api/grafana/bottlenecks-timeseries?{}&interval=1m",
            time_range_params()
        ),
        format!("/api/grafana/events?{}&event_types=92", time_range_params()),
        format!(
            "/api/grafana/bundle-latency?{}&interval=1m",
            time_range_params()
        ),
        format!(
            "/api/grafana/segment-latency?{}&interval=1m",
            time_range_params()
        ),
        format!(
            "/api/grafana/preimage-latency?{}&interval=1m",
            time_range_params()
        ),
    ];

    for path in &paths {
        let response = server.get(path).await;
        assert_eq!(
            response.status_code(),
            StatusCode::OK,
            "Failed for path: {}",
            path
        );
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Group 2: Timeseries validation
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_timeseries_invalid_interval() {
    let (server, _telemetry, _port, _store) = setup_test_api().await;

    let path = format!(
        "/api/grafana/timeseries?{}&interval=99x",
        time_range_params()
    );
    let response = server.get(&path).await;
    // snap_interval converts unparseable intervals to "1m" — no 400 error
    assert_eq!(response.status_code(), StatusCode::OK);
}

#[tokio::test]
async fn test_grafana_timeseries_invalid_group_by() {
    let (server, _telemetry, _port, _store) = setup_test_api().await;

    let path = format!(
        "/api/grafana/timeseries?{}&interval=1m&group_by=invalid",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::BAD_REQUEST);
}

// ─────────────────────────────────────────────────────────────────────────────
// Group 3: Timeseries with data
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_timeseries_with_events() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    // Inject 5 WPReceived + 3 BestBlockChanged events
    let mut events: Vec<Event> = Vec::new();
    for i in 0..5u64 {
        events.push(common::wp_received_event(ts + i * 1000, 1000 + i, 3));
    }
    for i in 0..3u32 {
        events.push(common::best_block_event(ts + (i as u64) * 1000, 100 + i));
    }

    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/timeseries?{}&interval=1m",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("timeseries should return an array");

    // Verify structure: each entry has ts, event_type, event_type_name, count
    for entry in arr {
        assert!(entry.get("ts").is_some(), "entry missing ts");
        assert!(
            entry.get("event_type").is_some(),
            "entry missing event_type"
        );
        assert!(
            entry.get("event_type_name").is_some(),
            "entry missing event_type_name"
        );
        assert!(entry.get("count").is_some(), "entry missing count");
    }

    // Sum up counts per event type and verify names
    let wp_count: i64 = arr
        .iter()
        .filter(|e| e["event_type"].as_i64() == Some(94))
        .map(|e| e["count"].as_i64().unwrap_or(0))
        .sum();
    let bb_count: i64 = arr
        .iter()
        .filter(|e| e["event_type"].as_i64() == Some(11))
        .map(|e| e["count"].as_i64().unwrap_or(0))
        .sum();

    assert_eq!(wp_count, 5, "expected 5 WPReceived events");
    assert_eq!(bb_count, 3, "expected 3 BestBlockChanged events");

    // Verify event_type_name mappings
    for entry in arr {
        match entry["event_type"].as_i64() {
            Some(94) => assert_eq!(
                entry["event_type_name"].as_str(),
                Some("WorkPackageReceived")
            ),
            Some(11) => assert_eq!(entry["event_type_name"].as_str(), Some("BestBlockChanged")),
            _ => {}
        }
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Group 4: Nodes
// ─────────────────────────────────────────────────────────────────────────────

type WallClock = std::ops::RangeInclusive<chrono::DateTime<chrono::Utc>>;

#[track_caller]
fn assert_within(time: &Value, range: &WallClock) {
    let parsed: chrono::DateTime<chrono::Utc> = serde_json::from_value(time.clone()).unwrap();
    assert!(range.contains(&parsed), "{time} outside {range:?}");
}

/// The `/nodes` row of test node `node_id`, without the fields that depend on
/// the wall clock or the client's port.
fn node_row(node_id: u8, is_connected: bool, total_event_count: i64) -> Value {
    let mut info = common::test_node_info([node_id; 32]);
    info.implementation_name = BoundedString::new(&format!("test-node-{node_id}")).unwrap();
    json!({
        "node_id": common::node_id_hex(node_id),
        "peer_id": common::node_id_hex(node_id),
        "implementation_name": format!("test-node-{node_id}"),
        "implementation_version": "1.0.0",
        "node_info": serde_json::to_value(&info).unwrap(),
        "disconnected_at": null,
        "is_connected": is_connected,
        "total_event_count": total_event_count,
    })
}

/// `/nodes` rows without the session start, last sighting and client address,
/// after checking the times lie within `session` and the address is local.
#[track_caller]
fn without_session_fields(rows: &Value, session: &WallClock) -> Vec<Value> {
    rows.as_array()
        .unwrap()
        .iter()
        .map(|row| {
            let mut row = row.clone();
            let fields = row.as_object_mut().unwrap();
            assert_within(&fields.remove("connected_at").unwrap(), session);
            assert_within(&fields.remove("last_seen_at").unwrap(), session);
            let address = fields.remove("address").unwrap();
            assert!(
                address.as_str().unwrap().starts_with("127.0.0.1:"),
                "{address}"
            );
            row
        })
        .collect()
}

/// Every node that reports is listed with its handshake details and the
/// number of events it sent.
#[tokio::test]
async fn test_grafana_nodes_with_connections() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let test_start = chrono::Utc::now();
    let mut node_1 = connect_test_node(port, 1, &telemetry).await;
    let mut node_2 = connect_test_node(port, 2, &telemetry).await;
    let reported_at = rotation_start(1);
    let reports = [0, 2, 4].map(|second| common::status_event(reported_at + second * 1_000_000));
    send_events(&mut node_1, &reports).await;
    send_events(&mut node_2, &reports[..1]).await;
    common::flush_all(&telemetry).await;

    let nodes = get_json(&server, "/api/grafana/nodes").await;
    let mut rows = without_session_fields(&nodes, &(test_start..=chrono::Utc::now()));
    rows.sort_by_key(|row| row["node_id"].to_string());
    assert_eq!(rows, [node_row(1, true, 3), node_row(2, true, 1)]);
}

/// Node 2 reports twice and disconnects while node 1 stays connected. Returns
/// node 1, when the scenario started and when node 2 disconnected.
async fn disconnect_node_2(
    port: u16,
    telemetry: &Arc<TelemetryServer>,
) -> (
    TestNode,
    chrono::DateTime<chrono::Utc>,
    chrono::DateTime<chrono::Utc>,
) {
    let started_at = chrono::Utc::now();
    let mut node_2 = connect_test_node(port, 2, telemetry).await;
    let reported_at = rotation_start(1);
    let reports = [0, 2].map(|second| common::status_event(reported_at + second * 1_000_000));
    send_events(&mut node_2, &reports).await;
    let node_1 = connect_test_node(port, 1, telemetry).await;
    common::flush_all(telemetry).await;

    let dropped_at = chrono::Utc::now();
    drop(node_2);
    common::wait_for_connections(telemetry, 1).await;
    common::flush_all(telemetry).await;
    (node_1, started_at, dropped_at)
}

/// A node that stops reporting stays listed after the nodes still reporting,
/// marked disconnected with the time its session ended.
#[tokio::test]
async fn test_grafana_node_disconnect() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let (_node_1, started_at, dropped_at) = disconnect_node_2(port, &telemetry).await;

    let nodes = get_json(&server, "/api/grafana/nodes").await;
    let now = chrono::Utc::now();
    let mut rows = without_session_fields(&nodes, &(started_at..=now));
    let disconnected_at = rows[1]["disconnected_at"].clone();
    assert_within(&disconnected_at, &(dropped_at..=now));
    let mut expected_node_2 = with_fields(
        node_row(2, false, 2),
        json!({ "disconnected_at": disconnected_at }),
    );
    for row in [&mut rows[1], &mut expected_node_2] {
        row.as_object_mut().unwrap().remove("total_event_count");
    }
    assert_eq!(rows, [node_row(1, true, 0), expected_node_2]);
}

/// A disconnected node keeps the count of the events it sent.
#[tokio::test]
#[ignore = "bug: nodes counts a disconnected node's events twice: 4 instead of 2"]
async fn test_grafana_node_disconnect_keeps_event_count() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _scenario = disconnect_node_2(port, &telemetry).await;

    let nodes = get_json(&server, "/api/grafana/nodes").await;
    assert_eq!(nodes[1]["node_id"], common::node_id_hex(2));
    assert_eq!(nodes[1]["total_event_count"], 2);
}

// ─────────────────────────────────────────────────────────────────────────────
// Group 5: Node stats
// ─────────────────────────────────────────────────────────────────────────────

/// A Status(10) report. The node holds `shards` shards of 500 bytes and one
/// 1 KiB preimage per 50 shards; `guarantees` lists, per core with any, how
/// many guarantees its pool holds.
fn status_report(
    at: u64,
    peers: u32,
    validator_peers: u32,
    sync_peers: u32,
    shards: u32,
    guarantees: &[(usize, u8)],
) -> Event {
    let mut num_guarantees = vec![0; common::TEST_CORE_COUNT];
    for &(core, count) in guarantees {
        num_guarantees[core] = count;
    }
    Event::Status {
        timestamp: at,
        num_peers: peers,
        num_val_peers: validator_peers,
        num_sync_peers: sync_peers,
        num_guarantees,
        num_shards: shards,
        shards_size: u64::from(shards) * 500,
        num_preimages: shards / 50,
        preimages_size: shards / 50 * 1024,
    }
}

/// Node 1 reports twice, two seconds apart, its peers and holdings growing and
/// its guarantee pool draining; node 2 reports once in between, holding one
/// guarantee for every core. All three reports fall in the minute starting at
/// the returned time.
async fn send_status_reports(port: u16, telemetry: &Arc<TelemetryServer>) -> (Vec<TestNode>, u64) {
    let minute_start = rotation_start(1);
    let reported_at = minute_start + millis(1000);
    let mut node_1 = connect_test_node(port, 1, telemetry).await;
    let mut node_2 = connect_test_node(port, 2, telemetry).await;
    let every_core: Vec<(usize, u8)> = (0..common::TEST_CORE_COUNT).map(|core| (core, 1)).collect();
    send_events(
        &mut node_1,
        &[status_report(reported_at, 10, 8, 2, 100, &[(3, 2), (5, 4)])],
    )
    .await;
    send_events(
        &mut node_2,
        &[status_report(
            reported_at + millis(1500),
            30,
            24,
            7,
            250,
            &every_core,
        )],
    )
    .await;
    send_events(
        &mut node_1,
        &[status_report(
            reported_at + millis(2000),
            14,
            12,
            4,
            200,
            &[(3, 1)],
        )],
    )
    .await;
    (vec![node_1, node_2], minute_start)
}

/// Each Status(10) report is one row, in time order, with the guarantee pool
/// summarised over the cores; a node filter keeps only that node's reports.
#[tokio::test]
async fn test_grafana_node_stats_from_status_events() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let (_nodes, minute_start) = send_status_reports(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let reported_at = minute_start + millis(1000);
    let node_1_first = json!({
        "timestamp": json_time(reported_at),
        "node_id": common::node_id_hex(1),
        "num_peers": 10,
        "num_val_peers": 8,
        "num_sync_peers": 2,
        "num_shards": 100,
        "shards_size": 50_000,
        "num_preimages": 2,
        "preimages_size": 2048,
        "min_guarantees": 0,
        "max_guarantees": 4,
        "avg_guarantees": 0.375,
        "zero_guarantee_cores": 14,
    });
    let node_2 = json!({
        "timestamp": json_time(reported_at + millis(1500)),
        "node_id": common::node_id_hex(2),
        "num_peers": 30,
        "num_val_peers": 24,
        "num_sync_peers": 7,
        "num_shards": 250,
        "shards_size": 125_000,
        "num_preimages": 5,
        "preimages_size": 5120,
        "min_guarantees": 1,
        "max_guarantees": 1,
        "avg_guarantees": 1.0,
        "zero_guarantee_cores": 0,
    });
    let node_1_second = json!({
        "timestamp": json_time(reported_at + millis(2000)),
        "node_id": common::node_id_hex(1),
        "num_peers": 14,
        "num_val_peers": 12,
        "num_sync_peers": 4,
        "num_shards": 200,
        "shards_size": 100_000,
        "num_preimages": 4,
        "preimages_size": 4096,
        "min_guarantees": 0,
        "max_guarantees": 1,
        "avg_guarantees": 0.0625,
        "zero_guarantee_cores": 15,
    });
    let path = format!("/api/grafana/node-stats?{}", time_range_params());
    assert_eq!(
        get_json(&server, &path).await,
        json!([node_1_first, node_2, node_1_second])
    );
    let path = format!("/api/grafana/node-stats?{}", node_filter(2));
    assert_eq!(get_json(&server, &path).await, json!([node_2]));
}

/// Per node, a minute condenses its reports: rounded means, extremes and the
/// report count. Network-wide, the means are means of the node means (21 peers,
/// not the 18 of all three reports), the extremes span all nodes, and the
/// report counts add up. A `{a,b}` node list keeps one row per node.
#[tokio::test]
async fn test_grafana_node_stats_aggregate_and_filter() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let (_nodes, minute_start) = send_status_reports(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let minute = json_time(minute_start);
    let node_1 = json!({
        "bucket": minute,
        "node_id": common::node_id_hex(1),
        "avg_peers": 12, "min_peers": 10, "max_peers": 14,
        "avg_val_peers": 10, "min_val_peers": 8, "max_val_peers": 12,
        "avg_sync_peers": 3, "min_sync_peers": 2, "max_sync_peers": 4,
        "avg_shards": 150, "min_shards": 100, "max_shards": 200,
        "avg_shards_size": 75_000, "max_shards_size": 100_000,
        "avg_preimages": 3, "max_preimages": 4,
        "avg_preimages_size": 3072, "max_preimages_size": 4096,
        "avg_guarantees": 0.21875, "min_guarantees": 0, "max_guarantees": 4,
        "max_zero_guarantee_cores": 15,
        "status_count": 2,
    });
    let node_2 = json!({
        "bucket": minute,
        "node_id": common::node_id_hex(2),
        "avg_peers": 30, "min_peers": 30, "max_peers": 30,
        "avg_val_peers": 24, "min_val_peers": 24, "max_val_peers": 24,
        "avg_sync_peers": 7, "min_sync_peers": 7, "max_sync_peers": 7,
        "avg_shards": 250, "min_shards": 250, "max_shards": 250,
        "avg_shards_size": 125_000, "max_shards_size": 125_000,
        "avg_preimages": 5, "max_preimages": 5,
        "avg_preimages_size": 5120, "max_preimages_size": 5120,
        "avg_guarantees": 1.0, "min_guarantees": 1, "max_guarantees": 1,
        "max_zero_guarantee_cores": 0,
        "status_count": 1,
    });
    let network = json!({
        "bucket": minute,
        "avg_peers": 21, "min_peers": 10, "max_peers": 30,
        "avg_val_peers": 17, "min_val_peers": 8, "max_val_peers": 24,
        "avg_sync_peers": 5, "min_sync_peers": 2, "max_sync_peers": 7,
        "avg_shards": 200, "min_shards": 100, "max_shards": 250,
        "avg_shards_size": 100_000, "max_shards_size": 125_000,
        "avg_preimages": 4, "max_preimages": 5,
        "avg_preimages_size": 4096, "max_preimages_size": 5120,
        "avg_guarantees": 0.609375, "min_guarantees": 0, "max_guarantees": 4,
        "max_zero_guarantee_cores": 15,
        "status_count": 3,
    });

    let path = format!("/api/grafana/node-stats-aggregate?{}", time_range_params());
    assert_eq!(get_json(&server, &path).await, json!([network]));
    let path = format!("/api/grafana/node-stats-aggregate?{}", node_filter(1));
    assert_eq!(get_json(&server, &path).await, json!([node_1]));
    let path = format!(
        "/api/grafana/node-stats-aggregate?{}&node={{{},{}}}",
        time_range_params(),
        common::node_id_hex(1),
        common::node_id_hex(2)
    );
    assert_eq!(get_json(&server, &path).await, json!([node_1, node_2]));
}

// ─────────────────────────────────────────────────────────────────────────────
// Group 6: Blocks contents (from Authored events)
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_blocks_contents_from_authored() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    // Authoring is the first event → event_id = 0.
    // Authored references authoring_id = 0 so the enricher propagates the slot.
    let events = vec![
        common::authoring_event(ts, 200),     // event_id = 0, slot = 200
        common::authored_event(ts + 1000, 0), // authoring_id = 0 → inherits slot 200
    ];
    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/blocks/contents?{}", time_range_params());
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json
        .as_array()
        .expect("blocks/contents should return an array");

    assert!(
        !arr.is_empty(),
        "blocks/contents should return rows after Authoring→Authored"
    );

    let row = &arr[0];
    assert_eq!(row["slot"].as_i64(), Some(200), "slot should be 200");
    assert_eq!(
        row["num_guarantees"].as_i64(),
        Some(3),
        "num_guarantees should be 3"
    );
    assert_eq!(
        row["num_assurances"].as_i64(),
        Some(2),
        "num_assurances should be 2"
    );
    assert_eq!(
        row["num_preimages"].as_i64(),
        Some(1),
        "num_preimages should be 1"
    );
    assert_eq!(
        row["num_tickets"].as_i64(),
        Some(2),
        "num_tickets should be 2"
    );
    assert_eq!(
        row["num_disputes"].as_i64(),
        Some(0),
        "num_disputes should be 0"
    );
    assert_eq!(
        row["extrinsic_size"].as_i64(),
        Some(2048),
        "extrinsic_size should be 2048"
    );
}

/// A node filter lists only the blocks that node authored; blocks carry no
/// core, and the event type is fixed to Authored(42).
#[tokio::test]
#[ignore = "bug: blocks/contents ignores node, core and event_type"]
async fn test_grafana_blocks_contents_filters() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut nodes = vec![
        connect_test_node(port, 1, &telemetry).await,
        connect_test_node(port, 2, &telemetry).await,
    ];
    let slot = slot_at(rotation_start(1));
    send_block(&mut nodes, 1, slot).await;
    send_block(&mut nodes, 2, slot + 1).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/blocks/contents?{}", node_filter(2));
    assert_eq!(
        get_json(&server, &path).await,
        json!([{
            "slot": slot + 1,
            "timestamp": json_time(slot_start(slot + 1) + millis(400)),
            "node_id": common::node_id_hex(2),
            "num_guarantees": 3,
            "num_assurances": 2,
            "num_preimages": 1,
            "num_tickets": 2,
            "num_disputes": 0,
            "extrinsic_size": 2048,
        }])
    );
    assert_rejects_params(
        &server,
        "/api/grafana/blocks/contents",
        &["core=3", "event_type=42"],
    )
    .await;
}

// ─────────────────────────────────────────────────────────────────────────────
// Group 7: WP Funnel
// ─────────────────────────────────────────────────────────────────────────────

/// A work package that went through every guarantor stage counts once in each
/// stage of the funnel and not as failed.
#[tokio::test]
async fn test_grafana_wp_funnel_with_full_pipeline() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut node = connect_test_node(port, 1, &telemetry).await;
    send_work_package(
        &mut node,
        rotation_start(1),
        3,
        wp_hash(1),
        Stage::Distributed,
    )
    .await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/wp-funnel?{}", time_range_params());
    assert_eq!(
        get_json(&server, &path).await,
        json!({
            "total": 1,
            "received": 1,
            "authorized": 1,
            "refined": 1,
            "report_built": 1,
            "guarantee_built": 1,
            "distributed": 1,
            "failed": 0,
        })
    );
}

/// The funnel can be narrowed to the work packages one node received or one
/// core worked on; its stages are fixed, so an event type filter is refused.
#[tokio::test]
#[ignore = "bug: wp-funnel ignores node, core and event_type"]
async fn test_grafana_wp_funnel_filters() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = send_work_packages_on_two_cores(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/wp-funnel?{}", node_filter(2));
    assert_eq!(
        get_json(&server, &path).await,
        json!({
            "total": 1,
            "received": 1,
            "authorized": 1,
            "refined": 1,
            "report_built": 0,
            "guarantee_built": 0,
            "distributed": 0,
            "failed": 0,
        })
    );
    let path = format!("/api/grafana/wp-funnel?{}&core=3", time_range_params());
    assert_eq!(
        get_json(&server, &path).await,
        json!({
            "total": 2,
            "received": 2,
            "authorized": 1,
            "refined": 1,
            "report_built": 1,
            "guarantee_built": 1,
            "distributed": 1,
            "failed": 1,
        })
    );
    assert_rejects_params(&server, "/api/grafana/wp-funnel", &["event_type=94"]).await;
}

// ─────────────────────────────────────────────────────────────────────────────
// Group 8: Bottlenecks
// ─────────────────────────────────────────────────────────────────────────────

/// With every stage taking 100 ms, each stage's median is 100 ms and the
/// whole pipeline, reception to distribution, takes 500 ms.
#[tokio::test]
async fn test_grafana_bottlenecks_with_pipeline() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut node = connect_test_node(port, 1, &telemetry).await;
    send_work_package(
        &mut node,
        rotation_start(1),
        5,
        wp_hash(1),
        Stage::Distributed,
    )
    .await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/bottlenecks?{}", time_range_params());
    let json = get_json(&server, &path).await;
    assert_eq!(json.as_array().unwrap().len(), 1);
    let entry = &json[0];
    assert_eq!(entry["total_wps"], 1);
    assert_eq!(entry["failed_wps"], 0);
    assert_eq!(entry["failure_rate"], 0.0);
    let stage_timing = &entry["stage_timing"];
    for stage in ["authorize", "refine", "report", "guarantee", "distribute"] {
        assert_approx(&stage_timing[stage]["p50_ms"], 100.0);
    }
    assert_approx(&stage_timing["pipeline_total"]["p50_ms"], 500.0);
}

/// The core filter keeps only that core's work packages. On core 3 the failed
/// work package counts its time up to the failure (100 ms) next to the
/// distributed one's 500 ms; on core 5 the work package still being refined
/// has no later stages and counts its time so far.
#[tokio::test]
async fn test_grafana_bottlenecks_core_filter() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = send_work_packages_on_two_cores(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let percentiles =
        |p50_ms: Option<f64>, p95_ms: Option<f64>| json!({ "p50_ms": p50_ms, "p95_ms": p95_ms });
    let stage = percentiles(Some(100.0), Some(100.0));
    let not_reached = percentiles(None, None);
    let path = format!("/api/grafana/bottlenecks?{}&core=3", time_range_params());
    assert_eq!(
        get_json(&server, &path).await,
        json!([{
            "stage_timing": {
                "authorize": stage,
                "refine": stage,
                "report": stage,
                "guarantee": stage,
                "distribute": stage,
                "pipeline_total": percentiles(Some(300.0), Some(480.0)),
            },
            "failure_rate": 0.5,
            "total_wps": 2,
            "failed_wps": 1,
            "avg_pipeline_ms": 300.0,
        }])
    );
    let path = format!("/api/grafana/bottlenecks?{}&core=5", time_range_params());
    assert_eq!(
        get_json(&server, &path).await,
        json!([{
            "stage_timing": {
                "authorize": stage,
                "refine": stage,
                "report": not_reached,
                "guarantee": not_reached,
                "distribute": not_reached,
                "pipeline_total": percentiles(Some(200.0), Some(200.0)),
            },
            "failure_rate": 0.0,
            "total_wps": 1,
            "failed_wps": 0,
            "avg_pipeline_ms": 200.0,
        }])
    );
}

/// A node filter keeps the work packages that node received: guarantor 2's
/// one, still being refined. The stages are fixed, so an event type is refused.
#[tokio::test]
#[ignore = "bug: bottlenecks ignores node and event_type"]
async fn test_grafana_bottlenecks_filters() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = send_work_packages_on_two_cores(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let percentiles =
        |p50_ms: Option<f64>, p95_ms: Option<f64>| json!({ "p50_ms": p50_ms, "p95_ms": p95_ms });
    let stage = percentiles(Some(100.0), Some(100.0));
    let not_reached = percentiles(None, None);
    let path = format!("/api/grafana/bottlenecks?{}", node_filter(2));
    assert_eq!(
        get_json(&server, &path).await,
        json!([{
            "stage_timing": {
                "authorize": stage,
                "refine": stage,
                "report": not_reached,
                "guarantee": not_reached,
                "distribute": not_reached,
                "pipeline_total": percentiles(Some(200.0), Some(200.0)),
            },
            "failure_rate": 0.0,
            "total_wps": 1,
            "failed_wps": 0,
            "avg_pipeline_ms": 200.0,
        }])
    );
    assert_rejects_params(&server, "/api/grafana/bottlenecks", &["event_type=94"]).await;
}

// ─────────────────────────────────────────────────────────────────────────────
// Group 9: DB stats
// ─────────────────────────────────────────────────────────────────────────────

/// The collector's exact counts follow from what was tracked: 4 nodes, the 2
/// work packages and their 2 guarantees in 1 slot, and the block's Authoring,
/// Authored and Importing convergence rows. The large tables only have estimates, and
/// nothing is old enough to be compressed.
#[tokio::test]
async fn test_grafana_db_stats_structure() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut nodes = send_guarantees_in_one_slot(port, &telemetry).await;
    send_block(&mut nodes, 1, slot_at(rotation_start(1)) + 1).await;
    common::flush_all(&telemetry).await;

    let json = get_json(&server, "/api/grafana/db-stats").await;
    let table_names: Vec<&str> = json["tables"]
        .as_array()
        .unwrap()
        .iter()
        .map(|table| table["table_name"].as_str().unwrap())
        .collect();
    assert_eq!(
        table_names,
        [
            "ingested_raw_events",
            "node_stats",
            "event_services",
            "da_node_stats",
            "shard_latency_hist",
            "assurance_convergence_senders",
            "guarantee_convergence",
            "guarantee_convergence_slots",
            "assurance_convergence",
        ]
    );
    let exact_counts: BTreeMap<&str, i64> = json["row_counts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["table_name"].as_str().unwrap(),
                row["row_count"].as_i64().unwrap(),
            )
        })
        .filter(|(table, _)| {
            [
                "wp_tracking",
                "slot_convergence",
                "nodes",
                "guarantee_convergence",
                "guarantee_convergence_slots",
                "assurance_convergence",
            ]
            .contains(table)
        })
        .collect();
    assert_eq!(
        exact_counts,
        BTreeMap::from([
            ("assurance_convergence", 0),
            ("guarantee_convergence", 2),
            ("guarantee_convergence_slots", 1),
            ("nodes", 4),
            ("slot_convergence", 3),
            ("wp_tracking", 2),
        ])
    );
    let uncompressed = |table: &str| {
        json!({
            "table_name": table,
            "compressed_chunks": 0,
            "before_compression_bytes": 0,
            "after_compression_bytes": 0,
        })
    };
    assert_eq!(
        json["compression"],
        json!([
            uncompressed("ingested_raw_events"),
            uncompressed("node_stats")
        ])
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Group 10: Stats endpoint
// ─────────────────────────────────────────────────────────────────────────────

/// The headline counters count the range's guarantees, failures and work
/// package receptions; `slot_events` is the busiest minute of authoring (3 by
/// node 2), not the total of 5 blocks.
#[tokio::test]
async fn test_grafana_stats_basic() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let (mut nodes, _submitted_at) = send_work_packages_on_two_cores(port, &telemetry).await;
    let minute_start = slot_at(rotation_start(2));
    for (author, slot) in [
        (1, minute_start - 2),
        (1, minute_start - 1),
        (2, minute_start),
        (2, minute_start + 1),
        (2, minute_start + 2),
    ] {
        send_block(&mut nodes, author, slot).await;
    }
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/stats?{}", time_range_params());
    assert_eq!(
        get_json(&server, &path).await,
        json!({
            "connected_nodes": 2,
            "slot_events": 3,
            "guarantees": 1,
            "failures": 1,
            "wp_events": 3,
        })
    );
}

/// `slot_events` is documented as the most Authored(42) reports in any one
/// minute; three blocks authored by two nodes in one minute make 3.
#[tokio::test]
#[ignore = "bug: stats slot_events is the busiest node's authoring minute, not the network's: 2 instead of 3"]
async fn test_grafana_stats_slot_events_counts_every_author() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut nodes = vec![
        connect_test_node(port, 1, &telemetry).await,
        connect_test_node(port, 2, &telemetry).await,
    ];
    let minute_start = slot_at(rotation_start(1));
    for (author, slot) in [
        (1, minute_start),
        (2, minute_start + 1),
        (1, minute_start + 2),
    ] {
        send_block(&mut nodes, author, slot).await;
    }
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/stats?{}", time_range_params());
    assert_eq!(get_json(&server, &path).await["slot_events"], 3);
}

/// With a node filter the counters cover only that node's events: guarantor 2
/// authored a block and received a work package, but built no guarantee and
/// saw no failure. Each counter has its own event type, so an event type
/// filter is refused; only some counters are per core, so `core` is too.
#[tokio::test]
#[ignore = "bug: stats ignores node, core and event_type"]
async fn test_grafana_stats_filters() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let (mut nodes, submitted_at) = send_work_packages_on_two_cores(port, &telemetry).await;
    send_block(&mut nodes, 2, slot_at(submitted_at) + 2).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/stats?{}", node_filter(2));
    let stats = get_json(&server, &path).await;
    let counters = ["slot_events", "guarantees", "failures", "wp_events"]
        .map(|counter| (counter, stats[counter].clone()));
    assert_eq!(
        Value::from_iter(counters),
        json!({
            "slot_events": 1,
            "guarantees": 0,
            "failures": 0,
            "wp_events": 1,
        })
    );
    assert_rejects_params(&server, "/api/grafana/stats", &["core=3", "event_type=105"]).await;
}

// ─────────────────────────────────────────────────────────────────────────────
// Group 11: Cores
// ─────────────────────────────────────────────────────────────────────────────

/// Each core counts its guarantors' receptions, guarantees and failures, and
/// its last activity is when its newest work package was first seen.
#[tokio::test]
async fn test_grafana_cores_summary() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let (_nodes, submitted_at) = send_work_packages_on_two_cores(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let core_3 = json!({
        "core": 3,
        "work_packages": 2,
        "guarantees": 1,
        "failures": 1,
        "last_activity": json_time(stage_at(submitted_at + SLOT_MICROS, Stage::Received)),
    });
    let core_5 = json!({
        "core": 5,
        "work_packages": 1,
        "guarantees": 0,
        "failures": 0,
        "last_activity": json_time(stage_at(submitted_at, Stage::Received)),
    });
    let path = format!("/api/grafana/cores?{}", time_range_params());
    assert_eq!(get_json(&server, &path).await, json!([core_3, core_5]));
    let path = format!("/api/grafana/cores?{}&core=5", time_range_params());
    assert_eq!(get_json(&server, &path).await, json!([core_5]));
}

/// A node filter counts only that node's work: guarantor 1 worked on core 3
/// alone. Each counter has its own event type, so an event type is refused.
#[tokio::test]
#[ignore = "bug: cores ignores node and event_type"]
async fn test_grafana_cores_summary_filters() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let (_nodes, submitted_at) = send_work_packages_on_two_cores(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/cores?{}", node_filter(1));
    assert_eq!(
        get_json(&server, &path).await,
        json!([{
            "core": 3,
            "work_packages": 2,
            "guarantees": 1,
            "failures": 1,
            "last_activity": json_time(stage_at(submitted_at + SLOT_MICROS, Stage::Received)),
        }])
    );
    assert_rejects_params(&server, "/api/grafana/cores", &["event_type=94"]).await;
}

// ─────────────────────────────────────────────────────────────────────────────
// Scenario A: Services pipeline
// ─────────────────────────────────────────────────────────────────────────────

/// The `/services` row of each service of `send_accumulated_work_package`.
fn accumulated_service(service_id: u32) -> Value {
    match service_id {
        10 => json!({
            "service_id": "0x0000000a",
            "work_packages": 1,
            "refinements": 1,
            "refinement_gas": 500_000,
            "authorizations": 1,
            "authorization_gas": 100_000,
            "executions": 1,
            "execution_gas": 50_000,
        }),
        20 => json!({
            "service_id": "0x00000014",
            "work_packages": 1,
            "refinements": 1,
            "refinement_gas": 200_000,
            "authorizations": 1,
            "authorization_gas": 0,
            "executions": 1,
            "execution_gas": 30_000,
        }),
        _ => unreachable!("send_accumulated_work_package has services 10 and 20 only"),
    }
}

/// Each work item counts its work package, refinement and refine gas for its
/// own service; the work package's authorization gas goes to its first service
/// only; accumulation comes per service from BlockExecuted.
#[tokio::test]
async fn test_grafana_services_pipeline() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut node = connect_test_node(port, 1, &telemetry).await;
    send_accumulated_work_package(&mut node, rotation_start(1)).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/services?{}", time_range_params());
    assert_eq!(
        get_json(&server, &path).await,
        json!([accumulated_service(10), accumulated_service(20)])
    );
}

/// The service filter takes decimal and `0x` hex IDs, plain or in Grafana's
/// `{a,b}` multi-select form; IDs with no activity add no rows.
#[tokio::test]
async fn test_grafana_services_filter() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut node = connect_test_node(port, 1, &telemetry).await;
    send_accumulated_work_package(&mut node, rotation_start(1)).await;
    common::flush_all(&telemetry).await;

    for (filter, expected) in [
        ("10", json!([accumulated_service(10)])),
        ("0x14", json!([accumulated_service(20)])),
        ("{0x0a,99}", json!([accumulated_service(10)])),
        (
            "10,0x14",
            json!([accumulated_service(10), accumulated_service(20)]),
        ),
    ] {
        let path = format!(
            "/api/grafana/services?{}&service={filter}",
            time_range_params()
        );
        assert_eq!(get_json(&server, &path).await, expected, "service={filter}");
    }
}

/// A work package that fails before authorization counts as one work package
/// for each of its services, with no authorization, refinement or execution.
#[tokio::test]
async fn test_grafana_services_wp_failed_before_authorization() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut node = connect_test_node(port, 1, &telemetry).await;
    let submitted_at = rotation_start(1);
    let submission_id =
        send_work_package(&mut node, submitted_at, 3, wp_hash(1), Stage::Received).await;
    send_events(
        &mut node,
        &[common::wp_failed_event(
            stage_at(submitted_at, Stage::Authorized),
            submission_id,
        )],
    )
    .await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/services?{}", time_range_params());
    let only_received = |service_id: &str| {
        json!({
            "service_id": service_id,
            "work_packages": 1,
            "refinements": 0,
            "refinement_gas": 0,
            "authorizations": 0,
            "authorization_gas": 0,
            "executions": 0,
            "execution_gas": 0,
        })
    };
    assert_eq!(
        get_json(&server, &path).await,
        json!([only_received("0x0000000a"), only_received("0x00000014")])
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Scenario B: Timeseries group_by=core
// ─────────────────────────────────────────────────────────────────────────────

/// Grouped by core, each core counts the work packages its guarantors received.
#[tokio::test]
async fn test_grafana_timeseries_group_by_core() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut core_3_guarantor = connect_test_node(port, 1, &telemetry).await;
    let mut core_5_guarantor = connect_test_node(port, 2, &telemetry).await;
    let rotation = rotation_start(1);
    receive_work_packages(&mut core_3_guarantor, rotation, 3, &[1, 2, 3]).await;
    receive_work_packages(&mut core_5_guarantor, rotation, 5, &[4, 5]).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/timeseries?{}&interval=1m&group_by=core",
        time_range_params()
    );
    let json = get_json(&server, &path).await;
    assert_eq!(counts_by(&json, "core"), BTreeMap::from([(3, 3), (5, 2)]));
}

/// A core filter narrows the per-core grouping to that core.
#[tokio::test]
#[ignore = "bug: timeseries core filter ignored when group_by=core"]
async fn test_grafana_timeseries_group_by_core_with_core_filter() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut core_3_guarantor = connect_test_node(port, 1, &telemetry).await;
    let mut core_5_guarantor = connect_test_node(port, 2, &telemetry).await;
    let rotation = rotation_start(1);
    receive_work_packages(&mut core_3_guarantor, rotation, 3, &[1, 2, 3]).await;
    receive_work_packages(&mut core_5_guarantor, rotation, 5, &[4, 5]).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/timeseries?{}&interval=1m&group_by=core&core=3",
        time_range_params()
    );
    let json = get_json(&server, &path).await;
    assert_eq!(counts_by(&json, "core"), BTreeMap::from([(3, 3)]));
}

/// Grouped by node with a core filter, each node counts only its events on that core.
#[tokio::test]
#[ignore = "bug: timeseries group_by=node_id with core filter returns 500"]
async fn test_grafana_timeseries_group_by_node_with_core_filter() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut core_3_guarantor = connect_test_node(port, 1, &telemetry).await;
    let mut core_5_guarantor = connect_test_node(port, 2, &telemetry).await;
    let rotation = rotation_start(1);
    receive_work_packages(&mut core_3_guarantor, rotation, 3, &[1, 2]).await;
    receive_work_packages(&mut core_5_guarantor, rotation, 5, &[3]).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/timeseries?{}&interval=1m&group_by=node_id&core=3",
        time_range_params()
    );
    let json = get_json(&server, &path).await;
    for row in json.as_array().unwrap() {
        assert_eq!(row["node_id"], common::node_id_hex(1));
    }
    assert_eq!(sum_field(&json, "count"), 2);
}

// ─────────────────────────────────────────────────────────────────────────────
// Scenario C: Block convergence multi-node
// ─────────────────────────────────────────────────────────────────────────────

/// Block propagation is measured from the author's Authored: how long the
/// other nodes took to import the block and to make it their best block.
/// Without an event type, every stage of the block is listed, ordered by type.
#[tokio::test]
async fn test_grafana_blocks_convergence_multi_node() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let slot = slot_at(rotation_start(1)) + 1;
    let hash = common::block_hash(slot);
    let authored_at = u64::from(slot) * SLOT_MICROS + millis(900);

    let mut author = connect_test_node(port, 1, &telemetry).await;
    let authoring_id = send_events(
        &mut author,
        &[common::authoring_event(authored_at - millis(800), slot)],
    )
    .await[0];
    send_events(
        &mut author,
        &[
            common::authored_event_with_hash(authored_at, authoring_id, hash),
            common::best_block_event_with_hash(authored_at + millis(1), slot, hash),
        ],
    )
    .await;
    let mut importers = Vec::new();
    for (node_id, delay) in [(2, 100), (3, 200), (4, 300)] {
        let mut importer = connect_test_node(port, node_id, &telemetry).await;
        send_events(
            &mut importer,
            &[
                common::importing_event(authored_at + millis(delay - 50), slot, hash),
                common::best_block_event_with_hash(authored_at + millis(delay), slot, hash),
            ],
        )
        .await;
        importers.push(importer);
    }
    common::flush_all(&telemetry).await;

    let convergence = |event_type: i64| {
        format!(
            "/api/grafana/blocks/convergence?event_type={event_type}&{}",
            time_range_params()
        )
    };
    let authored = get_json(&server, &convergence(42)).await;
    assert_eq!(authored.as_array().unwrap().len(), 1);
    assert_eq!(authored[0]["slot"], slot);
    assert_eq!(authored[0]["node_count"], 1);
    assert_eq!(authored[0]["p50_ms"], 0);

    let imported = get_json(&server, &convergence(43)).await;
    assert_eq!(imported.as_array().unwrap().len(), 1);
    assert_eq!(imported[0]["node_count"], 3);
    assert_eq!(imported[0]["p50_ms"], 150);
    assert_eq!(imported[0]["p100_ms"], 250);

    // The author switches its best block too, 1 ms after authoring it.
    let best_block = get_json(&server, &convergence(11)).await;
    assert_eq!(best_block.as_array().unwrap().len(), 1);
    assert_eq!(best_block[0]["event_type"], 11);
    assert_eq!(best_block[0]["node_count"], 4);
    assert_eq!(best_block[0]["p50_ms"], 200);
    assert_eq!(best_block[0]["p100_ms"], 300);

    assert_eq!(get_json(&server, &convergence(99)).await, json!([]));

    let unfiltered = format!("/api/grafana/blocks/convergence?{}", time_range_params());
    let every_type = get_json(&server, &unfiltered).await;
    let event_types: Vec<i64> = every_type
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["event_type"].as_i64().unwrap())
        .collect();
    assert_eq!(event_types, [11, 40, 42, 43]);
    assert_eq!(every_type[0], best_block[0]);
    assert_eq!(every_type[1]["node_count"], 1);
    assert_eq!(every_type[2], authored[0]);
    assert_eq!(every_type[3], imported[0]);
}

/// Each row pools the propagation of one block over all nodes, and blocks
/// belong to no core, so neither a node nor a core filter has data to apply to.
#[tokio::test]
#[ignore = "bug: blocks/convergence ignores node and core"]
async fn test_grafana_blocks_convergence_rejects_node_and_core() {
    let (server, _telemetry, _port, _store) = setup_test_api().await;
    let node = format!("node={}", common::node_id_hex(1));
    assert_rejects_params(
        &server,
        "/api/grafana/blocks/convergence",
        &[&node, "core=3"],
    )
    .await;
}

// ─────────────────────────────────────────────────────────────────────────────
// Scenario D: WP failure & partial pipeline
// ─────────────────────────────────────────────────────────────────────────────

/// Work packages that stall or fail count only up to the stage they reached;
/// a failed one is listed with its reported reason.
#[tokio::test]
async fn test_grafana_wp_failure_partial_pipeline() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut node = connect_test_node(port, 1, &telemetry).await;
    let rotation = rotation_start(1);
    send_work_package(&mut node, rotation, 3, wp_hash(1), Stage::Distributed).await;
    send_work_package(
        &mut node,
        rotation + SLOT_MICROS,
        3,
        wp_hash(2),
        Stage::Refined,
    )
    .await;
    let failed_submitted_at = rotation + 2 * SLOT_MICROS;
    let failed_submission_id = send_work_package(
        &mut node,
        failed_submitted_at,
        3,
        wp_hash(3),
        Stage::Received,
    )
    .await;
    send_events(
        &mut node,
        &[common::wp_failed_event(
            stage_at(failed_submitted_at, Stage::Authorized),
            failed_submission_id,
        )],
    )
    .await;
    common::flush_all(&telemetry).await;

    let funnel_path = format!("/api/grafana/wp-funnel?{}", time_range_params());
    assert_eq!(
        get_json(&server, &funnel_path).await,
        json!({
            "total": 3,
            "received": 3,
            "authorized": 2,
            "refined": 2,
            "report_built": 1,
            "guarantee_built": 1,
            "distributed": 1,
            "failed": 1,
        })
    );

    let bottlenecks_path = format!("/api/grafana/bottlenecks?{}", time_range_params());
    let bottlenecks = get_json(&server, &bottlenecks_path).await;
    assert_eq!(bottlenecks[0]["total_wps"], 3);
    assert_eq!(bottlenecks[0]["failed_wps"], 1);
    assert_approx(&bottlenecks[0]["failure_rate"], 0.333);

    let active_path = format!("/api/grafana/wp-active?{}", time_range_params());
    let active = get_json(&server, &active_path).await;
    let failed = active["work_packages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|wp| wp["wp_hash"] == hex::encode(wp_hash(3)))
        .expect("failed work package listed");
    assert_eq!(failed["failure_reason"], "test failure");
    assert_eq!(
        active["failure_breakdown"],
        json!([{"reason": "test failure", "count": 1}])
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Scenario E: Node stats aggregate & filter
// ─────────────────────────────────────────────────────────────────────────────

/// Status(10) reports carry no core and are the only event type behind node
/// stats, so neither can be filtered on.
#[tokio::test]
#[ignore = "bug: node-stats ignores core and event_type"]
async fn test_grafana_node_stats_rejects_core_and_event_type() {
    let (server, _telemetry, _port, _store) = setup_test_api().await;
    assert_rejects_params(
        &server,
        "/api/grafana/node-stats",
        &["core=3", "event_type=10"],
    )
    .await;
}

/// The aggregate is built from the same Status(10) reports as node-stats.
#[tokio::test]
#[ignore = "bug: node-stats-aggregate ignores core and event_type"]
async fn test_grafana_node_stats_aggregate_rejects_core_and_event_type() {
    let (server, _telemetry, _port, _store) = setup_test_api().await;
    assert_rejects_params(
        &server,
        "/api/grafana/node-stats-aggregate",
        &["core=3", "event_type=10"],
    )
    .await;
}

// ─────────────────────────────────────────────────────────────────────────────
// Scenario F: Cores detail mode
// ─────────────────────────────────────────────────────────────────────────────

/// A core's detail repeats its counters and lists its work packages newest
/// first, each with the stages it reached; another core's work is left out.
#[tokio::test]
async fn test_grafana_cores_detail() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let (_nodes, submitted_at) = send_work_packages_on_two_cores(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let failing_at = submitted_at + SLOT_MICROS;
    let failed_at = json_time(stage_at(failing_at, Stage::Authorized));
    let failed_wp = with_fields(
        wp_timeline(2, failing_at, Stage::Received),
        json!({ "last_updated": failed_at, "failed_at": failed_at }),
    );
    let path = format!("/api/grafana/cores/3?{}", time_range_params());
    assert_eq!(
        get_json(&server, &path).await,
        json!({
            "core": 3,
            "work_packages": 2,
            "guarantees": 1,
            "failures": 1,
            "recent_work_packages": [
                failed_wp,
                wp_timeline(1, submitted_at, Stage::Distributed),
            ],
        })
    );
}

/// A node filter keeps only that node's work on the core: guarantor 2 never
/// worked on core 3. The path already names the core and the counters have
/// fixed event types, so `core` and `event_type` are refused.
#[tokio::test]
#[ignore = "bug: cores/{core} ignores node, core and event_type"]
async fn test_grafana_cores_detail_filters() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = send_work_packages_on_two_cores(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/cores/3?{}", node_filter(2));
    assert_eq!(
        get_json(&server, &path).await,
        json!({
            "core": 3,
            "work_packages": 0,
            "guarantees": 0,
            "failures": 0,
            "recent_work_packages": [],
        })
    );
    assert_rejects_params(
        &server,
        "/api/grafana/cores/3",
        &["core=5", "event_type=94"],
    )
    .await;
}

// ─────────────────────────────────────────────────────────────────────────────
// Scenario H: Timeseries node & event_type filters
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_timeseries_node_and_event_type_filters() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    let events = vec![
        common::wp_received_event(ts, 3000, 3),
        common::wp_received_event(ts + 1000, 3001, 5),
        common::best_block_event(ts + 2000, 100),
        common::best_block_event(ts + 3000, 101),
    ];
    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let node1_id = common::node_id_hex(1);

    // group_by=node_id
    let path = format!(
        "/api/grafana/timeseries?{}&interval=1m&group_by=node_id",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);
    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");
    for entry in arr {
        assert!(
            entry.get("node_id").is_some(),
            "entry missing node_id for group_by=node_id"
        );
    }

    // node filter
    let path = format!(
        "/api/grafana/timeseries?{}&interval=1m&node={}",
        time_range_params(),
        node1_id
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);
    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");
    assert!(
        !arr.is_empty(),
        "node-filtered timeseries should have results"
    );

    // event_types filter: only WPReceived (94) and BestBlockChanged (11)
    let path = format!(
        "/api/grafana/timeseries?{}&interval=1m&event_types=94,11",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);
    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");
    for entry in arr {
        let et = entry["event_type"].as_i64().unwrap_or(-1);
        assert!(
            et == 94 || et == 11,
            "expected only event_type 94 or 11, got {}",
            et
        );
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Event types endpoint with group filter
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_event_types_unfiltered() {
    let (server, _telemetry, _port, _store) = setup_test_api().await;

    let response = server.get("/api/grafana/event-types").await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");
    assert_eq!(
        arr.len(),
        115,
        "unfiltered should return all 115 event types"
    );
}

#[tokio::test]
async fn test_grafana_event_types_filtered_by_group() {
    let (server, _telemetry, _port, _store) = setup_test_api().await;

    let response = server.get("/api/grafana/event-types?group=blocks").await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");

    // All returned events should belong to the blocks group
    let names: Vec<&str> = arr.iter().filter_map(|e| e["name"].as_str()).collect();
    assert!(
        names.contains(&"Authored"),
        "blocks group should contain Authored"
    );
    assert!(
        names.contains(&"BlockExecuted"),
        "blocks group should contain BlockExecuted"
    );
    assert!(
        !names.contains(&"WorkPackageFailed"),
        "blocks group should not contain WorkPackageFailed"
    );
    assert!(
        !names.contains(&"Dropped"),
        "blocks group should not contain Dropped"
    );

    // All entries should have group=blocks
    for entry in arr {
        assert_eq!(
            entry["group"].as_str(),
            Some("blocks"),
            "all filtered entries should be in blocks group"
        );
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Services timeseries
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_services_timeseries_invalid_interval() {
    let (server, _telemetry, _port, _store) = setup_test_api().await;

    let path = format!(
        "/api/grafana/services/timeseries?{}&interval=99x",
        time_range_params()
    );
    let response = server.get(&path).await;
    // snap_interval converts unparseable intervals to "1m" — no 400 error
    assert_eq!(response.status_code(), StatusCode::OK);
}

/// Without a filter every service gets its own row per bucket, with its work
/// packages and its gas per phase.
#[tokio::test]
async fn test_grafana_services_timeseries_all_services() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut node = connect_test_node(port, 1, &telemetry).await;
    send_accumulated_work_package(&mut node, rotation_start(1)).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/services/timeseries?{}&interval=1m",
        time_range_params()
    );
    let mut rows = get_json(&server, &path).await;
    for row in rows.as_array_mut().unwrap() {
        row.as_object_mut().unwrap().remove("ts");
    }
    assert_eq!(
        rows,
        json!([
            {
                "service_id": "0x0000000a",
                "work_packages": 1,
                "authorization_gas": 100_000,
                "refinement_gas": 500_000,
                "execution_gas": 50_000,
            },
            {
                "service_id": "0x00000014",
                "work_packages": 1,
                "authorization_gas": 0,
                "refinement_gas": 200_000,
                "execution_gas": 30_000,
            },
        ])
    );
}

/// The per-service timeseries splits a service's gas into authorization,
/// refinement and accumulation.
#[tokio::test]
async fn test_grafana_services_timeseries_gas_split() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut node = connect_test_node(port, 1, &telemetry).await;
    send_accumulated_work_package(&mut node, rotation_start(1)).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/services/timeseries?{}&interval=1m&service=10",
        time_range_params()
    );
    let json = get_json(&server, &path).await;
    for row in json.as_array().unwrap() {
        assert_eq!(row["service_id"], "0x0000000a");
    }
    assert_eq!(sum_field(&json, "work_packages"), 1);
    assert_eq!(sum_field(&json, "authorization_gas"), 100_000);
    assert_eq!(sum_field(&json, "refinement_gas"), 500_000);
    assert_eq!(sum_field(&json, "execution_gas"), 50_000);
}

// ─────────────────────────────────────────────────────────────────────────────
// Timeseries with core filter
// ─────────────────────────────────────────────────────────────────────────────

/// A core filter keeps only the events on that core; events that belong to
/// no core, such as best-block changes, are left out rather than counted.
#[tokio::test]
async fn test_grafana_timeseries_core_filter() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut core_3_guarantor = connect_test_node(port, 1, &telemetry).await;
    let mut core_5_guarantor = connect_test_node(port, 2, &telemetry).await;
    let rotation = rotation_start(1);
    let failed_at = rotation + 5 * SLOT_MICROS;
    let best_slot = slot_at(failed_at) + 1;
    let best_slot_at = u64::from(best_slot) * SLOT_MICROS + 500 * MICROS_PER_MILLI;
    for (node, core, hash_ids) in [
        (&mut core_3_guarantor, 3, &[1, 2][..]),
        (&mut core_5_guarantor, 5, &[3][..]),
    ] {
        let submission_ids = receive_work_packages(node, rotation, core, hash_ids).await;
        let mut events: Vec<Event> = submission_ids
            .into_iter()
            .map(|submission_id| common::wp_failed_event(failed_at, submission_id))
            .collect();
        events.push(common::best_block_event_with_hash(
            best_slot_at,
            best_slot,
            common::block_hash(best_slot),
        ));
        send_events(node, &events).await;
    }
    common::flush_all(&telemetry).await;

    let path = |filter: &str| {
        format!(
            "/api/grafana/timeseries?{}&interval=1m&group_by=event_type&{filter}",
            time_range_params()
        )
    };
    let total_count = |json: Value| sum_field(&json, "count");
    let failures_on_core_3 = get_json(&server, &path("event_types=92&core=3")).await;
    assert_eq!(total_count(failures_on_core_3), 2);
    let failures_on_core_5 = get_json(&server, &path("event_types=92&core=5")).await;
    assert_eq!(total_count(failures_on_core_5), 1);
    let all_failures = get_json(&server, &path("event_types=92")).await;
    assert_eq!(total_count(all_failures), 3);
    let all_best_blocks = get_json(&server, &path("event_types=11")).await;
    assert_eq!(total_count(all_best_blocks), 2);
    let best_blocks_on_core_3 = get_json(&server, &path("event_types=11&core=3")).await;
    assert_eq!(total_count(best_blocks_on_core_3), 0);
}

// ─────────────────────────────────────────────────────────────────────────────
// Generic raw events endpoint
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_events_raw() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    // Send 3 WorkPackageFailed events with different reasons
    let events = vec![
        common::wp_received_event(ts, 5000, 0),
        common::wp_failed_event_with_reason(ts + 1000, 5000, "out of gas"),
        common::wp_received_event(ts + 2000, 5001, 0),
        common::wp_failed_event_with_reason(ts + 3000, 5001, "out of gas"),
        common::wp_received_event(ts + 4000, 5002, 0),
        common::wp_failed_event_with_reason(ts + 5000, 5002, "invalid code"),
    ];
    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    // Query raw events for event_type=92 (WorkPackageFailed)
    let path = format!("/api/grafana/events?{}&event_types=92", time_range_params());
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    // Response is now EventsSearchResponse {events: [...], pagination: {...}}
    let arr = json["events"].as_array().expect("should have events array");
    assert!(
        arr.len() >= 3,
        "expected at least 3 events, got {}",
        arr.len()
    );

    // Pagination metadata
    assert!(json["pagination"]["total"].as_i64().unwrap() >= 3);
    assert!(json["pagination"]["offset"].as_i64() == Some(0));

    // Each entry should have ts, node_id, event_type, data, created_at
    for entry in arr {
        assert!(entry["ts"].is_string(), "ts should be present");
        assert!(entry["node_id"].is_string(), "node_id should be present");
        assert_eq!(entry["event_type"].as_i64().unwrap(), 92);
        assert!(entry["data"].is_object(), "data should be a JSON object");
        assert!(
            entry["created_at"].is_string(),
            "created_at should be present"
        );

        // The data should contain WorkPackageFailed with a reason field
        let wp_data = &entry["data"]["WorkPackageFailed"];
        assert!(
            wp_data["reason"].is_string(),
            "data.WorkPackageFailed.reason should be a string"
        );
    }

    // Verify reasons match
    let reasons: Vec<&str> = arr
        .iter()
        .filter_map(|e| e["data"]["WorkPackageFailed"]["reason"].as_str())
        .collect();
    assert_eq!(
        reasons.iter().filter(|&&r| r == "out of gas").count(),
        2,
        "should have 2 'out of gas' reasons"
    );
    assert_eq!(
        reasons.iter().filter(|&&r| r == "invalid code").count(),
        1,
        "should have 1 'invalid code' reason"
    );
}

#[tokio::test]
async fn test_grafana_events_missing_event_types() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();
    let events = vec![
        common::wp_received_event(ts, 7000, 0),
        common::best_block_event(ts + 1000, 200),
    ];
    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    // Missing event_types is now OK — returns all types
    let path = format!("/api/grafana/events?{}", time_range_params());
    let response = server.get(&path).await;
    assert_eq!(
        response.status_code(),
        StatusCode::OK,
        "should succeed without event_types (returns all types)"
    );

    let json: Value = response.json();
    let arr = json["events"].as_array().expect("should have events array");
    assert!(arr.len() >= 2, "should return events of multiple types");
}

#[tokio::test]
async fn test_grafana_events_with_limit() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    // Send 5 failed events
    let mut events = Vec::new();
    for i in 0..5 {
        events.push(common::wp_received_event(ts + i * 2000, 6000 + i, 0));
        events.push(common::wp_failed_event(ts + i * 2000 + 1000, 6000 + i));
    }
    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    // Query with limit=2
    let path = format!(
        "/api/grafana/events?{}&event_types=92&limit=2",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json["events"].as_array().expect("should have events array");
    assert_eq!(arr.len(), 2, "should respect limit=2");
    // Pagination should indicate more results exist
    assert!(
        json["pagination"]["has_more"].as_bool().unwrap(),
        "should have more events"
    );
    assert!(
        json["pagination"]["total"].as_i64().unwrap() >= 5,
        "total should be >= 5"
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Group 13: Pre-aggregated event types — baseline tests for storage optimization
// These tests establish correctness before the refactoring. After refactoring,
// events flow through per-group count tables + UNION views instead of raw table.
// ─────────────────────────────────────────────────────────────────────────────

/// Helper: sum counts for a given event_type from a timeseries JSON array.
fn sum_counts_for_type(arr: &[Value], event_type: i64) -> i64 {
    arr.iter()
        .filter(|e| e["event_type"].as_i64() == Some(event_type))
        .map(|e| e["count"].as_i64().unwrap_or(0))
        .sum()
}

#[tokio::test]
async fn test_timeseries_pre_aggregated_event_types() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    let mut events = Vec::new();
    for i in 0..3u64 {
        events.push(common::block_announced_event(ts + i * 1000, 100));
    }
    for i in 0..5u64 {
        events.push(common::assurance_sent_event(ts + i * 1000));
    }
    for i in 0..2u64 {
        events.push(common::assurance_received_event(ts + i * 1000));
    }

    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/timeseries?{}&interval=1m&event_types=62,128,131",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");

    assert_eq!(sum_counts_for_type(arr, 62), 3, "expected 3 BlockAnnounced");
    assert_eq!(sum_counts_for_type(arr, 128), 5, "expected 5 AssuranceSent");
    assert_eq!(
        sum_counts_for_type(arr, 131),
        2,
        "expected 2 AssuranceReceived"
    );
}

#[tokio::test]
async fn test_timeseries_mixed_raw_and_pre_aggregated() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    let mut events = Vec::new();
    // Raw event types (stay in ingested_raw_events)
    for i in 0..2u64 {
        events.push(common::wp_received_event(ts + i * 1000, 9000 + i, 3));
    }
    events.push(common::best_block_event(ts, 100));
    // Pre-aggregated event type
    for i in 0..3u64 {
        events.push(common::block_announced_event(ts + i * 1000, 100));
    }

    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/timeseries?{}&interval=1m",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");

    assert_eq!(
        sum_counts_for_type(arr, 94),
        2,
        "expected 2 WPReceived (raw)"
    );
    assert_eq!(
        sum_counts_for_type(arr, 11),
        1,
        "expected 1 BestBlockChanged (raw)"
    );
    assert_eq!(
        sum_counts_for_type(arr, 62),
        3,
        "expected 3 BlockAnnounced (pre-agg)"
    );
}

#[tokio::test]
async fn test_timeseries_group_filter_with_pre_aggregated() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    let mut events = Vec::new();
    for i in 0..2u64 {
        events.push(common::assurance_sent_event(ts + i * 1000));
    }
    events.push(common::assurance_received_event(ts));
    events.push(common::assurance_send_failed_event(ts, "timeout"));

    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/timeseries?{}&interval=1m&event_types=assurances",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");

    assert_eq!(
        sum_counts_for_type(arr, 127),
        1,
        "expected 1 AssuranceSendFailed"
    );
    assert_eq!(sum_counts_for_type(arr, 128), 2, "expected 2 AssuranceSent");
    assert_eq!(
        sum_counts_for_type(arr, 131),
        1,
        "expected 1 AssuranceReceived"
    );
}

#[tokio::test]
async fn test_timeseries_failures_cross_storage_paths() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    let mut events = Vec::new();
    // WPFailed (92) stays raw
    for i in 0..2u64 {
        events.push(common::wp_received_event(ts + i * 1000, 7000 + i, 3));
        events.push(common::wp_failed_event(ts + i * 1000 + 500, 7000 + i));
    }
    // AssuranceSendFailed (127) will be pre-aggregated
    for i in 0..3u64 {
        events.push(common::assurance_send_failed_event(
            ts + i * 1000,
            "timeout",
        ));
    }

    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/timeseries?{}&interval=1m&event_types=failures",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");

    assert_eq!(
        sum_counts_for_type(arr, 92),
        2,
        "expected 2 WPFailed (raw path)"
    );
    assert_eq!(
        sum_counts_for_type(arr, 127),
        3,
        "expected 3 AssuranceSendFailed (pre-agg path)"
    );
}

#[tokio::test]
async fn test_guarantee_sending_enriched_core_in_timeseries() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    // Full enricher chain: WPReceived → GuaranteeBuilt → SendingGuarantee → GuaranteeSent
    let events = vec![
        common::wp_received_event(ts, 8000, 3),
        common::guarantee_built_event(ts + 1000, 8000),
        common::sending_guarantee_event(ts + 2000, 1), // built_id=1 (first event from this node)
        common::guarantee_sent_event(ts + 3000, 1),    // sending_id=1
    ];

    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/timeseries?{}&interval=1m&event_types=106,108",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");

    assert_eq!(
        sum_counts_for_type(arr, 106),
        1,
        "expected 1 SendingGuarantee"
    );
    assert_eq!(sum_counts_for_type(arr, 108), 1, "expected 1 GuaranteeSent");
}

#[tokio::test]
async fn test_guarantee_receiving_slot_and_reason() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();
    let report_hash = [0xDD; 32];

    let mut events = Vec::new();
    // 2x GuaranteeReceived
    for i in 0..2u64 {
        events.push(common::guarantee_received_event(
            ts + i * 1000,
            200,
            report_hash,
        ));
    }
    // 3x GuaranteeDiscarded with Superseded + 1x with TooManyGuarantees
    for i in 0..3u64 {
        events.push(common::guarantee_discarded_event(
            ts + i * 1000,
            200,
            report_hash,
            GuaranteeDiscardReason::ReplacedByBetter,
        ));
    }
    events.push(common::guarantee_discarded_event(
        ts + 3000,
        200,
        report_hash,
        GuaranteeDiscardReason::TooManyGuarantees,
    ));

    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/timeseries?{}&interval=1m&event_types=112,113",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");

    assert_eq!(
        sum_counts_for_type(arr, 112),
        2,
        "expected 2 GuaranteeReceived"
    );
    assert_eq!(
        sum_counts_for_type(arr, 113),
        4,
        "expected 4 GuaranteeDiscarded"
    );
}

#[tokio::test]
async fn test_timeseries_multi_bucket_aggregation() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    let mut events = Vec::new();
    // 3 events in one 30s bucket
    for i in 0..3u64 {
        events.push(common::assurance_sent_event(ts + i * 1000));
    }
    // 2 events in the next 30s bucket (35s later)
    for i in 0..2u64 {
        events.push(common::assurance_sent_event(ts + 35_000_000 + i * 1000));
    }

    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    // At 1m resolution, both buckets should be merged
    let path = format!(
        "/api/grafana/timeseries?{}&interval=1m&event_types=128",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");

    let total: i64 = sum_counts_for_type(arr, 128);
    assert_eq!(total, 5, "expected 5 total AssuranceSent across buckets");

    // At 30s resolution, should see two separate entries
    let path_30s = format!(
        "/api/grafana/timeseries?{}&interval=30s&event_types=128",
        time_range_params()
    );
    let response_30s = server.get(&path_30s).await;
    assert_eq!(response_30s.status_code(), StatusCode::OK);

    let json_30s: Value = response_30s.json();
    let arr_30s = json_30s.as_array().expect("should return array");

    let counts: Vec<i64> = arr_30s
        .iter()
        .filter(|e| e["event_type"].as_i64() == Some(128))
        .map(|e| e["count"].as_i64().unwrap_or(0))
        .collect();
    assert_eq!(counts.len(), 2, "expected 2 separate 30s buckets");
    assert!(counts.contains(&3), "expected bucket with count=3");
    assert!(counts.contains(&2), "expected bucket with count=2");
}

#[tokio::test]
async fn test_events_endpoint_returns_pre_aggregated_types() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    let mut events = Vec::new();
    for i in 0..3u64 {
        events.push(common::assurance_sent_event(ts + i * 1000));
    }

    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/events?{}&event_types=128",
        time_range_params()
    );
    let response = server.get(&path).await;

    // After migration 020: all types write to ingested_raw_events (1h retention).
    // /events no longer rejects pre-aggregated types — all 115 types are browsable.
    assert_eq!(
        response.status_code(),
        StatusCode::OK,
        "all event types should now be browsable (unified architecture)"
    );
    let json: Value = response.json();
    let arr = json["events"].as_array().expect("should have events array");
    assert_eq!(arr.len(), 3, "expected 3 assurance events");
}

// ─────────────────────────────────────────────────────────────────────────────
// Group 14: Post-refactoring tests for count tables + new endpoints
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_guarantee_discards_endpoint() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();
    let report_hash = [0xDD; 32];

    let mut events = Vec::new();
    // 3x GuaranteeDiscarded with ReplacedByBetter
    for i in 0..3u64 {
        events.push(common::guarantee_discarded_event(
            ts + i * 1000,
            200,
            report_hash,
            GuaranteeDiscardReason::ReplacedByBetter,
        ));
    }
    // 2x GuaranteeDiscarded with TooManyGuarantees
    for i in 0..2u64 {
        events.push(common::guarantee_discarded_event(
            ts + 3000 + i * 1000,
            200,
            report_hash,
            GuaranteeDiscardReason::TooManyGuarantees,
        ));
    }

    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/guarantee-discards?{}&interval=30s",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");

    // Sum counts by reason
    let replaced: i64 = arr
        .iter()
        .filter(|e| {
            e["reason"]
                .as_str()
                .is_some_and(|r| r.contains("ReplacedByBetter"))
        })
        .map(|e| e["count"].as_i64().unwrap_or(0))
        .sum();
    let too_many: i64 = arr
        .iter()
        .filter(|e| {
            e["reason"]
                .as_str()
                .is_some_and(|r| r.contains("TooManyGuarantees"))
        })
        .map(|e| e["count"].as_i64().unwrap_or(0))
        .sum();

    assert_eq!(replaced, 3, "expected 3 ReplacedByBetter discards");
    assert_eq!(too_many, 2, "expected 2 TooManyGuarantees discards");
}

#[tokio::test]
async fn test_timeseries_group_by_core_with_pre_aggregated() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    // Full enricher chain: WPReceived(core=3) → GuaranteeBuilt → SendingGuarantee → GuaranteeSent
    let events = vec![
        common::wp_received_event(ts, 8500, 3),
        common::guarantee_built_event(ts + 1000, 8500),
        common::sending_guarantee_event(ts + 2000, 1),
        common::guarantee_sent_event(ts + 3000, 1),
    ];

    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/timeseries?{}&interval=1m&event_types=106,108&group_by=core",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");

    // Should have results grouped by core
    assert!(!arr.is_empty(), "expected results for group_by=core");
    // All results should have core=3
    for entry in arr {
        assert_eq!(
            entry["core"].as_i64(),
            Some(3),
            "expected core=3, got {:?}",
            entry
        );
    }
}

/// WorkPackageHashMapped(160) carries only a submission id; it is attributed
/// to the core of that submission's work package, counted, and kept as a raw event.
#[tokio::test]
async fn test_wp_hash_mapped_counted_and_attributed_to_core() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut node = connect_test_node(port, 1, &telemetry).await;
    let submitted_at = rotation_start(1);
    let submission_id =
        send_work_package(&mut node, submitted_at, 3, wp_hash(1), Stage::Received).await;
    send_events(
        &mut node,
        &[Event::WorkPackageHashMapped {
            timestamp: stage_at(submitted_at, Stage::Authorized),
            submission_id,
            work_package_hash: wp_hash(1),
            segments_root: [0xDD; 32],
        }],
    )
    .await;
    common::flush_all(&telemetry).await;

    let timeseries_path = format!(
        "/api/grafana/timeseries?{}&interval=1m&event_types=160",
        time_range_params()
    );
    let timeseries = get_json(&server, &timeseries_path).await;
    assert_eq!(sum_counts_for_type(timeseries.as_array().unwrap(), 160), 1);

    let events_path = format!(
        "/api/grafana/events?{}&event_types=160&core=3",
        time_range_params()
    );
    let events = get_json(&server, &events_path).await;
    assert_eq!(events["pagination"]["total"], 1);
    assert_eq!(
        events["events"][0]["data"]["WorkPackageHashMapped"]["submission_id"],
        submission_id
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// WP Funnel Timeseries
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_wp_funnel_timeseries() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let now = common::now_jce_micros();
    let sid: u64 = 6000;
    let events = vec![
        common::wp_received_event(now, sid, 3),
        common::authorized_event(now + 100_000, sid),
        common::refined_event(now + 200_000, sid),
        common::work_report_built_event(now + 300_000, sid),
        common::guarantee_built_event(now + 400_000, sid),
        common::guarantees_distributed_event(now + 500_000, sid),
    ];
    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/wp-funnel-timeseries?{}&interval=1m",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");
    assert!(!arr.is_empty(), "should have at least one bucket with data");

    let data_row = &arr[0];
    assert!(data_row["ts"].is_string(), "missing ts");
    assert_eq!(data_row["total"].as_i64(), Some(1), "expected total=1");
    assert_eq!(
        data_row["received"].as_i64(),
        Some(1),
        "expected received=1"
    );
    assert_eq!(
        data_row["authorized"].as_i64(),
        Some(1),
        "expected authorized=1"
    );
    assert_eq!(data_row["refined"].as_i64(), Some(1), "expected refined=1");
    assert_eq!(
        data_row["report_built"].as_i64(),
        Some(1),
        "expected report_built=1"
    );
    assert_eq!(
        data_row["guarantee_built"].as_i64(),
        Some(1),
        "expected guarantee_built=1"
    );
    assert_eq!(
        data_row["distributed"].as_i64(),
        Some(1),
        "expected distributed=1"
    );
    assert_eq!(data_row["failed"].as_i64(), Some(0), "expected failed=0");
}

/// The funnel timeseries core filter counts only that core's work packages.
#[tokio::test]
async fn test_grafana_wp_funnel_timeseries_core_filter() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = send_work_packages_on_two_cores(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let core_3 = json!({
        "total": 2,
        "received": 2,
        "authorized": 1,
        "refined": 1,
        "report_built": 1,
        "guarantee_built": 1,
        "distributed": 1,
        "failed": 1,
    });
    let core_5 = json!({
        "total": 1,
        "received": 1,
        "authorized": 1,
        "refined": 1,
        "report_built": 0,
        "guarantee_built": 0,
        "distributed": 0,
        "failed": 0,
    });
    for (core, expected) in [(3, core_3), (5, core_5)] {
        let path = format!(
            "/api/grafana/wp-funnel-timeseries?{}&interval=1m&core={core}",
            time_range_params()
        );
        assert_eq!(single_bucket(&get_json(&server, &path).await), expected);
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Bottlenecks Timeseries
// ─────────────────────────────────────────────────────────────────────────────

/// Per bucket, each stage's percentiles cover the work packages that reached
/// it; the whole pipeline takes 500, 100 (failed) and 200 ms (still refining),
/// so its median is 200 ms. The core filter keeps core 5's work package only.
#[tokio::test]
async fn test_grafana_bottlenecks_timeseries() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = send_work_packages_on_two_cores(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/bottlenecks-timeseries?{}&interval=1m",
        time_range_params()
    );
    assert_eq!(
        single_bucket(&get_json(&server, &path).await),
        json!({
            "authorize_p50": 100.0,
            "authorize_p95": 100.0,
            "refine_p50": 100.0,
            "refine_p95": 100.0,
            "report_p50": 100.0,
            "report_p95": 100.0,
            "guarantee_p50": 100.0,
            "guarantee_p95": 100.0,
            "distribute_p50": 100.0,
            "distribute_p95": 100.0,
            "pipeline_p50": 200.0,
            "pipeline_p95": 470.0,
            "total_wps": 3,
            "failed_wps": 1,
        })
    );
    let path = format!(
        "/api/grafana/bottlenecks-timeseries?{}&interval=1m&core=5",
        time_range_params()
    );
    assert_eq!(
        single_bucket(&get_json(&server, &path).await),
        json!({
            "authorize_p50": 100.0,
            "authorize_p95": 100.0,
            "refine_p50": 100.0,
            "refine_p95": 100.0,
            "report_p50": null,
            "report_p95": null,
            "guarantee_p50": null,
            "guarantee_p95": null,
            "distribute_p50": null,
            "distribute_p95": null,
            "pipeline_p50": 200.0,
            "pipeline_p95": 200.0,
            "total_wps": 1,
            "failed_wps": 0,
        })
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Guarantee Convergence
// ─────────────────────────────────────────────────────────────────────────────

/// Guarantee propagation is measured from GuaranteeBuilt to each validator's
/// GuaranteeReceived: three validators receiving it 100, 200 and 300 ms later.
/// Per time bucket the delays are pooled in a histogram, and each percentile
/// is the upper edge of its histogram bucket: 200 ms falls in 150-250 ms, 300
/// ms in 250-500 ms.
#[tokio::test]
async fn test_grafana_guarantee_convergence() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut guarantor = connect_test_node(port, 1, &telemetry).await;
    let submitted_at = rotation_start(1);
    send_work_package(
        &mut guarantor,
        submitted_at,
        5,
        wp_hash(1),
        Stage::GuaranteeBuilt,
    )
    .await;
    let built_at = stage_at(submitted_at, Stage::GuaranteeBuilt);
    let mut validators = Vec::new();
    for (node_id, delay_millis) in [(2, 100), (3, 200), (4, 300)] {
        let mut validator = connect_test_node(port, node_id, &telemetry).await;
        let received_at = built_at + delay_millis * MICROS_PER_MILLI;
        receive_guarantee(&mut validator, 1, received_at, built_at, wp_hash(1)).await;
        validators.push(validator);
    }
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/guarantee-convergence?{}", time_range_params());
    let slots = get_json(&server, &path).await;
    assert_eq!(slots.as_array().unwrap().len(), 1);
    assert_eq!(slots[0]["slot"], slot_at(built_at));
    assert_eq!(slots[0]["guarantee_count"], 1);
    assert_eq!(slots[0]["p50_ms"], 200);

    let path = format!(
        "/api/grafana/guarantee-convergence/detail?{}",
        time_range_params()
    );
    let guarantees = get_json(&server, &path).await;
    assert_eq!(guarantees.as_array().unwrap().len(), 1);
    let guarantee = &guarantees[0];
    assert_eq!(guarantee["slot"], slot_at(built_at));
    assert_eq!(guarantee["core"], 5);
    assert_eq!(guarantee["wp_hash"], hex::encode(wp_hash(1)));
    assert_eq!(
        guarantee["work_report_hash"],
        hex::encode(report_hash(wp_hash(1)))
    );
    assert_eq!(guarantee["builder_node_id"], common::node_id_hex(1));
    assert_eq!(guarantee["node_count"], 3);
    assert_eq!(guarantee["p50_ms"], 200);
    assert_eq!(guarantee["p99_ms"], 300);
    assert_eq!(guarantee["p100_ms"], 300);

    let path = format!(
        "/api/grafana/guarantee-convergence?{}&interval=1m",
        time_range_params()
    );
    assert_eq!(
        single_bucket(&get_json(&server, &path).await),
        json!({
            "p50_ms": 250,
            "p75_ms": 500,
            "p95_ms": 500,
            "p99_ms": 500,
            "p100_ms": 500,
            "sample_count": 3,
        })
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Assurance Convergence
// ─────────────────────────────────────────────────────────────────────────────

/// The JSON the API returns for the JCE timestamp `jce_micros`.
fn json_time(jce_micros: u64) -> Value {
    let unix_micros = JCE_EPOCH_UNIX_MICROS + jce_micros as i64;
    json!(chrono::DateTime::from_timestamp_micros(unix_micros).unwrap())
}

/// The only row of a timeseries, without its bucket timestamp.
fn single_bucket(rows: &Value) -> Value {
    let [row] = rows.as_array().unwrap().as_slice() else {
        panic!("expected one time bucket, got {rows}");
    };
    let mut row = row.clone();
    row.as_object_mut().unwrap().remove("ts");
    row
}

fn slot_start(slot: u32) -> u64 {
    u64::from(slot) * SLOT_MICROS
}

/// Node `author` authors the block at `slot` and every other node imports it.
async fn send_block(nodes: &mut [TestNode], author: u8, slot: u32) {
    let authoring_at = slot_start(slot);
    for (node_id, node) in (1..).zip(nodes.iter_mut()) {
        if node_id == author {
            let authoring_id =
                send_events(node, &[common::authoring_event(authoring_at, slot)]).await[0];
            let authored = common::authored_event_with_hash(
                authoring_at + millis(400),
                authoring_id,
                common::block_hash(slot),
            );
            send_events(node, &[authored]).await;
        } else {
            let imported_at = authoring_at + millis(500 + 10 * u64::from(node_id));
            send_events(
                node,
                &[common::importing_event(
                    imported_at,
                    slot,
                    common::block_hash(slot),
                )],
            )
            .await;
        }
    }
}

/// Node `sender` distributes its assurance anchored on the block at `slot`,
/// `distributed_after` ms into the slot; each `(receiver, delay)` node receives
/// it `delay` ms later.
async fn send_assurance(
    nodes: &mut [TestNode],
    slot: u32,
    sender: u8,
    distributed_after: u64,
    receptions: &[(u8, u64)],
) {
    let anchor = common::block_hash(slot);
    let distributed_at = slot_start(slot) + millis(distributed_after);
    send_events(
        &mut nodes[usize::from(sender) - 1],
        &[common::distributing_assurance_event(distributed_at, anchor)],
    )
    .await;
    for &(receiver, delay) in receptions {
        let received = common::assurance_received_event_with(
            distributed_at + millis(delay),
            anchor,
            [sender; 32],
        );
        send_events(&mut nodes[usize::from(receiver) - 1], &[received]).await;
    }
}

/// Validators 1-4 report. Node 1 authors the block at the first slot of the
/// last rotation; nodes 1, 2 and 3 assure it, each assurance received by the
/// other three nodes, and node 4 also receives the assurance of validator 5,
/// which does not report. Node 2 authors the next block, which only node 1
/// assures. Returns the slot of the first block.
async fn send_assurances(port: u16, telemetry: &Arc<TelemetryServer>) -> u32 {
    let slot = slot_at(rotation_start(1));
    let mut nodes = Vec::new();
    for node_id in 1..=4 {
        nodes.push(connect_test_node(port, node_id, telemetry).await);
    }
    send_block(&mut nodes, 1, slot).await;
    send_assurance(&mut nodes, slot, 1, 1000, &[(2, 15), (3, 30), (4, 80)]).await;
    send_assurance(&mut nodes, slot, 2, 1020, &[(1, 5), (3, 25), (4, 200)]).await;
    send_assurance(&mut nodes, slot, 3, 1050, &[(1, 10), (2, 60), (4, 400)]).await;
    let from_unreported_validator = common::assurance_received_event_with(
        slot_start(slot) + millis(1500),
        common::block_hash(slot),
        [5; 32],
    );
    send_events(&mut nodes[3], &[from_unreported_validator]).await;

    send_block(&mut nodes, 2, slot + 1).await;
    send_assurance(&mut nodes, slot + 1, 1, 1000, &[(2, 12), (3, 35), (4, 70)]).await;
    slot
}

/// One sender's row with three receivers: the median is the middle delay and
/// every higher percentile is the slowest one.
fn assurance_sender_row(
    slot: u32,
    sender: u8,
    distributed_after: u64,
    median: i64,
    slowest: i64,
) -> Value {
    json!({
        "anchor": hex::encode(common::block_hash(slot)),
        "slot": slot,
        "sender_node_id": common::node_id_hex(sender),
        "node_count": 3,
        "p50_ms": median,
        "p75_ms": slowest,
        "p95_ms": slowest,
        "p99_ms": slowest,
        "p100_ms": slowest,
        "distributed_at": json_time(slot_start(slot) + millis(distributed_after)),
    })
}

/// Per anchor, the reception delays of all senders are pooled: the first block's
/// nine delays (5, 10, 15, 25, 30, 60, 80, 200, 400 ms) have median 30 ms, and
/// its senders started 0, 20 and 50 ms after the first. The reception from
/// validator 5, which never reported distributing, is not a measurement.
#[tokio::test]
async fn test_grafana_assurance_convergence() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let slot = send_assurances(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/assurance-convergence?{}", time_range_params());
    assert_eq!(
        get_json(&server, &path).await,
        json!([
            {
                "anchor": hex::encode(common::block_hash(slot)),
                "slot": slot,
                "slot_timestamp": json_time(slot_start(slot)),
                "sender_count": 3,
                "receiver_count": 9,
                "p50_ms": 30,
                "p75_ms": 80,
                "p95_ms": 400,
                "p99_ms": 400,
                "p100_ms": 400,
                "dist_start_p50_ms": 20,
                "dist_start_p95_ms": 50,
                "dist_start_p99_ms": 50,
                "dist_start_p100_ms": 50,
                "first_distributed_at": json_time(slot_start(slot) + millis(1000)),
                "last_distributed_at": json_time(slot_start(slot) + millis(1050)),
            },
            {
                "anchor": hex::encode(common::block_hash(slot + 1)),
                "slot": slot + 1,
                "slot_timestamp": json_time(slot_start(slot + 1)),
                "sender_count": 1,
                "receiver_count": 3,
                "p50_ms": 35,
                "p75_ms": 70,
                "p95_ms": 70,
                "p99_ms": 70,
                "p100_ms": 70,
                "dist_start_p50_ms": 0,
                "dist_start_p95_ms": 0,
                "dist_start_p99_ms": 0,
                "dist_start_p100_ms": 0,
                "first_distributed_at": json_time(slot_start(slot + 1) + millis(1000)),
                "last_distributed_at": json_time(slot_start(slot + 1) + millis(1000)),
            },
        ])
    );
}

/// Each sender's delays are summarised on their own, ordered by when it
/// started distributing; `node` and `anchor` narrow the list to one validator
/// or one block.
#[tokio::test]
async fn test_grafana_assurance_convergence_senders() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let slot = send_assurances(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let senders = |filters: String| {
        let path = format!(
            "/api/grafana/assurance-convergence/senders?{filters}{}",
            time_range_params()
        );
        let server = &server;
        async move { get_json(server, &path).await }
    };
    let node_1_first_block = assurance_sender_row(slot, 1, 1000, 30, 80);
    let node_2_first_block = assurance_sender_row(slot, 2, 1020, 25, 200);
    let node_3_first_block = assurance_sender_row(slot, 3, 1050, 60, 400);
    let node_1_second_block = assurance_sender_row(slot + 1, 1, 1000, 35, 70);

    assert_eq!(
        senders(String::new()).await,
        json!([
            node_1_first_block,
            node_2_first_block,
            node_3_first_block,
            node_1_second_block
        ])
    );
    let node_1 = format!("node={}&", common::node_id_hex(1));
    assert_eq!(
        senders(node_1).await,
        json!([node_1_first_block, node_1_second_block])
    );
    let first_block = format!("anchor={}&", hex::encode(common::block_hash(slot)));
    assert_eq!(
        senders(first_block.clone()).await,
        json!([node_1_first_block, node_2_first_block, node_3_first_block])
    );
    let first_block_node_2 = format!("{first_block}node={}&", common::node_id_hex(2));
    assert_eq!(
        senders(first_block_node_2).await,
        json!([node_2_first_block])
    );
}

/// In interval mode the twelve delays of both blocks are pooled into one
/// latency histogram per bucket, and percentiles report the upper edge of the
/// histogram bucket they fall in: the median 30-35 ms reads as 50 ms. The
/// senders view pools the same delays, and its `node` filter keeps only node 1's
/// six (12, 15, 30, 35, 70, 80 ms).
#[tokio::test]
async fn test_grafana_assurance_convergence_interval() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let slot = send_assurances(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let all_delays = json!([{
        "ts": json_time(slot_start(slot)),
        "p50_ms": 50,
        "p75_ms": 75,
        "p95_ms": 500,
        "p99_ms": 500,
        "p100_ms": 500,
        "sample_count": 12,
    }]);
    let path = format!(
        "/api/grafana/assurance-convergence?{}&interval=1m",
        time_range_params()
    );
    assert_eq!(get_json(&server, &path).await, all_delays);

    let path = format!(
        "/api/grafana/assurance-convergence/senders?{}&interval=1m",
        time_range_params()
    );
    assert_eq!(get_json(&server, &path).await, all_delays);

    let path = format!(
        "/api/grafana/assurance-convergence/senders?node={}&{}&interval=1m",
        common::node_id_hex(1),
        time_range_params()
    );
    assert_eq!(
        get_json(&server, &path).await,
        json!([{
            "ts": json_time(slot_start(slot)),
            "p50_ms": 50,
            "p75_ms": 75,
            "p95_ms": 100,
            "p99_ms": 100,
            "p100_ms": 100,
            "sample_count": 6,
        }])
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// DA Tracker — da-stats and shard-latency
// ─────────────────────────────────────────────────────────────────────────────

const ERASURE_ROOT_1: [u8; 32] = [0xE1; 32];
const ERASURE_ROOT_2: [u8; 32] = [0xE2; 32];

/// Node 2 guarantees the work report with erasure root 1 and node 3 the one with
/// erasure root 2; assurers fetch their own shard index from the guarantor.
/// Node 1 fetches shard 1 of both reports (30 ms from node 2, 50 ms from node 3),
/// node 3 fetches shard 3 from node 2 (70 ms) and node 4's request for shard 4
/// fails after 1500 ms without reaching node 2. Guarantors take requests in
/// within 3 and 11 ms (node 2) and 5 ms (node 3). Node 2 also hears of two
/// preimages and forgets one; node 4 fails to receive a preimage announcement.
async fn send_shard_distribution(port: u16, telemetry: &Arc<TelemetryServer>) -> Vec<TestNode> {
    let start = rotation_start(1);
    let at = |offset: u64| start + millis(offset);
    let mut node_1 = connect_test_node(port, 1, telemetry).await;
    let mut node_2 = connect_test_node(port, 2, telemetry).await;
    let mut node_3 = connect_test_node(port, 3, telemetry).await;
    let mut node_4 = connect_test_node(port, 4, telemetry).await;

    let requests = send_events(
        &mut node_1,
        &[
            common::sending_shard_request_event(at(0), [2; 32], ERASURE_ROOT_1, 1),
            common::sending_shard_request_event(at(1), [3; 32], ERASURE_ROOT_2, 1),
        ],
    )
    .await;
    send_events(
        &mut node_1,
        &[
            Event::ShardRequestSent {
                timestamp: at(2),
                request_id: requests[0],
            },
            Event::ShardRequestSent {
                timestamp: at(3),
                request_id: requests[1],
            },
            common::shards_transferred_event(at(30), requests[0]),
            common::shards_transferred_event(at(51), requests[1]),
        ],
    )
    .await;

    let from_node_3 = send_events(
        &mut node_3,
        &[
            common::receiving_shard_request_event(at(4), [1; 32]),
            common::sending_shard_request_event(at(8), [2; 32], ERASURE_ROOT_1, 3),
        ],
    )
    .await;
    let (serving_node_1, fetching) = (from_node_3[0], from_node_3[1]);
    send_events(
        &mut node_3,
        &[
            common::shard_request_received_event(at(9), serving_node_1, ERASURE_ROOT_2, 1),
            Event::ShardRequestSent {
                timestamp: at(10),
                request_id: fetching,
            },
            common::shards_transferred_event(at(50), serving_node_1),
            common::shards_transferred_event(at(78), fetching),
        ],
    )
    .await;

    let serving_node_1 = send_events(
        &mut node_2,
        &[common::receiving_shard_request_event(at(4), [1; 32])],
    )
    .await[0];
    send_events(
        &mut node_2,
        &[common::shard_request_received_event(
            at(7),
            serving_node_1,
            ERASURE_ROOT_1,
            1,
        )],
    )
    .await;
    let serving_node_3 = send_events(
        &mut node_2,
        &[common::receiving_shard_request_event(at(11), [3; 32])],
    )
    .await[0];
    send_events(
        &mut node_2,
        &[
            common::shard_request_received_event(at(22), serving_node_3, ERASURE_ROOT_1, 3),
            common::shards_transferred_event(at(29), serving_node_1),
            common::shards_transferred_event(at(77), serving_node_3),
            common::preimage_announced_event(at(100), 7),
            common::preimage_announced_event(at(200), 7),
            Event::AnnouncedPreimageForgotten {
                timestamp: at(300),
                service: 7,
                hash: [0xCC; 32],
                length: 1024,
                reason: AnnouncedPreimageForgetReason::ProvidedOnChain,
            },
        ],
    )
    .await;

    let request = send_events(
        &mut node_4,
        &[common::sending_shard_request_event(
            at(12),
            [2; 32],
            ERASURE_ROOT_1,
            4,
        )],
    )
    .await[0];
    send_events(
        &mut node_4,
        &[
            common::shard_request_failed_event_with_id(at(1512), request, "timeout"),
            Event::PreimageAnnouncementFailed {
                timestamp: at(1600),
                peer: [5; 32],
                announcer: ConnectionSide::Remote,
                reason: BoundedString::new("stream reset").unwrap(),
            },
        ],
    )
    .await;
    vec![node_1, node_2, node_3, node_4]
}

/// One node's da-stats row with every count zero and no latency samples.
fn idle_da_stats(node_id: u8) -> Value {
    json!({
        "node_id": common::node_id_hex(node_id),
        "shard_requests_sent": 0,
        "shard_requests_received": 0,
        "shard_sent_confirmed": 0,
        "shard_received_confirmed": 0,
        "shards_transferred": 0,
        "shard_failures": 0,
        "preimage_ann_failures": 0,
        "preimages_announced": 0,
        "preimages_forgotten": 0,
        "assurer_avg_latency_ms": null,
        "assurer_latency_samples": 0,
        "guarantor_avg_latency_ms": null,
        "guarantor_latency_samples": 0,
        "active_shards": 0,
    })
}

fn with_fields(mut row: Value, fields: Value) -> Value {
    for (key, value) in fields.as_object().unwrap() {
        row[key] = value.clone();
    }
    row
}

/// Each node's shard work is counted from the side it played: node 3 both
/// fetches as an assurer and serves as a guarantor, so it has both averages and
/// two transfers. A failed request still counts its time to failure in the
/// assurer average. The busiest transferrers come first, and `node` keeps one node.
#[tokio::test]
async fn test_grafana_da_stats() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = send_shard_distribution(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let node_3 = with_fields(
        idle_da_stats(3),
        json!({
            "shard_requests_sent": 1,
            "shard_requests_received": 1,
            "shard_sent_confirmed": 1,
            "shard_received_confirmed": 1,
            "shards_transferred": 2,
            "assurer_avg_latency_ms": 70.0,
            "assurer_latency_samples": 1,
            "guarantor_avg_latency_ms": 5.0,
            "guarantor_latency_samples": 1,
            "active_shards": 1,
        }),
    );
    let mut expected = vec![
        with_fields(
            idle_da_stats(1),
            json!({
                "shard_requests_sent": 2,
                "shard_sent_confirmed": 2,
                "shards_transferred": 2,
                "assurer_avg_latency_ms": 40.0,
                "assurer_latency_samples": 2,
            }),
        ),
        with_fields(
            idle_da_stats(2),
            json!({
                "shard_requests_received": 2,
                "shard_received_confirmed": 2,
                "shards_transferred": 2,
                "preimages_announced": 2,
                "preimages_forgotten": 1,
                "guarantor_avg_latency_ms": 7.0,
                "guarantor_latency_samples": 2,
                "active_shards": 2,
            }),
        ),
        node_3.clone(),
    ];
    let node_4 = with_fields(
        idle_da_stats(4),
        json!({
            "shard_requests_sent": 1,
            "shard_failures": 1,
            "preimage_ann_failures": 1,
            "assurer_avg_latency_ms": 1500.0,
            "assurer_latency_samples": 1,
        }),
    );

    let path = format!("/api/grafana/da-stats?{}", time_range_params());
    let mut rows = get_json(&server, &path).await.as_array().unwrap().clone();
    assert_eq!(rows.pop(), Some(node_4));
    rows.sort_by_key(|row| row["node_id"].as_str().unwrap().to_string());
    expected.sort_by_key(|row| row["node_id"].as_str().unwrap().to_string());
    assert_eq!(rows, expected);

    let path = format!(
        "/api/grafana/da-stats?node={}&{}",
        common::node_id_hex(3),
        time_range_params()
    );
    assert_eq!(get_json(&server, &path).await, json!([node_3]));
}

/// DA statistics are kept per node, with no core, and each count has its own
/// event types, so neither a core nor an event type can be filtered on.
#[tokio::test]
#[ignore = "bug: da-stats ignores core and event_type"]
async fn test_grafana_da_stats_rejects_core_and_event_type() {
    let (server, _telemetry, _port, _store) = setup_test_api().await;
    assert_rejects_params(
        &server,
        "/api/grafana/da-stats",
        &["core=3", "event_type=125"],
    )
    .await;
}

/// Shard latencies of all nodes are pooled per side and reported as the upper
/// edge of their histogram bucket. Assurer round-trips 30, 50, 70 and 1500 ms
/// (the failure): median in 50-100 ms, slowest in 1-2 s. Guarantor intake 3, 5
/// and 11 ms: median in 5-10 ms, slowest in 10-25 ms.
#[tokio::test]
async fn test_grafana_shard_latency() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = send_shard_distribution(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/shard-latency?{}&interval=1m",
        time_range_params()
    );
    assert_eq!(
        single_bucket(&get_json(&server, &path).await),
        json!({
            "assurer_p50": 100,
            "assurer_p75": 100,
            "assurer_p95": 2000,
            "assurer_p99": 2000,
            "assurer_p100": 2000,
            "assurer_samples": 4,
            "guarantor_p50": 10,
            "guarantor_p75": 25,
            "guarantor_p95": 25,
            "guarantor_p99": 25,
            "guarantor_p100": 25,
            "guarantor_samples": 3,
            "failed_count": 1,
        })
    );
}

/// Shard latency histograms are kept per node, with no core to filter on.
#[tokio::test]
#[ignore = "bug: shard-latency ignores core"]
async fn test_grafana_shard_latency_rejects_core() {
    let (server, _telemetry, _port, _store) = setup_test_api().await;
    assert_rejects_params(&server, "/api/grafana/shard-latency", &["core=3"]).await;
}

// ─────────────────────────────────────────────────────────────────────────────
// Guarantee Convergence — multi-core slot summary
// ─────────────────────────────────────────────────────────────────────────────

/// Two guarantors on different cores build guarantees in the same slot: the
/// slot summary counts both, the detail lists each with its two receivers, and
/// a work-package or core filter narrows the detail to that one guarantee.
#[tokio::test]
async fn test_grafana_guarantee_convergence_multi_core_slot_summary() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = send_guarantees_in_one_slot(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/guarantee-convergence?{}", time_range_params());
    let slots = get_json(&server, &path).await;
    assert_eq!(slots.as_array().unwrap().len(), 1);
    assert_eq!(slots[0]["guarantee_count"], 2);

    let path = format!(
        "/api/grafana/guarantee-convergence/detail?{}",
        time_range_params()
    );
    let slot = slots[0]["slot"].as_i64().unwrap();
    let mut slots_cores_and_receivers: Vec<(i64, i64, i64)> = get_json(&server, &path)
        .await
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["slot"].as_i64().unwrap(),
                row["core"].as_i64().unwrap(),
                row["node_count"].as_i64().unwrap(),
            )
        })
        .collect();
    slots_cores_and_receivers.sort();
    assert_eq!(slots_cores_and_receivers, [(slot, 3, 2), (slot, 5, 2)]);

    let path = format!(
        "/api/grafana/guarantee-convergence/detail?core=5&{}",
        time_range_params()
    );
    let core_5 = get_json(&server, &path).await;
    assert_eq!(core_5.as_array().unwrap().len(), 1);
    assert_eq!(core_5[0]["builder_node_id"], common::node_id_hex(2));
    assert_eq!(core_5[0]["wp_hash"], hex::encode(wp_hash(2)));

    let path = format!(
        "/api/grafana/guarantee-convergence/detail?wp_hash={}&{}",
        hex::encode(wp_hash(1)),
        time_range_params()
    );
    let filtered = get_json(&server, &path).await;
    assert_eq!(filtered.as_array().unwrap().len(), 1);
    assert_eq!(
        filtered[0]["work_report_hash"],
        hex::encode(report_hash(wp_hash(1)))
    );
}

/// The work-package filter accepts a `0x`-prefixed hash like the other endpoints do.
#[tokio::test]
#[ignore = "bug: guarantee-convergence/detail ignores a 0x-prefixed wp_hash"]
async fn test_grafana_guarantee_convergence_detail_wp_hash_with_0x_prefix() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = send_guarantees_in_one_slot(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/guarantee-convergence/detail?wp_hash=0x{}&{}",
        hex::encode(wp_hash(1)),
        time_range_params()
    );
    let filtered = get_json(&server, &path).await;
    assert_eq!(filtered.as_array().unwrap().len(), 1);
    assert_eq!(
        filtered[0]["work_report_hash"],
        hex::encode(report_hash(wp_hash(1)))
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Assurance Convergence — pending buffer path (receiver before sender)
// ─────────────────────────────────────────────────────────────────────────────

/// Receptions reported before the sender's DistributingAssurance are kept and
/// measured once the sender reports, as if they had arrived in order.
#[tokio::test]
async fn test_grafana_assurance_convergence_pending_buffer() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let slot = slot_at(rotation_start(1));
    let anchor = common::block_hash(slot);
    let distributed_at = slot_start(slot) + millis(1000);
    let mut nodes = Vec::new();
    for node_id in 1..=4 {
        nodes.push(connect_test_node(port, node_id, &telemetry).await);
    }
    send_block(&mut nodes, 1, slot).await;
    for (receiver, delay) in [(2, 100), (3, 150), (4, 250)] {
        let received =
            common::assurance_received_event_with(distributed_at + millis(delay), anchor, [1; 32]);
        send_events(&mut nodes[receiver - 1], &[received]).await;
    }
    send_events(
        &mut nodes[0],
        &[common::distributing_assurance_event(distributed_at, anchor)],
    )
    .await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/assurance-convergence?{}", time_range_params());
    assert_eq!(
        get_json(&server, &path).await,
        json!([{
            "anchor": hex::encode(anchor),
            "slot": slot,
            "slot_timestamp": json_time(slot_start(slot)),
            "sender_count": 1,
            "receiver_count": 3,
            "p50_ms": 150,
            "p75_ms": 250,
            "p95_ms": 250,
            "p99_ms": 250,
            "p100_ms": 250,
            "dist_start_p50_ms": 0,
            "dist_start_p95_ms": 0,
            "dist_start_p99_ms": 0,
            "dist_start_p100_ms": 0,
            "first_distributed_at": json_time(distributed_at),
            "last_distributed_at": json_time(distributed_at),
        }])
    );

    let path = format!(
        "/api/grafana/assurance-convergence/senders?{}",
        time_range_params()
    );
    assert_eq!(
        get_json(&server, &path).await,
        json!([assurance_sender_row(slot, 1, 1000, 150, 250)])
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Phase 3: New grafana endpoint tests
// ─────────────────────────────────────────────────────────────────────────────

/// Each category weighs its failures against all its counted events, and the
/// nodes with failures are listed worst first: node 2 authored a block and
/// failed twice to fetch a shard from guarantor 1, whose work package 2 failed.
/// The recent failures list each failure event newest first, with its reason.
#[tokio::test]
async fn test_grafana_failure_rates() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let (mut nodes, submitted_at) = send_work_packages_on_two_cores(port, &telemetry).await;
    let block_slot = slot_at(submitted_at) + 2;
    send_block(&mut nodes, 2, block_slot).await;
    let first_request_at = slot_start(block_slot + 1);
    let mut shard_failed_at = Vec::new();
    for requested_at in [first_request_at, first_request_at + millis(1000)] {
        let request_id = send_events(
            &mut nodes[1],
            &[common::sending_shard_request_event(
                requested_at,
                [1; 32],
                [0xEE; 32],
                2,
            )],
        )
        .await[0];
        let failed_at = requested_at + millis(500);
        send_events(
            &mut nodes[1],
            &[common::shard_request_failed_event_with_id(
                failed_at, request_id, "timeout",
            )],
        )
        .await;
        shard_failed_at.push(failed_at);
    }
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/failure-rates?{}", time_range_params());
    let category = |name: &str, attempts: u64, failures: u64, rate: f64| json!({ "category": name, "attempts": attempts, "failures": failures, "rate": rate });
    let node = |node_id: u8, total_events: u64, failures: u64| {
        json!({
            "node_id": common::node_id_hex(node_id),
            "total_events": total_events,
            "failures": failures,
            "failure_rate": failures as f64 / total_events as f64,
        })
    };
    let failure = |node_id: u8, event_type: u8, event_name: &str, at: u64, reason: &str| {
        json!({
            "event_type": event_type,
            "event_name": event_name,
            "node_id": common::node_id_hex(node_id),
            "timestamp": json_time(at),
            "reason": reason,
        })
    };
    let wp_failed_at = stage_at(submitted_at + SLOT_MICROS, Stage::Authorized);
    assert_eq!(
        get_json(&server, &path).await,
        json!({
            "overall": { "total_events": 12, "failed_events": 3, "failure_rate": 0.25 },
            "by_category": [
                category("block_authoring", 2, 0, 0.0),
                category("tickets", 0, 0, 0.0),
                category("work_packages", 4, 1, 0.25),
                category("guarantees", 2, 0, 0.0),
                category("shards", 4, 2, 0.5),
                category("assurances", 0, 0, 0.0),
            ],
            "by_node": [node(2, 7, 2), node(1, 5, 1)],
            "recent_failures": [
                failure(2, 122, "ShardRequestFailed", shard_failed_at[1], "timeout"),
                failure(2, 122, "ShardRequestFailed", shard_failed_at[0], "timeout"),
                failure(1, 92, "WorkPackageFailed", wp_failed_at, "authorization failed"),
            ],
        })
    );
}

/// A node filter weighs only that node's events: guarantor 1 received two work
/// packages, one of which failed, and built and distributed a guarantee. The
/// categories fix their own event types, so an event type is refused; only some
/// categories are per core, so `core` is too.
#[tokio::test]
#[ignore = "bug: failure-rates ignores node, core and event_type"]
async fn test_grafana_failure_rates_filters() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let (_nodes, submitted_at) = send_work_packages_on_two_cores(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let category = |name: &str, attempts: u64, failures: u64, rate: f64| json!({ "category": name, "attempts": attempts, "failures": failures, "rate": rate });
    let path = format!("/api/grafana/failure-rates?{}", node_filter(1));
    assert_eq!(
        get_json(&server, &path).await,
        json!({
            "overall": { "total_events": 5, "failed_events": 1, "failure_rate": 0.2 },
            "by_category": [
                category("block_authoring", 0, 0, 0.0),
                category("tickets", 0, 0, 0.0),
                category("work_packages", 3, 1, 1.0 / 3.0),
                category("guarantees", 2, 0, 0.0),
                category("shards", 0, 0, 0.0),
                category("assurances", 0, 0, 0.0),
            ],
            "by_node": [{
                "node_id": common::node_id_hex(1),
                "total_events": 5,
                "failures": 1,
                "failure_rate": 0.2,
            }],
            "recent_failures": [{
                "event_type": 92,
                "event_name": "WorkPackageFailed",
                "node_id": common::node_id_hex(1),
                "timestamp": json_time(stage_at(submitted_at + SLOT_MICROS, Stage::Authorized)),
                "reason": "authorization failed",
            }],
        })
    );
    assert_rejects_params(
        &server,
        "/api/grafana/failure-rates",
        &["core=3", "event_type=92"],
    )
    .await;
}

/// Within a bucket each node counts at its highest best block; a node at
/// most two slots behind the network's highest counts as synced.
#[tokio::test]
async fn test_grafana_sync_timeline() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let first_slot = slot_at(rotation_start(1));
    let network_slot = first_slot + 3;
    let mut nodes = Vec::new();
    for (node_id, best_slots) in [
        (1, vec![network_slot - 1, network_slot]),
        (2, vec![network_slot - 2]),
        (3, vec![first_slot]),
    ] {
        let mut node = connect_test_node(port, node_id, &telemetry).await;
        let best_blocks: Vec<Event> = best_slots
            .into_iter()
            .map(|slot| {
                let became_best_at = slot_start(slot) + millis(900 + 10 * u64::from(node_id));
                common::best_block_event_with_hash(became_best_at, slot, common::block_hash(slot))
            })
            .collect();
        send_events(&mut node, &best_blocks).await;
        nodes.push(node);
    }
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/sync-timeline?{}", time_range_params());
    let bucket = single_bucket(&get_json(&server, &path).await);
    assert_approx(&bucket["sync_percentage"], 200.0 / 3.0);
    assert_eq!(
        with_fields(bucket, json!({ "sync_percentage": null })),
        json!({
            "total_nodes": 3,
            "synced_nodes": 2,
            "behind_nodes": 1,
            "sync_percentage": null,
            "network_slot": network_slot,
        })
    );
}

/// A node filter follows that node alone. Whether node 2, three slots behind
/// node 1, then counts as synced is left open: it depends on whether the
/// network slot stays network-wide. Sync is measured from BestBlockChanged(11)
/// only and in a fixed shape, so `core`, `event_types` and `group_by` are refused.
#[tokio::test]
#[ignore = "bug: sync-timeline ignores node, core, event_types and group_by"]
async fn test_grafana_sync_timeline_filters() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let slot = slot_at(rotation_start(1));
    let reported_at = slot_start(slot) + millis(900);
    let mut nodes = Vec::new();
    for (node_id, best_slot) in [(1, slot), (2, slot - 3)] {
        let mut node = connect_test_node(port, node_id, &telemetry).await;
        let best_block = common::best_block_event_with_hash(
            reported_at,
            best_slot,
            common::block_hash(best_slot),
        );
        send_events(&mut node, &[best_block]).await;
        nodes.push(node);
    }
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/sync-timeline?{}", node_filter(2));
    assert_eq!(
        single_bucket(&get_json(&server, &path).await)["total_nodes"],
        1
    );
    assert_rejects_params(
        &server,
        "/api/grafana/sync-timeline",
        &["core=3", "event_types=11", "group_by=node_id"],
    )
    .await;
}

fn peer_address(node_id: u8) -> PeerAddress {
    let mut ipv6 = [0; 16];
    ipv6[15] = node_id;
    PeerAddress { ipv6, port: 30333 }
}

/// Node `from` opens a peer connection to node `to` at `at`, and both report
/// it: `from` as outgoing, `to` as incoming.
async fn send_peer_connection(nodes: &mut [TestNode], from: u8, to: u8, at: u64) {
    let dialer = &mut nodes[usize::from(from) - 1];
    let to_details = PeerDetails {
        peer_id: [to; 32],
        peer_address: peer_address(to),
    };
    let connecting_id = send_events(
        dialer,
        &[Event::ConnectingOut {
            timestamp: at,
            to: to_details,
        }],
    )
    .await[0];
    send_events(
        dialer,
        &[Event::ConnectedOut {
            timestamp: at + millis(20),
            connecting_id,
        }],
    )
    .await;
    let listener = &mut nodes[usize::from(to) - 1];
    let connecting_id = send_events(
        listener,
        &[Event::ConnectingIn {
            timestamp: at + millis(5),
            from: peer_address(from),
        }],
    )
    .await[0];
    send_events(
        listener,
        &[Event::ConnectedIn {
            timestamp: at + millis(15),
            connecting_id,
            peer_id: [from; 32],
        }],
    )
    .await;
}

/// The timeline counts peer connections each side reported as established
/// (two connections, four reports), the reported disconnections and the
/// nodes reporting either. The health stats count telemetry sessions instead:
/// node 3 stopped reporting but is still known.
#[tokio::test]
async fn test_grafana_connections_timeline() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut nodes = Vec::new();
    for node_id in 1..=3 {
        nodes.push(connect_test_node(port, node_id, &telemetry).await);
    }
    let connected_at = rotation_start(1);
    send_peer_connection(&mut nodes, 1, 2, connected_at).await;
    send_peer_connection(&mut nodes, 3, 1, connected_at + millis(100)).await;
    let disconnected_at = connected_at + 2 * SLOT_MICROS;
    for (node, peer) in [(0, 2), (1, 1)] {
        let disconnected = common::disconnected_event(disconnected_at, [peer; 32]);
        send_events(&mut nodes[node], &[disconnected]).await;
    }
    common::flush_all(&telemetry).await;
    drop(nodes.pop());
    common::wait_for_connections(&telemetry, 2).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/connections-timeline?{}", time_range_params());
    let json = get_json(&server, &path).await;
    assert_eq!(
        single_bucket(&json["timeline"]),
        json!({
            "connections": 4,
            "disconnections": 2,
            "active_nodes": 3,
        })
    );
    assert_eq!(
        json["health_stats"],
        json!({
            "total_nodes_seen": 3,
            "currently_connected": 2,
        })
    );
}

/// A node filter counts only the peer links that node reported: node 2 lost
/// one peer, node 1 two. The timeline has fixed event types and shape and peer
/// links belong to no core, so `core`, `event_types` and `group_by` are refused.
#[tokio::test]
#[ignore = "bug: connections-timeline ignores node, core, event_types and group_by"]
async fn test_grafana_connections_timeline_filters() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let dropped_at = rotation_start(1);
    let mut nodes = Vec::new();
    for (node_id, peers) in [(1, vec![3, 4]), (2, vec![3])] {
        let mut node = connect_test_node(port, node_id, &telemetry).await;
        for (offset, peer) in (0..).zip(peers) {
            let disconnected = common::disconnected_event(dropped_at + millis(offset), [peer; 32]);
            send_events(&mut node, &[disconnected]).await;
        }
        nodes.push(node);
    }
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/connections-timeline?{}", node_filter(2));
    assert_eq!(
        single_bucket(&get_json(&server, &path).await["timeline"]),
        json!({
            "connections": 0,
            "disconnections": 1,
            "active_nodes": 1,
        })
    );
    assert_rejects_params(
        &server,
        "/api/grafana/connections-timeline",
        &["core=3", "event_types=27", "group_by=node_id"],
    )
    .await;
}

/// One guarantee distributed cleanly: the guarantor builds it, sends it to one
/// validator and finishes distributing; the validator receives it.
async fn distribute_one_guarantee(port: u16, telemetry: &Arc<TelemetryServer>) -> Vec<TestNode> {
    let mut guarantor = connect_test_node(port, 1, telemetry).await;
    let mut validator = connect_test_node(port, 2, telemetry).await;
    let submitted_at = rotation_start(1);
    let submission_id = send_work_package(
        &mut guarantor,
        submitted_at,
        5,
        wp_hash(1),
        Stage::ReportBuilt,
    )
    .await;
    let built_at = stage_at(submitted_at, Stage::GuaranteeBuilt);
    let built_id = send_events(
        &mut guarantor,
        &[common::guarantee_built_event_with_hash(
            built_at,
            submission_id,
            report_hash(wp_hash(1)),
            slot_at(built_at),
        )],
    )
    .await[0];
    let sending_id = send_events(
        &mut guarantor,
        &[common::sending_guarantee_event_to(
            built_at + millis(10),
            built_id,
            [2; 32],
        )],
    )
    .await[0];
    receive_guarantee(
        &mut validator,
        1,
        built_at + millis(50),
        built_at,
        wp_hash(1),
    )
    .await;
    send_events(
        &mut guarantor,
        &[
            common::guarantee_sent_event(built_at + millis(60), sending_id),
            common::guarantees_distributed_event(built_at + millis(100), submission_id),
        ],
    )
    .await;
    vec![guarantor, validator]
}

/// Guarantee totals count each distribution step once.
#[tokio::test]
async fn test_grafana_guarantees() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = distribute_one_guarantee(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/guarantees?{}", time_range_params());
    assert_eq!(
        get_json(&server, &path).await["totals"],
        json!({
            "built": 1,
            "sending": 1,
            "send_failed": 0,
            "sent": 1,
            "distributed": 1,
            "receiving": 1,
            "receive_failed": 0,
            "received": 1,
            "discarded": 0,
        })
    );
}

/// A send that started and finished without failing is a fully successful
/// send, and likewise on the receiving side.
#[tokio::test]
#[ignore = "bug: guarantees success rates count the start of each send/receive as an attempt of its own: 0.5 instead of 1.0"]
async fn test_grafana_guarantees_clean_distribution_succeeds() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = distribute_one_guarantee(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/guarantees?{}", time_range_params());
    assert_eq!(
        get_json(&server, &path).await["success_rates"],
        json!({"send_success_rate": 1.0, "receive_success_rate": 1.0})
    );
}

/// A node filter counts only that node's distribution steps: the guarantor's,
/// without the validator's receiving. Each total has its own event type, so an
/// event type is refused; only some steps are per core, so `core` is too.
#[tokio::test]
#[ignore = "bug: guarantees ignores node, core and event_type"]
async fn test_grafana_guarantees_filters() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = distribute_one_guarantee(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/guarantees?{}", node_filter(1));
    assert_eq!(
        get_json(&server, &path).await["totals"],
        json!({
            "built": 1,
            "sending": 1,
            "send_failed": 0,
            "sent": 1,
            "distributed": 1,
            "receiving": 0,
            "receive_failed": 0,
            "received": 0,
            "discarded": 0,
        })
    );
    assert_rejects_params(
        &server,
        "/api/grafana/guarantees",
        &["core=3", "event_type=105"],
    )
    .await;
}

/// A guarantor's row counts the guarantees it built on every core and lists
/// those cores.
#[tokio::test]
async fn test_grafana_guarantees_by_guarantor() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = send_guarantees_on_two_cores(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/guarantees/by-guarantor?{}",
        time_range_params()
    );
    let json = get_json(&server, &path).await;
    assert_eq!(json["total_guarantors"], 1);
    let guarantor = &json["guarantors"][0];
    assert_eq!(guarantor["node_id"], common::node_id_hex(1));
    assert_eq!(guarantor["guarantee_count"], 3);
    assert_eq!(guarantor["cores_active"], json!([3, 5]));
}

/// `primary_core` is the core the guarantor built the most guarantees for.
#[tokio::test]
#[ignore = "bug: guarantees/by-guarantor primary_core is the lowest core, not the most active"]
async fn test_grafana_guarantees_by_guarantor_primary_core_is_most_active() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = send_guarantees_on_two_cores(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/guarantees/by-guarantor?{}",
        time_range_params()
    );
    let json = get_json(&server, &path).await;
    assert_eq!(json["guarantors"][0]["primary_core"], 5);
}

/// Node and core filters narrow the guarantors to those that built guarantees
/// on that node or core: guarantor 2 on core 5, guarantor 1 on core 3. The
/// rows count GuaranteeBuilt(105) only, so an event type is refused.
#[tokio::test]
#[ignore = "bug: guarantees/by-guarantor ignores node, core and event_type"]
async fn test_grafana_guarantees_by_guarantor_filters() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = send_guarantees_in_one_slot(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let without_last_guarantee = |mut json: Value| {
        for row in json["guarantors"].as_array_mut().unwrap() {
            row.as_object_mut().unwrap().remove("last_guarantee");
        }
        json
    };
    let guarantor = |node_id: u8, core: u16| {
        json!({
            "guarantors": [{
                "node_id": common::node_id_hex(node_id),
                "primary_core": core,
                "guarantee_count": 1,
                "cores_active": [core],
            }],
            "total_guarantors": 1,
        })
    };
    let path = format!("/api/grafana/guarantees/by-guarantor?{}", node_filter(2));
    assert_eq!(
        without_last_guarantee(get_json(&server, &path).await),
        guarantor(2, 5)
    );
    let path = format!(
        "/api/grafana/guarantees/by-guarantor?{}&core=3",
        time_range_params()
    );
    assert_eq!(
        without_last_guarantee(get_json(&server, &path).await),
        guarantor(1, 3)
    );
    assert_rejects_params(
        &server,
        "/api/grafana/guarantees/by-guarantor",
        &["event_type=105"],
    )
    .await;
}

/// Work-package totals: one submission that went through every stage on core 2.
#[tokio::test]
async fn test_grafana_wp_stats() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut node = connect_test_node(port, 1, &telemetry).await;
    send_work_package(
        &mut node,
        rotation_start(1),
        2,
        wp_hash(1),
        Stage::Distributed,
    )
    .await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/wp-stats?{}", time_range_params());
    assert_eq!(
        get_json(&server, &path).await,
        json!({
            "totals": {
                "submissions": 1,
                "being_shared": 0,
                "duplicates": 0,
                "received": 1,
                "authorized": 1,
                "refined": 1,
                "report_built": 1,
                "guarantee_built": 1,
                "distributed": 1,
                "failed": 0,
            },
            "by_core": [{"core": 2, "count": 1}],
        })
    );
}

/// A node filter counts only the work packages that node was submitted and
/// received: guarantor 2's one, refined. The totals have fixed event types, so
/// an event type is refused; only some totals are per core, so `core` is too.
#[tokio::test]
#[ignore = "bug: wp-stats ignores node, core and event_type"]
async fn test_grafana_wp_stats_filters() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = send_work_packages_on_two_cores(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/wp-stats?{}", node_filter(2));
    assert_eq!(
        get_json(&server, &path).await,
        json!({
            "totals": {
                "submissions": 1,
                "being_shared": 0,
                "duplicates": 0,
                "received": 1,
                "authorized": 1,
                "refined": 1,
                "report_built": 0,
                "guarantee_built": 0,
                "distributed": 0,
                "failed": 0,
            },
            "by_core": [{"core": 5, "count": 1}],
        })
    );
    assert_rejects_params(
        &server,
        "/api/grafana/wp-stats",
        &["core=3", "event_type=90"],
    )
    .await;
}

/// Only nodes that built guarantees are listed, each with every guarantee it
/// built across all of its cores.
#[tokio::test]
async fn test_grafana_validators_cores() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = send_guarantees_on_two_cores(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/validators/cores?{}", time_range_params());
    let json = get_json(&server, &path).await;
    assert_eq!(json.as_array().unwrap().len(), 1);
    assert_eq!(json[0]["node_id"], common::node_id_hex(1));
    assert_eq!(json[0]["guarantee_count"], 3);
}

/// `primary_core` is the core the node built the most guarantees for.
#[tokio::test]
#[ignore = "bug: validators/cores primary_core is the least active core, not the most active"]
async fn test_grafana_validators_cores_primary_core_is_most_active() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = send_guarantees_on_two_cores(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/validators/cores?{}", time_range_params());
    let json = get_json(&server, &path).await;
    assert_eq!(json[0]["primary_core"], 5);
}

/// Node and core filters narrow the list to the guarantors that built
/// guarantees on that node or core. The rows count GuaranteeBuilt(105) only,
/// so an event type is refused.
#[tokio::test]
#[ignore = "bug: validators/cores ignores node, core and event_type"]
async fn test_grafana_validators_cores_filters() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = send_guarantees_in_one_slot(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let validator = |node_id: u8, core: u16| {
        json!([{
            "node_id": common::node_id_hex(node_id),
            "primary_core": core,
            "guarantee_count": 1,
        }])
    };
    let path = format!("/api/grafana/validators/cores?{}", node_filter(2));
    assert_eq!(get_json(&server, &path).await, validator(2, 5));
    let path = format!(
        "/api/grafana/validators/cores?{}&core=3",
        time_range_params()
    );
    assert_eq!(get_json(&server, &path).await, validator(1, 3));
    assert_rejects_params(
        &server,
        "/api/grafana/validators/cores",
        &["event_type=105"],
    )
    .await;
}

// ─────────────────────────────────────────────────────────────────────────────
// Phase 4: Moderate endpoint tests
// ─────────────────────────────────────────────────────────────────────────────

/// Each work package shows the furthest stage it reached, newest first; the
/// summary counts where they stopped, `reached` counts every stage they
/// passed, and both authorized work packages took 100 ms to authorize.
#[tokio::test]
async fn test_grafana_wp_active() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut node = connect_test_node(port, 1, &telemetry).await;
    let rotation = rotation_start(1);
    for (slot, id, last) in [
        (0, 1, Stage::Authorized),
        (1, 2, Stage::Received),
        (2, 3, Stage::Distributed),
    ] {
        send_work_package(
            &mut node,
            rotation + slot * SLOT_MICROS,
            3,
            wp_hash(id),
            last,
        )
        .await;
    }
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/wp-active?{}", time_range_params());
    let json = get_json(&server, &path).await;
    let stages: Vec<(String, i64)> = json["work_packages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|wp| {
            (
                wp["wp_hash"].as_str().unwrap().to_string(),
                wp["stage"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        stages,
        [
            (hex::encode(wp_hash(3)), 5),
            (hex::encode(wp_hash(2)), 0),
            (hex::encode(wp_hash(1)), 1),
        ]
    );
    assert_eq!(
        json["summary"],
        json!({
            "total": 3,
            "at_received": 1,
            "at_authorized": 1,
            "at_refined": 0,
            "at_report_built": 0,
            "at_guarantee_built": 0,
        })
    );
    assert_eq!(
        json["reached"],
        json!({
            "received": 3,
            "authorized": 2,
            "refined": 1,
            "report_built": 1,
            "guarantee_built": 1,
            "distributed": 1,
            "failed": 0,
        })
    );
    assert_approx(
        &json["stage_duration_percentiles"]["authorize_p50_ms"],
        100.0,
    );
}

/// Node and core filters narrow the list and every summary to the work
/// packages that node received or that core worked on. Stages are fixed, so an
/// event type is refused.
#[tokio::test]
#[ignore = "bug: wp-active ignores node, core and event_type"]
async fn test_grafana_wp_active_filters() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = send_work_packages_on_two_cores(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let overview = |json: Value| {
        let stages: Vec<Value> = json["work_packages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|wp| json!([wp["wp_hash"], wp["stage"]]))
            .collect();
        json!({
            "stages": stages,
            "summary": json["summary"],
            "reached": json["reached"],
            "failure_breakdown": json["failure_breakdown"],
        })
    };
    let path = format!("/api/grafana/wp-active?{}", node_filter(2));
    assert_eq!(
        overview(get_json(&server, &path).await),
        json!({
            "stages": [[hex::encode(wp_hash(3)), 2]],
            "summary": {
                "total": 1,
                "at_received": 0,
                "at_authorized": 0,
                "at_refined": 1,
                "at_report_built": 0,
                "at_guarantee_built": 0,
            },
            "reached": {
                "received": 1,
                "authorized": 1,
                "refined": 1,
                "report_built": 0,
                "guarantee_built": 0,
                "distributed": 0,
                "failed": 0,
            },
            "failure_breakdown": [],
        })
    );
    let path = format!("/api/grafana/wp-active?{}&core=3", time_range_params());
    assert_eq!(
        overview(get_json(&server, &path).await),
        json!({
            "stages": [[hex::encode(wp_hash(2)), 0], [hex::encode(wp_hash(1)), 5]],
            "summary": {
                "total": 2,
                "at_received": 1,
                "at_authorized": 0,
                "at_refined": 0,
                "at_report_built": 0,
                "at_guarantee_built": 0,
            },
            "reached": {
                "received": 2,
                "authorized": 1,
                "refined": 1,
                "report_built": 1,
                "guarantee_built": 1,
                "distributed": 1,
                "failed": 1,
            },
            "failure_breakdown": [{"reason": "authorization failed", "count": 1}],
        })
    );
    assert_rejects_params(&server, "/api/grafana/wp-active", &["event_type=94"]).await;
}

/// Looking a work package up by hash, with or without `0x`, returns its
/// pipeline timeline and the guarantor's events about it in time order; one
/// still refining has no report or failure yet. An unknown hash has neither,
/// and a hash that is not hex is refused.
#[tokio::test]
async fn test_grafana_wp_detail() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut node = connect_test_node(port, 1, &telemetry).await;
    let submitted_at = rotation_start(1);
    send_work_package(&mut node, submitted_at, 5, wp_hash(1), Stage::Refined).await;
    common::flush_all(&telemetry).await;

    let hash = hex::encode(wp_hash(1));
    let json = get_json(&server, &format!("/api/grafana/wp/{hash}")).await;
    assert_eq!(
        json["summary"],
        wp_timeline(1, submitted_at, Stage::Refined)
    );
    let events: Vec<Value> = json["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|event| json!([event["event_type"], event["ts"], event["node_id"]]))
        .collect();
    let event = |event_type: u8, stage: Stage| {
        json!([
            event_type,
            json_time(stage_at(submitted_at, stage)),
            common::node_id_hex(1)
        ])
    };
    assert_eq!(
        events,
        [
            event(94, Stage::Received),
            event(95, Stage::Authorized),
            event(101, Stage::Refined),
        ]
    );
    assert_eq!(
        get_json(&server, &format!("/api/grafana/wp/0x{hash}")).await,
        json
    );

    let unknown = hex::encode(wp_hash(2));
    assert_eq!(
        get_json(&server, &format!("/api/grafana/wp/{unknown}")).await,
        json!({ "summary": null, "events": [] })
    );
    let status = server.get("/api/grafana/wp/not-hex").await.status_code();
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// Block totals count each lifecycle event once and credit the authored
/// block to its author.
#[tokio::test]
async fn test_grafana_blocks_summary() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut node = connect_test_node(port, 1, &telemetry).await;
    let slot = slot_at(rotation_start(1)) + 2;
    let slot_start = u64::from(slot) * SLOT_MICROS;
    let authoring_id = send_events(
        &mut node,
        &[common::authoring_event(slot_start + millis(100), slot)],
    )
    .await[0];
    send_events(
        &mut node,
        &[
            common::authored_event_with_hash(
                slot_start + millis(900),
                authoring_id,
                common::block_hash(slot),
            ),
            common::best_block_event_with_hash(
                slot_start + millis(901),
                slot,
                common::block_hash(slot),
            ),
            common::finalized_block_event_with_hash(
                slot_start + millis(950),
                slot - 2,
                common::block_hash(slot - 2),
            ),
        ],
    )
    .await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/blocks/summary?{}", time_range_params());
    let json = get_json(&server, &path).await;
    assert_eq!(
        json["totals"],
        json!({
            "authoring_started": 1,
            "authoring_failed": 0,
            "authored": 1,
            "importing": 0,
            "verification_failed": 0,
            "verified": 0,
            "execution_failed": 0,
            "executed": 0,
            "best_block_changes": 1,
            "finalized_block_changes": 1,
        })
    );
    assert_eq!(
        json["authoring_by_node"],
        json!([{"node_id": common::node_id_hex(1), "blocks_authored": 1}])
    );
}

/// The chain state is the highest best and finalized slot any node reported,
/// even when other nodes lag behind; without live tracking it is unknown.
#[tokio::test]
async fn test_grafana_blocks_summary_chain() {
    let tracker = Arc::new(MetricsTracker::new());
    let (server, telemetry, port, _store) =
        setup_test_api_with_tracker(Some(Arc::clone(&tracker))).await;
    let mut nodes = vec![
        connect_test_node(port, 1, &telemetry).await,
        connect_test_node(port, 2, &telemetry).await,
    ];
    let best_slot = slot_at(rotation_start(1)) + 3;
    send_block(&mut nodes, 1, best_slot).await;
    for (node, best, finalized) in [
        (0, best_slot, best_slot - 2),
        (1, best_slot - 1, best_slot - 3),
    ] {
        let changed_at = slot_start(best_slot) + millis(950);
        let events = [
            common::best_block_event_with_hash(changed_at, best, common::block_hash(best)),
            common::finalized_block_event_with_hash(
                changed_at + millis(1),
                finalized,
                common::block_hash(finalized),
            ),
        ];
        send_events(&mut nodes[node], &events).await;
    }
    common::within_10s(tracker.wait_for_events(7), || {
        "metrics tracker did not see 7 events".to_string()
    })
    .await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/blocks/summary?{}", time_range_params());
    assert_eq!(
        get_json(&server, &path).await["chain"],
        json!({ "best_slot": best_slot, "finalized_slot": best_slot - 2 })
    );

    let (untracked_server, _telemetry, _port, _store) = setup_test_api().await;
    assert_eq!(
        get_json(&untracked_server, &path).await["chain"],
        json!({ "best_slot": null, "finalized_slot": null })
    );
}

/// A node filter counts only that node's block events: node 1 authored one
/// block and imported the other. Blocks belong to no core and each total has
/// its own event type, so `core` and `event_type` are refused.
#[tokio::test]
#[ignore = "bug: blocks/summary ignores node, core and event_type"]
async fn test_grafana_blocks_summary_filters() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut nodes = vec![
        connect_test_node(port, 1, &telemetry).await,
        connect_test_node(port, 2, &telemetry).await,
    ];
    let slot = slot_at(rotation_start(1));
    send_block(&mut nodes, 1, slot).await;
    send_block(&mut nodes, 2, slot + 1).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/blocks/summary?{}", node_filter(1));
    let json = get_json(&server, &path).await;
    assert_eq!(
        json["totals"],
        json!({
            "authoring_started": 1,
            "authoring_failed": 0,
            "authored": 1,
            "importing": 1,
            "verification_failed": 0,
            "verified": 0,
            "execution_failed": 0,
            "executed": 0,
            "best_block_changes": 0,
            "finalized_block_changes": 0,
        })
    );
    assert_eq!(
        json["authoring_by_node"],
        json!([{"node_id": common::node_id_hex(1), "blocks_authored": 1}])
    );
    assert_rejects_params(
        &server,
        "/api/grafana/blocks/summary",
        &["core=3", "event_type=42"],
    )
    .await;
}

/// Core metrics over a work package distributed 500 ms after reception and one
/// that failed 100 ms after reception: half the processed work packages were
/// refined; latency percentiles include the failed one at its failure, the
/// average completion time only the distributed one.
#[tokio::test]
async fn test_grafana_core_metrics() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut node = connect_test_node(port, 1, &telemetry).await;
    let rotation = rotation_start(1);
    send_work_package(&mut node, rotation, 3, wp_hash(1), Stage::Distributed).await;
    let failed_submitted_at = rotation + SLOT_MICROS;
    let failed_submission_id = send_work_package(
        &mut node,
        failed_submitted_at,
        3,
        wp_hash(2),
        Stage::Received,
    )
    .await;
    send_events(
        &mut node,
        &[common::wp_failed_event(
            stage_at(failed_submitted_at, Stage::Authorized),
            failed_submission_id,
        )],
    )
    .await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/cores/3/metrics?{}", time_range_params());
    let json = get_json(&server, &path).await;
    assert_eq!(json["core"], 3);
    assert_eq!(json["work_packages_processed"], 2);
    assert_approx(&json["processing_efficiency_pct"], 50.0);
    // percentile_cont interpolates between the 100 ms and 500 ms latencies.
    assert_approx(&json["p50_latency_ms"], 300.0);
    assert_approx(&json["p95_latency_ms"], 480.0);
    assert_approx(&json["average_completion_time_ms"], 500.0);
    assert_eq!(json["total_gas_used"], 700_000);
}

/// A node filter keeps only that node's work on the core: guarantor 2 never
/// worked on core 3. The path already names the core and the metrics have
/// fixed event types, so `core` and `event_type` are refused.
#[tokio::test]
#[ignore = "bug: cores/{core}/metrics ignores node, core and event_type"]
async fn test_grafana_core_metrics_filters() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = send_work_packages_on_two_cores(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/cores/3/metrics?{}", node_filter(2));
    assert_eq!(
        get_json(&server, &path).await,
        json!({
            "core": 3,
            "processing_efficiency_pct": 100.0,
            "p50_latency_ms": null,
            "p95_latency_ms": null,
            "average_completion_time_ms": null,
            "total_gas_used": 0,
            "work_packages_processed": 0,
        })
    );
    assert_rejects_params(
        &server,
        "/api/grafana/cores/3/metrics",
        &["core=5", "event_type=94"],
    )
    .await;
}

// ─────────────────────────────────────────────────────────────────────────────
// Step 0: Gap-filling tests (from ui-migration-review-02.txt)
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_events_filter_by_node() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream1 = connect_test_node(port, 1, &telemetry).await;
    let mut stream2 = connect_test_node(port, 2, &telemetry).await;

    let ts = common::now_jce_micros();
    send_events(&mut stream1, &[common::wp_received_event(ts, 10100, 0)]).await;
    send_events(
        &mut stream2,
        &[common::wp_received_event(ts + 1000, 10101, 1)],
    )
    .await;
    common::flush_all(&telemetry).await;

    let node1_hex = common::node_id_hex(1);
    let path = format!(
        "/api/grafana/events?{}&event_types=94&node={}",
        time_range_params(),
        node1_hex
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let events = json["events"].as_array().expect("should have events");
    assert!(!events.is_empty(), "should have events for node 1");
    for e in events {
        assert_eq!(
            e["node_id"].as_str().unwrap(),
            node1_hex,
            "all events should be from node 1"
        );
    }
}

#[tokio::test]
async fn test_grafana_events_filter_by_core() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();
    send_events(
        &mut stream,
        &[
            common::wp_received_event(ts, 10200, 5),
            common::wp_received_event(ts + 1000, 10201, 7),
        ],
    )
    .await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/events?{}&event_types=94&core=5",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let events = json["events"].as_array().expect("should have events");
    assert!(!events.is_empty(), "should have events for core 5");
}

#[tokio::test]
async fn test_grafana_events_no_event_types_returns_all() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();
    send_events(
        &mut stream,
        &[
            common::wp_received_event(ts, 10300, 0),
            common::best_block_event(ts + 1000, 300),
        ],
    )
    .await;
    common::flush_all(&telemetry).await;

    // No event_types param — should return all types
    let path = format!("/api/grafana/events?{}", time_range_params());
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let events = json["events"].as_array().expect("should have events");
    // Should have events of multiple types
    let types: std::collections::HashSet<i64> = events
        .iter()
        .filter_map(|e| e["event_type"].as_i64())
        .collect();
    assert!(
        types.len() >= 2,
        "expected multiple event types, got {:?}",
        types
    );
}

/// The batch lookup returns exactly the requested work packages it knows,
/// newest first, and skips unknown hashes.
#[tokio::test]
async fn test_grafana_wp_batch() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut node = connect_test_node(port, 1, &telemetry).await;
    receive_work_packages(&mut node, rotation_start(1), 0, &[1, 2, 3]).await;
    common::flush_all(&telemetry).await;

    let requested = [wp_hash(1), wp_hash(3), wp_hash(9)].map(hex::encode);
    let response = server.post("/api/grafana/wp/batch").json(&requested).await;
    assert_eq!(response.status_code(), StatusCode::OK);
    let returned: Vec<String> = response
        .json::<Value>()
        .as_array()
        .unwrap()
        .iter()
        .map(|wp| wp["wp_hash"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(returned, [hex::encode(wp_hash(3)), hex::encode(wp_hash(1))]);
}

/// A core's validators are the nodes that built guarantees for it, busiest
/// first: guarantees node 1 built for another core in a later rotation and the
/// guarantees node 3 only received do not count.
#[tokio::test]
async fn test_grafana_core_validators() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut guarantor_1 = connect_test_node(port, 1, &telemetry).await;
    let mut guarantor_2 = connect_test_node(port, 2, &telemetry).await;
    let mut validator = connect_test_node(port, 3, &telemetry).await;
    let core_5_rotation = rotation_start(2);
    let core_3_rotation = core_5_rotation + ROTATION_SLOTS * SLOT_MICROS;
    let guarantees = [
        (1, core_5_rotation, 5, 1),
        (1, core_5_rotation + SLOT_MICROS, 5, 2),
        (2, core_5_rotation + 2 * SLOT_MICROS, 5, 3),
        (1, core_3_rotation, 3, 4),
    ];
    for (guarantor_id, submitted_at, core, id) in guarantees {
        let guarantor = if guarantor_id == 1 {
            &mut guarantor_1
        } else {
            &mut guarantor_2
        };
        let hash = wp_hash(id);
        send_work_package(guarantor, submitted_at, core, hash, Stage::GuaranteeBuilt).await;
        let built_at = stage_at(submitted_at, Stage::GuaranteeBuilt);
        receive_guarantee(
            &mut validator,
            guarantor_id,
            built_at + STAGE_MICROS,
            built_at,
            hash,
        )
        .await;
    }
    common::flush_all(&telemetry).await;

    let validator_row = |node_id: u8, guarantee_count: u64, last_submitted_at: u64| {
        json!({
            "node_id": common::node_id_hex(node_id),
            "guarantee_count": guarantee_count,
            "last_guarantee": json_time(stage_at(last_submitted_at, Stage::GuaranteeBuilt)),
            "implementation_name": format!("test-node-{node_id}"),
            "implementation_version": "1.0.0",
            "is_connected": true,
        })
    };
    let path = format!("/api/grafana/cores/5/validators?{}", time_range_params());
    assert_eq!(
        get_json(&server, &path).await,
        json!({
            "core": 5,
            "validators": [
                validator_row(1, 2, core_5_rotation + SLOT_MICROS),
                validator_row(2, 1, core_5_rotation + 2 * SLOT_MICROS),
            ],
            "total_active": 2,
        })
    );
}

/// A node filter keeps only that node among the core's validators: guarantor 2
/// built no guarantee on core 3. The path already names the core and the list
/// counts GuaranteeBuilt(105) only, so `core` and `event_type` are refused.
#[tokio::test]
#[ignore = "bug: cores/{core}/validators ignores node, core and event_type"]
async fn test_grafana_core_validators_filters() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = send_guarantees_in_one_slot(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/cores/3/validators?{}", node_filter(2));
    assert_eq!(
        get_json(&server, &path).await,
        json!({ "core": 3, "validators": [], "total_active": 0 })
    );
    assert_rejects_params(
        &server,
        "/api/grafana/cores/3/validators",
        &["core=5", "event_type=105"],
    )
    .await;
}

// ─────────────────────────────────────────────────────────────────────────────
// Phase 5: Execution metrics
// ─────────────────────────────────────────────────────────────────────────────

/// Each phase pools its executions over services. Authorization reports one
/// cost per work package, given to its first service: it counts a row per
/// service but averages only the one with a cost. Refinement has one cost per
/// work item and accumulation one per service.
#[tokio::test]
async fn test_grafana_execution_metrics() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut node = connect_test_node(port, 1, &telemetry).await;
    send_accumulated_work_package(&mut node, rotation_start(1)).await;
    common::flush_all(&telemetry).await;

    let phase = |count: u64, total_gas: u64, avg_gas: f64, avg_time_ns: f64, avg_load_ns: f64| {
        json!({
            "count": count,
            "total_gas": total_gas,
            "avg_gas": avg_gas,
            "avg_time_ns": avg_time_ns,
            "avg_load_ns": avg_load_ns,
        })
    };
    let service =
        |service_id: u32, phase: &str, total_gas: u64, avg_time_ns: f64, avg_load_ns: f64| {
            json!({
                "service_id": service_id,
                "phase": phase,
                "total_gas": total_gas,
                "count": 1,
                "avg_time_ns": avg_time_ns,
                "avg_load_ns": avg_load_ns,
            })
        };
    let path = format!("/api/grafana/execution?{}", time_range_params());
    assert_eq!(
        get_json(&server, &path).await,
        json!({
            "authorization": phase(2, 100_000, 100_000.0, 200_000.0, 50_000.0),
            "refinement": phase(2, 700_000, 350_000.0, 700_000.0, 100_000.0),
            "accumulation": phase(2, 80_000, 40_000.0, 80_000.0, 1_000.0),
            "by_service": [
                service(10, "refinement", 500_000, 1_000_000.0, 100_000.0),
                service(20, "refinement", 200_000, 400_000.0, 100_000.0),
                service(10, "authorization", 100_000, 200_000.0, 50_000.0),
                service(10, "accumulation", 50_000, 100_000.0, 1_000.0),
                service(20, "accumulation", 30_000, 60_000.0, 1_000.0),
                service(20, "authorization", 0, 0.0, 0.0),
            ],
        })
    );
}

/// A node filter pools only that node's executions: guarantor 2 authorized and
/// refined one work package and accumulated nothing. Phases have fixed event
/// types and service execution carries no core, so `core` and `event_type`
/// are refused.
#[tokio::test]
#[ignore = "bug: execution ignores node, core and event_type"]
async fn test_grafana_execution_metrics_filters() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = send_work_packages_on_two_cores(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let phase = |count: u64, total_gas: u64, avg_gas: f64, avg_time_ns: f64, avg_load_ns: f64| {
        json!({
            "count": count,
            "total_gas": total_gas,
            "avg_gas": avg_gas,
            "avg_time_ns": avg_time_ns,
            "avg_load_ns": avg_load_ns,
        })
    };
    let service =
        |service_id: u32, phase: &str, total_gas: u64, avg_time_ns: f64, avg_load_ns: f64| {
            json!({
                "service_id": service_id,
                "phase": phase,
                "total_gas": total_gas,
                "count": 1,
                "avg_time_ns": avg_time_ns,
                "avg_load_ns": avg_load_ns,
            })
        };
    let path = format!("/api/grafana/execution?{}", node_filter(2));
    assert_eq!(
        get_json(&server, &path).await,
        json!({
            "authorization": phase(2, 100_000, 100_000.0, 200_000.0, 50_000.0),
            "refinement": phase(2, 700_000, 350_000.0, 700_000.0, 100_000.0),
            "accumulation": phase(0, 0, 0.0, 0.0, 0.0),
            "by_service": [
                service(10, "refinement", 500_000, 1_000_000.0, 100_000.0),
                service(20, "refinement", 200_000, 400_000.0, 100_000.0),
                service(10, "authorization", 100_000, 200_000.0, 50_000.0),
                service(20, "authorization", 0, 0.0, 0.0),
            ],
        })
    );
    assert_rejects_params(
        &server,
        "/api/grafana/execution",
        &["core=3", "event_type=101"],
    )
    .await;
}

// ─────────────────────────────────────────────────────────────────────────────
// Group 15: Validator profiling
// ─────────────────────────────────────────────────────────────────────────────

/// Guarantor 1 on core 3 distributes two work packages in 300 and 500 ms from
/// reception, averaging 30, 300, 30, 10 and 30 ms per stage; guarantor 2 on
/// core 5 distributes one in 1200 ms: 100, 900, 60, 20 and 120 ms. Returns the
/// nodes and the minute the work packages were received in.
async fn send_profiled_work_packages(
    port: u16,
    telemetry: &Arc<TelemetryServer>,
) -> (Vec<TestNode>, u64) {
    let rotation = rotation_start(1);
    let mut nodes = vec![
        connect_test_node(port, 1, telemetry).await,
        connect_test_node(port, 2, telemetry).await,
    ];
    for (node_id, submitted_at, core, hash_id, stage_millis) in [
        (1, rotation, 3, 1, [10, 20, 200, 30, 10, 40]),
        (1, rotation + SLOT_MICROS, 3, 2, [10, 40, 400, 30, 10, 20]),
        (2, rotation, 5, 3, [10, 100, 900, 60, 20, 120]),
    ] {
        let node = &mut nodes[node_id - 1];
        let hash = wp_hash(hash_id);
        send_paced_work_package(
            node,
            submitted_at,
            core,
            hash,
            Stage::Distributed,
            stage_millis,
        )
        .await;
    }
    (nodes, rotation)
}

/// The `/validator-profiling` row of a node whose distributed work packages
/// spent `stage_averages` ms on average authorizing, refining, building the
/// report, building the guarantee and distributing it.
fn profiling_row(
    node_id: u8,
    wp_count: i64,
    failures: i64,
    stage_averages: [f64; 5],
    slowdown_factor: f64,
) -> Value {
    let [authorize, refine, report, guarantee, distribute] = stage_averages;
    json!({
        "node_id": common::node_id_hex(node_id),
        "wp_count": wp_count,
        "failures": failures,
        "failure_rate": failures as f64 / wp_count as f64,
        "avg_authorize_ms": authorize,
        "avg_refine_ms": refine,
        "avg_report_ms": report,
        "avg_guarantee_ms": guarantee,
        "avg_distribute_ms": distribute,
        "avg_total_ms": stage_averages.iter().sum::<f64>(),
        "slowdown_factor": slowdown_factor,
    })
}

const FAST_STAGES: [f64; 5] = [30.0, 300.0, 30.0, 10.0, 30.0];
const SLOW_STAGES: [f64; 5] = [100.0, 900.0, 60.0, 20.0, 120.0];

/// Each guarantor's stage times are averaged over its work packages and its
/// total compared with the network average of 800 ms, the mean of the node
/// averages. Slowest come first unless `sort=asc`; `limit` cuts the list but
/// not the network average; `core` keeps that core's work packages only.
#[tokio::test]
async fn test_grafana_validator_profiling_slow_vs_fast_node() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let _nodes = send_profiled_work_packages(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let fast = profiling_row(1, 2, 0, FAST_STAGES, 0.5);
    let slow = profiling_row(2, 1, 0, SLOW_STAGES, 1.5);
    let profiling = |params: &str| {
        format!(
            "/api/grafana/validator-profiling?{}{params}",
            time_range_params()
        )
    };
    assert_eq!(
        get_json(&server, &profiling("")).await,
        json!({ "network_avg_total_ms": 800.0, "nodes": [slow, fast] })
    );
    assert_eq!(
        get_json(&server, &profiling("&sort=asc")).await,
        json!({ "network_avg_total_ms": 800.0, "nodes": [fast, slow] })
    );
    assert_eq!(
        get_json(&server, &profiling("&limit=1")).await,
        json!({ "network_avg_total_ms": 800.0, "nodes": [slow] })
    );
    assert_eq!(
        get_json(&server, &profiling("&core=3")).await,
        json!({
            "network_avg_total_ms": 400.0,
            "nodes": [profiling_row(1, 2, 0, FAST_STAGES, 1.0)],
        })
    );
}

/// Failed work packages count towards a guarantor's failure rate but not its
/// timings, even the time they spent before failing; work packages still in
/// flight are not counted yet. A guarantor whose work packages all failed has
/// no timings, sorts last either way and is left out of the network average.
#[tokio::test]
async fn test_grafana_validator_profiling_with_failures() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let (mut nodes, rotation) = send_profiled_work_packages(port, &telemetry).await;
    let failing_at = rotation + 2 * SLOT_MICROS;
    let slow_authorization = [10, 5000, 100, 100, 100, 100];
    let submission_id = send_paced_work_package(
        &mut nodes[0],
        failing_at,
        3,
        wp_hash(4),
        Stage::Authorized,
        slow_authorization,
    )
    .await;
    let failed = common::wp_failed_event(failing_at + millis(5100), submission_id);
    send_events(&mut nodes[0], &[failed]).await;
    send_work_package(
        &mut nodes[0],
        rotation + 3 * SLOT_MICROS,
        3,
        wp_hash(5),
        Stage::Refined,
    )
    .await;
    let mut failing_guarantor = connect_test_node(port, 3, &telemetry).await;
    let submission_id = send_work_package(
        &mut failing_guarantor,
        rotation,
        7,
        wp_hash(6),
        Stage::Received,
    )
    .await;
    let failed = common::wp_failed_event(stage_at(rotation, Stage::Authorized), submission_id);
    send_events(&mut failing_guarantor, &[failed]).await;
    common::flush_all(&telemetry).await;

    let no_timings = json!({
        "node_id": common::node_id_hex(3),
        "wp_count": 1,
        "failures": 1,
        "failure_rate": 1.0,
        "avg_authorize_ms": null,
        "avg_refine_ms": null,
        "avg_report_ms": null,
        "avg_guarantee_ms": null,
        "avg_distribute_ms": null,
        "avg_total_ms": null,
        "slowdown_factor": null,
    });
    let fast = profiling_row(1, 3, 1, FAST_STAGES, 0.5);
    let slow = profiling_row(2, 1, 0, SLOW_STAGES, 1.5);
    let path = format!("/api/grafana/validator-profiling?{}", time_range_params());
    assert_eq!(
        get_json(&server, &path).await,
        json!({ "network_avg_total_ms": 800.0, "nodes": [slow, fast, no_timings] })
    );
    let path = format!(
        "/api/grafana/validator-profiling?{}&sort=asc",
        time_range_params()
    );
    assert_eq!(
        get_json(&server, &path).await,
        json!({ "network_avg_total_ms": 800.0, "nodes": [fast, slow, no_timings] })
    );
}

/// A profiling row as a timeseries bucket starting at `minute`.
fn profiling_bucket(row: Value, minute: u64) -> Value {
    let mut bucket = with_fields(row, json!({ "ts": json_time(minute) }));
    let fields = bucket.as_object_mut().unwrap();
    fields.remove("failure_rate");
    fields.remove("slowdown_factor");
    bucket
}

/// Per bucket, each guarantor gets the same averages as in the summary. A
/// node or core filter keeps that guarantor's or core's work packages.
#[tokio::test]
async fn test_grafana_validator_profiling_timeseries() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let (_nodes, minute) = send_profiled_work_packages(port, &telemetry).await;
    common::flush_all(&telemetry).await;

    let fast = profiling_bucket(profiling_row(1, 2, 0, FAST_STAGES, 0.5), minute);
    let slow = profiling_bucket(profiling_row(2, 1, 0, SLOW_STAGES, 1.5), minute);
    let timeseries = |filter: &str| {
        format!(
            "/api/grafana/validator-profiling-timeseries?{}&interval=1m{filter}",
            time_range_params()
        )
    };
    assert_eq!(
        get_json(&server, &timeseries("")).await,
        json!([fast, slow])
    );
    let node_2 = format!("&node={}", common::node_id_hex(2));
    assert_eq!(get_json(&server, &timeseries(&node_2)).await, json!([slow]));
    assert_eq!(
        get_json(&server, &timeseries("&core=3")).await,
        json!([fast])
    );
}

/// Without a node filter only the 20 slowest guarantors are charted: of 21,
/// the fastest is left out.
#[tokio::test]
async fn test_grafana_validator_profiling_timeseries_top_20_slowest() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let rotation = rotation_start(1);
    let mut guarantors = Vec::new();
    for node_id in 1..=21 {
        let mut guarantor = connect_test_node(port, node_id, &telemetry).await;
        let refine_millis = 100 * u64::from(node_id);
        send_paced_work_package(
            &mut guarantor,
            rotation,
            u16::from(node_id) / 3,
            wp_hash(node_id),
            Stage::Distributed,
            [10, 20, refine_millis, 30, 10, 40],
        )
        .await;
        guarantors.push(guarantor);
    }
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/validator-profiling-timeseries?{}&interval=1m",
        time_range_params()
    );
    let charted: Vec<String> = get_json(&server, &path)
        .await
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["node_id"].as_str().unwrap().to_string())
        .collect();
    let slowest_20: Vec<String> = (2..=21).map(common::node_id_hex).collect();
    assert_eq!(charted, slowest_20);
}

// ─────────────────────────────────────────────────────────────────────────────
// DA Latency: Bundle Reconstruction
// ─────────────────────────────────────────────────────────────────────────────

/// Auditor 1 recovers one audit's bundle from shards and fetches another
/// audit's whole bundle from guarantor 4. Shard requests to assurers 2 and 3
/// take 30 and 60 ms (they serve them in 12 and 45 ms), the one to validator 5,
/// which does not report, fails after 400 ms; reconstruction takes 7 ms, 417 ms
/// after the first shard request. The whole bundle takes 160 ms, 147 ms of it
/// on the guarantor. Every latency is reported as the upper edge of its
/// histogram bucket; the failed request counts in shard_req and in failed_count.
/// The audit ids are arbitrary: the auditing event they refer to is not part of
/// the protocol version the server decodes.
#[tokio::test]
async fn test_grafana_bundle_latency() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let start = rotation_start(1);
    let at = |offset: u64| start + millis(offset);
    let (shards_audit, whole_bundle_audit) = (7, 8);
    let erasure_root = [0xE1; 32];
    let mut auditor = connect_test_node(port, 1, &telemetry).await;
    let shard_requests = send_events(
        &mut auditor,
        &[
            common::sending_bundle_shard_request_event(at(0), shards_audit, [2; 32], 2),
            common::sending_bundle_shard_request_event(at(1), shards_audit, [3; 32], 3),
            common::sending_bundle_shard_request_event(at(2), shards_audit, [5; 32], 5),
        ],
    )
    .await;
    let sent = |offset, request_id| Event::BundleShardRequestSent {
        timestamp: at(offset),
        request_id,
    };
    send_events(
        &mut auditor,
        &[
            sent(3, shard_requests[0]),
            sent(4, shard_requests[1]),
            sent(5, shard_requests[2]),
            common::bundle_shard_transferred_event(at(30), shard_requests[0]),
            common::bundle_shard_transferred_event(at(61), shard_requests[1]),
            Event::BundleShardRequestFailed {
                timestamp: at(402),
                request_id: shard_requests[2],
                reason: BoundedString::new("timeout").unwrap(),
            },
            common::reconstructing_bundle_event(
                at(410),
                shards_audit,
                ReconstructionKind::NonTrivial,
            ),
            common::bundle_reconstructed_event(at(417), shards_audit),
        ],
    )
    .await;

    let mut assurers = Vec::new();
    for (assurer, received_at, transferred_at) in [(2, 4, 16), (3, 5, 50)] {
        let mut node = connect_test_node(port, assurer, &telemetry).await;
        let request_id = send_events(
            &mut node,
            &[Event::ReceivingBundleShardRequest {
                timestamp: at(received_at),
                auditor: [1; 32],
            }],
        )
        .await[0];
        send_events(
            &mut node,
            &[
                Event::BundleShardRequestReceived {
                    timestamp: at(received_at + 1),
                    request_id,
                    erasure_root,
                    shard: u16::from(assurer),
                },
                common::bundle_shard_transferred_event(at(transferred_at), request_id),
            ],
        )
        .await;
        assurers.push(node);
    }

    let bundle_request = send_events(
        &mut auditor,
        &[Event::SendingBundleRequest {
            timestamp: at(1000),
            audit_id: whole_bundle_audit,
            guarantor: [4; 32],
        }],
    )
    .await[0];
    send_events(
        &mut auditor,
        &[
            Event::BundleRequestSent {
                timestamp: at(1002),
                request_id: bundle_request,
            },
            Event::BundleTransferred {
                timestamp: at(1160),
                request_id: bundle_request,
            },
        ],
    )
    .await;
    let mut guarantor = connect_test_node(port, 4, &telemetry).await;
    let request_id = send_events(
        &mut guarantor,
        &[Event::ReceivingBundleRequest {
            timestamp: at(1003),
            auditor: [1; 32],
        }],
    )
    .await[0];
    send_events(
        &mut guarantor,
        &[
            Event::BundleRequestReceived {
                timestamp: at(1004),
                request_id,
                erasure_root,
            },
            Event::BundleTransferred {
                timestamp: at(1150),
                request_id,
            },
        ],
    )
    .await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/bundle-latency?{}&interval=1m",
        time_range_params()
    );
    assert_eq!(
        single_bucket(&get_json(&server, &path).await),
        json!({
            "shard_req_p50": 75,
            "shard_req_p95": 500,
            "shard_req_p99": 500,
            "shard_req_samples": 3,
            "shard_resp_p50": 15,
            "shard_resp_p95": 50,
            "shard_resp_p99": 50,
            "shard_resp_samples": 2,
            "full_req_p50": 250,
            "full_req_p95": 250,
            "full_req_p99": 250,
            "full_req_samples": 1,
            "full_resp_p50": 150,
            "full_resp_p95": 150,
            "full_resp_p99": 150,
            "full_resp_samples": 1,
            "reconstruct_p50": 10,
            "reconstruct_p95": 10,
            "reconstruct_p99": 10,
            "reconstruct_samples": 1,
            "e2e_p50": 500,
            "e2e_p95": 500,
            "e2e_p99": 500,
            "e2e_p100": 500,
            "e2e_samples": 1,
            "failed_count": 1,
        })
    );
}

/// Bundle latency histograms are kept per node, with no core to filter on.
#[tokio::test]
#[ignore = "bug: bundle-latency ignores core"]
async fn test_grafana_bundle_latency_rejects_core() {
    let (server, _telemetry, _port, _store) = setup_test_api().await;
    assert_rejects_params(&server, "/api/grafana/bundle-latency", &["core=3"]).await;
}

// ─────────────────────────────────────────────────────────────────────────────
// DA Latency: Segment Fetching
// ─────────────────────────────────────────────────────────────────────────────

/// Guarantor 1 fetches the import segments of a submitted work package: shards
/// of segment 0 from assurers 2 (40 ms, served in 25 ms) and 3 (fails after
/// 250 ms), reconstruction in 8 ms, and segment 1 whole from the previous
/// guarantor 4 (120 ms, served in 90 ms). Every latency is reported as the
/// upper edge of its histogram bucket; the failed request counts in shard_req
/// and in failed_count.
#[tokio::test]
async fn test_grafana_segment_latency() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let start = rotation_start(1);
    let at = |offset: u64| start + millis(offset);
    let mut guarantor = connect_test_node(port, 1, &telemetry).await;
    let submission_id = send_events(
        &mut guarantor,
        &[common::wp_submission_event(at(0), BUILDER)],
    )
    .await[0];
    let shard_request = |offset, assurer: u8| Event::SendingSegmentShardRequest {
        timestamp: at(offset),
        submission_id,
        assurer: [assurer; 32],
        proofs: false,
        shards: vec![(0, u16::from(assurer))],
    };
    let shard_requests = send_events(
        &mut guarantor,
        &[shard_request(10, 2), shard_request(11, 3)],
    )
    .await;
    send_events(
        &mut guarantor,
        &[
            Event::SegmentShardRequestSent {
                timestamp: at(12),
                request_id: shard_requests[0],
            },
            Event::SegmentShardRequestSent {
                timestamp: at(13),
                request_id: shard_requests[1],
            },
            common::segment_shards_transferred_event(at(50), shard_requests[0]),
            Event::SegmentShardRequestFailed {
                timestamp: at(261),
                request_id: shard_requests[1],
                reason: BoundedString::new("timeout").unwrap(),
            },
        ],
    )
    .await;
    let reconstructing_id = send_events(
        &mut guarantor,
        &[Event::ReconstructingSegments {
            timestamp: at(300),
            submission_id,
            segments: vec![0],
            kind: ReconstructionKind::NonTrivial,
        }],
    )
    .await[0];
    let segment_request = send_events(
        &mut guarantor,
        &[
            Event::SegmentsReconstructed {
                timestamp: at(308),
                reconstructing_id,
            },
            Event::SendingSegmentRequest {
                timestamp: at(400),
                submission_id,
                prev_guarantor: [4; 32],
                segments: vec![1],
            },
        ],
    )
    .await[1];
    send_events(
        &mut guarantor,
        &[
            Event::SegmentRequestSent {
                timestamp: at(401),
                request_id: segment_request,
            },
            Event::SegmentsTransferred {
                timestamp: at(520),
                request_id: segment_request,
            },
        ],
    )
    .await;

    let mut assurer = connect_test_node(port, 2, &telemetry).await;
    let request_id = send_events(
        &mut assurer,
        &[Event::ReceivingSegmentShardRequest {
            timestamp: at(14),
            sender: [1; 32],
            proofs: false,
        }],
    )
    .await[0];
    send_events(
        &mut assurer,
        &[
            Event::SegmentShardRequestReceived {
                timestamp: at(15),
                request_id,
                num: 1,
            },
            common::segment_shards_transferred_event(at(39), request_id),
        ],
    )
    .await;

    let mut previous_guarantor = connect_test_node(port, 4, &telemetry).await;
    let request_id = send_events(
        &mut previous_guarantor,
        &[Event::ReceivingSegmentRequest {
            timestamp: at(402),
            guarantor: [1; 32],
        }],
    )
    .await[0];
    send_events(
        &mut previous_guarantor,
        &[
            Event::SegmentRequestReceived {
                timestamp: at(403),
                request_id,
                num: 1,
            },
            Event::SegmentsTransferred {
                timestamp: at(492),
                request_id,
            },
        ],
    )
    .await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/segment-latency?{}&interval=1m",
        time_range_params()
    );
    assert_eq!(
        single_bucket(&get_json(&server, &path).await),
        json!({
            "shard_req_p50": 50,
            "shard_req_p95": 500,
            "shard_req_p99": 500,
            "shard_req_samples": 2,
            "shard_resp_p50": 30,
            "shard_resp_p95": 30,
            "shard_resp_p99": 30,
            "shard_resp_samples": 1,
            "full_req_p50": 150,
            "full_req_p95": 150,
            "full_req_p99": 150,
            "full_req_samples": 1,
            "full_resp_p50": 100,
            "full_resp_p95": 100,
            "full_resp_p99": 100,
            "full_resp_samples": 1,
            "reconstruct_p50": 10,
            "reconstruct_p95": 10,
            "reconstruct_p99": 10,
            "reconstruct_samples": 1,
            "failed_count": 1,
        })
    );
}

/// Segment latency histograms are kept per node, with no core to filter on.
#[tokio::test]
#[ignore = "bug: segment-latency ignores core"]
async fn test_grafana_segment_latency_rejects_core() {
    let (server, _telemetry, _port, _store) = setup_test_api().await;
    assert_rejects_params(&server, "/api/grafana/segment-latency", &["core=3"]).await;
}

// ─────────────────────────────────────────────────────────────────────────────
// DA Latency: Preimage Transfer
// ─────────────────────────────────────────────────────────────────────────────

/// Node `requestor_id` asks node 2 (`responder`) for the preimage `hash`
/// `requested_at` ms into the last rotation and receives it at `transferred_at`;
/// node 2 takes the request in one ms later and finishes serving it at `served_at`.
async fn send_preimage_transfer(
    requestor: &mut TestNode,
    responder: &mut TestNode,
    requestor_id: u8,
    hash: [u8; 32],
    [requested_at, served_at, transferred_at]: [u64; 3],
) {
    let at = |offset: u64| rotation_start(1) + millis(offset);
    let request_id = send_events(
        requestor,
        &[common::sending_preimage_request_event(
            at(requested_at),
            [2; 32],
            hash,
        )],
    )
    .await[0];
    let responder_id = send_events(
        responder,
        &[Event::ReceivingPreimageRequest {
            timestamp: at(requested_at + 1),
            sender: [requestor_id; 32],
        }],
    )
    .await[0];
    send_events(
        responder,
        &[
            Event::PreimageRequestReceived {
                timestamp: at(requested_at + 2),
                request_id: responder_id,
                hash,
            },
            common::preimage_transferred_event(at(served_at), responder_id, 4096),
        ],
    )
    .await;
    send_events(
        requestor,
        &[
            Event::PreimageRequestSent {
                timestamp: at(requested_at + 1),
                request_id,
            },
            common::preimage_transferred_event(at(transferred_at), request_id, 4096),
        ],
    )
    .await;
}

/// Nodes 1 and 3 fetch preimages from node 2 in 15 and 70 ms (served in 4 and
/// 9 ms); node 1's request to validator 4, which does not report, fails after
/// 300 ms. Every latency is reported as the upper edge of its histogram bucket;
/// the failed request counts in req and in failed_count.
#[tokio::test]
async fn test_grafana_preimage_latency() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let at = |offset: u64| rotation_start(1) + millis(offset);
    let mut node_1 = connect_test_node(port, 1, &telemetry).await;
    let mut node_2 = connect_test_node(port, 2, &telemetry).await;
    let mut node_3 = connect_test_node(port, 3, &telemetry).await;
    send_preimage_transfer(&mut node_1, &mut node_2, 1, [0xA1; 32], [0, 5, 15]).await;
    send_preimage_transfer(&mut node_3, &mut node_2, 3, [0xA1; 32], [20, 30, 90]).await;
    let failing_request = send_events(
        &mut node_1,
        &[common::sending_preimage_request_event(
            at(100),
            [4; 32],
            [0xA2; 32],
        )],
    )
    .await[0];
    send_events(
        &mut node_1,
        &[Event::PreimageRequestFailed {
            timestamp: at(400),
            request_id: failing_request,
            reason: BoundedString::new("timeout").unwrap(),
        }],
    )
    .await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/preimage-latency?{}&interval=1m",
        time_range_params()
    );
    assert_eq!(
        single_bucket(&get_json(&server, &path).await),
        json!({
            "req_p50": 75,
            "req_p95": 500,
            "req_p99": 500,
            "req_samples": 3,
            "resp_p50": 5,
            "resp_p95": 10,
            "resp_p99": 10,
            "resp_samples": 2,
            "failed_count": 1,
        })
    );
}

/// Preimage latency histograms are kept per node, with no core to filter on.
#[tokio::test]
#[ignore = "bug: preimage-latency ignores core"]
async fn test_grafana_preimage_latency_rejects_core() {
    let (server, _telemetry, _port, _store) = setup_test_api().await;
    assert_rejects_params(&server, "/api/grafana/preimage-latency", &["core=3"]).await;
}
