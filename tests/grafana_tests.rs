mod common;

use axum::http::StatusCode;
use axum_test::TestServer;
use common::{connect_test_node, send_events, TestNode};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::Arc;
use tart_backend::api::{create_api_router, ApiState};
use tart_backend::events::Event;
use tart_backend::types::*;
use tart_backend::{EventStore, TelemetryServer};

async fn setup_test_api() -> (TestServer, Arc<TelemetryServer>, u16, Arc<EventStore>) {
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

    let telemetry_server = Arc::new(
        TelemetryServer::with_options("127.0.0.1:0", Some(Arc::clone(&store)), true, 0)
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
        metrics_tracker: None,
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

const SLOT_MICROS: u64 = 6_000_000;
const MICROS_PER_MILLI: u64 = 1_000;
const ROTATION_SLOTS: u64 = 10;
const STAGE_MICROS: u64 = 100 * MICROS_PER_MILLI;
const BUILDER: [u8; 32] = [0x50; 32];

async fn get_json(server: &TestServer, path: &str) -> Value {
    let response = server.get(path).await;
    assert_eq!(response.status_code(), StatusCode::OK, "GET {path}");
    response.json()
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
    let submission_id =
        send_events(node, &[common::wp_submission_event(submitted_at, BUILDER)]).await[0];
    let at = |stage| stage_at(submitted_at, stage);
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

#[tokio::test]
async fn test_grafana_nodes_with_connections() {
    let (server, telemetry, port, _store) = setup_test_api().await;

    let _stream1 = connect_test_node(port, 1, &telemetry).await;
    let _stream2 = connect_test_node(port, 2, &telemetry).await;

    let response = server.get("/api/grafana/nodes").await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("nodes should return an array");

    // At least 2 connected nodes
    let connected: Vec<&Value> = arr
        .iter()
        .filter(|n| n["is_connected"].as_bool() == Some(true))
        .collect();
    assert!(
        connected.len() >= 2,
        "expected at least 2 connected nodes, got {}",
        connected.len()
    );

    // Verify structure
    for node in &connected {
        assert!(node.get("node_id").is_some(), "node missing node_id");
        assert!(node.get("peer_id").is_some(), "node missing peer_id");
        assert!(
            node.get("implementation_name").is_some(),
            "node missing implementation_name"
        );
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Group 5: Node stats
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_node_stats_from_status_events() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    // Inject 3 Status events
    let events: Vec<Event> = (0..3)
        .map(|i| common::status_event(ts + i * 1_000_000))
        .collect();
    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/node-stats?{}", time_range_params());
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("node-stats should return an array");

    // Should have rows with num_peers, etc.
    assert!(
        !arr.is_empty(),
        "expected node-stats rows after status events"
    );
    for row in arr {
        assert!(row.get("node_id").is_some(), "row missing node_id");
        assert!(row.get("num_peers").is_some(), "row missing num_peers");
        assert!(
            row.get("num_val_peers").is_some(),
            "row missing num_val_peers"
        );
        assert!(
            row.get("num_sync_peers").is_some(),
            "row missing num_sync_peers"
        );
    }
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

// ─────────────────────────────────────────────────────────────────────────────
// Group 9: DB stats
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_db_stats_structure() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    // Inject a few events so the DB has some data
    let ts = common::now_jce_micros();
    let events = vec![
        common::best_block_event(ts, 50),
        common::status_event(ts + 1000),
    ];
    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let response = server.get("/api/grafana/db-stats").await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    assert!(json.get("tables").is_some(), "missing tables");
    assert!(json.get("row_counts").is_some(), "missing row_counts");
    assert!(json.get("compression").is_some(), "missing compression");

    assert!(json["tables"].is_array(), "tables should be an array");
    assert!(
        json["row_counts"].is_array(),
        "row_counts should be an array"
    );
    assert!(
        json["compression"].is_array(),
        "compression should be an array"
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Group 10: Stats endpoint
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_stats_basic() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    // Inject WPReceived and GuaranteeBuilt events
    let events = vec![
        common::wp_received_event(ts, 7000, 3),
        common::wp_received_event(ts + 1000, 7001, 4),
        common::guarantee_built_event(ts + 2000, 7000),
    ];
    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/stats?{}", time_range_params());
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    assert!(
        json.get("connected_nodes").is_some(),
        "missing connected_nodes"
    );
    assert!(json.get("wp_events").is_some(), "missing wp_events");
    assert!(json.get("guarantees").is_some(), "missing guarantees");
    assert!(json.get("failures").is_some(), "missing failures");
    assert!(json.get("slot_events").is_some(), "missing slot_events");
}

// ─────────────────────────────────────────────────────────────────────────────
// Group 11: Cores
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_cores_summary() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    // Inject WPReceived on cores 3 and 5
    let events = vec![
        common::wp_received_event(ts, 8000, 3),
        common::wp_received_event(ts + 1000, 8001, 3),
        common::wp_received_event(ts + 2000, 8002, 5),
    ];
    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/cores?{}", time_range_params());
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("cores should return an array");

    // Verify structure on returned entries
    for entry in arr {
        assert!(entry.get("core").is_some(), "entry missing core");
        assert!(
            entry.get("work_packages").is_some(),
            "entry missing work_packages"
        );
        assert!(
            entry.get("guarantees").is_some(),
            "entry missing guarantees"
        );
        assert!(entry.get("failures").is_some(), "entry missing failures");
    }

    // Check that core 3 and core 5 have work_packages > 0
    let core3 = arr.iter().find(|e| e["core"].as_i64() == Some(3));
    let core5 = arr.iter().find(|e| e["core"].as_i64() == Some(5));

    assert!(core3.is_some(), "expected entry for core 3");
    assert!(core5.is_some(), "expected entry for core 5");

    assert!(
        core3.unwrap()["work_packages"].as_i64().unwrap_or(0) > 0,
        "core 3 should have work_packages > 0"
    );
    assert!(
        core5.unwrap()["work_packages"].as_i64().unwrap_or(0) > 0,
        "core 5 should have work_packages > 0"
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Scenario A: Services pipeline
// ─────────────────────────────────────────────────────────────────────────────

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
        json!([
            {
                "service_id": "0x0000000a",
                "work_packages": 1,
                "refinements": 1,
                "refinement_gas": 500_000,
                "authorizations": 1,
                "authorization_gas": 100_000,
                "executions": 1,
                "execution_gas": 50_000,
            },
            {
                "service_id": "0x00000014",
                "work_packages": 1,
                "refinements": 1,
                "refinement_gas": 200_000,
                "authorizations": 1,
                "authorization_gas": 0,
                "executions": 1,
                "execution_gas": 30_000,
            },
        ])
    );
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
#[tokio::test]
async fn test_grafana_blocks_convergence_multi_node() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let slot = slot_at(rotation_start(1)) + 1;
    let hash = common::block_hash(slot);
    let millis = |count: u64| count * MICROS_PER_MILLI;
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

#[tokio::test]
async fn test_grafana_node_stats_aggregate_and_filter() {
    let (server, telemetry, port, _store) = setup_test_api().await;

    let ts = common::now_jce_micros();

    // Node 1: 3 status events
    let mut stream1 = connect_test_node(port, 1, &telemetry).await;
    let events1: Vec<_> = (0..3)
        .map(|i| common::status_event(ts + i * 1_000_000))
        .collect();
    send_events(&mut stream1, &events1).await;

    // Node 2: 3 status events
    let mut stream2 = connect_test_node(port, 2, &telemetry).await;
    let events2: Vec<_> = (0..3)
        .map(|i| common::status_event(ts + i * 1_000_000))
        .collect();
    send_events(&mut stream2, &events2).await;

    common::flush_all(&telemetry).await;

    // Unfiltered aggregate
    let path = format!("/api/grafana/node-stats-aggregate?{}", time_range_params());
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json
        .as_array()
        .expect("node-stats-aggregate should return an array");
    assert!(!arr.is_empty(), "expected aggregate rows");

    // Filtered by node 1
    let node1_id = common::node_id_hex(1);
    let path = format!(
        "/api/grafana/node-stats-aggregate?{}&node={}",
        time_range_params(),
        node1_id
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json
        .as_array()
        .expect("filtered aggregate should return an array");
    for row in arr {
        assert_eq!(
            row["node_id"].as_str(),
            Some(node1_id.as_str()),
            "filtered rows should match node 1"
        );
    }

    // node-stats with node filter
    let path = format!(
        "/api/grafana/node-stats?{}&node={}",
        time_range_params(),
        node1_id
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("node-stats should return an array");
    for row in arr {
        assert_eq!(
            row["node_id"].as_str(),
            Some(node1_id.as_str()),
            "node-stats filtered rows should match node 1"
        );
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Scenario F: Cores detail mode
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_cores_detail_mode() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    let events = vec![
        common::wp_received_event(ts, 2000, 3),
        common::authorized_event(ts + 100_000, 2000),
        common::wp_received_event(ts + 200_000, 2001, 3),
        common::authorized_event(ts + 300_000, 2001),
    ];
    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/cores/3?{}", time_range_params());
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    // Core detail endpoint returns an object with recent_work_packages
    assert!(json.is_object(), "core detail should return an object");
    assert!(json.get("core").is_some(), "entry missing core");
    assert!(
        json.get("recent_work_packages").is_some(),
        "detail mode should include recent_work_packages"
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Scenario G: Node disconnect
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_node_disconnect() {
    let (server, telemetry, port, _store) = setup_test_api().await;

    let _stream1 = connect_test_node(port, 1, &telemetry).await;
    let stream2 = connect_test_node(port, 2, &telemetry).await;

    // Both connected
    let response = server.get("/api/grafana/nodes").await;
    let json: Value = response.json();
    let arr = json.as_array().unwrap();
    let connected: Vec<_> = arr
        .iter()
        .filter(|n| n["is_connected"].as_bool() == Some(true))
        .collect();
    assert!(connected.len() >= 2, "expected at least 2 connected nodes");

    // Drop node 2's stream
    drop(stream2);
    telemetry.wait_for_connections(1).await;
    common::flush_and_wait(&telemetry).await;

    // Verify node 2 disconnected
    let response = server.get("/api/grafana/nodes").await;
    let json: Value = response.json();
    let arr = json.as_array().unwrap();

    let node2_id = common::node_id_hex(2);
    let node2 = arr
        .iter()
        .find(|n| n["node_id"].as_str() == Some(&node2_id));
    if let Some(n) = node2 {
        assert_eq!(
            n["is_connected"].as_bool(),
            Some(false),
            "node 2 should be disconnected"
        );
    }

    // Node 1 should still be connected
    let node1_id = common::node_id_hex(1);
    let node1 = arr
        .iter()
        .find(|n| n["node_id"].as_str() == Some(&node1_id));
    assert!(node1.is_some(), "node 1 should still exist");
    assert_eq!(
        node1.unwrap()["is_connected"].as_bool(),
        Some(true),
        "node 1 should still be connected"
    );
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

#[tokio::test]
async fn test_grafana_services_timeseries_with_data() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    // WPReceived for core 3 (enricher maps core → service via work items)
    // BlockExecuted carries per-service gas: services 10 and 20
    let events = vec![
        common::wp_received_event(ts, 9500, 3),
        common::authorized_event(ts + 100_000, 9500),
        common::refined_event(ts + 200_000, 9500),
        common::block_executed_event(ts + 300_000, 42, &[(10, 50_000), (20, 30_000)]),
    ];
    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/services/timeseries?{}&interval=1m",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");

    // Verify structure — split gas columns
    for entry in arr {
        assert!(entry.get("ts").is_some(), "entry missing ts");
        assert!(
            entry.get("service_id").is_some(),
            "entry missing service_id"
        );
        assert!(
            entry.get("work_packages").is_some(),
            "entry missing work_packages"
        );
        assert!(
            entry.get("authorization_gas").is_some(),
            "entry missing authorization_gas"
        );
        assert!(
            entry.get("refinement_gas").is_some(),
            "entry missing refinement_gas"
        );
        assert!(
            entry.get("execution_gas").is_some(),
            "entry missing execution_gas"
        );
    }
}

#[tokio::test]
async fn test_grafana_services_timeseries_service_filter() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    let events = vec![common::block_executed_event(
        ts,
        42,
        &[(10, 50_000), (20, 30_000)],
    )];
    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    // Filter to service 10 only
    let path = format!(
        "/api/grafana/services/timeseries?{}&interval=1m&service=10",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");

    for entry in arr {
        assert_eq!(
            entry["service_id"].as_str(),
            Some("0x0000000a"),
            "service filter should only return service 10 (0x0000000a)"
        );
    }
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

// ─────────────────────────────────────────────────────────────────────────────
// Bottlenecks Timeseries
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_bottlenecks_timeseries() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let now = common::now_jce_micros();
    let sid: u64 = 7000;
    let events = vec![
        common::wp_received_event(now, sid, 3),
        common::authorized_event(now + 100_000, sid), // +100ms
        common::refined_event(now + 200_000, sid),    // +100ms
        common::work_report_built_event(now + 300_000, sid), // +100ms
        common::guarantee_built_event(now + 400_000, sid), // +100ms
        common::guarantees_distributed_event(now + 500_000, sid), // +100ms
    ];
    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/bottlenecks-timeseries?{}&interval=1m",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");
    assert!(!arr.is_empty(), "should have at least one bucket with data");

    let data_row = &arr[0];
    assert!(data_row["ts"].is_string(), "missing ts");
    assert_eq!(
        data_row["total_wps"].as_i64(),
        Some(1),
        "expected total_wps=1"
    );
    assert_eq!(
        data_row["failed_wps"].as_i64(),
        Some(0),
        "expected failed_wps=0"
    );
    // authorize_p50 should be ~100ms (received→authorized delta is 100_000 JCE micros = 100ms)
    let auth_p50 = data_row["authorize_p50"]
        .as_f64()
        .expect("authorize_p50 should be a number");
    assert!(
        auth_p50 > 50.0 && auth_p50 < 200.0,
        "authorize_p50={auth_p50} should be ~100ms"
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Guarantee Convergence
// ─────────────────────────────────────────────────────────────────────────────

/// Guarantee propagation is measured from GuaranteeBuilt to each validator's
/// GuaranteeReceived: three validators receiving it 100, 200 and 300 ms later.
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
        sum_field(&get_json(&server, &path).await, "sample_count"),
        3
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Assurance Convergence
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_assurance_convergence() {
    let (server, telemetry, port, _store) = setup_test_api().await;

    let now = common::now_jce_micros();
    let anchor = [0xDD; 32];

    // Node X: sends Importing to populate HeaderHashLookup
    let mut stream_x = connect_test_node(port, 10, &telemetry).await;
    send_events(&mut stream_x, &[common::importing_event(now, 500, anchor)]).await;

    // Node A: sender — distributes assurance
    let mut stream_a = connect_test_node(port, 1, &telemetry).await;
    // peer_id for node 1 = [1; 32] (connect_test_node uses [node_id; 32])
    let sender_a_peer_id = [1u8; 32];
    send_events(
        &mut stream_a,
        &[
            common::distributing_assurance_event(now + 100_000, anchor), // distributed_at = now + 100ms
        ],
    )
    .await;

    // Nodes B, C: receivers
    let mut stream_b = connect_test_node(port, 2, &telemetry).await;
    let mut stream_c = connect_test_node(port, 3, &telemetry).await;
    send_events(
        &mut stream_b,
        &[
            common::assurance_received_event_with(now + 200_000, anchor, sender_a_peer_id), // +100ms after distribution
        ],
    )
    .await;
    send_events(
        &mut stream_c,
        &[
            common::assurance_received_event_with(now + 300_000, anchor, sender_a_peer_id), // +200ms after distribution
        ],
    )
    .await;

    common::flush_all(&telemetry).await;

    // Test overview endpoint
    let path = format!("/api/grafana/assurance-convergence?{}", time_range_params());
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");
    assert!(!arr.is_empty(), "should have at least one anchor");
    let row = &arr[0];
    assert_eq!(row["slot"].as_i64(), Some(500));
    assert!(
        row["sender_count"].as_i64().unwrap_or(0) >= 1,
        "expected sender_count >= 1"
    );
    assert!(row["p50_ms"].is_number(), "expected p50_ms");

    // Test senders endpoint
    let path = format!(
        "/api/grafana/assurance-convergence/senders?{}",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");
    assert!(!arr.is_empty(), "should have at least one sender row");
    let row = &arr[0];
    assert!(row["sender_node_id"].is_string(), "expected sender_node_id");
    assert!(
        row["node_count"].as_i64().unwrap_or(0) >= 2,
        "expected node_count >= 2"
    );

    // Test interval mode on overview endpoint
    let path = format!(
        "/api/grafana/assurance-convergence?{}&interval=1m",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");
    assert!(!arr.is_empty(), "assurance interval mode should have data");
    let row = &arr[0];
    assert!(row["ts"].is_string(), "expected ts in interval mode");
    assert!(
        row["sample_count"].as_i64().unwrap_or(0) > 0,
        "expected sample_count > 0"
    );
    assert!(
        row["p50_ms"].is_number(),
        "expected p50_ms in interval mode"
    );

    // Test interval mode on senders endpoint
    let path = format!(
        "/api/grafana/assurance-convergence/senders?{}&interval=1m",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");
    assert!(!arr.is_empty(), "senders interval mode should have data");
    let row = &arr[0];
    assert!(
        row["ts"].is_string(),
        "expected ts in senders interval mode"
    );
    assert!(
        row["sample_count"].as_i64().unwrap_or(0) > 0,
        "expected sample_count > 0"
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// DA Tracker — da-stats endpoint
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_da_stats() {
    let (server, telemetry, port, _store) = setup_test_api().await;

    let now = common::now_jce_micros();
    let erasure_root = [0xEE; 32];
    let guarantor_peer = [0x55; 32];

    // Node A: assurer — send shard request then transfer completes
    let mut stream_a = connect_test_node(port, 1, &telemetry).await;
    // Event IDs: first event after connection is event_id=0 (NodeInformation doesn't count)
    // Actually event IDs are per-node, starting from 0 after the NodeInformation
    send_events(
        &mut stream_a,
        &[
            common::sending_shard_request_event(now, guarantor_peer, erasure_root, 42),
            // event_id=0 for this node
        ],
    )
    .await;
    send_events(
        &mut stream_a,
        &[
            common::shards_transferred_event(now + 50_000, 0), // request_id=0, +50ms
        ],
    )
    .await;

    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/da-stats?{}", time_range_params());
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");
    assert!(!arr.is_empty(), "should have at least one node");
    // Find node A's row
    let node_a_id = hex::encode([1u8; 32]);
    let node_a_row = arr
        .iter()
        .find(|r| r["node_id"].as_str() == Some(&node_a_id));
    assert!(node_a_row.is_some(), "expected node A row");
    let row = node_a_row.unwrap();
    assert!(row["shard_requests_sent"].as_i64().unwrap_or(0) >= 1);
    assert!(row["shards_transferred"].as_i64().unwrap_or(0) >= 1);
}

// ─────────────────────────────────────────────────────────────────────────────
// Shard Latency Histogram — end-to-end
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_shard_latency_histogram() {
    let (server, telemetry, port, _store) = setup_test_api().await;

    let now = common::now_jce_micros();
    let erasure_root = [0xEE; 32];
    let guarantor_peer = [0x55; 32];

    // Node A: assurer — 3 shard requests with known delays
    // Event IDs are sequential per node starting from 0.
    let mut stream_a = connect_test_node(port, 1, &telemetry).await;

    // Request 1: 5ms delay (5000 us)
    send_events(
        &mut stream_a,
        &[
            common::sending_shard_request_event(now, guarantor_peer, erasure_root, 10), // event_id=0
        ],
    )
    .await;
    send_events(
        &mut stream_a,
        &[
            common::shards_transferred_event(now + 5_000, 0), // request_id=0, +5ms
        ],
    )
    .await;

    // Request 2: 50ms delay (50000 us)
    send_events(
        &mut stream_a,
        &[
            common::sending_shard_request_event(now + 100_000, guarantor_peer, erasure_root, 11), // event_id=2
        ],
    )
    .await;
    send_events(
        &mut stream_a,
        &[
            common::shards_transferred_event(now + 150_000, 2), // request_id=2, +50ms
        ],
    )
    .await;

    // Request 3: 200ms delay (200000 us)
    send_events(
        &mut stream_a,
        &[
            common::sending_shard_request_event(now + 300_000, guarantor_peer, erasure_root, 12), // event_id=4
        ],
    )
    .await;
    send_events(
        &mut stream_a,
        &[
            common::shards_transferred_event(now + 500_000, 4), // request_id=4, +200ms
        ],
    )
    .await;

    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/shard-latency?{}&interval=1m",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json
        .as_array()
        .expect("shard-latency should return an array");
    assert!(!arr.is_empty(), "should have at least one time bucket");

    // Check assurer samples >= 3
    let total_samples: i64 = arr
        .iter()
        .map(|r| r["assurer_samples"].as_i64().unwrap_or(0))
        .sum();
    assert!(
        total_samples >= 3,
        "expected assurer_samples >= 3, got {}",
        total_samples
    );

    // The p50 should be reasonable — with 3 samples at 5ms, 50ms, 200ms
    // the median is 50ms, which falls in bucket 25-50ms or 50-100ms
    let row = &arr[0];
    assert!(
        row["assurer_p50"].is_number(),
        "expected assurer_p50 to be a number"
    );
    let p50 = row["assurer_p50"].as_i64().unwrap_or(0);
    assert!(
        p50 > 0 && p50 < 500,
        "expected p50 in reasonable range (0-500ms), got {}",
        p50
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Shard Latency with Failures
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_shard_latency_with_failure() {
    let (server, telemetry, port, _store) = setup_test_api().await;

    let now = common::now_jce_micros();
    let erasure_root = [0xEE; 32];
    let guarantor_peer = [0x55; 32];

    // Node A: assurer — send SendingShardRequest then ShardRequestFailed
    let mut stream_a = connect_test_node(port, 1, &telemetry).await;

    // Request that fails after 10ms
    send_events(
        &mut stream_a,
        &[
            common::sending_shard_request_event(now, guarantor_peer, erasure_root, 10), // event_id=0
        ],
    )
    .await;
    send_events(
        &mut stream_a,
        &[
            common::shard_request_failed_event_with_id(now + 10_000, 0, "timeout"), // request_id=0, +10ms
        ],
    )
    .await;

    // Request that succeeds after 20ms (to confirm both paths work on same node)
    send_events(
        &mut stream_a,
        &[
            common::sending_shard_request_event(now + 100_000, guarantor_peer, erasure_root, 11), // event_id=2
        ],
    )
    .await;
    send_events(
        &mut stream_a,
        &[
            common::shards_transferred_event(now + 120_000, 2), // request_id=2, +20ms
        ],
    )
    .await;

    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/shard-latency?{}&interval=1m",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json
        .as_array()
        .expect("shard-latency should return an array");
    assert!(!arr.is_empty(), "should have at least one time bucket");

    // Sum failed_count across all buckets
    let total_failed: i64 = arr
        .iter()
        .map(|r| r["failed_count"].as_i64().unwrap_or(0))
        .sum();
    assert!(
        total_failed >= 1,
        "expected failed_count >= 1, got {}",
        total_failed
    );

    // Sum assurer_samples: both the failed and successful request contribute
    // (failed still measures latency in the assurer histogram)
    let total_samples: i64 = arr
        .iter()
        .map(|r| r["assurer_samples"].as_i64().unwrap_or(0))
        .sum();
    assert!(
        total_samples >= 2,
        "expected assurer_samples >= 2 (1 failed + 1 success), got {}",
        total_samples
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Guarantee Convergence — multi-core slot summary
// ─────────────────────────────────────────────────────────────────────────────

/// Two guarantors on different cores build guarantees in the same slot: the
/// slot summary counts both, the detail lists each with its two receivers, and
/// a work-package filter narrows the detail to that work package's guarantee.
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

#[tokio::test]
async fn test_grafana_assurance_convergence_pending_buffer() {
    let (server, telemetry, port, _store) = setup_test_api().await;

    let now = common::now_jce_micros();
    let anchor = [0xCC; 32];

    // Step 1: send Importing on any node to populate HeaderHashLookup (anchor → slot)
    let mut stream_x = connect_test_node(port, 10, &telemetry).await;
    send_events(&mut stream_x, &[common::importing_event(now, 600, anchor)]).await;

    // Step 2: send AssuranceReceived BEFORE DistributingAssurance (out-of-order)
    // Node B: receiver — sees assurance from sender (node 1, peer_id=[1;32])
    let sender_peer_id = [1u8; 32];
    let mut stream_b = connect_test_node(port, 2, &telemetry).await;
    send_events(
        &mut stream_b,
        &[common::assurance_received_event_with(
            now + 200_000,
            anchor,
            sender_peer_id,
        )],
    )
    .await;

    // Node C: another receiver
    let mut stream_c = connect_test_node(port, 3, &telemetry).await;
    send_events(
        &mut stream_c,
        &[common::assurance_received_event_with(
            now + 250_000,
            anchor,
            sender_peer_id,
        )],
    )
    .await;

    // Step 3: send DistributingAssurance AFTER receivers (pending buffer resolves)
    // Node A: sender — distributes assurance
    let mut stream_a = connect_test_node(port, 1, &telemetry).await;
    send_events(
        &mut stream_a,
        &[common::distributing_assurance_event(now + 100_000, anchor)],
    )
    .await;

    common::flush_all(&telemetry).await;

    // Test overview endpoint
    let path = format!("/api/grafana/assurance-convergence?{}", time_range_params());
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");
    assert!(
        !arr.is_empty(),
        "pending buffer path should still produce assurance convergence data"
    );

    // Find slot 600 (from the Importing event)
    let slot600 = arr.iter().find(|r| r["slot"].as_i64() == Some(600));
    assert!(
        slot600.is_some(),
        "expected assurance convergence data for slot 600"
    );
    let row = slot600.unwrap();
    assert!(
        row["sender_count"].as_i64().unwrap_or(0) >= 1,
        "expected sender_count >= 1"
    );
    assert!(row["p50_ms"].is_number(), "expected p50_ms");

    // Test senders endpoint — should find the sender
    let path = format!(
        "/api/grafana/assurance-convergence/senders?{}",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");
    assert!(
        !arr.is_empty(),
        "senders endpoint should have data from pending buffer resolution"
    );
    let row = &arr[0];
    assert!(
        row["node_count"].as_i64().unwrap_or(0) >= 2,
        "expected node_count >= 2 (two receivers)"
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Phase 3: New grafana endpoint tests
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_failure_rates() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    // Inject success + failure events
    let events = vec![
        common::wp_received_event(ts, 9100, 3),
        common::wp_received_event(ts + 1000, 9101, 3),
        common::wp_failed_event_with_reason(ts + 2000, 9100, "out of gas"),
        common::shard_request_failed_event(ts + 3000, "timeout"),
    ];
    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/failure-rates?{}", time_range_params());
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    assert!(
        json["overall"]["total_events"].as_i64().unwrap() > 0,
        "should have total events"
    );
    assert!(
        json["overall"]["failed_events"].as_i64().unwrap() > 0,
        "should have failures"
    );
    assert!(
        json["overall"]["failure_rate"].as_f64().unwrap() > 0.0,
        "rate should be > 0"
    );

    let categories = json["by_category"]
        .as_array()
        .expect("should have categories");
    assert!(!categories.is_empty(), "should have category breakdown");

    // recent_failures should have entries (from raw events)
    let recent = json["recent_failures"]
        .as_array()
        .expect("should have recent_failures");
    assert!(!recent.is_empty(), "should have recent failure events");
    // Each recent failure should have event_name
    assert!(
        recent[0]["event_name"].is_string(),
        "should have event_name"
    );
}

#[tokio::test]
async fn test_grafana_sync_timeline() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;
    let mut stream2 = connect_test_node(port, 2, &telemetry).await;

    let ts = common::now_jce_micros();

    // Node 1: slot 100, Node 2: slot 98 (behind by 2)
    send_events(&mut stream, &[common::best_block_event(ts, 100)]).await;
    send_events(&mut stream2, &[common::best_block_event(ts + 500, 98)]).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/sync-timeline?{}&interval=30m",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");
    assert!(!arr.is_empty(), "should have timeline data");

    let row = &arr[0];
    assert!(
        row["total_nodes"].as_i64().unwrap() >= 2,
        "should have 2+ nodes"
    );
    assert!(
        row["network_slot"].as_i64().unwrap() >= 100,
        "network slot should be >= 100"
    );
    assert!(
        row["synced_nodes"].as_i64().unwrap() >= 1,
        "should have synced nodes"
    );
    assert!(
        row["sync_percentage"].as_f64().is_some(),
        "should have sync_percentage"
    );
}

#[tokio::test]
async fn test_grafana_connections_timeline() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    // Connected events (type 23, 26) are emitted by the TCP server on connect.
    // We also inject a Disconnected event (type 27) via telemetry.
    let events = vec![common::disconnected_event(ts + 1000, [3; 32])];
    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/connections-timeline?{}&interval=30m",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    assert!(
        json["health_stats"]["total_nodes_seen"].as_i64().unwrap() >= 1,
        "should see nodes"
    );
    assert!(
        json["health_stats"]["currently_connected"]
            .as_i64()
            .unwrap()
            >= 1,
        "should have connected nodes"
    );
}

/// Guarantee totals count each distribution step once: the guarantor builds the
/// guarantee, sends it to one validator and finishes distributing; the
/// validator receives it.
#[tokio::test]
async fn test_grafana_guarantees() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut guarantor = connect_test_node(port, 1, &telemetry).await;
    let mut validator = connect_test_node(port, 2, &telemetry).await;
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
    let millis = |count: u64| count * MICROS_PER_MILLI;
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

/// A guarantor's row counts the guarantees it built on every core, lists those
/// cores, and labels it with the lowest one however its work was spread.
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
    assert_eq!(guarantor["primary_core"], 3);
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

/// Each component scores its success share: one of two received work packages
/// failed (66.67, unhealthy) while blocks, data availability, connectivity and
/// throughput are clean, so the overall mean is 93.33 and healthy.
#[tokio::test]
async fn test_grafana_network_health() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut node = connect_test_node(port, 1, &telemetry).await;
    let rotation = rotation_start(1);
    let received = receive_work_packages(&mut node, rotation, 3, &[1, 2]).await;
    let slot = slot_at(rotation) + 3;
    let authoring_at = u64::from(slot) * SLOT_MICROS;
    let authoring_id =
        send_events(&mut node, &[common::authoring_event(authoring_at, slot)]).await[0];
    send_events(
        &mut node,
        &[
            common::wp_failed_event(authoring_at + 100 * MICROS_PER_MILLI, received[1]),
            common::authored_event_with_hash(
                authoring_at + 400 * MICROS_PER_MILLI,
                authoring_id,
                common::block_hash(slot),
            ),
        ],
    )
    .await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/network-health?{}", time_range_params());
    let json = get_json(&server, &path).await;
    let components = json["components"].as_array().unwrap();
    let statuses: Vec<(&str, &str)> = components
        .iter()
        .map(|component| {
            (
                component["name"].as_str().unwrap(),
                component["status"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        statuses,
        [
            ("block_production", "healthy"),
            ("work_packages", "unhealthy"),
            ("data_availability", "healthy"),
            ("connectivity", "healthy"),
            ("event_throughput", "healthy"),
        ]
    );
    let expected_scores = [100.0, 66.667, 100.0, 100.0, 100.0];
    for (component, expected) in components.iter().zip(expected_scores) {
        assert_approx(&component["score"], expected);
    }
    assert_approx(&json["health_score"], 93.333);
    assert_eq!(json["overall_health"], "healthy");
    assert_eq!(json["alerts"], json!([]));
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

/// Looking a work package up by hash returns its pipeline timeline and its
/// raw events in order; one still refining has no report or failure yet.
#[tokio::test]
async fn test_grafana_wp_detail() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut node = connect_test_node(port, 1, &telemetry).await;
    send_work_package(&mut node, rotation_start(1), 5, wp_hash(1), Stage::Refined).await;
    common::flush_all(&telemetry).await;

    let hash = hex::encode(wp_hash(1));
    let json = get_json(&server, &format!("/api/grafana/wp/{hash}")).await;
    let summary = &json["summary"];
    assert_eq!(summary["wp_hash"], hash);
    assert_eq!(summary["stage"], 2);
    assert_eq!(summary["received_by"], 1);
    assert_eq!(summary["guaranteed_by"], 0);
    assert!(summary["received_at"].is_string());
    assert!(summary["authorized_at"].is_string());
    assert!(summary["refined_at"].is_string());
    assert!(summary["report_built_at"].is_null());
    assert!(summary["failed_at"].is_null());
    let event_types: Vec<i64> = json["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|event| event["event_type"].as_i64().unwrap())
        .collect();
    assert_eq!(event_types, [94, 95, 101]);
}

/// Block totals count each lifecycle event once and credit the authored
/// block to its author.
#[tokio::test]
async fn test_grafana_blocks_summary() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut node = connect_test_node(port, 1, &telemetry).await;
    let slot = slot_at(rotation_start(1)) + 2;
    let slot_start = u64::from(slot) * SLOT_MICROS;
    let millis = |count: u64| count * MICROS_PER_MILLI;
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

#[tokio::test]
async fn test_grafana_cores_last_activity() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();
    // WP on core 3 — should produce last_activity
    send_events(&mut stream, &[common::wp_received_event(ts, 10400, 3)]).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/cores?{}", time_range_params());
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return array");
    // Find core 3
    let core3 = arr.iter().find(|c| c["core"].as_i64() == Some(3));
    assert!(core3.is_some(), "core 3 should exist");
    assert!(
        core3.unwrap()["last_activity"].is_string(),
        "core 3 should have last_activity"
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

#[tokio::test]
async fn test_grafana_core_validators() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();
    // Create guarantee activity on core 5 to populate guarantee_convergence
    send_events(
        &mut stream,
        &[
            common::wp_received_event(ts, 10600, 5),
            common::guarantee_built_event_with_hash(ts + 1000, 10600, [0xAB; 32], 70),
            common::guarantee_received_event(ts + 2000, 70, [0xAB; 32]),
        ],
    )
    .await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/cores/5/validators?{}", time_range_params());
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    assert_eq!(json["core"].as_i64().unwrap(), 5);
    assert!(
        json["validators"].is_array(),
        "should have validators array"
    );
    assert!(json["total_active"].is_number(), "should have total_active");
}

// ─────────────────────────────────────────────────────────────────────────────
// Phase 5: Execution metrics
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_execution_metrics() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    // Inject WP lifecycle: WPReceived → Authorized → Refined → BlockExecuted
    // Test helpers have known values:
    //   authorized_event: gas=100_000, elapsed_ns=200_000, load_ns=50_000
    //   refined_event: 2 work items, gas=500_000 and 200_000, elapsed_ns=gas*2, load_ns=100_000
    //   block_executed_event([(10, 5000), (20, 3000)]): elapsed_ns=gas*2, load_ns=1000
    let events = vec![
        common::wp_received_event(ts, 11000, 0),
        common::authorized_event(ts + 1000, 11000),
        common::refined_event(ts + 2000, 11000),
        common::block_executed_event(ts + 3000, 1, &[(10, 5000), (20, 3000)]),
    ];
    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/execution?{}", time_range_params());
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();

    // Authorization phase (type 95): enricher maps to first service only
    let auth = &json["authorization"];
    assert!(
        auth["count"].as_i64().unwrap() >= 1,
        "should have authorization events"
    );
    assert!(
        auth["avg_time_ns"].as_f64().unwrap() > 0.0,
        "auth should have avg_time_ns"
    );
    assert!(
        auth["avg_load_ns"].as_f64().unwrap() > 0.0,
        "auth should have avg_load_ns"
    );

    // Refinement phase (type 101): per-work-item timing
    let refine = &json["refinement"];
    assert!(
        refine["count"].as_i64().unwrap() >= 1,
        "should have refinement events"
    );
    assert!(
        refine["avg_time_ns"].as_f64().unwrap() > 0.0,
        "refine should have avg_time_ns"
    );
    assert!(
        refine["avg_load_ns"].as_f64().unwrap() > 0.0,
        "refine should have avg_load_ns"
    );

    // Accumulation phase (type 47): 2 services
    let accum = &json["accumulation"];
    assert!(
        accum["count"].as_i64().unwrap() >= 2,
        "should have 2+ accumulation entries (services 10, 20)"
    );
    assert!(
        accum["avg_time_ns"].as_f64().unwrap() > 0.0,
        "accum should have avg_time_ns"
    );
    assert!(
        accum["avg_load_ns"].as_f64().unwrap() > 0.0,
        "accum should have avg_load_ns"
    );

    // Per-service breakdown: now includes all phases
    let by_service = json["by_service"]
        .as_array()
        .expect("should have by_service array");

    // Every entry should have a phase field
    for entry in by_service {
        let phase = entry["phase"].as_str().expect("entry missing phase");
        assert!(
            ["authorization", "refinement", "accumulation"].contains(&phase),
            "unexpected phase: {}",
            phase
        );
    }

    // Accumulation: service 10 — gas=5000, elapsed_ns=10000, load_ns=1000
    let accum_svc10 = by_service.iter().find(|s| {
        s["service_id"].as_i64() == Some(10) && s["phase"].as_str() == Some("accumulation")
    });
    assert!(
        accum_svc10.is_some(),
        "should have accumulation for service 10"
    );
    let accum_svc10 = accum_svc10.unwrap();
    assert_eq!(accum_svc10["total_gas"].as_i64().unwrap(), 5000);
    assert!((accum_svc10["avg_time_ns"].as_f64().unwrap() - 10000.0).abs() < 1.0);
    assert!((accum_svc10["avg_load_ns"].as_f64().unwrap() - 1000.0).abs() < 1.0);

    // Accumulation: service 20 — gas=3000, elapsed_ns=6000, load_ns=1000
    let accum_svc20 = by_service.iter().find(|s| {
        s["service_id"].as_i64() == Some(20) && s["phase"].as_str() == Some("accumulation")
    });
    assert!(
        accum_svc20.is_some(),
        "should have accumulation for service 20"
    );
    let accum_svc20 = accum_svc20.unwrap();
    assert_eq!(accum_svc20["total_gas"].as_i64().unwrap(), 3000);
    assert!((accum_svc20["avg_time_ns"].as_f64().unwrap() - 6000.0).abs() < 1.0);

    // Refinement and authorization should appear for enriched services
    // (enricher maps WPReceived service_ids [10, 20] to Authorized and Refined)
    let refine_entries: Vec<_> = by_service
        .iter()
        .filter(|s| s["phase"].as_str() == Some("refinement"))
        .collect();
    assert!(
        !refine_entries.is_empty(),
        "should have refinement entries in by_service"
    );
    // Refinement timing comes per work item
    let refine_with_timing = refine_entries
        .iter()
        .any(|e| e["avg_time_ns"].as_f64().unwrap() > 0.0);
    assert!(
        refine_with_timing,
        "at least one refinement entry should have timing"
    );

    let auth_entries: Vec<_> = by_service
        .iter()
        .filter(|s| s["phase"].as_str() == Some("authorization"))
        .collect();
    assert!(
        !auth_entries.is_empty(),
        "should have authorization entries in by_service"
    );
    // First service gets WP-level auth timing
    let auth_with_timing = auth_entries
        .iter()
        .any(|e| e["avg_time_ns"].as_f64().unwrap() > 0.0);
    assert!(
        auth_with_timing,
        "at least one authorization entry should have timing"
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Group 15: Validator profiling
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_validator_profiling_slow_vs_fast_node() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream_fast = connect_test_node(port, 1, &telemetry).await;
    let mut stream_slow = connect_test_node(port, 2, &telemetry).await;

    let ts = common::now_jce_micros();

    // Send 3 WPs from each node with different timing profiles.
    // Fast node: ~100ms between stages. Slow node: ~500ms between stages.
    for i in 0u64..3 {
        let sid_fast = 9000 + i * 2;
        let sid_slow = 9001 + i * 2;
        let base_fast = ts + i * 1_000_000;
        let base_slow = ts + i * 5_000_000;

        // Fast node — 100ms (100_000 µs) per stage
        let fast_events = vec![
            common::wp_received_event(base_fast, sid_fast, 3),
            common::authorized_event(base_fast + 100_000, sid_fast),
            common::refined_event(base_fast + 200_000, sid_fast),
            common::work_report_built_event(base_fast + 300_000, sid_fast),
            common::guarantee_built_event(base_fast + 400_000, sid_fast),
            common::guarantees_distributed_event(base_fast + 500_000, sid_fast),
        ];
        send_events(&mut stream_fast, &fast_events).await;

        // Slow node — 500ms (500_000 µs) per stage
        let slow_events = vec![
            common::wp_received_event(base_slow, sid_slow, 3),
            common::authorized_event(base_slow + 500_000, sid_slow),
            common::refined_event(base_slow + 1_000_000, sid_slow),
            common::work_report_built_event(base_slow + 1_500_000, sid_slow),
            common::guarantee_built_event(base_slow + 2_000_000, sid_slow),
            common::guarantees_distributed_event(base_slow + 2_500_000, sid_slow),
        ];
        send_events(&mut stream_slow, &slow_events).await;
    }

    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/validator-profiling?{}", time_range_params());
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();

    // Response is wrapped: { network_avg_total_ms, nodes: [...] }
    let network_avg = json["network_avg_total_ms"]
        .as_f64()
        .expect("missing network_avg_total_ms");
    let arr = json["nodes"].as_array().expect("nodes should be an array");
    assert_eq!(arr.len(), 2, "expected 2 nodes");

    // First entry should be the slow node (sorted by avg_total_ms DESC)
    let slow = &arr[0];
    let fast = &arr[1];

    // Verify all fields are present
    for entry in [slow, fast] {
        assert!(entry.get("node_id").is_some(), "missing node_id");
        assert!(entry.get("wp_count").is_some(), "missing wp_count");
        assert!(entry.get("failures").is_some(), "missing failures");
        assert!(entry.get("failure_rate").is_some(), "missing failure_rate");
        assert!(
            entry.get("avg_authorize_ms").is_some(),
            "missing avg_authorize_ms"
        );
        assert!(
            entry.get("avg_refine_ms").is_some(),
            "missing avg_refine_ms"
        );
        assert!(
            entry.get("avg_report_ms").is_some(),
            "missing avg_report_ms"
        );
        assert!(
            entry.get("avg_guarantee_ms").is_some(),
            "missing avg_guarantee_ms"
        );
        assert!(
            entry.get("avg_distribute_ms").is_some(),
            "missing avg_distribute_ms"
        );
        assert!(entry.get("avg_total_ms").is_some(), "missing avg_total_ms");
        assert!(
            entry.get("slowdown_factor").is_some(),
            "missing slowdown_factor"
        );
    }

    // Both should have 3 WPs, 0 failures
    assert_eq!(slow["wp_count"].as_i64().unwrap(), 3);
    assert_eq!(fast["wp_count"].as_i64().unwrap(), 3);
    assert_eq!(slow["failures"].as_i64().unwrap(), 0);
    assert_eq!(fast["failures"].as_i64().unwrap(), 0);
    assert_eq!(slow["failure_rate"].as_f64().unwrap(), 0.0);

    // Slow node should have higher avg_total_ms
    let slow_total = slow["avg_total_ms"].as_f64().unwrap();
    let fast_total = fast["avg_total_ms"].as_f64().unwrap();
    assert!(
        slow_total > fast_total,
        "slow node should have higher avg_total_ms: {} vs {}",
        slow_total,
        fast_total
    );

    // Network average should be between fast and slow
    assert!(
        network_avg > fast_total,
        "network_avg should be > fast: {} vs {}",
        network_avg,
        fast_total
    );
    assert!(
        network_avg < slow_total,
        "network_avg should be < slow: {} vs {}",
        network_avg,
        slow_total
    );

    // Slow node slowdown_factor > 1.0, fast node < 1.0
    let slow_factor = slow["slowdown_factor"].as_f64().unwrap();
    let fast_factor = fast["slowdown_factor"].as_f64().unwrap();
    assert!(
        slow_factor > 1.0,
        "slow node slowdown_factor should be > 1.0: {}",
        slow_factor
    );
    assert!(
        fast_factor < 1.0,
        "fast node slowdown_factor should be < 1.0: {}",
        fast_factor
    );

    // Test limit=1: should return only the slowest node, but network_avg reflects both
    let path_limited = format!(
        "/api/grafana/validator-profiling?{}&limit=1",
        time_range_params()
    );
    let response_limited = server.get(&path_limited).await;
    assert_eq!(response_limited.status_code(), StatusCode::OK);
    let json_limited: Value = response_limited.json();
    let limited_avg = json_limited["network_avg_total_ms"]
        .as_f64()
        .expect("missing network_avg_total_ms");
    let limited_nodes = json_limited["nodes"]
        .as_array()
        .expect("nodes should be an array");
    assert_eq!(limited_nodes.len(), 1, "limit=1 should return 1 node");
    assert_eq!(
        limited_avg, network_avg,
        "network_avg should be the same regardless of limit"
    );
    // The one returned should be the slow node
    assert!(
        limited_nodes[0]["avg_total_ms"].as_f64().unwrap() > fast_total,
        "limit=1 should return the slowest node"
    );
}

#[tokio::test]
async fn test_grafana_validator_profiling_with_failures() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    // 2 successful pipelines
    for i in 0u64..2 {
        let sid = 9100 + i;
        let base = ts + i * 1_000_000;
        let events = vec![
            common::wp_received_event(base, sid, 5),
            common::authorized_event(base + 100_000, sid),
            common::refined_event(base + 200_000, sid),
            common::work_report_built_event(base + 300_000, sid),
            common::guarantee_built_event(base + 400_000, sid),
            common::guarantees_distributed_event(base + 500_000, sid),
        ];
        send_events(&mut stream, &events).await;
    }

    // 1 failed pipeline
    let sid_fail = 9102;
    let events = vec![
        common::wp_received_event(ts + 3_000_000, sid_fail, 5),
        common::wp_failed_event(ts + 3_100_000, sid_fail),
    ];
    send_events(&mut stream, &events).await;

    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/validator-profiling?{}", time_range_params());
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json["nodes"].as_array().expect("nodes should be an array");
    assert_eq!(arr.len(), 1, "expected 1 node");

    let entry = &arr[0];
    assert_eq!(entry["wp_count"].as_i64().unwrap(), 3);
    assert_eq!(entry["failures"].as_i64().unwrap(), 1);
    let failure_rate = entry["failure_rate"].as_f64().unwrap();
    assert!(
        (failure_rate - 1.0 / 3.0).abs() < 0.01,
        "failure_rate should be ~0.333: {}",
        failure_rate
    );
    assert!(
        json["network_avg_total_ms"].is_number(),
        "missing network_avg_total_ms"
    );
}

#[tokio::test]
async fn test_grafana_validator_profiling_timeseries() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();
    let sid: u64 = 9200;

    let events = vec![
        common::wp_received_event(ts, sid, 3),
        common::authorized_event(ts + 100_000, sid),
        common::refined_event(ts + 200_000, sid),
        common::work_report_built_event(ts + 300_000, sid),
        common::guarantee_built_event(ts + 400_000, sid),
        common::guarantees_distributed_event(ts + 500_000, sid),
    ];
    send_events(&mut stream, &events).await;
    common::flush_all(&telemetry).await;

    // Node ID for test node 1 = [1; 32] hex-encoded
    let node_id_hex = "01".repeat(32);
    let path = format!(
        "/api/grafana/validator-profiling-timeseries?{}&interval=1m&node={}",
        time_range_params(),
        node_id_hex,
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json.as_array().expect("should return an array");
    assert!(!arr.is_empty(), "should have at least 1 bucket");

    let bucket = &arr[0];
    assert!(bucket.get("ts").is_some(), "missing ts");
    assert!(bucket.get("node_id").is_some(), "missing node_id");
    assert!(bucket.get("wp_count").is_some(), "missing wp_count");
    assert!(
        bucket.get("avg_authorize_ms").is_some(),
        "missing avg_authorize_ms"
    );
    assert!(bucket.get("avg_total_ms").is_some(), "missing avg_total_ms");
    assert_eq!(bucket["wp_count"].as_i64().unwrap(), 1);
}

#[tokio::test]
async fn test_grafana_validator_profiling_failures_only_node() {
    let (server, telemetry, port, _store) = setup_test_api().await;
    let mut stream = connect_test_node(port, 1, &telemetry).await;

    let ts = common::now_jce_micros();

    // Send only failed pipelines — no distributed WPs
    for i in 0u64..3 {
        let sid = 9300 + i;
        let events = vec![
            common::wp_received_event(ts + i * 1_000_000, sid, 5),
            common::wp_failed_event(ts + i * 1_000_000 + 50_000, sid),
        ];
        send_events(&mut stream, &events).await;
    }

    common::flush_all(&telemetry).await;

    let path = format!("/api/grafana/validator-profiling?{}", time_range_params());
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json["nodes"].as_array().expect("nodes should be an array");
    assert_eq!(arr.len(), 1, "expected 1 node (failures-only)");

    let entry = &arr[0];
    assert_eq!(entry["wp_count"].as_i64().unwrap(), 3);
    assert_eq!(entry["failures"].as_i64().unwrap(), 3);
    assert_eq!(entry["failure_rate"].as_f64().unwrap(), 1.0);
    // No distributed WPs → all timing AVGs should be null
    assert!(
        entry["avg_total_ms"].is_null(),
        "avg_total_ms should be null for failures-only node"
    );
    assert!(
        entry["avg_authorize_ms"].is_null(),
        "avg_authorize_ms should be null"
    );
    assert!(
        entry["slowdown_factor"].is_null(),
        "slowdown_factor should be null"
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// DA Latency: Bundle Reconstruction
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_bundle_latency() {
    let (server, telemetry, port, _store) = setup_test_api().await;

    let now = common::now_jce_micros();
    let assurer_peer = [0x55; 32];
    let audit_id = 42u64;

    let mut stream = connect_test_node(port, 1, &telemetry).await;

    // Shard request 1: 10ms delay
    send_events(
        &mut stream,
        &[
            common::sending_bundle_shard_request_event(now, audit_id, assurer_peer, 0), // event_id=0
        ],
    )
    .await;
    send_events(
        &mut stream,
        &[
            common::bundle_shard_transferred_event(now + 10_000, 0), // +10ms
        ],
    )
    .await;

    // Shard request 2: 50ms delay
    send_events(
        &mut stream,
        &[
            common::sending_bundle_shard_request_event(now + 100_000, audit_id, assurer_peer, 1), // event_id=2
        ],
    )
    .await;
    send_events(
        &mut stream,
        &[
            common::bundle_shard_transferred_event(now + 150_000, 2), // +50ms
        ],
    )
    .await;

    // Reconstruction: 5ms CPU
    send_events(
        &mut stream,
        &[
            common::reconstructing_bundle_event(
                now + 200_000,
                audit_id,
                ReconstructionKind::NonTrivial,
            ), // event_id=4
        ],
    )
    .await;
    send_events(
        &mut stream,
        &[
            common::bundle_reconstructed_event(now + 205_000, audit_id), // +5ms reconstruction, completes e2e too
        ],
    )
    .await;

    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/bundle-latency?{}&interval=1m",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json
        .as_array()
        .expect("bundle-latency should return an array");
    assert!(!arr.is_empty(), "should have at least one time bucket");

    // Check shard requestor samples >= 2
    let total_shard_req: i64 = arr
        .iter()
        .map(|r| r["shard_req_samples"].as_i64().unwrap_or(0))
        .sum();
    assert!(
        total_shard_req >= 2,
        "expected shard_req_samples >= 2, got {}",
        total_shard_req
    );

    // Check reconstruction samples >= 1
    let total_reconstruct: i64 = arr
        .iter()
        .map(|r| r["reconstruct_samples"].as_i64().unwrap_or(0))
        .sum();
    assert!(
        total_reconstruct >= 1,
        "expected reconstruct_samples >= 1, got {}",
        total_reconstruct
    );

    // Check e2e samples >= 1
    let total_e2e: i64 = arr
        .iter()
        .map(|r| r["e2e_samples"].as_i64().unwrap_or(0))
        .sum();
    assert!(
        total_e2e >= 1,
        "expected e2e_samples >= 1, got {}",
        total_e2e
    );

    // p50 should be a reasonable number
    let row = &arr[0];
    if let Some(p50) = row["shard_req_p50"].as_i64() {
        assert!(
            p50 > 0 && p50 < 1000,
            "expected shard_req_p50 in range (0-1000ms), got {}",
            p50
        );
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// DA Latency: Segment Fetching
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_segment_latency() {
    let (server, telemetry, port, _store) = setup_test_api().await;

    let now = common::now_jce_micros();
    let assurer_peer = [0x66; 32];
    let submission_id = 99u64;

    let mut stream = connect_test_node(port, 1, &telemetry).await;

    // Segment shard request: 20ms delay
    send_events(
        &mut stream,
        &[
            common::sending_segment_shard_request_event(now, submission_id, assurer_peer), // event_id=0
        ],
    )
    .await;
    send_events(
        &mut stream,
        &[
            common::segment_shards_transferred_event(now + 20_000, 0), // +20ms
        ],
    )
    .await;

    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/segment-latency?{}&interval=1m",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json
        .as_array()
        .expect("segment-latency should return an array");
    assert!(!arr.is_empty(), "should have at least one time bucket");

    let total_shard_req: i64 = arr
        .iter()
        .map(|r| r["shard_req_samples"].as_i64().unwrap_or(0))
        .sum();
    assert!(
        total_shard_req >= 1,
        "expected shard_req_samples >= 1, got {}",
        total_shard_req
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// DA Latency: Preimage Transfer
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn test_grafana_preimage_latency() {
    let (server, telemetry, port, _store) = setup_test_api().await;

    let now = common::now_jce_micros();
    let recipient = [0x77; 32];
    let hash = [0xAA; 32];

    let mut stream = connect_test_node(port, 1, &telemetry).await;

    // Preimage request: 15ms delay
    send_events(
        &mut stream,
        &[
            common::sending_preimage_request_event(now, recipient, hash), // event_id=0
        ],
    )
    .await;
    send_events(
        &mut stream,
        &[
            common::preimage_transferred_event(now + 15_000, 0, 4096), // +15ms
        ],
    )
    .await;

    common::flush_all(&telemetry).await;

    let path = format!(
        "/api/grafana/preimage-latency?{}&interval=1m",
        time_range_params()
    );
    let response = server.get(&path).await;
    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    let arr = json
        .as_array()
        .expect("preimage-latency should return an array");
    assert!(!arr.is_empty(), "should have at least one time bucket");

    let total_req: i64 = arr
        .iter()
        .map(|r| r["req_samples"].as_i64().unwrap_or(0))
        .sum();
    assert!(
        total_req >= 1,
        "expected req_samples >= 1, got {}",
        total_req
    );
}
