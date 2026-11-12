mod common;

use axum::http::StatusCode;
use axum_test::TestServer;
use common::{MICROS_PER_MILLI, SLOT_MICROS};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tart_backend::api::{create_api_router, ApiState};
use tart_backend::events::Event;
use tart_backend::feature_flags::FeatureFlags;
use tart_backend::health::{checks, HealthMonitor};
use tart_backend::metrics_tracker::{self, MetricsTracker};
use tart_backend::{EventStore, TelemetryServer};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn setup_test_api() -> (TestServer, Arc<TelemetryServer>, u16, Arc<MetricsTracker>) {
    let (api_state, telemetry_port, metrics_tracker) = setup_api_state().await;
    let telemetry_server = Arc::clone(&api_state.telemetry_server);
    let test_server = TestServer::new(create_api_router(api_state)).unwrap();
    (
        test_server,
        telemetry_server,
        telemetry_port,
        metrics_tracker,
    )
}

/// Runs each component check the server registers at startup once, so the
/// detailed health report reflects this test's database and pipeline.
async fn checked_health_monitor(
    store: &Arc<EventStore>,
    telemetry_server: &TelemetryServer,
) -> Arc<HealthMonitor> {
    let health_monitor = HealthMonitor::new();
    for check in [
        checks::database_check(Arc::clone(store)),
        checks::batch_writer_check(Arc::new(telemetry_server.get_batch_writer())),
        checks::broadcaster_check(telemetry_server.get_broadcaster()),
        checks::memory_check(),
        checks::system_resources_check(),
    ] {
        health_monitor
            .update_component_health(check.name.clone(), (check.check_fn)().await)
            .await;
    }
    Arc::new(health_monitor)
}

async fn setup_api_state() -> (ApiState, u16, Arc<MetricsTracker>) {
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

    let metrics_tracker = Arc::new(MetricsTracker::new());
    let (metrics_tx, metrics_rx) = tokio::sync::mpsc::channel(50_000);
    tokio::spawn(metrics_tracker::run(
        Arc::clone(&metrics_tracker),
        metrics_rx,
    ));

    let telemetry_server = Arc::new(
        TelemetryServer::with_options_and_metrics(
            "127.0.0.1:0",
            Some(Arc::clone(&store)),
            true,
            0,
            Some(metrics_tx),
            FeatureFlags::default(),
        )
        .await
        .unwrap(),
    );
    let telemetry_port = telemetry_server.local_addr().unwrap().port();

    // Start telemetry server
    let telemetry_server_clone = Arc::clone(&telemetry_server);
    tokio::spawn(async move {
        telemetry_server_clone.run().await.unwrap();
    });

    // Get the broadcaster from telemetry server for API WebSocket connections
    let broadcaster = telemetry_server.get_broadcaster();

    let health_monitor = checked_health_monitor(&store, &telemetry_server).await;

    let api_state = ApiState {
        store: Arc::clone(&store),
        telemetry_server: Arc::clone(&telemetry_server),
        broadcaster,
        health_monitor,
        jam_rpc: None,
        cache: Arc::new(tart_backend::cache::TtlCache::new(
            std::time::Duration::ZERO,
        )),
        metrics_tracker: Some(Arc::clone(&metrics_tracker)),
    };

    (api_state, telemetry_port, metrics_tracker)
}

/// Live counters report completed wall-clock seconds only.
async fn wait_for_current_second_to_end() {
    let into_second = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let remaining =
        Duration::from_secs(1) - Duration::from_nanos(into_second.subsec_nanos().into());
    tokio::time::sleep(remaining).await;
}

async fn get_json(server: &TestServer, path: &str) -> Value {
    let response = server.get(path).await;
    assert_eq!(response.status_code(), StatusCode::OK, "GET {path}");
    response.json()
}

/// Best-block changes for consecutive slots, one slot period apart.
fn best_blocks(first_slot: u32, first_at: u64, count: u32) -> Vec<Event> {
    (0..count)
        .map(|offset| {
            let slot = first_slot + offset;
            common::best_block_event_with_hash(
                first_at + u64::from(offset) * SLOT_MICROS,
                slot,
                common::block_hash(slot),
            )
        })
        .collect()
}

fn status_with_peers(ts: u64, num_peers: u32, num_val_peers: u32, num_sync_peers: u32) -> Event {
    Event::Status {
        timestamp: ts,
        num_peers,
        num_val_peers,
        num_sync_peers,
        num_guarantees: vec![0; common::TEST_CORE_COUNT],
        num_shards: 100,
        shards_size: 50_000,
        num_preimages: 10,
        preimages_size: 4096,
    }
}

#[tokio::test]
async fn test_health_endpoint() {
    let (server, _, _, _) = setup_test_api().await;

    let response = server.get("/api/health").await;

    assert_eq!(response.status_code(), StatusCode::OK);

    let json: Value = response.json();
    assert_eq!(json["status"], "ok");
    assert_eq!(json["service"], "tart-backend");
    assert!(json.get("version").is_some());
}

/// A node is identified by its peer id, and stays without a disconnect time
/// while its connection is open.
#[tokio::test]
async fn test_node_details_endpoint() {
    let (server, telemetry_server, telemetry_port, _) = setup_test_api().await;
    let _node = common::connect_test_node(telemetry_port, 3, &telemetry_server).await;
    let node_id = common::node_id_hex(3);

    let json = get_json(&server, &format!("/api/nodes/{node_id}")).await;
    assert_eq!(json["node_id"], node_id);
    assert_eq!(json["peer_id"], node_id);
    assert_eq!(json["implementation_name"], "test-node-3");
    assert_eq!(json["is_connected"], true);
    assert_eq!(json["disconnected_at"], Value::Null);
    assert_eq!(json["connection_info"]["event_count"], 0);
}

/// A burst of events reaches the server over many socket reads and writer
/// batches; once flushed, the node's event count must include every one.
#[tokio::test]
async fn test_node_event_count_after_burst() {
    let (server, telemetry_server, telemetry_port, _) = setup_test_api().await;
    let mut node = common::connect_test_node(telemetry_port, 4, &telemetry_server).await;

    let first_slot_at = common::now_jce_micros() - 1000 * SLOT_MICROS;
    let events: Vec<Event> = (0..1000u32)
        .map(|slot| common::best_block_event(first_slot_at + u64::from(slot) * SLOT_MICROS, slot))
        .collect();
    common::send_events(&mut node, &events).await;
    common::flush_all(&telemetry_server).await;

    let response = server
        .get(&format!("/api/nodes/{}", common::node_id_hex(4)))
        .await;
    assert_eq!(response.status_code(), StatusCode::OK);
    let json: Value = response.json();
    assert_eq!(json["event_count"], 1000);
}

/// Events refer to earlier ones by the id their node gave them (JIP-3): ids start
/// at 0 after NodeInformation, and a Dropped event takes the ids of the events it
/// stands for. Tests build those references from what `send_events` returns.
#[tokio::test]
async fn test_send_events_returns_server_event_ids() {
    let (server, telemetry_server, telemetry_port, _) = setup_test_api().await;
    let mut node = common::connect_test_node(telemetry_port, 5, &telemetry_server).await;

    let slot_100_at = common::now_jce_micros() - 10 * SLOT_MICROS;
    let event_ids = common::send_events(
        &mut node,
        &[
            common::best_block_event(slot_100_at, 100),
            // Best-block changes for slots 101 and 102 did not fit the node's buffer.
            Event::Dropped {
                timestamp: slot_100_at + SLOT_MICROS,
                last_timestamp: slot_100_at + 2 * SLOT_MICROS,
                num: 2,
            },
            common::best_block_event(slot_100_at + 3 * SLOT_MICROS, 103),
        ],
    )
    .await;
    assert_eq!(event_ids, [0, 1, 3]);
    common::flush_all(&telemetry_server).await;

    let response = server
        .get(&format!("/api/nodes/{}/timeline", common::node_id_hex(5)))
        .await;
    assert_eq!(response.status_code(), StatusCode::OK);
    let json: Value = response.json();
    let stored_ids: Vec<u64> = json["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|event| event["event_id"].as_u64().unwrap())
        .collect();
    assert_eq!(stored_ids, [3, 1, 0], "newest first");
}

#[tokio::test]
async fn test_node_details_not_found() {
    let (server, _, _, _) = setup_test_api().await;

    // Use a valid hex node ID that doesn't exist (64 hex chars = 32 bytes)
    let nonexistent_node_id = "0000000000000000000000000000000000000000000000000000000000000000";
    let response = server
        .get(&format!("/api/nodes/{}", nonexistent_node_id))
        .await;

    assert_eq!(response.status_code(), StatusCode::NOT_FOUND);
}

// --- Metrics endpoints ---

/// The realtime window counts every event of every node, best-block changes
/// as blocks and finalizations separately, and reports the highest best slot
/// seen on the network.
#[tokio::test]
async fn test_realtime_metrics() {
    let (server, telemetry_server, telemetry_port, metrics_tracker) = setup_test_api().await;
    let mut author = common::connect_test_node(telemetry_port, 1, &telemetry_server).await;
    let mut importer = common::connect_test_node(telemetry_port, 2, &telemetry_server).await;

    let slot_100_at = common::now_jce_micros() - 3 * SLOT_MICROS;
    let mut author_events = best_blocks(100, slot_100_at, 3);
    author_events.push(common::finalized_block_event_with_hash(
        slot_100_at + 2 * SLOT_MICROS + 50 * MICROS_PER_MILLI,
        100,
        common::block_hash(100),
    ));
    common::send_events(&mut author, &author_events).await;
    common::send_events(
        &mut importer,
        &best_blocks(100, slot_100_at + 400 * MICROS_PER_MILLI, 3),
    )
    .await;
    common::within_10s(metrics_tracker.wait_for_events(7), || {
        "metrics tracker did not record 7 events".to_string()
    })
    .await;
    wait_for_current_second_to_end().await;

    let json = get_json(&server, "/api/metrics/realtime?seconds=60").await;
    assert_eq!(json["window_seconds"], 60);
    assert_eq!(json["data"].as_array().unwrap().len(), 60);
    assert_eq!(json["totals"]["events"], 7);
    assert_eq!(json["totals"]["best_blocks"], 6);
    assert_eq!(json["totals"]["finalized_blocks"], 1);
    assert_eq!(json["totals"]["latest_slot"], 102);
    assert_eq!(json["totals"]["active_nodes"], 2);
}

/// Live counters keep the events of a node that has since disconnected, while
/// active_nodes counts only the nodes connected now.
#[tokio::test]
async fn test_live_counters() {
    let (server, telemetry_server, telemetry_port, metrics_tracker) = setup_test_api().await;
    let mut staying = common::connect_test_node(telemetry_port, 1, &telemetry_server).await;
    let mut leaving = common::connect_test_node(telemetry_port, 2, &telemetry_server).await;

    let slot_200_at = common::now_jce_micros() - 4 * SLOT_MICROS;
    common::send_events(&mut staying, &best_blocks(200, slot_200_at, 4)).await;
    common::send_events(
        &mut leaving,
        &[
            status_with_peers(slot_200_at, 12, 9, 3),
            common::best_block_event_with_hash(
                slot_200_at + 300 * MICROS_PER_MILLI,
                200,
                common::block_hash(200),
            ),
        ],
    )
    .await;
    drop(leaving);
    common::wait_for_connections(&telemetry_server, 1).await;
    common::within_10s(metrics_tracker.wait_for_events(6), || {
        "metrics tracker did not record 6 events".to_string()
    })
    .await;
    wait_for_current_second_to_end().await;

    let json = get_json(&server, "/api/metrics/live").await;
    assert_eq!(json["last_10s"]["events"], 6);
    assert_eq!(json["last_10s"]["blocks"], 5);
    assert_eq!(json["last_1m"]["events"], 6);
    assert_eq!(json["last_1m"]["blocks"], 5);
    assert_eq!(json["latest_slot"], 203);
    assert_eq!(json["active_nodes"], 1);
}

// --- Other endpoints ---

/// Network parameters come from the connected nodes' NodeInformation, and the
/// implementation list names only nodes that are still connected.
#[tokio::test]
async fn test_network_info() {
    let (server, telemetry_server, telemetry_port, _) = setup_test_api().await;
    let _first = common::connect_test_node(telemetry_port, 1, &telemetry_server).await;
    let _second = common::connect_test_node(telemetry_port, 2, &telemetry_server).await;
    let gone = common::connect_test_node(telemetry_port, 3, &telemetry_server).await;
    drop(gone);
    common::wait_for_connections(&telemetry_server, 2).await;
    common::flush_and_wait(&telemetry_server).await;

    let json = get_json(&server, "/api/network").await;
    assert_eq!(json["network"]["connected_nodes"], 2);
    assert_eq!(json["network"]["total_nodes"], 3);
    assert_eq!(json["topology"]["core_count"], 16);
    assert_eq!(json["topology"]["validator_count"], 48);
    assert_eq!(json["topology"]["epoch_period"], 600);
    assert_eq!(
        json["implementations"],
        json!([
            {"name": "test-node-1", "version": "1.0.0"},
            {"name": "test-node-2", "version": "1.0.0"},
        ])
    );
}

/// With a reachable database and an idle pipeline every component the server
/// checks is healthy, so the service as a whole reports healthy.
#[tokio::test]
async fn test_detailed_health() {
    let (server, _, _, _) = setup_test_api().await;

    let json = get_json(&server, "/api/health/detailed").await;
    assert_eq!(json["status"], "Healthy");
    let mut component_statuses: Vec<(&str, &str)> = json["components"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(name, component)| (name.as_str(), component["status"].as_str().unwrap()))
        .collect();
    component_statuses.sort();
    assert_eq!(
        component_statuses,
        [
            ("batch_writer", "Healthy"),
            ("database", "Healthy"),
            ("event_broadcaster", "Healthy"),
            ("memory", "Healthy"),
            ("system_resources", "Healthy"),
        ]
    );
    assert_eq!(
        json["summary"],
        json!({
            "total_components": 5,
            "healthy_components": 5,
            "degraded_components": 0,
            "unhealthy_components": 0,
        })
    );
    let batch_writer = &json["components"]["batch_writer"]["metrics"];
    assert_eq!(batch_writer["pending_count"], 0);
    assert_eq!(batch_writer["is_full"], false);
    assert_eq!(
        json["components"]["event_broadcaster"]["metrics"]["dropped_events"],
        0
    );
    assert_eq!(json["version"], env!("CARGO_PKG_VERSION"));
    assert!(json["uptime_seconds"].is_u64(), "{json}");
}

/// A topology link is a peer that announced blocks to a node more than once;
/// a peer heard from only once is not a link, but its announcement still counts.
#[tokio::test]
async fn test_peer_topology() {
    let (server, telemetry_server, telemetry_port, _) = setup_test_api().await;
    let mut node = common::connect_test_node(telemetry_port, 1, &telemetry_server).await;
    let regular_peer = [2u8; 32];
    let occasional_peer = [3u8; 32];

    let slot_100_at = common::now_jce_micros() - 4 * SLOT_MICROS;
    let announced_at = |slot: u32| slot_100_at + u64::from(slot - 100) * SLOT_MICROS;
    common::send_events(
        &mut node,
        &[
            common::block_announced_event_from(
                announced_at(100),
                regular_peer,
                100,
                common::block_hash(100),
            ),
            common::block_announced_event_from(
                announced_at(101),
                regular_peer,
                101,
                common::block_hash(101),
            ),
            common::block_announced_event_from(
                announced_at(102),
                regular_peer,
                102,
                common::block_hash(102),
            ),
            common::block_announced_event_from(
                announced_at(102) + 120 * MICROS_PER_MILLI,
                occasional_peer,
                102,
                common::block_hash(102),
            ),
        ],
    )
    .await;
    common::flush_all(&telemetry_server).await;

    let json = get_json(&server, "/api/network/topology").await;
    let connections = json["connections"].as_array().unwrap();
    assert_eq!(connections.len(), 1, "{connections:?}");
    assert_eq!(connections[0]["from_node"], common::node_id_hex(1));
    assert_eq!(connections[0]["to_node"], hex::encode(regular_peer));
    assert_eq!(connections[0]["message_count"], 3);
    assert_eq!(json["network_stats"]["total_connections"], 1);
    assert_eq!(json["network_stats"]["block_announcements_last_hour"], 4);
    assert_eq!(json["network_stats"]["active_nodes"], 1);
}

/// A block a node authored belongs to the slot of the Authoring event its
/// Authored event refers to.
#[tokio::test]
#[ignore = "bug: /api/slots links Authored to Authoring by created_at, not authoring_id"]
async fn test_slot_events() {
    let (server, telemetry_server, telemetry_port, _) = setup_test_api().await;
    let mut node = common::connect_test_node(telemetry_port, 1, &telemetry_server).await;

    let authoring_at = common::now_jce_micros() - SLOT_MICROS;
    let authoring_id =
        common::send_events(&mut node, &[common::authoring_event(authoring_at, 500)]).await[0];
    common::send_events(
        &mut node,
        &[common::authored_event(
            authoring_at + 300 * MICROS_PER_MILLI,
            authoring_id,
        )],
    )
    .await;
    common::flush_all(&telemetry_server).await;

    let json = get_json(&server, "/api/slots/500").await;
    assert_eq!(json["slot"], 500);
    assert_eq!(json["authoring_attempts"], 1);
    assert_eq!(json["authoring_failures"], 0);
    assert_eq!(json["blocks_authored"], 1);
    assert_eq!(json["total_events"], 2);
    assert_eq!(json["nodes_involved"], 1);

    let empty = get_json(&server, "/api/slots/501").await;
    assert_eq!(empty["slot"], 501);
    assert_eq!(empty["total_events"], 0);
}

/// The block outline every node reports for the block of `slot`.
fn block_outline(slot: u32) -> tart_backend::types::BlockSummary {
    tart_backend::types::BlockSummary {
        hash: common::block_hash(slot),
        ..common::test_block_summary()
    }
}

/// A slot's summary covers what every node saw of that slot's block: the
/// author's attempt, the announcements and transfers between the other nodes,
/// and nothing of the next slot. With `include_events` it lists each node's
/// events in time order, including the Authored event that belongs to the
/// slot through its Authoring id.
#[tokio::test]
async fn test_slot_summary_and_events_by_node() {
    let (server, telemetry_server, telemetry_port, _) = setup_test_api().await;
    let mut author = common::connect_test_node(telemetry_port, 1, &telemetry_server).await;
    let mut relay = common::connect_test_node(telemetry_port, 2, &telemetry_server).await;
    let mut requester = common::connect_test_node(telemetry_port, 3, &telemetry_server).await;

    let slot_600_at = common::now_jce_micros() - 2 * SLOT_MICROS;
    let at = |millis: u64| slot_600_at + millis * MICROS_PER_MILLI;
    let hash = common::block_hash(600);

    let authoring_id =
        common::send_events(&mut author, &[common::authoring_event(at(0), 600)]).await[0];
    common::send_events(
        &mut author,
        &[
            common::authored_event_with_hash(at(300), authoring_id, hash),
            common::best_block_event_with_hash(at(320), 600, hash),
        ],
    )
    .await;
    common::send_events(
        &mut relay,
        &[
            common::block_announced_event_from(at(400), [1; 32], 600, hash),
            common::importing_event(at(410), 600, hash),
            common::best_block_event_with_hash(at(450), 600, hash),
            common::best_block_event_with_hash(at(6_000), 601, common::block_hash(601)),
            common::finalized_block_event_with_hash(at(6_050), 600, hash),
        ],
    )
    .await;
    let request_id = common::send_events(
        &mut requester,
        &[
            common::block_announced_event_from(at(460), [2; 32], 600, hash),
            Event::SendingBlockRequest {
                timestamp: at(470),
                recipient: [2; 32],
                hash,
                direction: tart_backend::types::BlockRequestDirection::Descending,
                max_blocks: 1,
            },
        ],
    )
    .await[1];
    common::send_events(
        &mut requester,
        &[
            Event::BlockTransferred {
                timestamp: at(520),
                request_id,
                slot: 600,
                outline: block_outline(600),
                last: true,
            },
            common::importing_event(at(530), 600, hash),
            common::best_block_event_with_hash(at(580), 600, hash),
        ],
    )
    .await;
    common::flush_all(&telemetry_server).await;

    let summary = get_json(&server, "/api/slots/600").await;
    assert_eq!(summary["slot"], 600);
    assert_eq!(summary["authoring_attempts"], 1);
    assert_eq!(summary["authoring_failures"], 0);
    assert_eq!(summary["blocks_announced"], 2);
    assert_eq!(summary["blocks_transferred"], 1);
    assert_eq!(summary["nodes_involved"], 3);
    assert_eq!(summary.get("events_by_node"), None);

    let detailed = get_json(&server, "/api/slots/600?include_events=true").await;
    let events_by_node: Vec<(String, Vec<(u64, u64)>)> = detailed["events_by_node"]
        .as_array()
        .unwrap()
        .iter()
        .map(|node| {
            let ids_and_types = node["events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|event| {
                    (
                        event["event_id"].as_u64().unwrap(),
                        event["event_type"].as_u64().unwrap(),
                    )
                })
                .collect();
            (node["node_id"].as_str().unwrap().to_string(), ids_and_types)
        })
        .collect();
    assert_eq!(
        events_by_node,
        [
            (common::node_id_hex(1), vec![(0, 40), (1, 42), (2, 11)]),
            (
                common::node_id_hex(2),
                vec![(0, 62), (1, 43), (2, 11), (4, 12)]
            ),
            (
                common::node_id_hex(3),
                vec![(0, 62), (2, 68), (3, 43), (4, 11)]
            ),
        ]
    );

    let next_slot = get_json(&server, "/api/slots/601").await;
    assert_eq!(next_slot["total_events"], 1);
    assert_eq!(next_slot["nodes_involved"], 1);
    assert_eq!(next_slot["blocks_announced"], 0);
}

// --- Node-specific endpoints (require connected node) ---

/// Chain status reports the node's highest best and finalized slots, the hash
/// of its latest best block, and per-type event counts.
#[tokio::test]
async fn test_node_status() {
    let (server, telemetry_server, telemetry_port, _) = setup_test_api().await;
    let mut node = common::connect_test_node(telemetry_port, 10, &telemetry_server).await;

    let slot_776_at = common::now_jce_micros() - 2 * SLOT_MICROS;
    let mut events = vec![status_with_peers(slot_776_at - MICROS_PER_MILLI, 12, 9, 3)];
    events.extend(best_blocks(776, slot_776_at, 2));
    events.push(common::finalized_block_event_with_hash(
        slot_776_at + SLOT_MICROS + 80 * MICROS_PER_MILLI,
        775,
        common::block_hash(775),
    ));
    common::send_events(&mut node, &events).await;
    common::flush_all(&telemetry_server).await;

    let json = get_json(
        &server,
        &format!("/api/nodes/{}/status", common::node_id_hex(10)),
    )
    .await;
    let chain = &json["chain_status"];
    assert_eq!(chain["best_slot"], 777);
    assert_eq!(chain["finalized_slot"], 775);
    assert_eq!(chain["best_hash"], hex::encode(common::block_hash(777)));
    assert_eq!(
        chain["finalized_hash"],
        hex::encode(common::block_hash(775))
    );
    assert_eq!(chain["best_block_events"], 2);
    assert_eq!(chain["finalized_block_events"], 1);
    assert_eq!(json["node"]["is_connected"], true);
    assert_eq!(json["node"]["event_count"], 4);

    let mut breakdown: Vec<(u64, u64)> = json["event_breakdown"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            (
                entry["event_type"].as_u64().unwrap(),
                entry["count"].as_u64().unwrap(),
            )
        })
        .collect();
    breakdown.sort();
    assert_eq!(breakdown, [(10, 1), (11, 2), (12, 1)]);
}

/// Sends a work package's journey through a guarantor: submitted by a builder,
/// received for `core`, then either guaranteed or failed during authorization.
async fn send_work_package(
    node: &mut common::TestNode,
    submitted_at: u64,
    core: u16,
    guaranteed: bool,
) {
    let builder = [0x50; 32];
    let submission_id =
        common::send_events(node, &[common::wp_submission_event(submitted_at, builder)]).await[0];
    let step = |millis: u64| submitted_at + millis * MICROS_PER_MILLI;
    let mut events = vec![common::wp_received_event(step(20), submission_id, core)];
    if guaranteed {
        events.extend([
            common::authorized_event(step(60), submission_id),
            common::refined_event(step(900), submission_id),
            common::work_report_built_event(step(950), submission_id),
            common::guarantee_built_event(step(1000), submission_id),
        ]);
    } else {
        events.push(common::wp_failed_event_with_reason(
            step(60),
            submission_id,
            "authorization failed",
        ));
    }
    common::send_events(node, &events).await;
}

/// A guarantor's assigned core is the core it received most work packages for;
/// every core it worked on is listed, busiest first.
#[tokio::test]
async fn test_node_status_enhanced() {
    let (server, telemetry_server, telemetry_port, _) = setup_test_api().await;
    let mut node = common::connect_test_node(telemetry_port, 11, &telemetry_server).await;

    let first_at = common::now_jce_micros() - 60 * SLOT_MICROS;
    send_work_package(&mut node, first_at, 5, false).await;
    send_work_package(&mut node, first_at + 30 * SLOT_MICROS, 3, true).await;
    send_work_package(&mut node, first_at + 31 * SLOT_MICROS, 3, true).await;
    common::flush_all(&telemetry_server).await;

    let json = get_json(
        &server,
        &format!("/api/nodes/{}/status/enhanced", common::node_id_hex(11)),
    )
    .await;
    assert_eq!(json["assigned_core"], 3);
    assert_eq!(json["cores_active"], json!([3, 5]));
    assert_eq!(json["guarantee_activity"]["guarantees_built"], 2);
    assert_eq!(json["guarantee_activity"]["guarantees_signed"], 2);
    assert_eq!(json["guarantee_activity"]["primary_core"], 3);
    assert_eq!(json["ticket_activity"], Value::Null);
    assert_eq!(json["is_connected"], true);
}

/// Peer counts come from the node's latest Status event; non-validator peers
/// are all peers minus validator peers; history lists every Status, newest first.
#[tokio::test]
async fn test_node_peers() {
    let (server, telemetry_server, telemetry_port, _) = setup_test_api().await;
    let mut node = common::connect_test_node(telemetry_port, 12, &telemetry_server).await;

    let earlier_at = common::now_jce_micros() - SLOT_MICROS;
    common::send_events(
        &mut node,
        &[
            status_with_peers(earlier_at, 28, 19, 6),
            status_with_peers(earlier_at + 2_000 * MICROS_PER_MILLI, 30, 20, 4),
        ],
    )
    .await;
    common::flush_all(&telemetry_server).await;

    let json = get_json(
        &server,
        &format!("/api/nodes/{}/peers", common::node_id_hex(12)),
    )
    .await;
    assert_eq!(json["total_peers"], 30);
    assert_eq!(json["validator_peers"], 20);
    assert_eq!(json["non_validator_peers"], 10);
    assert_eq!(json["sync_peers"], 4);
    assert_eq!(json["block_announcement_peers"], 0);
    let history: Vec<(u64, u64, u64)> = json["history"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            (
                entry["total_peers"].as_u64().unwrap(),
                entry["validator_peers"].as_u64().unwrap(),
                entry["sync_peers"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(history, [(30, 20, 4), (28, 19, 6)]);
}

fn event_ids(timeline: &Value) -> Vec<u64> {
    timeline["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|event| event["event_id"].as_u64().unwrap())
        .collect()
}

/// The timeline lists a node's events newest first, counts them per category,
/// and a category filter keeps only that category's events.
#[tokio::test]
async fn test_node_timeline() {
    let (server, telemetry_server, telemetry_port, _) = setup_test_api().await;
    let mut node = common::connect_test_node(telemetry_port, 13, &telemetry_server).await;

    let slot_900_at = common::now_jce_micros() - 2 * SLOT_MICROS;
    let step = |millis: u64| slot_900_at + millis * MICROS_PER_MILLI;
    common::send_events(
        &mut node,
        &[
            common::best_block_event_with_hash(step(0), 900, common::block_hash(900)),
            status_with_peers(step(1_500), 12, 9, 3),
        ],
    )
    .await;
    let submission_id = common::send_events(
        &mut node,
        &[common::wp_submission_event(step(2_000), [0x50; 32])],
    )
    .await[0];
    common::send_events(
        &mut node,
        &[
            common::wp_received_event(step(2_020), submission_id, 2),
            common::best_block_event_with_hash(step(6_000), 901, common::block_hash(901)),
        ],
    )
    .await;
    common::flush_all(&telemetry_server).await;

    let timeline_path = format!("/api/nodes/{}/timeline", common::node_id_hex(13));
    let json = get_json(&server, &timeline_path).await;
    assert_eq!(event_ids(&json), [4, 3, 2, 1, 0]);
    assert_eq!(json["event_count"], 5);
    assert_eq!(
        json["category_counts"],
        json!([
            {"category": "status", "count": 3},
            {"category": "workPackage", "count": 2},
        ])
    );

    let work_packages = get_json(&server, &format!("{timeline_path}?categories=workPackage")).await;
    assert_eq!(event_ids(&work_packages), [3, 2]);
}

fn rfc3339(jce_micros: u64) -> String {
    let unix_micros = tart_backend::types::JCE_EPOCH_UNIX_MICROS + jce_micros as i64;
    chrono::DateTime::from_timestamp_micros(unix_micros)
        .unwrap()
        .to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
}

/// A time range keeps the events whose node timestamp lies within it, both
/// ends included, and narrows the category counts the same way; a limit keeps
/// the newest events and is at least 1.
#[tokio::test]
async fn test_node_timeline_time_range_and_limit() {
    let (server, telemetry_server, telemetry_port, _) = setup_test_api().await;
    let mut node = common::connect_test_node(telemetry_port, 14, &telemetry_server).await;

    let slot_900_at = common::now_jce_micros() - 3 * SLOT_MICROS;
    let at = |millis: u64| slot_900_at + millis * MICROS_PER_MILLI;
    let submission_id = common::send_events(
        &mut node,
        &[
            status_with_peers(at(0), 12, 9, 3),
            common::wp_submission_event(at(1_000), [0x50; 32]),
        ],
    )
    .await[1];
    common::send_events(
        &mut node,
        &[
            common::wp_received_event(at(1_020), submission_id, 2),
            common::best_block_event_with_hash(at(6_000), 901, common::block_hash(901)),
            common::best_block_event_with_hash(at(12_000), 902, common::block_hash(902)),
        ],
    )
    .await;
    common::flush_all(&telemetry_server).await;

    let timeline_path = format!("/api/nodes/{}/timeline", common::node_id_hex(14));
    let in_range = get_json(
        &server,
        &format!(
            "{timeline_path}?start_time={}&end_time={}",
            rfc3339(at(1_000)),
            rfc3339(at(6_000))
        ),
    )
    .await;
    assert_eq!(event_ids(&in_range), [3, 2, 1]);
    assert_eq!(
        in_range["category_counts"],
        json!([
            {"category": "workPackage", "count": 2},
            {"category": "status", "count": 1},
        ])
    );

    let newest_two = get_json(&server, &format!("{timeline_path}?limit=2")).await;
    assert_eq!(event_ids(&newest_two), [4, 3]);
    assert_eq!(newest_two["event_count"], 2);
    assert_eq!(
        newest_two["category_counts"],
        json!([
            {"category": "status", "count": 3},
            {"category": "workPackage", "count": 2},
        ])
    );

    let at_least_one = get_json(&server, &format!("{timeline_path}?limit=0")).await;
    assert_eq!(event_ids(&at_least_one), [4]);
}

/// The realtime window defaults to 60 seconds and is kept between 10 and 300
/// seconds; rates are per second of the window actually used.
#[tokio::test]
async fn test_realtime_metrics_window_bounds() {
    let (server, telemetry_server, telemetry_port, metrics_tracker) = setup_test_api().await;
    let mut node = common::connect_test_node(telemetry_port, 1, &telemetry_server).await;

    let slot_100_at = common::now_jce_micros() - 3 * SLOT_MICROS;
    common::send_events(&mut node, &best_blocks(100, slot_100_at, 3)).await;
    common::within_10s(metrics_tracker.wait_for_events(3), || {
        "metrics tracker did not record 3 events".to_string()
    })
    .await;
    wait_for_current_second_to_end().await;

    for (query, window_seconds) in [("", 60), ("?seconds=5", 10), ("?seconds=1000", 300)] {
        let json = get_json(&server, &format!("/api/metrics/realtime{query}")).await;
        assert_eq!(json["window_seconds"], window_seconds, "{query}");
        assert_eq!(
            json["data"].as_array().unwrap().len(),
            window_seconds,
            "{query}"
        );
        assert_eq!(json["totals"]["events"], 3, "{query}");
        assert_eq!(
            json["rates"]["blocks_per_second"],
            3.0 / window_seconds as f64,
            "{query}"
        );
    }
}

/// An unknown node is reported as not found, as `/api/nodes/:id` does.
#[tokio::test]
#[ignore = "bug: /api/nodes/:id/status answers 200 {\"error\": \"Node not found\"} for an unknown node"]
async fn test_node_status_not_found() {
    let (server, _, _, _) = setup_test_api().await;

    let response = server
        .get(&format!("/api/nodes/{}/status", common::node_id_hex(99)))
        .await;
    assert_eq!(response.status_code(), StatusCode::NOT_FOUND);
}

/// Every route of `grafana::router()` and its nested `onchain_router()`, as
/// OpenAPI (method, path) pairs.
const GRAFANA_ROUTES: &[(&str, &str)] = &[
    ("get", "/api/grafana/timeseries"),
    ("get", "/api/grafana/stats"),
    ("get", "/api/grafana/cores"),
    ("get", "/api/grafana/cores/{core_id}"),
    ("get", "/api/grafana/blocks/convergence"),
    ("get", "/api/grafana/blocks/contents"),
    ("get", "/api/grafana/services"),
    ("get", "/api/grafana/services/timeseries"),
    ("get", "/api/grafana/nodes"),
    ("get", "/api/grafana/node-stats"),
    ("get", "/api/grafana/node-stats-aggregate"),
    ("get", "/api/grafana/db-stats"),
    ("get", "/api/grafana/bottlenecks"),
    ("get", "/api/grafana/wp-funnel"),
    ("get", "/api/grafana/guarantee-convergence"),
    ("get", "/api/grafana/guarantee-convergence/detail"),
    ("get", "/api/grafana/assurance-convergence"),
    ("get", "/api/grafana/assurance-convergence/senders"),
    ("get", "/api/grafana/da-stats"),
    ("get", "/api/grafana/shard-latency"),
    ("get", "/api/grafana/bundle-latency"),
    ("get", "/api/grafana/segment-latency"),
    ("get", "/api/grafana/preimage-latency"),
    ("get", "/api/grafana/wp-funnel-timeseries"),
    ("get", "/api/grafana/bottlenecks-timeseries"),
    ("get", "/api/grafana/event-types"),
    ("get", "/api/grafana/events"),
    ("get", "/api/grafana/guarantee-discards"),
    ("get", "/api/grafana/failure-rates"),
    ("get", "/api/grafana/sync-timeline"),
    ("get", "/api/grafana/connections-timeline"),
    ("get", "/api/grafana/guarantees"),
    ("get", "/api/grafana/guarantees/by-guarantor"),
    ("get", "/api/grafana/wp-stats"),
    ("get", "/api/grafana/validators/cores"),
    ("get", "/api/grafana/network-health"),
    ("get", "/api/grafana/wp-active"),
    ("get", "/api/grafana/wp/{wp_hash}"),
    ("post", "/api/grafana/wp/batch"),
    ("get", "/api/grafana/blocks/summary"),
    ("get", "/api/grafana/cores/{core_id}/metrics"),
    ("get", "/api/grafana/cores/{core_id}/validators"),
    ("get", "/api/grafana/validator-profiling"),
    ("get", "/api/grafana/validator-profiling-timeseries"),
    ("get", "/api/grafana/execution"),
    ("get", "/api/grafana/onchain/cores"),
    ("get", "/api/grafana/onchain/cores/timeseries"),
    ("get", "/api/grafana/onchain/cores/{core_id}"),
    ("get", "/api/grafana/onchain/services"),
    ("get", "/api/grafana/onchain/services/timeseries"),
    ("get", "/api/grafana/onchain/services/{service_id}"),
    ("get", "/api/grafana/onchain/validators"),
    ("get", "/api/grafana/onchain/validators/timeseries"),
    ("get", "/api/grafana/onchain/validators/{validator_idx}"),
];

/// Every route `create_api_router` registers outside `/api/grafana`.
const API_ROUTES: &[(&str, &str)] = &[
    ("get", "/api/health"),
    ("get", "/api/health/detailed"),
    ("get", "/api/docs/openapi.json"),
    ("get", "/api/ws"),
    ("get", "/api/network"),
    ("get", "/api/nodes/{node_id}"),
    ("get", "/api/nodes/{node_id}/status"),
    ("get", "/api/nodes/{node_id}/peers"),
    ("get", "/api/nodes/{node_id}/status/enhanced"),
    ("get", "/api/nodes/{node_id}/timeline"),
    ("get", "/api/network/topology"),
    ("get", "/api/metrics/realtime"),
    ("get", "/api/metrics/live"),
    ("get", "/api/metrics/stream"),
    ("get", "/api/slots/{slot}"),
    ("get", "/api/jam/stats"),
    ("get", "/api/jam/services"),
    ("get", "/api/jam/cores"),
];

fn documented_routes(spec: &Value) -> BTreeSet<(String, String)> {
    spec["paths"]
        .as_object()
        .unwrap()
        .iter()
        .flat_map(|(path, operations)| {
            operations
                .as_object()
                .unwrap()
                .keys()
                .map(move |method| (method.clone(), path.clone()))
        })
        .collect()
}

fn owned_routes(routes: &[(&str, &str)]) -> BTreeSet<(String, String)> {
    routes
        .iter()
        .map(|(method, path)| (method.to_string(), path.to_string()))
        .collect()
}

/// Dashboards and API clients are built from the published spec, so it must
/// describe exactly the Grafana routes the server serves, with their methods.
#[tokio::test]
async fn test_openapi_documents_grafana_routes() {
    let (server, _, _, _) = setup_test_api().await;

    let spec = get_json(&server, "/api/docs/openapi.json").await;
    assert_eq!(spec["openapi"], "3.1.0");
    assert_eq!(documented_routes(&spec), owned_routes(GRAFANA_ROUTES));
}

/// The spec is the reference for every client of the server, not only Grafana.
#[tokio::test]
#[ignore = "bug: /api/docs/openapi.json documents only /api/grafana routes, none of the other /api routes"]
async fn test_openapi_documents_api_routes() {
    let (server, _, _, _) = setup_test_api().await;

    let spec = get_json(&server, "/api/docs/openapi.json").await;
    let undocumented: Vec<_> = owned_routes(API_ROUTES)
        .difference(&documented_routes(&spec))
        .cloned()
        .collect();
    assert_eq!(undocumented, []);
}

/// Stores the live counters snapshot the server's background cache warmer
/// (`main.rs`) stores, which is what the metrics stream sends.
fn warm_live_counters_cache(api_state: &ApiState, metrics_tracker: &MetricsTracker) {
    let counters = metrics_tracker.live_counters();
    api_state.cache.insert(
        "live_counters".to_string(),
        counters.build_live_snapshot(
            &counters.sum_last_n_seconds(10),
            &counters.sum_last_n_seconds(60),
            api_state.telemetry_server.connection_count(),
        ),
    );
}

/// Serves `app` on a local port and requests the metrics stream over HTTP/1.0,
/// so the body arrives as plain text after the headers. Returns the response
/// headers and the first event's name and JSON data.
async fn first_metrics_stream_event(app: axum::Router) -> (String, String, Value) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    stream
        .write_all(b"GET /api/metrics/stream HTTP/1.0\r\n\r\n")
        .await
        .unwrap();

    let mut received = String::new();
    while !received
        .split_once("\r\n\r\n")
        .is_some_and(|(_, body)| body.contains("\n\n"))
    {
        let mut chunk = [0u8; 4096];
        let read = stream.read(&mut chunk).await.unwrap();
        assert_ne!(read, 0, "stream closed after {received:?}");
        received.push_str(std::str::from_utf8(&chunk[..read]).unwrap());
    }
    let (headers, body) = received.split_once("\r\n\r\n").unwrap();
    let field = |name: &str| {
        body.lines()
            .find_map(|line| line.strip_prefix(name))
            .unwrap_or_else(|| panic!("no {name} in {body:?}"))
            .to_string()
    };
    let data = serde_json::from_str(&field("data: ")).unwrap();
    (headers.to_lowercase(), field("event: "), data)
}

/// The metrics stream pushes the live counters as `metrics` events, so a
/// dashboard sees the network's block and event rates without polling.
#[tokio::test]
async fn test_metrics_stream() {
    let (mut api_state, telemetry_port, metrics_tracker) = setup_api_state().await;
    api_state.cache = Arc::new(tart_backend::cache::TtlCache::new(Duration::from_secs(60)));
    let telemetry_server = Arc::clone(&api_state.telemetry_server);
    let mut author = common::connect_test_node(telemetry_port, 1, &telemetry_server).await;
    let mut importer = common::connect_test_node(telemetry_port, 2, &telemetry_server).await;

    let slot_300_at = common::now_jce_micros() - 3 * SLOT_MICROS;
    let mut author_events = best_blocks(300, slot_300_at, 3);
    author_events.push(common::finalized_block_event_with_hash(
        slot_300_at + 2 * SLOT_MICROS + 50 * MICROS_PER_MILLI,
        300,
        common::block_hash(300),
    ));
    common::send_events(&mut author, &author_events).await;
    common::send_events(
        &mut importer,
        &best_blocks(300, slot_300_at + 400 * MICROS_PER_MILLI, 3),
    )
    .await;
    common::within_10s(metrics_tracker.wait_for_events(7), || {
        "metrics tracker did not record 7 events".to_string()
    })
    .await;
    wait_for_current_second_to_end().await;
    warm_live_counters_cache(&api_state, &metrics_tracker);

    let (headers, event, mut data) = common::within_10s(
        first_metrics_stream_event(create_api_router(api_state)),
        || "no metrics event within 10 s".to_string(),
    )
    .await;

    assert!(headers.starts_with("http/1.0 200 ok"), "{headers}");
    assert!(
        headers.contains("content-type: text/event-stream"),
        "{headers}"
    );
    assert_eq!(event, "metrics");
    data.as_object_mut().unwrap().remove("timestamp");
    let events_per_second_1m = data["last_1m"]
        .as_object_mut()
        .unwrap()
        .remove("events_per_second")
        .unwrap();
    assert!(
        (events_per_second_1m.as_f64().unwrap() - 7.0 / 60.0).abs() < 1e-9,
        "{events_per_second_1m}"
    );
    assert_eq!(
        data,
        json!({
            "latest_slot": 302,
            "finalized_slot": 300,
            "active_nodes": 2,
            "last_10s": {
                "events": 7,
                "blocks": 6,
                "finalized": 1,
                "events_per_second": 0.7,
                "blocks_per_second": 0.6,
            },
            "last_1m": {
                "events": 7,
                "blocks": 6,
                "blocks_per_second": 0.1,
            },
        })
    );
}

// --- JAM RPC endpoints (no RPC configured → 503) ---

#[tokio::test]
async fn test_jam_stats_no_rpc() {
    let (server, _, _, _) = setup_test_api().await;
    let response = server.get("/api/jam/stats").await;
    assert_eq!(response.status_code(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn test_jam_services_no_rpc() {
    let (server, _, _, _) = setup_test_api().await;
    let response = server.get("/api/jam/services").await;
    assert_eq!(response.status_code(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn test_jam_cores_no_rpc() {
    let (server, _, _, _) = setup_test_api().await;
    let response = server.get("/api/jam/cores").await;
    assert_eq!(response.status_code(), StatusCode::SERVICE_UNAVAILABLE);
}

/// A node's event count survives a disconnect and keeps growing after it
/// reconnects, counting each event once.
#[tokio::test]
#[ignore = "bug: node event_count counted twice after disconnect"]
async fn test_node_event_count_reconnect_cycle() {
    let (server, telemetry_server, telemetry_port, _) = setup_test_api().await;
    let node_path = format!("/api/nodes/{}", common::node_id_hex(6));

    let slot_1_at = common::now_jce_micros() - 10 * SLOT_MICROS;
    let mut node = common::connect_test_node(telemetry_port, 6, &telemetry_server).await;
    common::send_events(&mut node, &best_blocks(1, slot_1_at, 4)).await;
    common::flush_all(&telemetry_server).await;
    assert_eq!(get_json(&server, &node_path).await["event_count"], 4);

    drop(node);
    common::wait_for_connections(&telemetry_server, 0).await;
    common::flush_and_wait(&telemetry_server).await;
    let disconnected = get_json(&server, &node_path).await;
    assert_eq!(disconnected["is_connected"], false);
    assert_eq!(disconnected["event_count"], 4);

    let mut node = common::connect_test_node(telemetry_port, 6, &telemetry_server).await;
    common::send_events(&mut node, &best_blocks(5, slot_1_at + 4 * SLOT_MICROS, 2)).await;
    common::flush_all(&telemetry_server).await;
    assert_eq!(get_json(&server, &node_path).await["event_count"], 6);
}
