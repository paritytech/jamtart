mod common;

use common::{MICROS_PER_MILLI, SLOT_MICROS};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use tart_backend::api::{create_api_router, ApiState};
use tart_backend::cache::TtlCache;
use tart_backend::events::Event;
use tart_backend::{EventStore, TelemetryServer};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

type WsStream = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

/// Read the next text frame as JSON.
async fn next_json(ws: &mut WsStream) -> Value {
    let msg = tokio::time::timeout(Duration::from_secs(8), ws.next())
        .await
        .expect("Timeout waiting for WS frame")
        .expect("Stream ended")
        .expect("WS error");
    match msg {
        Message::Text(text) => serde_json::from_str(&text).unwrap(),
        other => panic!("Expected text frame, got {:?}", other),
    }
}

/// Read frames until one satisfies `predicate`, skipping the others.
async fn read_until(ws: &mut WsStream, predicate: impl Fn(&Value) -> bool) -> Value {
    for _ in 0..50 {
        let json = next_json(ws).await;
        if predicate(&json) {
            return json;
        }
    }
    panic!("No matching frame received");
}

/// The per-event envelopes (`id`, `node_id`, `event_type`, `event`) carried by
/// an `event` or `batch` frame; none for any other frame.
fn event_envelopes(frame: &Value) -> Vec<Value> {
    match frame["type"].as_str() {
        Some("event") => vec![frame["data"].clone()],
        Some("batch") => frame["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|event| event["data"].clone())
            .collect(),
        _ => Vec::new(),
    }
}

/// Collect every event envelope delivered until one matches `is_marker`,
/// so a test sees everything that arrived before its marker event.
async fn read_events_until(ws: &mut WsStream, is_marker: impl Fn(&Value) -> bool) -> Vec<Value> {
    let mut envelopes = Vec::new();
    for _ in 0..50 {
        let frame = next_json(ws).await;
        for envelope in event_envelopes(&frame) {
            let found = is_marker(&envelope);
            envelopes.push(envelope);
            if found {
                return envelopes;
            }
        }
    }
    panic!("Marker event never arrived, got {envelopes:?}");
}

/// Connect and return the socket with its first frame, the `connected` message.
async fn connect_ws(server_url: &str) -> (WsStream, Value) {
    let ws_url = server_url.replace("http://", "ws://") + "/api/ws";
    let (mut ws, _) = connect_async(&ws_url).await.expect("Failed to connect");
    let connected = next_json(&mut ws).await;
    assert_eq!(connected["type"], "connected");
    (ws, connected)
}

async fn open_ws(server_url: &str) -> WsStream {
    connect_ws(server_url).await.0
}

/// Send a request and return the `data` of its reply.
async fn request(ws: &mut WsStream, request: Value, reply_type: &str) -> Value {
    ws.send(Message::Text(request.to_string())).await.unwrap();
    read_until(ws, |json| json["type"] == reply_type).await["data"].clone()
}

async fn subscribe(ws: &mut WsStream, filter: Value) -> Value {
    request(
        ws,
        serde_json::json!({"type": "Subscribe", "filter": filter}),
        "subscribed",
    )
    .await
}

async fn ping(ws: &mut WsStream) -> Value {
    request(ws, serde_json::json!({"type": "Ping"}), "pong").await
}

/// The frame types received until the next `stats` push, which comes every 5 s.
async fn frame_types_until_stats(ws: &mut WsStream) -> Vec<String> {
    let mut types = Vec::new();
    loop {
        let frame = next_json(ws).await;
        if frame["type"] == "stats" {
            return types;
        }
        types.push(frame["type"].as_str().unwrap().to_string());
    }
}

/// The value without its server-clock `timestamp`, which a test cannot predict.
fn without_timestamp(value: &Value) -> Value {
    let mut value = value.clone();
    value.as_object_mut().unwrap().remove("timestamp");
    value
}

fn best_block(ts: u64, slot: u32) -> Event {
    common::best_block_event_with_hash(ts, slot, common::block_hash(slot))
}

fn is_best_block(slot: u32) -> impl Fn(&Value) -> bool {
    move |envelope| {
        envelope["event_type"] == 11 && envelope["event"]["BestBlockChanged"]["slot"] == slot
    }
}

fn event_types(envelopes: &[Value]) -> Vec<u64> {
    envelopes
        .iter()
        .map(|envelope| envelope["event_type"].as_u64().unwrap())
        .collect()
}

fn node_ids(envelopes: &[Value]) -> Vec<&str> {
    envelopes
        .iter()
        .map(|envelope| envelope["node_id"].as_str().unwrap())
        .collect()
}

/// Starts a real HTTP server (not axum-test) so WebSocket upgrades work.
/// Returns (server_url, telemetry_server, telemetry_port).
async fn setup_ws_test() -> (String, Arc<TelemetryServer>, u16) {
    let (server_url, telemetry_server, telemetry_port, _) = setup_ws_test_with_cache().await;
    (server_url, telemetry_server, telemetry_port)
}

/// As `setup_ws_test`, also returning the API cache the WebSocket handler reads alerts from.
async fn setup_ws_test_with_cache() -> (String, Arc<TelemetryServer>, u16, Arc<TtlCache>) {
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

    let ts_clone = Arc::clone(&telemetry_server);
    tokio::spawn(async move {
        ts_clone.run().await.unwrap();
    });

    let broadcaster = telemetry_server.get_broadcaster();
    let cache = Arc::new(TtlCache::new(Duration::from_secs(5)));
    let health_monitor = Arc::new(tart_backend::health::HealthMonitor::new());

    let api_state = ApiState {
        store,
        telemetry_server: Arc::clone(&telemetry_server),
        broadcaster,
        health_monitor,
        jam_rpc: None,
        cache: Arc::clone(&cache),
        metrics_tracker: None,
    };

    let app = create_api_router(api_state);

    // Bind to random port for the HTTP server
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let server_url = format!("http://127.0.0.1:{}", addr.port());
    (server_url, telemetry_server, telemetry_port, cache)
}

/// A new client learns how many buffered events it can catch up on and how
/// many nodes are connected, counting silent nodes too.
#[tokio::test]
async fn test_ws_connect() {
    let (server_url, telemetry_server, telemetry_port) = setup_ws_test().await;
    let mut watcher = open_ws(&server_url).await;
    let mut author = common::connect_test_node(telemetry_port, 1, &telemetry_server).await;
    let mut importer = common::connect_test_node(telemetry_port, 2, &telemetry_server).await;
    let _silent = common::connect_test_node(telemetry_port, 3, &telemetry_server).await;
    let author_id = common::node_id_hex(1);
    let importer_id = common::node_id_hex(2);

    let slot_1_at = common::now_jce_micros() - 2 * SLOT_MICROS;
    common::send_events(
        &mut author,
        &[
            best_block(slot_1_at, 1),
            best_block(slot_1_at + SLOT_MICROS, 2),
        ],
    )
    .await;
    common::send_events(
        &mut importer,
        &[best_block(
            slot_1_at + SLOT_MICROS + 300 * MICROS_PER_MILLI,
            2,
        )],
    )
    .await;
    read_events_until(&mut watcher, |envelope| {
        envelope["node_id"] == importer_id.as_str()
    })
    .await;

    let (mut ws, connected) = connect_ws(&server_url).await;
    let data = &connected["data"];
    assert_eq!(data["recent_events"], 3);
    assert_eq!(data["total_nodes"], 3);
    assert_eq!(
        data["broadcaster_stats"],
        serde_json::json!({
            "total_events_broadcast": 3,
            "active_subscribers": 1,
            "node_channels": 2,
            "events_in_buffer": 3,
            "dropped_events": 0,
            "undelivered_events": 0,
        })
    );
    let samples: Vec<Value> = data["recent_event_samples"]
        .as_array()
        .unwrap()
        .iter()
        .map(without_timestamp)
        .collect();
    assert_eq!(
        samples,
        [
            serde_json::json!({"id": 0, "node_id": author_id, "event_type": 11}),
            serde_json::json!({"id": 1, "node_id": author_id, "event_type": 11}),
            serde_json::json!({"id": 2, "node_id": importer_id, "event_type": 11}),
        ]
    );
    ws.close(None).await.ok();
}

/// Pong reports how many events were sent to this client, not how many the
/// network produced, so a client can tell whether it missed any.
#[tokio::test]
async fn test_ws_ping_pong() {
    let (server_url, telemetry_server, telemetry_port) = setup_ws_test().await;
    let mut ws = open_ws(&server_url).await;
    let mut author = common::connect_test_node(telemetry_port, 1, &telemetry_server).await;
    let mut importer = common::connect_test_node(telemetry_port, 2, &telemetry_server).await;
    let importer_id = common::node_id_hex(2);
    assert_eq!(ping(&mut ws).await["events_received"], 0);

    let slot_1_at = common::now_jce_micros() - 2 * SLOT_MICROS;
    common::send_events(
        &mut author,
        &[
            best_block(slot_1_at, 1),
            best_block(slot_1_at + SLOT_MICROS, 2),
        ],
    )
    .await;
    common::send_events(
        &mut importer,
        &[best_block(
            slot_1_at + SLOT_MICROS + 300 * MICROS_PER_MILLI,
            2,
        )],
    )
    .await;
    read_events_until(&mut ws, |envelope| {
        envelope["node_id"] == importer_id.as_str()
    })
    .await;
    subscribe(
        &mut ws,
        serde_json::json!({"type": "Nodes", "node_ids": [importer_id]}),
    )
    .await;

    let slot_3_at = slot_1_at + 2 * SLOT_MICROS;
    common::send_events(&mut author, &[best_block(slot_3_at, 3)]).await;
    common::send_events(
        &mut importer,
        &[best_block(slot_3_at + 300 * MICROS_PER_MILLI, 3)],
    )
    .await;
    read_events_until(&mut ws, |envelope| {
        envelope["node_id"] == importer_id.as_str() && is_best_block(3)(envelope)
    })
    .await;

    assert_eq!(ping(&mut ws).await["events_received"], 4);
    ws.close(None).await.ok();
}

/// A subscriber to all events receives each event as it arrives, in order,
/// with the payload the node sent.
#[tokio::test]
async fn test_ws_subscribe_all() {
    let (server_url, telemetry_server, telemetry_port) = setup_ws_test().await;
    let mut ws = open_ws(&server_url).await;
    let mut node = common::connect_test_node(telemetry_port, 1, &telemetry_server).await;
    subscribe(&mut ws, serde_json::json!({"type": "All"})).await;

    let slot_1_at = common::now_jce_micros() - SLOT_MICROS;
    let sent = [
        best_block(slot_1_at, 1),
        best_block(slot_1_at + SLOT_MICROS, 2),
    ];
    common::send_events(&mut node, &sent).await;

    let received = read_events_until(&mut ws, is_best_block(2)).await;
    let node_id = common::node_id_hex(1);
    assert_eq!(node_ids(&received), [node_id.as_str(), node_id.as_str()]);
    let payloads: Vec<&Value> = received.iter().map(|envelope| &envelope["event"]).collect();
    let expected: Vec<Value> = sent
        .iter()
        .map(|event| serde_json::to_value(event).unwrap())
        .collect();
    assert_eq!(payloads, expected.iter().collect::<Vec<_>>());

    ws.close(None).await.ok();
}

/// The envelope `GetRecentEvents` returns for an event, without its timestamp.
fn recent_event(id: u64, node_id: &str, event: &Event) -> Value {
    serde_json::json!({
        "id": id,
        "node_id": node_id,
        "event_type": event.event_type() as u8,
        "event": event,
    })
}

/// A client catching up gets the newest `limit` events, oldest first, with
/// the payload each node sent; a limit beyond the buffer returns everything.
#[tokio::test]
async fn test_ws_get_recent_events() {
    let (server_url, telemetry_server, telemetry_port) = setup_ws_test().await;
    let mut ws = open_ws(&server_url).await;
    let mut author = common::connect_test_node(telemetry_port, 1, &telemetry_server).await;
    let mut importer = common::connect_test_node(telemetry_port, 2, &telemetry_server).await;
    let author_id = common::node_id_hex(1);
    let importer_id = common::node_id_hex(2);

    let slot_1_at = common::now_jce_micros() - 2 * SLOT_MICROS;
    let authored = [
        best_block(slot_1_at, 1),
        best_block(slot_1_at + SLOT_MICROS, 2),
    ];
    let imported = best_block(slot_1_at + SLOT_MICROS + 300 * MICROS_PER_MILLI, 2);
    common::send_events(&mut author, &authored).await;
    common::send_events(&mut importer, std::slice::from_ref(&imported)).await;
    read_events_until(&mut ws, |envelope| {
        envelope["node_id"] == importer_id.as_str()
    })
    .await;

    let events_of = |reply: &Value| -> Vec<Value> {
        reply["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(without_timestamp)
            .collect()
    };
    let newest_two = request(
        &mut ws,
        serde_json::json!({"type": "GetRecentEvents", "limit": 2}),
        "recent_events",
    )
    .await;
    assert_eq!(newest_two["count"], 2);
    assert_eq!(
        events_of(&newest_two),
        [
            recent_event(1, &author_id, &authored[1]),
            recent_event(2, &importer_id, &imported),
        ]
    );

    let all = request(
        &mut ws,
        serde_json::json!({"type": "GetRecentEvents", "limit": 10}),
        "recent_events",
    )
    .await;
    assert_eq!(all["count"], 3);
    assert_eq!(
        events_of(&all),
        [
            recent_event(0, &author_id, &authored[0]),
            recent_event(1, &author_id, &authored[1]),
            recent_event(2, &importer_id, &imported),
        ]
    );
    ws.close(None).await.ok();
}

/// A stats push's data with the connected node ids sorted, as their order is arbitrary.
fn stats_with_sorted_nodes(stats: &Value) -> Value {
    let mut data = stats["data"].clone();
    data["connections"]["nodes"]
        .as_array_mut()
        .unwrap()
        .sort_by_key(|node| node.as_str().unwrap().to_string());
    data
}

/// The periodic stats push reports the broadcaster, the connected nodes and
/// this client's delivered count and current filter, so a dashboard can show
/// what it is watching. The second push comes 5 s after connecting.
#[tokio::test]
async fn test_ws_stats_updates() {
    let (server_url, telemetry_server, telemetry_port) = setup_ws_test().await;
    let mut author = common::connect_test_node(telemetry_port, 1, &telemetry_server).await;
    let mut importer = common::connect_test_node(telemetry_port, 2, &telemetry_server).await;
    let author_id = common::node_id_hex(1);
    let importer_id = common::node_id_hex(2);
    let mut connected_nodes = vec![author_id.clone(), importer_id.clone()];
    connected_nodes.sort();
    let mut ws = open_ws(&server_url).await;

    let first = read_until(&mut ws, |json| json["type"] == "stats").await;
    assert_eq!(
        stats_with_sorted_nodes(&first),
        serde_json::json!({
            "broadcaster": {
                "total_events_broadcast": 0,
                "active_subscribers": 1,
                "node_channels": 0,
                "events_in_buffer": 0,
                "dropped_events": 0,
                "undelivered_events": 0,
            },
            "connections": {"total": 2, "nodes": connected_nodes},
            "websocket": {"events_received": 0, "current_filter": {"type": "All"}},
        })
    );

    let slot_1_at = common::now_jce_micros() - 2 * SLOT_MICROS;
    common::send_events(
        &mut author,
        &[
            best_block(slot_1_at, 1),
            best_block(slot_1_at + SLOT_MICROS, 2),
        ],
    )
    .await;
    common::send_events(
        &mut importer,
        &[best_block(
            slot_1_at + SLOT_MICROS + 300 * MICROS_PER_MILLI,
            2,
        )],
    )
    .await;
    read_events_until(&mut ws, |envelope| {
        envelope["node_id"] == importer_id.as_str()
    })
    .await;
    subscribe(
        &mut ws,
        serde_json::json!({"type": "Nodes", "node_ids": [author_id]}),
    )
    .await;
    let slot_3_at = slot_1_at + 2 * SLOT_MICROS;
    common::send_events(
        &mut importer,
        &[best_block(slot_3_at + 300 * MICROS_PER_MILLI, 3)],
    )
    .await;
    common::send_events(&mut author, &[best_block(slot_3_at, 3)]).await;
    read_events_until(&mut ws, is_best_block(3)).await;

    let second = read_until(&mut ws, |json| json["type"] == "stats").await;
    assert_eq!(
        stats_with_sorted_nodes(&second),
        serde_json::json!({
            "broadcaster": {
                "total_events_broadcast": 5,
                "active_subscribers": 0,
                "node_channels": 2,
                "events_in_buffer": 5,
                "dropped_events": 0,
                "undelivered_events": 0,
            },
            "connections": {"total": 2, "nodes": connected_nodes},
            "websocket": {
                "events_received": 4,
                "current_filter": {"type": "Nodes", "node_ids": [author_id]},
            },
        })
    );
    ws.close(None).await.ok();
}

/// An event-type subscription delivers only events of that type.
#[tokio::test]
#[ignore = "bug: WebSocket EventType filter delivers every event"]
async fn test_ws_subscribe_eventtype_filters() {
    let (server_url, telemetry_server, telemetry_port) = setup_ws_test().await;
    let mut ws = open_ws(&server_url).await;
    let mut node = common::connect_test_node(telemetry_port, 1, &telemetry_server).await;
    subscribe(
        &mut ws,
        serde_json::json!({"type": "EventType", "event_type": 11}),
    )
    .await;

    let status_at = common::now_jce_micros() - SLOT_MICROS;
    common::send_events(
        &mut node,
        &[
            common::status_event(status_at),
            best_block(status_at + 500 * MICROS_PER_MILLI, 1),
        ],
    )
    .await;

    let received = read_events_until(&mut ws, is_best_block(1)).await;
    assert_eq!(event_types(&received), [11]);
    ws.close(None).await.ok();
}

/// An event-type range subscription delivers only events whose type is in the range.
#[tokio::test]
#[ignore = "bug: WebSocket EventTypeRange filter delivers every event"]
async fn test_ws_subscribe_eventtype_range_filters() {
    let (server_url, telemetry_server, telemetry_port) = setup_ws_test().await;
    let mut ws = open_ws(&server_url).await;
    let mut node = common::connect_test_node(telemetry_port, 1, &telemetry_server).await;
    subscribe(
        &mut ws,
        serde_json::json!({"type": "EventTypeRange", "start": 90, "end": 113}),
    )
    .await;

    let slot_1_at = common::now_jce_micros() - SLOT_MICROS;
    common::send_events(
        &mut node,
        &[
            best_block(slot_1_at, 1),
            common::status_event(slot_1_at + 900 * MICROS_PER_MILLI),
            common::wp_submission_event(slot_1_at + 1_500 * MICROS_PER_MILLI, [0x50; 32]),
        ],
    )
    .await;

    let received = read_events_until(&mut ws, |envelope| envelope["event_type"] == 90).await;
    assert_eq!(event_types(&received), [90]);
    ws.close(None).await.ok();
}

/// Three best blocks by one node, one 12 s old and two within the last 10 s,
/// an import of the newest by a second node, and one work package received
/// shortly before; returns the first metrics payload sent afterwards.
async fn metrics_after_recent_activity() -> Value {
    let (server_url, telemetry_server, telemetry_port) = setup_ws_test().await;
    let mut ws = open_ws(&server_url).await;
    let mut author = common::connect_test_node(telemetry_port, 1, &telemetry_server).await;
    let mut importer = common::connect_test_node(telemetry_port, 2, &telemetry_server).await;

    let slot_102_at = common::now_jce_micros() - 400 * MICROS_PER_MILLI;
    common::send_events(
        &mut author,
        &[
            best_block(slot_102_at - 2 * SLOT_MICROS, 100),
            best_block(slot_102_at - SLOT_MICROS, 101),
            best_block(slot_102_at, 102),
        ],
    )
    .await;
    common::send_events(
        &mut importer,
        &[best_block(slot_102_at + 300 * MICROS_PER_MILLI, 102)],
    )
    .await;
    let submitted_at = slot_102_at - 2_000 * MICROS_PER_MILLI;
    let submission_id = common::send_events(
        &mut author,
        &[common::wp_submission_event(submitted_at, [0x50; 32])],
    )
    .await[0];
    common::send_events(
        &mut author,
        &[common::wp_received_event(
            submitted_at + 20 * MICROS_PER_MILLI,
            submission_id,
            3,
        )],
    )
    .await;
    common::flush_and_wait(&telemetry_server).await;

    let request = serde_json::json!({"type": "SubscribeMetrics", "interval_ms": 500});
    ws.send(Message::Text(request.to_string())).await.unwrap();
    let metrics = read_until(&mut ws, |json| json["type"] == "metrics").await;
    ws.close(None).await.ok();
    metrics["data"].clone()
}

/// The metrics channel reports the last 10 seconds of events by event time:
/// older blocks fall out of the window, healthy work-package events are not
/// failures, and the latest slot is the highest best block of the last minute.
#[tokio::test]
async fn test_ws_metrics_payload_values() {
    let data = metrics_after_recent_activity().await;
    assert_eq!(data["throughput"]["events_10s"], 5);
    assert_eq!(data["throughput"]["blocks_10s"], 3);
    assert_eq!(data["active_nodes"], 2);
    assert_eq!(data["failure_rate"], 0.0);
    assert_eq!(data["latest_slot"], 102);
}

/// One work package in flight is one active work package, however many of its
/// events were reported.
#[tokio::test]
#[ignore = "bug: metrics active_work_packages counts work-package events of the last minute, not work packages"]
async fn test_ws_metrics_active_work_packages_counts_packages() {
    let data = metrics_after_recent_activity().await;
    assert_eq!(data["active_work_packages"], 1);
}

/// A subscriber to one node receives none of the events other nodes send.
#[tokio::test]
async fn test_ws_nodes_filter_only_receives_subscribed_node() {
    let (server_url, telemetry_server, telemetry_port) = setup_ws_test().await;
    let mut ws = open_ws(&server_url).await;
    let mut watched = common::connect_test_node(telemetry_port, 1, &telemetry_server).await;
    let mut other = common::connect_test_node(telemetry_port, 2, &telemetry_server).await;
    let watched_id = common::node_id_hex(1);

    // Both nodes need a per-node channel, made on a node's first event, so a
    // filter that wrongly includes the other node would have it to subscribe to.
    let slot_1_at = common::now_jce_micros() - 2 * SLOT_MICROS;
    common::send_events(&mut watched, &[best_block(slot_1_at, 1)]).await;
    common::send_events(
        &mut other,
        &[best_block(slot_1_at + 200 * MICROS_PER_MILLI, 1)],
    )
    .await;
    subscribe(
        &mut ws,
        serde_json::json!({"type": "Nodes", "node_ids": [watched_id]}),
    )
    .await;

    let slot_2_at = slot_1_at + SLOT_MICROS;
    common::send_events(&mut other, &[best_block(slot_2_at, 2)]).await;
    common::send_events(
        &mut watched,
        &[best_block(slot_2_at + 250 * MICROS_PER_MILLI, 2)],
    )
    .await;

    let received = read_events_until(&mut ws, |envelope| {
        envelope["node_id"] == watched_id.as_str() && is_best_block(2)(envelope)
    })
    .await;
    assert_eq!(node_ids(&received), [watched_id.as_str()]);
    ws.close(None).await.ok();
}

/// One best block from each node, read back on the default all-events
/// subscription, so each node has a channel a node filter can find.
/// The nodes must be test nodes 1, 2, … in that order.
async fn announce_nodes(ws: &mut WsStream, nodes: &mut [&mut common::TestNode]) {
    let slot_1_at = common::now_jce_micros() - 2 * SLOT_MICROS;
    for (position, node) in nodes.iter_mut().enumerate() {
        let reported_at = slot_1_at + position as u64 * 200 * MICROS_PER_MILLI;
        common::send_events(node, &[best_block(reported_at, 1)]).await;
    }
    let last_id = common::node_id_hex(nodes.len() as u8);
    read_events_until(ws, |envelope| envelope["node_id"] == last_id.as_str()).await;
}

/// A filter on several nodes delivers each listed node's events and none from
/// the others, and the reply echoes the filter so a client can confirm it.
#[tokio::test]
async fn test_ws_nodes_filter_with_multiple_nodes() {
    let (server_url, telemetry_server, telemetry_port) = setup_ws_test().await;
    let mut ws = open_ws(&server_url).await;
    let mut first = common::connect_test_node(telemetry_port, 1, &telemetry_server).await;
    let mut unwatched = common::connect_test_node(telemetry_port, 2, &telemetry_server).await;
    let mut third = common::connect_test_node(telemetry_port, 3, &telemetry_server).await;
    let first_id = common::node_id_hex(1);
    let third_id = common::node_id_hex(3);
    announce_nodes(&mut ws, &mut [&mut first, &mut unwatched, &mut third]).await;

    let filter = serde_json::json!({"type": "Nodes", "node_ids": [first_id, third_id]});
    assert_eq!(
        subscribe(&mut ws, filter.clone()).await,
        serde_json::json!({"filter": filter, "message": "Subscription updated"})
    );

    let slot_2_at = common::now_jce_micros() - SLOT_MICROS;
    common::send_events(&mut unwatched, &[best_block(slot_2_at, 2)]).await;
    common::send_events(
        &mut first,
        &[best_block(slot_2_at + 200 * MICROS_PER_MILLI, 2)],
    )
    .await;
    let before_first =
        read_events_until(&mut ws, |envelope| envelope["node_id"] == first_id.as_str()).await;
    common::send_events(
        &mut third,
        &[best_block(slot_2_at + 400 * MICROS_PER_MILLI, 2)],
    )
    .await;
    let before_third =
        read_events_until(&mut ws, |envelope| envelope["node_id"] == third_id.as_str()).await;

    assert_eq!(node_ids(&before_first), [first_id.as_str()]);
    assert_eq!(node_ids(&before_third), [third_id.as_str()]);
    ws.close(None).await.ok();
}

/// Unsubscribe drops the node filter and returns the client to every node's
/// events, the state it starts in.
#[tokio::test]
async fn test_ws_unsubscribe_resets_to_all_events() {
    let (server_url, telemetry_server, telemetry_port) = setup_ws_test().await;
    let mut ws = open_ws(&server_url).await;
    let mut watched = common::connect_test_node(telemetry_port, 1, &telemetry_server).await;
    let mut other = common::connect_test_node(telemetry_port, 2, &telemetry_server).await;
    let other_id = common::node_id_hex(2);
    announce_nodes(&mut ws, &mut [&mut watched, &mut other]).await;
    subscribe(
        &mut ws,
        serde_json::json!({"type": "Nodes", "node_ids": [common::node_id_hex(1)]}),
    )
    .await;

    let reply = request(
        &mut ws,
        serde_json::json!({"type": "Unsubscribe"}),
        "unsubscribed",
    )
    .await;
    assert_eq!(reply, serde_json::json!({"message": "Reset to all events"}));

    let slot_2_at = common::now_jce_micros() - SLOT_MICROS;
    common::send_events(&mut other, &[best_block(slot_2_at, 2)]).await;
    let received = read_events_until(&mut ws, is_best_block(2)).await;
    assert_eq!(node_ids(&received), [other_id.as_str()]);
    ws.close(None).await.ok();
}

/// After UnsubscribeMetrics no metrics push arrives, though at the 500 ms
/// interval several would before the next 5 s stats push.
#[tokio::test]
async fn test_ws_unsubscribe_metrics_stops_pushes() {
    let (server_url, _, _) = setup_ws_test().await;
    let mut ws = open_ws(&server_url).await;
    read_until(&mut ws, |json| json["type"] == "stats").await;

    let subscribe_metrics = serde_json::json!({"type": "SubscribeMetrics", "interval_ms": 500});
    request(&mut ws, subscribe_metrics, "metrics_subscribed").await;
    read_until(&mut ws, |json| json["type"] == "metrics").await;
    let reply = request(
        &mut ws,
        serde_json::json!({"type": "UnsubscribeMetrics"}),
        "metrics_unsubscribed",
    )
    .await;
    assert_eq!(
        reply,
        serde_json::json!({"message": "Unsubscribed from metrics channel"})
    );

    assert_eq!(frame_types_until_stats(&mut ws).await, Vec::<String>::new());
    ws.close(None).await.ok();
}

/// The metrics interval is kept between 500 ms and 10 s, defaulting to 1 s,
/// so a client cannot make the server push metrics in a tight loop.
#[tokio::test]
async fn test_ws_metrics_interval_is_clamped() {
    let (server_url, _, _) = setup_ws_test().await;
    let mut ws = open_ws(&server_url).await;
    for (requested, applied) in [(Some(100), 500), (None, 1000), (Some(20_000), 10_000)] {
        let reply = request(
            &mut ws,
            serde_json::json!({"type": "SubscribeMetrics", "interval_ms": requested}),
            "metrics_subscribed",
        )
        .await;
        assert_eq!(
            reply,
            serde_json::json!({"message": "Subscribed to metrics channel", "interval_ms": applied})
        );
    }
    ws.close(None).await.ok();
}

/// Stores the anomalies the server's cache warmer would store; tests have no
/// warmer running.
async fn warm_anomalies(telemetry_server: &Arc<TelemetryServer>, cache: &TtlCache) {
    common::flush_all(telemetry_server).await;
    let alerts = telemetry_server
        .get_store()
        .unwrap()
        .detect_anomalies()
        .await
        .unwrap();
    cache.insert(
        "anomalies".to_string(),
        serde_json::json!({"alerts": alerts}),
    );
}

/// The leader reports slot 112 while a lagging node is still at slot 100.
async fn send_lagging_node_blocks(leader: &mut common::TestNode, lagging: &mut common::TestNode) {
    let slot_112_at = common::now_jce_micros() - 1_000 * MICROS_PER_MILLI;
    common::send_events(leader, &[best_block(slot_112_at, 112)]).await;
    common::send_events(
        lagging,
        &[best_block(slot_112_at + 300 * MICROS_PER_MILLI, 100)],
    )
    .await;
}

fn node_behind_alert(node_id: &str, slots_behind: u32) -> Value {
    serde_json::json!({
        "severity": "warning",
        "type": "node_behind",
        "message": format!("Node {} is {slots_behind} slots behind", &node_id[..16]),
        "node_id": node_id,
        "details": {"slots_behind": slots_behind},
    })
}

/// The alerts of the first `alert` push after subscribing, without timestamps.
async fn first_alerts(ws: &mut WsStream) -> Vec<Value> {
    let reply = request(
        ws,
        serde_json::json!({"type": "SubscribeAlerts"}),
        "alerts_subscribed",
    )
    .await;
    assert_eq!(
        reply,
        serde_json::json!({"message": "Subscribed to alerts channel"})
    );
    let alert = read_until(ws, |json| json["type"] == "alert").await;
    let alerts: Vec<Value> = alert["data"]["alerts"]
        .as_array()
        .unwrap()
        .iter()
        .map(without_timestamp)
        .collect();
    assert_eq!(alert["data"]["count"], alerts.len());
    alerts
}

/// An alerts subscriber is told when a node falls more than 10 slots behind
/// the network, naming the node and how far behind it is.
#[tokio::test]
async fn test_ws_alerts_report_lagging_node() {
    let (server_url, telemetry_server, telemetry_port, cache) = setup_ws_test_with_cache().await;
    let mut leader = common::connect_test_node(telemetry_port, 1, &telemetry_server).await;
    let mut lagging = common::connect_test_node(telemetry_port, 2, &telemetry_server).await;
    send_lagging_node_blocks(&mut leader, &mut lagging).await;
    warm_anomalies(&telemetry_server, &cache).await;
    let mut ws = open_ws(&server_url).await;

    assert_eq!(
        first_alerts(&mut ws).await,
        [node_behind_alert(&common::node_id_hex(2), 12)]
    );

    let reply = request(
        &mut ws,
        serde_json::json!({"type": "UnsubscribeAlerts"}),
        "alerts_unsubscribed",
    )
    .await;
    assert_eq!(
        reply,
        serde_json::json!({"message": "Unsubscribed from alerts channel"})
    );
    ws.close(None).await.ok();
}

/// 45 work packages received and 6 failed among 104 events is a 5.8% failure
/// rate: the alert must count the failures, not the healthy receipts.
#[tokio::test]
#[ignore = "bug: failure-rate alert counts WorkPackageReceived as failures and ignores WorkPackageFailed"]
async fn test_ws_alerts_failure_rate_counts_failed_work_packages() {
    let (server_url, telemetry_server, telemetry_port, cache) = setup_ws_test_with_cache().await;
    let mut leader = common::connect_test_node(telemetry_port, 1, &telemetry_server).await;
    let mut lagging = common::connect_test_node(telemetry_port, 2, &telemetry_server).await;
    send_lagging_node_blocks(&mut leader, &mut lagging).await;

    let first_submitted_at = common::now_jce_micros() - 60_000 * MICROS_PER_MILLI;
    for package in 0..51u64 {
        let submitted_at = first_submitted_at + package * 1_000 * MICROS_PER_MILLI;
        let submission_id = common::send_events(
            &mut leader,
            &[common::wp_submission_event(submitted_at, [0x50; 32])],
        )
        .await[0];
        let outcome_at = submitted_at + 20 * MICROS_PER_MILLI;
        let outcome = if package < 45 {
            common::wp_received_event(outcome_at, submission_id, 3)
        } else {
            common::wp_failed_event(outcome_at, submission_id)
        };
        common::send_events(&mut leader, &[outcome]).await;
    }
    warm_anomalies(&telemetry_server, &cache).await;
    let mut ws = open_ws(&server_url).await;

    let (total, failures) = (104, 6);
    let rate = failures as f64 / total as f64;
    assert_eq!(
        first_alerts(&mut ws).await,
        [
            serde_json::json!({
                "severity": "warning",
                "type": "high_failure_rate",
                "message": "High failure rate detected: 5.8% (6 failures)",
                "details": {"total_events": total, "failures": failures, "rate": rate},
            }),
            node_behind_alert(&common::node_id_hex(2), 12),
        ]
    );
    ws.close(None).await.ok();
}
