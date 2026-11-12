mod common;

use common::SLOT_MICROS;
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;
use tart_backend::api::{create_minimal_router, MinimalApiState};
use tart_backend::feature_flags::FeatureFlags;
use tart_backend::metrics_tracker::{self, MetricsTracker};
use tart_backend::TelemetryServer;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

/// Starts a telemetry server without a database and serves the minimal router
/// (`--no-database` mode) on a local port. Returns (server_url, telemetry_server,
/// telemetry_port, metrics_tracker).
async fn setup_minimal_api() -> (String, Arc<TelemetryServer>, u16, Arc<MetricsTracker>) {
    let metrics_tracker = Arc::new(MetricsTracker::new());
    let (metrics_tx, metrics_rx) = tokio::sync::mpsc::channel(50_000);
    tokio::spawn(metrics_tracker::run(
        Arc::clone(&metrics_tracker),
        metrics_rx,
    ));

    let telemetry_server = Arc::new(
        TelemetryServer::with_options_and_metrics(
            "127.0.0.1:0",
            None,
            true,
            0,
            Some(metrics_tx),
            FeatureFlags::default(),
        )
        .await
        .unwrap(),
    );
    let telemetry_port = telemetry_server.local_addr().unwrap().port();
    let running_server = Arc::clone(&telemetry_server);
    tokio::spawn(async move { running_server.run().await.unwrap() });

    let app = create_minimal_router(MinimalApiState {
        telemetry_server: Arc::clone(&telemetry_server),
        broadcaster: telemetry_server.get_broadcaster(),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    (
        format!("127.0.0.1:{}", address.port()),
        telemetry_server,
        telemetry_port,
        metrics_tracker,
    )
}

/// Without a database the service still reports itself up, so orchestration
/// health checks pass in `--no-database` mode.
#[tokio::test]
async fn test_minimal_health() {
    let (server_address, _, _, _) = setup_minimal_api().await;

    let mut stream = tokio::net::TcpStream::connect(&server_address)
        .await
        .unwrap();
    tokio::io::AsyncWriteExt::write_all(&mut stream, b"GET /api/health HTTP/1.0\r\n\r\n")
        .await
        .unwrap();
    let mut response = String::new();
    tokio::io::AsyncReadExt::read_to_string(&mut stream, &mut response)
        .await
        .unwrap();

    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(headers.starts_with("HTTP/1.0 200 OK"), "{headers}");
    assert_eq!(
        serde_json::from_str::<Value>(body).unwrap(),
        json!({
            "status": "ok",
            "service": "tart-backend",
            "version": env!("CARGO_PKG_VERSION"),
        })
    );
}

/// Without a database, the WebSocket is the only way to see telemetry, so a
/// client connecting late gets the events already streamed and the connected
/// node count in its first message.
#[tokio::test]
async fn test_minimal_ws_initial_message() {
    let (server_address, telemetry_server, telemetry_port, metrics_tracker) =
        setup_minimal_api().await;
    let mut node = common::connect_test_node(telemetry_port, 1, &telemetry_server).await;

    let slot_10_at = common::now_jce_micros() - 2 * SLOT_MICROS;
    common::send_events(
        &mut node,
        &[
            common::best_block_event_with_hash(slot_10_at, 10, common::block_hash(10)),
            common::best_block_event_with_hash(
                slot_10_at + SLOT_MICROS,
                11,
                common::block_hash(11),
            ),
        ],
    )
    .await;
    common::within_10s(metrics_tracker.wait_for_events(2), || {
        "broadcaster did not hand on 2 events".to_string()
    })
    .await;

    let (mut ws, _) = connect_async(format!("ws://{server_address}/api/ws"))
        .await
        .expect("Failed to connect");
    let frame = tokio::time::timeout(Duration::from_secs(10), ws.next())
        .await
        .expect("no initial message within 10 s")
        .expect("stream ended")
        .expect("WebSocket error");
    let Message::Text(text) = frame else {
        panic!("expected a text frame, got {frame:?}");
    };
    let message: Value = serde_json::from_str(&text).unwrap();

    assert_eq!(message["type"], "connected");
    let data = &message["data"];
    assert_eq!(data["recent_events"], 2);
    assert_eq!(data["total_nodes"], 1);
    let samples: Vec<(u64, &str, u64)> = data["recent_event_samples"]
        .as_array()
        .unwrap()
        .iter()
        .map(|sample| {
            (
                sample["id"].as_u64().unwrap(),
                sample["node_id"].as_str().unwrap(),
                sample["event_type"].as_u64().unwrap(),
            )
        })
        .collect();
    let node_id = common::node_id_hex(1);
    assert_eq!(
        samples,
        [(0, node_id.as_str(), 11), (1, node_id.as_str(), 11)]
    );
    assert_eq!(data["broadcaster_stats"]["total_events_broadcast"], 2);
    assert_eq!(data["broadcaster_stats"]["events_in_buffer"], 2);
    assert_eq!(data["broadcaster_stats"]["node_channels"], 1);
    assert_eq!(data["broadcaster_stats"]["dropped_events"], 0);
}
