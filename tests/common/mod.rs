use std::sync::Arc;
use std::time::Duration;
use tart_backend::encoding::encode_message;
use tart_backend::events::{Event, NodeInformation};
use tart_backend::types::*;
// GuaranteeDiscardReason, GuaranteeSummary, ConnectionSide, BoundedString — all from types::*
use tart_backend::TelemetryServer;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

pub mod mock_jam_rpc;

/// Core count used in test_protocol_params(). Status events must have
/// num_guarantees with exactly this many elements to match the decoder.
#[allow(dead_code)]
pub const TEST_CORE_COUNT: usize = 16;
#[allow(dead_code)]
pub const SLOT_MICROS: u64 = 6_000_000;
#[allow(dead_code)]
pub const MICROS_PER_MILLI: u64 = 1_000;

/// Returns a "now" timestamp in JCE-relative microseconds.
/// Use this in test events so they fall within time-bounded query windows.
#[allow(dead_code)]
pub fn now_jce_micros() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    const JCE_EPOCH_UNIX_MICROS: u64 = 1_735_732_800_000_000;
    let unix_micros = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_micros() as u64;
    unix_micros.saturating_sub(JCE_EPOCH_UNIX_MICROS)
}

/// Returns TEST_DATABASE_URL after verifying it points to a test database.
/// Panics if TEST_DATABASE_URL is unset or doesn't contain "test" in the name.
#[allow(dead_code)]
pub fn test_database_url() -> String {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL must be set");
    assert!(
        url.contains("test"),
        "Refusing to run tests against non-test database: {url}"
    );
    url
}

/// Flush all pending batch writes and wait for database visibility.
#[allow(dead_code)]
pub async fn flush_and_wait(server: &Arc<TelemetryServer>) {
    server.flush_writes().await.expect("Flush failed");
}

/// A fake node connected to the telemetry server.
#[allow(dead_code)]
pub struct TestNode {
    stream: TcpStream,
    server: Arc<TelemetryServer>,
    node_id: String,
    events_sent: u64,
    next_event_id: u64,
}

/// Connect a fake node with the given id and wait until the server sees it.
#[allow(dead_code)]
pub async fn connect_test_node(port: u16, node_id: u8, server: &Arc<TelemetryServer>) -> TestNode {
    let expected = server.connection_count() + 1;

    let mut stream = TcpStream::connect(format!("127.0.0.1:{}", port))
        .await
        .unwrap();

    let mut node_info = test_node_info([node_id; 32]);
    node_info.implementation_name = BoundedString::new(&format!("test-node-{}", node_id)).unwrap();

    let encoded = encode_message(&node_info).unwrap();
    stream.write_all(&encoded).await.unwrap();

    wait_for_connections(server, expected).await;
    flush_and_wait(server).await;

    TestNode {
        stream,
        server: Arc::clone(server),
        node_id: node_id_hex(node_id),
        events_sent: 0,
        next_event_id: 0,
    }
}

/// Send events from a fake node and wait until the server has received them all,
/// so a following flush covers them. Returns the JIP-3 event ids the server
/// assigns, for events that refer to earlier ones.
#[allow(dead_code)]
pub async fn send_events(node: &mut TestNode, events: &[Event]) -> Vec<u64> {
    let mut event_ids = Vec::with_capacity(events.len());
    for event in events {
        let encoded = encode_message(event).unwrap();
        node.stream.write_all(&encoded).await.unwrap();
        event_ids.push(node.next_event_id);
        node.next_event_id += match event {
            Event::Dropped { num, .. } => *num,
            _ => 1,
        };
    }
    node.events_sent += events.len() as u64;

    let received = node.server.wait_for_events(&node.node_id, node.events_sent);
    within_10s(received, || {
        format!(
            "server did not receive {} events from node {}",
            node.events_sent, node.node_id
        )
    })
    .await;
    event_ids
}

/// Wait until the server has exactly `expected` open node connections.
#[allow(dead_code)]
pub async fn wait_for_connections(server: &TelemetryServer, expected: usize) {
    within_10s(server.wait_for_connections(expected), || {
        format!("server did not reach {expected} connections")
    })
    .await;
}

/// Fails the test instead of hanging when an event never arrives.
#[allow(dead_code)]
pub async fn within_10s<T>(
    future: impl std::future::Future<Output = T>,
    failure: impl FnOnce() -> String,
) -> T {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .unwrap_or_else(|_| panic!("{}", failure()))
}

/// Creates a test BlockSummary with reasonable default values
#[allow(dead_code)]
pub fn test_block_summary() -> BlockSummary {
    BlockSummary {
        size_bytes: 1024,
        hash: [0x11; 32],
        num_tickets: 1,
        num_preimages: 0,
        total_preimages_size: 0,
        num_guarantees: 1,
        num_assurances: 1,
        num_dispute_verdicts: 0,
    }
}

/// Creates a test AccumulateCost with reasonable default values
#[allow(dead_code)]
pub fn test_accumulate_cost() -> AccumulateCost {
    AccumulateCost {
        num_calls: 10,
        num_transfers: 5,
        num_items: 3,
        total: test_exec_cost(),
        load_ns: 1000,
        host_call: test_accumulate_host_call_cost(),
    }
}

/// Creates a test AccumulateHostCallCost with reasonable default values
#[allow(dead_code)]
pub fn test_accumulate_host_call_cost() -> AccumulateHostCallCost {
    AccumulateHostCallCost {
        state: test_exec_cost(),
        lookup: test_exec_cost(),
        preimage: test_exec_cost(),
        service: test_exec_cost(),
        transfer: test_exec_cost(),
        transfer_dest_gas: 1000,
        other: test_exec_cost(),
    }
}

/// Creates a test ExecCost with reasonable default values
#[allow(dead_code)]
pub fn test_exec_cost() -> ExecCost {
    ExecCost {
        gas_used: 500,
        elapsed_ns: 1000,
    }
}

/// Creates a test ProtocolParameters with reasonable default values for testing
#[allow(dead_code)]
pub fn test_protocol_params() -> ProtocolParameters {
    ProtocolParameters {
        deposit_per_item: 1000,
        deposit_per_byte: 10,
        deposit_per_account: 10000,
        core_count: 16,
        min_turnaround_period: 10,
        epoch_period: 600,
        max_accumulate_gas: 1000000,
        max_is_authorized_gas: 100000,
        max_refine_gas: 100000,
        block_gas_limit: 10000000,
        recent_block_count: 128,
        max_work_items: 100,
        max_dependencies: 100,
        max_tickets_per_block: 10,
        max_lookup_anchor_age: 100,
        auth_window: 10,
        slot_period_sec: 6,
        auth_queue_len: 100,
        rotation_period: 24,
        max_extrinsics: 1000,
        availability_timeout: 10,
        max_authorizer_code_size: 1024 * 1024,
        max_input: 1024 * 1024,
        max_service_code_size: 10 * 1024 * 1024,
        max_imports: 1024,
        max_report_elective_data: 1024,
        transfer_memo_size: 128,
        max_exports: 256,
        epoch_tail_start: 500,
    }
}

/// Creates a test NodeInformation with the given peer ID
#[allow(dead_code)]
pub fn test_node_info(peer_id: [u8; 32]) -> NodeInformation {
    NodeInformation {
        params: test_protocol_params(),
        genesis: [0u8; 32],
        details: PeerDetails {
            peer_id,
            peer_address: PeerAddress {
                ipv6: [0; 16],
                port: 30333,
            },
        },
        flags: 1,
        implementation_name: BoundedString::new("test-node").unwrap(),
        implementation_version: BoundedString::new("1.0.0").unwrap(),
        gp_version: BoundedString::new("0.1.0").unwrap(),
        additional_info: BoundedString::new("Test node").unwrap(),
    }
}

/// Force-refresh all continuous aggregates used by grafana endpoints.
/// TimescaleDB continuous aggregates don't auto-refresh fast enough in tests.
async fn refresh_aggregates(pool: &sqlx::PgPool) {
    // The refresh window covers a generous range so test data is always included
    let aggregates = [
        // Non-event aggregates (not affected by migration 020)
        "service_stats_1m",
        "node_stats_1m",
        // Count table aggregates — all 14 groups (single aggregation source after migration 020)
        "status_counts_1m",
        "connection_counts_1m",
        "block_counts_1m",
        "ticket_low_counts_1m",
        "wp_pipeline_counts_1m",
        "block_distribution_counts_1m",
        "ticket_counts_1m",
        "guarantee_sending_counts_1m",
        "guarantee_receiving_counts_1m",
        "shard_counts_1m",
        "assurance_counts_1m",
        "bundle_counts_1m",
        "segment_counts_1m",
        "preimage_counts_1m",
    ];
    for agg in aggregates {
        let sql = format!(
            "CALL refresh_continuous_aggregate('{agg}', NOW() - INTERVAL '1 hour', NOW() + INTERVAL '1 hour')"
        );
        sqlx::query(&sql)
            .execute(pool)
            .await
            .unwrap_or_else(|error| panic!("refreshing {agg} failed: {error}"));
    }
}

/// Flush batch_writer, trackers and the per-minute aggregates, so everything
/// sent so far is visible through the API.
#[allow(dead_code)]
pub async fn flush_all(server: &Arc<TelemetryServer>) {
    server.flush_writes().await.expect("Flush writes failed");
    server.flush_trackers_for_test().await;
    if let Some(store) = server.get_store() {
        refresh_aggregates(store.pool()).await;
    }
}

/// Construct a Status event (event_type=10) with the given timestamp.
/// num_guarantees has TEST_CORE_COUNT elements (required by the decoder).
#[allow(dead_code)]
pub fn status_event(ts: u64) -> Event {
    Event::Status {
        timestamp: ts,
        num_peers: 25,
        num_val_peers: 20,
        num_sync_peers: 5,
        num_guarantees: vec![3; TEST_CORE_COUNT],
        num_shards: 100,
        shards_size: 50000,
        num_preimages: 10,
        preimages_size: 4096,
    }
}

/// Construct a BestBlockChanged event (event_type=11).
#[allow(dead_code)]
pub fn best_block_event(ts: u64, slot: u32) -> Event {
    Event::BestBlockChanged {
        timestamp: ts,
        slot,
        hash: [0xBB; 32],
    }
}

/// A block hash distinct for every slot, for events that name a block.
#[allow(dead_code)]
pub fn block_hash(slot: u32) -> [u8; 32] {
    let mut hash = [0xB0; 32];
    hash[..4].copy_from_slice(&slot.to_le_bytes());
    hash
}

/// Construct a BestBlockChanged event (event_type=11) for the block with the given hash.
#[allow(dead_code)]
pub fn best_block_event_with_hash(ts: u64, slot: u32, hash: [u8; 32]) -> Event {
    Event::BestBlockChanged {
        timestamp: ts,
        slot,
        hash,
    }
}

/// Construct a FinalizedBlockChanged event (event_type=12) for the block with the given hash.
#[allow(dead_code)]
pub fn finalized_block_event_with_hash(ts: u64, slot: u32, hash: [u8; 32]) -> Event {
    Event::FinalizedBlockChanged {
        timestamp: ts,
        slot,
        hash,
    }
}

/// Construct a FinalizedBlockChanged event (event_type=12).
#[allow(dead_code)]
pub fn finalized_block_event(ts: u64, slot: u32) -> Event {
    Event::FinalizedBlockChanged {
        timestamp: ts,
        slot,
        hash: [0xFF; 32],
    }
}

/// Construct an Authoring event (event_type=40) with the given slot.
#[allow(dead_code)]
pub fn authoring_event(ts: u64, slot: u32) -> Event {
    Event::Authoring {
        timestamp: ts,
        slot,
        parent: [0u8; 32],
    }
}

/// Construct an Authored event (event_type=42) with BlockOutline.
#[allow(dead_code)]
pub fn authored_event(ts: u64, authoring_id: u64) -> Event {
    authored_event_with_hash(ts, authoring_id, [0xAA; 32])
}

/// Construct an Authored event (event_type=42) for the block with the given hash.
#[allow(dead_code)]
pub fn authored_event_with_hash(ts: u64, authoring_id: u64, hash: [u8; 32]) -> Event {
    use tart_backend::types::BlockSummary;
    Event::Authored {
        timestamp: ts,
        authoring_id,
        outline: BlockSummary {
            size_bytes: 2048,
            hash,
            num_tickets: 2,
            num_preimages: 1,
            total_preimages_size: 512,
            num_guarantees: 3,
            num_assurances: 2,
            num_dispute_verdicts: 0,
        },
    }
}

/// Construct an Importing event (event_type=43) with the given slot and block hash.
#[allow(dead_code)]
pub fn importing_event(ts: u64, slot: u32, block_hash: [u8; 32]) -> Event {
    use tart_backend::types::BlockSummary;
    Event::Importing {
        timestamp: ts,
        slot,
        outline: BlockSummary {
            size_bytes: 2048,
            hash: block_hash,
            num_tickets: 2,
            num_preimages: 1,
            total_preimages_size: 512,
            num_guarantees: 3,
            num_assurances: 2,
            num_dispute_verdicts: 0,
        },
    }
}

/// Construct a WorkPackageSubmission event (event_type=90): `builder` submitted a work package.
#[allow(dead_code)]
pub fn wp_submission_event(ts: u64, builder: [u8; 32]) -> Event {
    Event::WorkPackageSubmission {
        timestamp: ts,
        builder,
        bundle: false,
    }
}

/// Construct a WorkPackageReceived event (event_type=94).
#[allow(dead_code)]
pub fn wp_received_event(ts: u64, submission_id: u64, core: u16) -> Event {
    let mut work_package_hash = [0xCC; 32];
    work_package_hash[..8].copy_from_slice(&submission_id.to_le_bytes());
    wp_received_event_with_hash(ts, submission_id, core, work_package_hash)
}

/// Construct a WorkPackageReceived event (event_type=94) for the work package
/// with the given hash. Its two work items are for services 10 and 20.
#[allow(dead_code)]
pub fn wp_received_event_with_hash(
    ts: u64,
    submission_id: u64,
    core: u16,
    work_package_hash: [u8; 32],
) -> Event {
    use tart_backend::types::*;
    Event::WorkPackageReceived {
        timestamp: ts,
        submission_or_share_id: submission_id,
        core,
        outline: WorkPackageSummary {
            work_package_size: 2048,
            work_package_hash,
            anchor: [0xAA; 32],
            lookup_anchor_slot: 100,
            prerequisites: vec![],
            work_items: vec![
                WorkItemSummary {
                    service_id: 10,
                    payload_size: 512,
                    refine_gas_limit: 1_000_000,
                    accumulate_gas_limit: 500_000,
                    sum_of_extrinsic_lengths: 128,
                    imports: vec![],
                    num_exported_segments: 2,
                },
                WorkItemSummary {
                    service_id: 20,
                    payload_size: 256,
                    refine_gas_limit: 2_000_000,
                    accumulate_gas_limit: 300_000,
                    sum_of_extrinsic_lengths: 64,
                    imports: vec![],
                    num_exported_segments: 1,
                },
            ],
        },
    }
}

/// Construct an Authorized event (event_type=95).
#[allow(dead_code)]
pub fn authorized_event(ts: u64, submission_id: u64) -> Event {
    use tart_backend::types::*;
    Event::Authorized {
        timestamp: ts,
        submission_or_share_id: submission_id,
        cost: IsAuthorizedCost {
            total: ExecCost {
                gas_used: 100_000,
                elapsed_ns: 200_000,
            },
            load_ns: 50_000,
            host_call: ExecCost {
                gas_used: 30_000,
                elapsed_ns: 60_000,
            },
        },
    }
}

/// Construct a Refined event (event_type=101) with one cost per work item of
/// `wp_received_event`: 500_000 gas for service 10 and 200_000 for service 20.
#[allow(dead_code)]
pub fn refined_event(ts: u64, submission_id: u64) -> Event {
    Event::Refined {
        timestamp: ts,
        submission_or_share_id: submission_id,
        costs: vec![refine_cost(500_000), refine_cost(200_000)],
    }
}

fn refine_cost(gas_used: u64) -> RefineCost {
    let exec_cost = |gas_used: u64| ExecCost {
        gas_used,
        elapsed_ns: gas_used * 2,
    };
    RefineCost {
        total: exec_cost(gas_used),
        load_ns: 100_000,
        host_call: RefineHostCallCost {
            lookup: exec_cost(gas_used / 10),
            vm: exec_cost(gas_used * 2 / 5),
            mem: exec_cost(gas_used * 3 / 50),
            invoke: exec_cost(gas_used / 5),
            other: exec_cost(gas_used / 25),
        },
    }
}

/// Construct a WorkReportBuilt event (event_type=102).
#[allow(dead_code)]
pub fn work_report_built_event(ts: u64, submission_id: u64) -> Event {
    work_report_built_event_with_hash(ts, submission_id, [0xDD; 32])
}

/// Construct a WorkReportBuilt event (event_type=102) for the work report with the given hash.
#[allow(dead_code)]
pub fn work_report_built_event_with_hash(
    ts: u64,
    submission_id: u64,
    work_report_hash: [u8; 32],
) -> Event {
    Event::WorkReportBuilt {
        timestamp: ts,
        submission_or_share_id: submission_id,
        outline: WorkReportSummary {
            work_report_hash,
            bundle_size: 4096,
            erasure_root: [0xEE; 32],
            segments_root: [0x11; 32],
        },
    }
}

/// Construct a GuaranteeBuilt event (event_type=105).
#[allow(dead_code)]
pub fn guarantee_built_event(ts: u64, submission_id: u64) -> Event {
    use tart_backend::types::*;
    Event::GuaranteeBuilt {
        timestamp: ts,
        submission_id,
        outline: GuaranteeSummary {
            work_report_hash: [0xBB; 32],
            slot: 200,
            guarantors: vec![0, 1, 2],
        },
    }
}

/// Construct a GuaranteesDistributed event (event_type=109).
#[allow(dead_code)]
pub fn guarantees_distributed_event(ts: u64, submission_id: u64) -> Event {
    Event::GuaranteesDistributed {
        timestamp: ts,
        submission_id,
    }
}

/// Construct a WorkPackageFailed event (event_type=92).
#[allow(dead_code)]
pub fn wp_failed_event(ts: u64, submission_id: u64) -> Event {
    Event::WorkPackageFailed {
        timestamp: ts,
        submission_or_share_id: submission_id,
        reason: BoundedString::new("test failure").unwrap(),
    }
}

/// Construct a WorkPackageFailed event (event_type=92) with a custom reason.
#[allow(dead_code)]
pub fn wp_failed_event_with_reason(ts: u64, submission_id: u64, reason: &str) -> Event {
    Event::WorkPackageFailed {
        timestamp: ts,
        submission_or_share_id: submission_id,
        reason: BoundedString::new(reason).unwrap(),
    }
}

/// Returns the hex-encoded node_id for a test node created with `connect_test_node(port, id, server)`.
#[allow(dead_code)]
pub fn node_id_hex(node_id: u8) -> String {
    hex::encode([node_id; 32])
}

// ─────────────────────────────────────────────────────────────────────────────
// Pre-aggregated event constructors (for storage optimization tests)
// ─────────────────────────────────────────────────────────────────────────────

/// Construct a BlockAnnounced event (event_type=62).
#[allow(dead_code)]
pub fn block_announced_event(ts: u64, slot: u32) -> Event {
    Event::BlockAnnounced {
        timestamp: ts,
        peer: [0x01; 32],
        announcer: ConnectionSide::Remote,
        slot,
        hash: [0xAA; 32],
    }
}

/// Construct a BlockAnnounced event (event_type=62): `peer` announced the block to this node.
#[allow(dead_code)]
pub fn block_announced_event_from(ts: u64, peer: [u8; 32], slot: u32, hash: [u8; 32]) -> Event {
    Event::BlockAnnounced {
        timestamp: ts,
        peer,
        announcer: ConnectionSide::Remote,
        slot,
        hash,
    }
}

/// Construct an AssuranceSent event (event_type=128).
#[allow(dead_code)]
pub fn assurance_sent_event(ts: u64) -> Event {
    Event::AssuranceSent {
        timestamp: ts,
        distributing_id: 1,
        recipient: [0x02; 32],
    }
}

/// Construct an AssuranceReceived event (event_type=131).
#[allow(dead_code)]
pub fn assurance_received_event(ts: u64) -> Event {
    Event::AssuranceReceived {
        timestamp: ts,
        sender: [0x03; 32],
        anchor: [0xBB; 32],
    }
}

/// Construct an AssuranceReceived event with custom anchor and sender (event_type=131).
#[allow(dead_code)]
pub fn assurance_received_event_with(ts: u64, anchor: [u8; 32], sender: [u8; 32]) -> Event {
    Event::AssuranceReceived {
        timestamp: ts,
        sender,
        anchor,
    }
}

/// Construct a DistributingAssurance event (event_type=126).
#[allow(dead_code)]
pub fn distributing_assurance_event(ts: u64, anchor: [u8; 32]) -> Event {
    use tart_backend::types::AvailabilityStatement;
    Event::DistributingAssurance {
        timestamp: ts,
        statement: AvailabilityStatement {
            anchor,
            bitfield: vec![0xFF; 43], // ~343 cores / 8 = 43 bytes
        },
    }
}

/// Construct an AssuranceSendFailed event (event_type=127).
#[allow(dead_code)]
pub fn assurance_send_failed_event(ts: u64, reason: &str) -> Event {
    Event::AssuranceSendFailed {
        timestamp: ts,
        distributing_id: 1,
        recipient: [0x04; 32],
        reason: BoundedString::new(reason).unwrap(),
    }
}

/// Construct a GuaranteeReceived event (event_type=112).
#[allow(dead_code)]
pub fn guarantee_received_event(ts: u64, slot: u32, report_hash: [u8; 32]) -> Event {
    Event::GuaranteeReceived {
        timestamp: ts,
        receiving_id: 1,
        outline: GuaranteeSummary {
            work_report_hash: report_hash,
            slot,
            guarantors: vec![0, 1, 2],
        },
    }
}

/// Construct a ReceivingGuarantee event (event_type=110): `sender` starts sending a guarantee to this node.
#[allow(dead_code)]
pub fn receiving_guarantee_event(ts: u64, sender: [u8; 32]) -> Event {
    Event::ReceivingGuarantee {
        timestamp: ts,
        sender,
    }
}

/// Construct a GuaranteeReceived event (event_type=112) completing the
/// ReceivingGuarantee event `receiving_id`.
#[allow(dead_code)]
pub fn guarantee_received_event_with_id(
    ts: u64,
    receiving_id: u64,
    slot: u32,
    report_hash: [u8; 32],
) -> Event {
    Event::GuaranteeReceived {
        timestamp: ts,
        receiving_id,
        outline: GuaranteeSummary {
            work_report_hash: report_hash,
            slot,
            guarantors: vec![0, 1, 2],
        },
    }
}

/// Construct a GuaranteeDiscarded event (event_type=113).
#[allow(dead_code)]
pub fn guarantee_discarded_event(
    ts: u64,
    slot: u32,
    report_hash: [u8; 32],
    reason: GuaranteeDiscardReason,
) -> Event {
    Event::GuaranteeDiscarded {
        timestamp: ts,
        outline: GuaranteeSummary {
            work_report_hash: report_hash,
            slot,
            guarantors: vec![0, 1, 2],
        },
        reason,
    }
}

/// Construct a SendingGuarantee event (event_type=106).
#[allow(dead_code)]
pub fn sending_guarantee_event(ts: u64, built_id: u64) -> Event {
    Event::SendingGuarantee {
        timestamp: ts,
        built_id,
        recipient: [0x05; 32],
    }
}

/// Construct a SendingGuarantee event (event_type=106) to `recipient`.
#[allow(dead_code)]
pub fn sending_guarantee_event_to(ts: u64, built_id: u64, recipient: [u8; 32]) -> Event {
    Event::SendingGuarantee {
        timestamp: ts,
        built_id,
        recipient,
    }
}

/// Construct a GuaranteeSent event (event_type=108).
#[allow(dead_code)]
pub fn guarantee_sent_event(ts: u64, sending_id: u64) -> Event {
    Event::GuaranteeSent {
        timestamp: ts,
        sending_id,
    }
}

/// Construct a TicketTransferred event (event_type=84).
#[allow(dead_code)]
pub fn ticket_transferred_event(ts: u64, from_proxy: bool, epoch: u32) -> Event {
    Event::TicketTransferred {
        timestamp: ts,
        peer: [0x06; 32],
        sender: ConnectionSide::Local,
        from_proxy,
        epoch,
        attempt: 0,
        id: [0x77; 32],
    }
}

/// Construct a ShardRequestFailed event (event_type=122).
#[allow(dead_code)]
pub fn shard_request_failed_event(ts: u64, reason: &str) -> Event {
    Event::ShardRequestFailed {
        timestamp: ts,
        request_id: 1,
        reason: BoundedString::new(reason).unwrap(),
    }
}

/// Construct a ShardRequestFailed event (event_type=122) with custom request_id.
#[allow(dead_code)]
pub fn shard_request_failed_event_with_id(ts: u64, request_id: u64, reason: &str) -> Event {
    Event::ShardRequestFailed {
        timestamp: ts,
        request_id,
        reason: BoundedString::new(reason).unwrap(),
    }
}

/// Construct a GuaranteeBuilt event (event_type=105) with custom report_hash and slot.
#[allow(dead_code)]
pub fn guarantee_built_event_with_hash(
    ts: u64,
    submission_id: u64,
    report_hash: [u8; 32],
    slot: u32,
) -> Event {
    use tart_backend::types::*;
    Event::GuaranteeBuilt {
        timestamp: ts,
        submission_id,
        outline: GuaranteeSummary {
            work_report_hash: report_hash,
            slot,
            guarantors: vec![0, 1, 2],
        },
    }
}

/// Construct a PreimageAnnounced event (event_type=191).
#[allow(dead_code)]
pub fn preimage_announced_event(ts: u64, service: u32) -> Event {
    Event::PreimageAnnounced {
        timestamp: ts,
        peer: [0x07; 32],
        announcer: ConnectionSide::Remote,
        service,
        hash: [0xCC; 32],
        length: 1024,
    }
}

/// Construct a BlockExecuted event (event_type=47) with service gas data.
#[allow(dead_code)]
pub fn block_executed_event(ts: u64, authoring_id: u64, services: &[(u32, u64)]) -> Event {
    use tart_backend::types::*;
    let accumulate_costs: Vec<(ServiceId, AccumulateCost)> = services
        .iter()
        .map(|(sid, gas)| {
            (
                *sid,
                AccumulateCost {
                    num_calls: 1,
                    num_transfers: 0,
                    num_items: 1,
                    total: ExecCost {
                        gas_used: *gas,
                        elapsed_ns: gas * 2,
                    },
                    load_ns: 1000,
                    host_call: AccumulateHostCallCost {
                        state: ExecCost {
                            gas_used: 0,
                            elapsed_ns: 0,
                        },
                        lookup: ExecCost {
                            gas_used: 0,
                            elapsed_ns: 0,
                        },
                        preimage: ExecCost {
                            gas_used: 0,
                            elapsed_ns: 0,
                        },
                        service: ExecCost {
                            gas_used: 0,
                            elapsed_ns: 0,
                        },
                        transfer: ExecCost {
                            gas_used: 0,
                            elapsed_ns: 0,
                        },
                        transfer_dest_gas: 0,
                        other: ExecCost {
                            gas_used: 0,
                            elapsed_ns: 0,
                        },
                    },
                },
            )
        })
        .collect();
    Event::BlockExecuted {
        timestamp: ts,
        authoring_or_importing_id: authoring_id,
        accumulate_costs,
    }
}

/// Construct a SendingShardRequest event (event_type=120).
#[allow(dead_code)]
pub fn sending_shard_request_event(
    ts: u64,
    guarantor: [u8; 32],
    erasure_root: [u8; 32],
    shard: u16,
) -> Event {
    Event::SendingShardRequest {
        timestamp: ts,
        guarantor,
        erasure_root,
        shard,
    }
}

/// Construct a ReceivingShardRequest event (event_type=121).
#[allow(dead_code)]
pub fn receiving_shard_request_event(ts: u64, assurer: [u8; 32]) -> Event {
    Event::ReceivingShardRequest {
        timestamp: ts,
        assurer,
    }
}

/// Construct a ShardRequestReceived event (event_type=124).
#[allow(dead_code)]
pub fn shard_request_received_event(
    ts: u64,
    request_id: u64,
    erasure_root: [u8; 32],
    shard: u16,
) -> Event {
    Event::ShardRequestReceived {
        timestamp: ts,
        request_id,
        erasure_root,
        shard,
    }
}

/// Construct a ShardsTransferred event (event_type=125).
#[allow(dead_code)]
pub fn shards_transferred_event(ts: u64, request_id: u64) -> Event {
    Event::ShardsTransferred {
        timestamp: ts,
        request_id,
    }
}

// Phase 3 test helpers

#[allow(dead_code)]
pub fn connected_in_event(ts: u64, peer: [u8; 32]) -> Event {
    Event::ConnectedIn {
        timestamp: ts,
        connecting_id: 1,
        peer_id: peer,
    }
}

#[allow(dead_code)]
pub fn disconnected_event(ts: u64, peer: [u8; 32]) -> Event {
    Event::Disconnected {
        timestamp: ts,
        peer,
        terminator: None,
        reason: BoundedString::new("closed").unwrap(),
    }
}

#[allow(dead_code)]
pub fn guarantee_send_failed_event(ts: u64, sending_id: u64, reason: &str) -> Event {
    Event::GuaranteeSendFailed {
        timestamp: ts,
        sending_id,
        reason: BoundedString::new(reason).unwrap(),
    }
}

// DA latency tracker test helpers

#[allow(dead_code)]
pub fn sending_bundle_shard_request_event(
    ts: u64,
    audit_id: u64,
    assurer: [u8; 32],
    shard: u16,
) -> Event {
    Event::SendingBundleShardRequest {
        timestamp: ts,
        audit_id,
        assurer,
        shard,
    }
}

#[allow(dead_code)]
pub fn bundle_shard_transferred_event(ts: u64, request_id: u64) -> Event {
    Event::BundleShardTransferred {
        timestamp: ts,
        request_id,
    }
}

#[allow(dead_code)]
pub fn reconstructing_bundle_event(ts: u64, audit_id: u64, kind: ReconstructionKind) -> Event {
    Event::ReconstructingBundle {
        timestamp: ts,
        audit_id,
        kind,
    }
}

#[allow(dead_code)]
pub fn bundle_reconstructed_event(ts: u64, audit_id: u64) -> Event {
    Event::BundleReconstructed {
        timestamp: ts,
        audit_id,
    }
}

#[allow(dead_code)]
pub fn sending_segment_shard_request_event(
    ts: u64,
    submission_id: u64,
    assurer: [u8; 32],
) -> Event {
    Event::SendingSegmentShardRequest {
        timestamp: ts,
        submission_id,
        assurer,
        proofs: false,
        shards: BoundedVec::new(),
    }
}

#[allow(dead_code)]
pub fn segment_shards_transferred_event(ts: u64, request_id: u64) -> Event {
    Event::SegmentShardsTransferred {
        timestamp: ts,
        request_id,
    }
}

#[allow(dead_code)]
pub fn sending_preimage_request_event(ts: u64, recipient: [u8; 32], hash: [u8; 32]) -> Event {
    Event::SendingPreimageRequest {
        timestamp: ts,
        recipient,
        hash,
    }
}

#[allow(dead_code)]
pub fn preimage_transferred_event(ts: u64, request_id: u64, length: u32) -> Event {
    Event::PreimageTransferred {
        timestamp: ts,
        request_id,
        length,
    }
}
