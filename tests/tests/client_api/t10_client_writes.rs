use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use futures::prelude::*;
use maplit::btreeset;
use openraft::raft::ClientWriteResponse;
use openraft::CommittedLeaderId;
use openraft::Config;
use openraft::LogId;
use openraft::SnapshotPolicy;
use openraft_memstore::BlockOperation;
use openraft_memstore::ClientRequest;
use openraft_memstore::IntoMemClientRequest;
use openraft_memstore::TypeConfig;

use crate::fixtures::init_default_ut_tracing;
use crate::fixtures::RaftRouter;

/// - create a stable 3-node cluster.
/// - write a lot of data to it.
/// - assert that the cluster stayed stable and has all of the expected data.
#[async_entry::test(worker_threads = 4, init = "init_default_ut_tracing()", tracing_span = "debug")]
async fn client_writes() -> Result<()> {
    let config = Arc::new(
        Config {
            snapshot_policy: SnapshotPolicy::LogsSinceLast(500),
            // The write load is heavy in this test, need a relatively long timeout.
            election_timeout_min: 500,
            election_timeout_max: 1000,
            enable_tick: false,
            ..Default::default()
        }
        .validate()?,
    );

    let mut router = RaftRouter::new(config.clone());

    tracing::info!("--- initializing cluster");
    let mut log_index = router.new_cluster(btreeset! {0,1,2}, btreeset! {}).await?;

    // Write a bunch of data and assert that the cluster stayes stable.
    let leader = router.leader().expect("leader not found");
    let mut clients = futures::stream::FuturesUnordered::new();
    clients.push(router.client_request_many(leader, "0", 100));
    clients.push(router.client_request_many(leader, "1", 100));
    clients.push(router.client_request_many(leader, "2", 100));
    clients.push(router.client_request_many(leader, "3", 100));
    clients.push(router.client_request_many(leader, "4", 100));
    clients.push(router.client_request_many(leader, "5", 100));
    while clients.next().await.is_some() {}

    log_index += 100 * 6;
    router.wait_for_log(&btreeset![0, 1, 2], Some(log_index), None, "sync logs").await?;

    router
        .assert_storage_state(
            1,
            log_index,
            Some(0),
            LogId::new(CommittedLeaderId::new(1, 0), log_index),
            Some(((499..600).into(), 1)),
        )
        .await?;

    Ok(())
}

/// Test Raft::client_write_ff,
///
/// Manually receive the client-write response via the returned `Responder::Receiver`
#[async_entry::test(worker_threads = 4, init = "init_default_ut_tracing()", tracing_span = "debug")]
async fn client_write_ff() -> Result<()> {
    let config = Arc::new(
        Config {
            enable_tick: false,
            ..Default::default()
        }
        .validate()?,
    );

    let mut router = RaftRouter::new(config.clone());

    tracing::info!("--- initializing cluster");
    let log_index = router.new_cluster(btreeset! {0,1,2}, btreeset! {}).await?;
    let _ = log_index;

    let n0 = router.get_raft_handle(&0)?;

    let resp_rx = n0.client_write_ff(ClientRequest::make_request("foo", 2)).await?;
    let got: ClientWriteResponse<TypeConfig> = resp_rx.await??;
    assert_eq!(None, got.response().0.as_deref());

    let resp_rx = n0.client_write_ff(ClientRequest::make_request("foo", 3)).await?;
    let got: ClientWriteResponse<TypeConfig> = resp_rx.await??;
    assert_eq!(Some("request-2"), got.response().0.as_deref());

    Ok(())
}

/// Client writes that queue up while the leader is busy with a log IO are appended together, so
/// one log IO (one fsync) covers the whole queue instead of one IO per write.
///
/// - single-node cluster; every log append is delayed 50 ms, standing in for a slow fsync;
/// - submit N writes back to back, without waiting for any response, then a state read;
/// - the state read, which ends the batch, is answered;
/// - every write gets its own response, at consecutive log indexes in submission order;
/// - the leader served the N writes with far fewer than N appends.
#[async_entry::test(worker_threads = 4, init = "init_default_ut_tracing()", tracing_span = "debug")]
async fn queued_client_writes_share_one_log_append() -> Result<()> {
    const N: u64 = 32;

    let config = Arc::new(
        Config {
            enable_tick: false,
            ..Default::default()
        }
        .validate()?,
    );

    let mut router = RaftRouter::new(config.clone());
    let log_index = router.new_cluster(btreeset! {0}, btreeset! {}).await?;

    let n0 = router.get_raft_handle(&0)?;
    let (log_store, _sm) = router.get_storage_handle(&0)?;
    let store = log_store.storage().await.clone();

    store.set_blocking(BlockOperation::AppendLog, Duration::from_millis(50));
    let appends_before = store.append_calls();

    let mut pending = Vec::new();
    for i in 0..N {
        pending.push(n0.client_write_ff(ClientRequest::make_request(format!("c{i}"), 1)).await?);
    }

    // A request queued behind the writes ends their batch; it must still be answered.
    tokio::time::timeout(Duration::from_secs(5), n0.with_raft_state(|_st| ()))
        .await
        .map_err(|_| anyhow::anyhow!("a request queued behind a batch of writes was never handled"))??;

    let mut indexes = Vec::new();
    for rx in pending {
        let resp: ClientWriteResponse<TypeConfig> = rx.await??;
        indexes.push(resp.log_id.index);
    }

    let want: Vec<u64> = (log_index + 1..=log_index + N).collect();
    assert_eq!(
        want, indexes,
        "each write answered once, at consecutive indexes in submission order"
    );

    let appends = store.append_calls() - appends_before;
    assert!(
        appends <= N / 4,
        "{N} queued client writes took {appends} log appends; queued writes must share one append"
    );

    Ok(())
}
