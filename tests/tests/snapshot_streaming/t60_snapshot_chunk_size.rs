use std::sync::Arc;
use std::time::Duration;

use anyerror::AnyError;
use anyhow::Result;
use maplit::btreeset;
use openraft::error::RPCError;
use openraft::error::Unreachable;
use openraft::raft::AppendEntriesRequest;
use openraft::CommittedLeaderId;
use openraft::Config;
use openraft::LogId;
use openraft::RPCTypes;
use openraft::ServerState;
use openraft::SnapshotPolicy;

use crate::fixtures::init_default_ut_tracing;
use crate::fixtures::RaftRouter;

/// Test transfer snapshot in small chnuks
///
/// What does this test do?
///
/// - build a stable single node cluster.
/// - send enough requests to the node that log compaction will be triggered.
/// - add learner and assert that they receive the snapshot and logs.
#[async_entry::test(worker_threads = 8, init = "init_default_ut_tracing()", tracing_span = "debug")]
async fn snapshot_chunk_size() -> Result<()> {
    let snapshot_threshold: u64 = 10;

    let config = Arc::new(
        Config {
            snapshot_policy: SnapshotPolicy::LogsSinceLast(snapshot_threshold),
            snapshot_max_chunk_size: 10,
            enable_heartbeat: false,
            ..Default::default()
        }
        .validate()?,
    );
    let mut router = RaftRouter::new(config.clone());

    let mut log_index = 0;

    tracing::info!(log_index, "--- initializing cluster");
    {
        router.new_raft_node(0).await;

        router.wait_for_log(&btreeset![0], None, timeout(), "empty").await?;
        router.wait_for_state(&btreeset![0], ServerState::Learner, timeout(), "empty").await?;

        router.initialize(0).await?;
        log_index += 1;

        router.wait_for_log(&btreeset![0], Some(log_index), timeout(), "init leader").await?;
    }

    tracing::info!(log_index, "--- send just enough logs to trigger snapshot");
    {
        router.client_request_many(0, "0", (snapshot_threshold - 1 - log_index) as usize).await?;
        log_index = snapshot_threshold - 1;

        let want_snap = Some((log_index.into(), 1));

        router
            .wait_for_log(
                &btreeset![0],
                Some(log_index),
                timeout(),
                "send log to trigger snapshot",
            )
            .await?;
        router
            .wait_for_snapshot(
                &btreeset![0],
                LogId::new(CommittedLeaderId::new(1, 0), log_index),
                None,
                "snapshot",
            )
            .await?;
        router
            .assert_storage_state(
                1,
                log_index,
                Some(0),
                LogId::new(CommittedLeaderId::new(1, 0), log_index),
                want_snap,
            )
            .await?;
    }

    tracing::info!(log_index, "--- add learner to receive snapshot and logs");
    {
        // The learner's snapshot must include the add-learner entry, so the
        // learner must first hear of that entry together with its commit.
        // The leader counts its own entry toward the commit only once the
        // entry is flushed, and the flush runs off the Raft core loop (ferrosa
        // fork). So the stream to the new learner can send the entry before
        // the leader has committed it: the learner then applies 0..=9 alone,
        // the policy builds a snapshot at 9, and with one log since then it
        // never builds one at 10. Before the fork the leader blocked its core
        // loop on the flush, which made this order hold by accident. Hold
        // back any append to the learner that carries an uncommitted entry,
        // so the order is fixed by the test, not by the leader's disk.
        router.set_rpc_pre_hook(RPCTypes::AppendEntries, |_router, req, _id, target| {
            let req: AppendEntriesRequest<_> = req.try_into().unwrap();
            let last = req.entries.last().map(|e| e.log_id.index);
            let committed = req.leader_commit.map(|c| c.index);
            if target == 1 && last.is_some() && last > committed {
                tracing::info!(
                    ?last,
                    ?committed,
                    "hold back an append that carries an uncommitted entry"
                );
                let any_err = AnyError::error("entry not yet committed by the leader");
                return Err(RPCError::Unreachable(Unreachable::new(&any_err)));
            }
            Ok(())
        });

        router.new_raft_node(1).await;
        router.add_learner(0, 1).await.expect("failed to add new node as learner");
        log_index += 1;

        router.wait_for_log(&btreeset![0, 1], Some(log_index), None, "add learner").await?;
        router
            .wait_for_snapshot(
                &btreeset![1],
                LogId::new(CommittedLeaderId::new(1, 0), log_index),
                None,
                "",
            )
            .await?;

        router
            .wait_for_snapshot(
                &btreeset![0],
                LogId::new(CommittedLeaderId::new(1, 0), log_index - 1),
                None,
                "",
            )
            .await?;

        // after add_learner, log_index + 1,
        // leader has only log_index log in snapshot, cause it has compacted before add_learner
        let (mut store, mut sm) = router.get_storage_handle(&0)?;
        router
            .assert_storage_state_with_sto(
                &mut store,
                &mut sm,
                &0,
                1,
                log_index,
                Some(0),
                LogId::new(CommittedLeaderId::new(1, 0), log_index),
                &Some(((log_index - 1).into(), 1)),
            )
            .await?;

        // learner has log_index + 1 log in snapshot, cause it do compact after add_learner,
        // so learner's snapshot include add_learner log
        let (mut store, mut sm) = router.get_storage_handle(&1)?;
        router
            .assert_storage_state_with_sto(
                &mut store,
                &mut sm,
                &1,
                1,
                log_index,
                Some(0),
                LogId::new(CommittedLeaderId::new(1, 0), log_index),
                &Some(((log_index).into(), 1)),
            )
            .await?;
    }

    Ok(())
}

fn timeout() -> Option<Duration> {
    Some(Duration::from_millis(1000))
}
