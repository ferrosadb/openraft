//! CheckQuorum step-down (ferrosa fork — ADR-012, Ongaro §6.4, W3.7).
//!
//! A leader that has lost contact with a quorum must actually demote itself:
//!
//! - `metrics.current().state` becomes `Follower`, so it stops accepting writes and stops
//!   replicating as a leader;
//! - its term and vote are left untouched — bumping the term here would defeat PreVote, which
//!   exists precisely to avoid term inflation;
//! - it surrenders its leadership lease, so a peer's PreVote is no longer refused on its account
//!   (the `RejectLeaseActive` / live-lease rejection that strands the cluster in production).
//!
//! Before this test the CheckQuorum branch called `Engine::leader_step_down()`,
//! which is upstream's "step down once a membership without this node is
//! committed" path. For a leader that is still a voter it evaluates straight
//! back to `Leader`, so the node logged "stepping down" every
//! `heartbeat_interval` forever while keeping the leader role and the lease.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use maplit::btreeset;
use openraft::raft::PreVoteRequest;
use openraft::Config;
use openraft::ServerState;
use openraft::Vote;

use crate::fixtures::init_default_ut_tracing;
use crate::fixtures::Direction;
use crate::fixtures::RPCErrorType;
use crate::fixtures::RaftRouter;

#[async_entry::test(worker_threads = 8, init = "init_default_ut_tracing()", tracing_span = "debug")]
async fn check_quorum_steps_leader_down() -> Result<()> {
    let config = Arc::new(
        Config {
            heartbeat_interval: 50,
            election_timeout_min: 300,
            // CheckQuorum deadline: 0.4 * 400ms = 160ms after the last quorum ack.
            election_timeout_max: 400,
            check_quorum_ratio: 0.4,
            ..Default::default()
        }
        .validate()?,
    );
    let mut router = RaftRouter::new(config.clone());

    tracing::info!("--- build a 3-voter cluster; node-0 is the leader");
    let log_index = router.new_cluster(btreeset! {0,1,2}, btreeset! {}).await?;

    router
        .wait_for_state(
            &btreeset![0],
            ServerState::Leader,
            Some(Duration::from_millis(1_000)),
            "node-0 is leader",
        )
        .await?;

    let m = router.get_metrics(&0)?;
    let term_before = m.current_term;
    let vote_before = m.vote.clone();
    assert_eq!(m.state, ServerState::Leader);
    assert_eq!(
        m.current_leader,
        Some(0),
        "node-0 is the leader that is about to be stranded"
    );

    tracing::info!(
        log_index,
        "--- isolate both followers from the leader: its AppendEntries reach nobody and no ack comes back"
    );
    for id in [1, 2] {
        router.set_rpc_failure(id, Direction::NetSend, Some(RPCErrorType::NetworkError));
        router.set_rpc_failure(id, Direction::NetRecv, Some(RPCErrorType::NetworkError));
    }

    tracing::info!(
        log_index,
        "--- node-0 must demote itself once the CheckQuorum deadline lapses"
    );
    // The deadline is 160ms and one heartbeat tick is 50ms; 2s is a generous
    // bound. `wait_for_metrics` returns `WaitError::Timeout` on expiry, so a
    // leader that never steps down fails the test instead of hanging it.
    let m = router
        .wait_for_metrics(
            &0,
            |m| m.state == ServerState::Follower,
            Some(Duration::from_millis(2_000)),
            "node-0 steps down after losing quorum contact",
        )
        .await?;

    assert_eq!(m.state, ServerState::Follower, "node-0 must stop being leader");
    assert_eq!(
        m.current_term, term_before,
        "CheckQuorum must not bump the term: it would defeat PreVote"
    );
    assert_eq!(m.vote, vote_before, "CheckQuorum must leave the vote unchanged");
    assert_ne!(
        m.current_leader,
        Some(0),
        "a stepped-down node must not keep advertising itself as the leader"
    );

    tracing::info!(
        log_index,
        "--- a stepped-down leader must not refuse pre-votes on a surrendered lease"
    );
    {
        let node0 = router.get_raft_handle(&0)?;

        // Everything node-0 has is committed, so the committed log id is also its
        // last log id: the probe below is rejected by neither the election
        // restriction nor a stale term, only (before the fix) by the live lease.
        let last_log_id = node0.with_raft_state(|st| st.committed).await?;
        assert!(last_log_id.is_some(), "node-0 has logs");

        let probe = PreVoteRequest::new(Vote::new(term_before + 1, 1), last_log_id);
        let resp = node0.pre_vote(probe).await?;
        assert!(
            resp.vote_granted,
            "demoted leader still refuses pre-votes on its lease: {:?}",
            resp
        );
    }

    tracing::info!(
        log_index,
        "--- heal the network: the cluster must be able to elect a leader again"
    );
    for id in [1, 2] {
        router.set_rpc_failure(id, Direction::NetSend, None);
        router.set_rpc_failure(id, Direction::NetRecv, None);
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut elected = None;
    while tokio::time::Instant::now() < deadline {
        if let Some(id) = router.leader() {
            elected = Some(id);
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let elected = elected.expect("the cluster must elect a leader once quorum contact is restored");
    let m = router.get_metrics(&elected)?;
    assert_eq!(m.state, ServerState::Leader, "node-{} is the elected leader", elected);
    assert!(
        m.current_term > term_before,
        "the new leader must be elected in a later term: {:?}",
        m
    );

    Ok(())
}
