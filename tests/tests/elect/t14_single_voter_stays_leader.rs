//! A single voter's leadership with a log store whose vote saves complete
//! late, as a real disk's do (ferrosa fork).
//!
//! Since vote saves left the Raft core loop (`core::vote_save`), a store
//! reports a vote durable through `save_vote_flushed`'s callback, possibly
//! long after the call returns. The memstore's default completes the callback
//! inline, which hides every ordering that only a slow disk exposes, so these
//! tests wrap it in [`SlowVoteFlush`].

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use maplit::btreemap;
use openraft::testing::SlowVoteFlush;
use openraft::Config;
use openraft::Raft;
use openraft::ServerState;
use openraft_memstore::TypeConfig;

use crate::fixtures::init_default_ut_tracing;
use crate::fixtures::RaftRouter;

/// How long the slow store takes to report a vote durable.
const VOTE_SAVE_DELAY: Duration = Duration::from_millis(30);

fn config() -> Result<Arc<Config>> {
    Ok(Arc::new(
        Config {
            heartbeat_interval: 50,
            election_timeout_min: 150,
            election_timeout_max: 300,
            ..Default::default()
        }
        .validate()?,
    ))
}

/// Start a single-voter node 0 whose vote saves are slow.
async fn single_voter(config: Arc<Config>) -> Result<Raft<TypeConfig>> {
    let mut router = RaftRouter::new(config.clone());
    let (log_store, sm) = router.new_store();
    let store = SlowVoteFlush::new(log_store, VOTE_SAVE_DELAY);
    let raft = Raft::new(0, config, router, store, sm).await?;
    Ok(raft)
}

/// Sample the metrics for `idle` and fail on the first sample that is not a
/// live leader at `term`: node 0 must stay leader, name itself leader, and
/// see a quorum ack (its own) within the election timeout.
async fn assert_stays_live_leader(raft: &Raft<TypeConfig>, term: u64, idle: Duration, window_ms: u64) {
    let deadline = tokio::time::Instant::now() + idle;
    let mut samples = 0u32;
    while tokio::time::Instant::now() < deadline {
        let m = raft.metrics().borrow().clone();
        samples += 1;
        assert_eq!(
            (m.state, m.current_leader, m.current_term),
            (ServerState::Leader, Some(0), term),
            "sample {}: the single voter stopped being the live leader: {}",
            samples,
            m
        );
        assert!(
            m.millis_since_quorum_ack.is_some_and(|ms| ms < window_ms),
            "sample {}: a single-voter leader is its own quorum, its ack must stay fresh: {}",
            samples,
            m
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Once elected, an idle single voter stays leader at the same term.
#[async_entry::test(worker_threads = 4, init = "init_default_ut_tracing()", tracing_span = "debug")]
async fn single_voter_stays_leader_while_idle() -> Result<()> {
    let config = config()?;
    let raft = single_voter(config.clone()).await?;

    raft.initialize(btreemap! {0 => ()}).await?;
    let m = raft
        .wait(Some(Duration::from_secs(5)))
        .metrics(
            |m| m.state == ServerState::Leader && m.current_leader == Some(0),
            "node 0 elects itself",
        )
        .await?;

    // Twenty heartbeat intervals, more than three election timeouts.
    assert_stays_live_leader(
        &raft,
        m.current_term,
        Duration::from_millis(1_000),
        config.election_timeout_max,
    )
    .await;

    raft.shutdown().await?;
    Ok(())
}

/// `initialize` elects a single voter at term 1. An election triggered right
/// after it runs at term 2 and deposes that leader: from the moment the core
/// takes the trigger until the term-2 vote is durable, the node is a
/// candidate and names no leader. With vote saves off the core loop that gap
/// lasts a whole vote fsync and the metrics show it; the core used to block
/// on the save, so the gap was never published.
///
/// `trigger().elect()` returns before the core takes the trigger, so a wait
/// for "any leader" can return the term-1 leader the election is about to
/// depose, and a liveness check that follows then sees the candidate (ferrosa
/// readiness test, 2026-12-12: 25 of 25 runs; this test, waiting with
/// `current_leader(0)`, saw `Candidate, term 2` on its second sample). A
/// caller must wait for the leader of the term it triggered. Once it has,
/// that leader is stable.
#[async_entry::test(worker_threads = 4, init = "init_default_ut_tracing()", tracing_span = "debug")]
async fn single_voter_leader_of_the_triggered_term_is_stable() -> Result<()> {
    let config = config()?;
    let raft = single_voter(config.clone()).await?;

    raft.initialize(btreemap! {0 => ()}).await?;
    let term_before = raft.metrics().borrow().current_term;
    assert_eq!(1, term_before, "initialize campaigns at term 1");

    raft.trigger().elect().await?;
    let m = raft
        .wait(Some(Duration::from_secs(5)))
        .metrics(
            |m| m.current_term > term_before && m.state == ServerState::Leader && m.current_leader == Some(0),
            "node 0 leads the term it triggered",
        )
        .await?;

    assert_stays_live_leader(
        &raft,
        m.current_term,
        Duration::from_millis(1_000),
        config.election_timeout_max,
    )
    .await;

    raft.shutdown().await?;
    Ok(())
}
