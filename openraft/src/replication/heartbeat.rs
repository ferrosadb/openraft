//! A heartbeat sender per replication target, independent of log replication
//! (ferrosa fork; upstream openraft 0.10 has a separate heartbeat worker too).
//!
//! A replication stream has at most one AppendEntries in flight, and a
//! follower answers a data AppendEntries only once the entries are on disk.
//! When heartbeats rode the same stream, every heartbeat waited behind the
//! in-flight append, so on a slow disk the leader heard nothing for a whole
//! fsync and CheckQuorum stepped a healthy leader down.
//!
//! This worker sends empty AppendEntries on its own network client. Each
//! claims only the follower's known matching log id, which the follower
//! acknowledged as durable before the leader recorded it, so the follower
//! answers at once. A success refreshes the leader's quorum clock and never
//! moves matching; conflicts are left to the replication stream.

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use tokio::sync::mpsc;

use crate::core::notify::Notify;
use crate::error::decompose::DecomposeResult;
use crate::network::RPCOption;
use crate::network::RaftNetwork;
use crate::network::RaftNetworkFactory;
use crate::raft::AppendEntriesRequest;
use crate::raft::AppendEntriesResponse;
use crate::replication::request_id::RequestId;
use crate::replication::response::ReplicationResult;
use crate::replication::ReplicationSessionId;
use crate::replication::Response;
use crate::type_config::TypeConfigExt;
use crate::LogId;
use crate::RaftTypeConfig;

/// What a heartbeat claims: the follower's matching log id and the leader's
/// committed log id, as the replication stream last knew them.
#[derive(Debug, Clone, Default)]
pub(crate) struct HeartbeatView<C>
where C: RaftTypeConfig
{
    pub(crate) matching: Option<LogId<C::NodeId>>,
    pub(crate) committed: Option<LogId<C::NodeId>>,
}

pub(crate) type SharedHeartbeatView<C> = Arc<Mutex<HeartbeatView<C>>>;

pub(crate) struct HeartbeatWorker<C, N>
where
    C: RaftTypeConfig,
    N: RaftNetworkFactory<C>,
{
    pub(crate) target: C::NodeId,
    pub(crate) session_id: ReplicationSessionId<C::NodeId>,
    pub(crate) network: N::Network,
    pub(crate) view: SharedHeartbeatView<C>,
    pub(crate) timeout: Duration,
    pub(crate) rx: mpsc::UnboundedReceiver<()>,
    pub(crate) tx_raft_core: mpsc::UnboundedSender<Notify<C>>,
}

impl<C, N> HeartbeatWorker<C, N>
where
    C: RaftTypeConfig,
    N: RaftNetworkFactory<C>,
{
    /// Runs until the replication handle (and so the sender) is dropped.
    pub(crate) async fn run(mut self) {
        let mut failing = false;
        while self.rx.recv().await.is_some() {
            // Coalesce beats queued while the previous one was in flight.
            while self.rx.try_recv().is_ok() {}

            let view = self.view.lock().expect("heartbeat view poisoned").clone();
            let sending_time = C::now();
            let req = AppendEntriesRequest {
                vote: self.session_id.vote_ref().clone(),
                prev_log_id: view.matching.clone(),
                leader_commit: view.committed.clone(),
                entries: vec![],
            };
            let res = C::timeout(
                self.timeout,
                self.network.append_entries(req, RPCOption::new(self.timeout)),
            )
            .await;

            let result = match res {
                Err(_elapsed) => Err(format!(
                    "heartbeat to {} timed out after {:?}",
                    self.target, self.timeout
                )),
                Ok(r) => match DecomposeResult::<C, _, _>::decompose_infallible(r) {
                    Err(e) => Err(format!("heartbeat to {} failed: {}", self.target, e)),
                    Ok(AppendEntriesResponse::Success) | Ok(AppendEntriesResponse::PartialSuccess(_)) => {
                        Ok(Some(view.matching))
                    }
                    Ok(AppendEntriesResponse::Conflict) => {
                        // The follower's log no longer holds what the leader
                        // thinks it matches. The replication stream will find
                        // the conflict; the heartbeat proves nothing.
                        tracing::warn!(
                            target = display(&self.target),
                            "heartbeat conflict; left to replication"
                        );
                        Ok(None)
                    }
                    Ok(AppendEntriesResponse::HigherVote(higher)) => {
                        let _ = self.tx_raft_core.send(Notify::Network {
                            response: Response::HigherVote {
                                target: self.target.clone(),
                                higher,
                                sender_vote: self.session_id.vote_ref().clone(),
                            },
                        });
                        return;
                    }
                },
            };

            // Report edges, not every failed beat.
            match (&result, failing) {
                (Err(e), false) => {
                    failing = true;
                    tracing::warn!(error = e.as_str(), "heartbeat failing");
                }
                (Ok(_), true) => {
                    failing = false;
                    tracing::info!(target = display(&self.target), "heartbeat recovered");
                }
                _ => {}
            }

            let progress = match result {
                Ok(Some(matching)) => Ok(ReplicationResult::new(sending_time, Ok(matching))),
                Ok(None) => continue,
                Err(e) => Err(e),
            };
            let sent = self.tx_raft_core.send(Notify::Network {
                response: Response::Progress {
                    target: self.target.clone(),
                    request_id: RequestId::new_heartbeat(),
                    result: progress,
                    session_id: self.session_id.clone(),
                },
            });
            if sent.is_err() {
                return;
            }
        }
    }
}
