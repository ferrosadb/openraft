//! A log store wrapper whose vote saves become durable late (ferrosa fork).

use std::fmt::Debug;
use std::ops::RangeBounds;
use std::time::Duration;

#[cfg(not(feature = "storage-v2"))]
use crate::storage::v2::sealed::Sealed;
use crate::storage::LogFlushed;
use crate::storage::RaftLogStorage;
use crate::storage::VoteFlushed;
use crate::type_config::TypeConfigExt;
use crate::LogId;
use crate::LogState;
use crate::OptionalSend;
use crate::RaftLogReader;
use crate::RaftTypeConfig;
use crate::StorageError;
use crate::Vote;

/// Wraps a [`RaftLogStorage`] so each vote save reports itself durable
/// `delay` after [`RaftLogStorage::save_vote_flushed`] returns, as a real
/// disk's fsync does.
///
/// The vote is readable at once, as `save_vote_flushed` requires; only the
/// durability report is late. A store whose callback fires inline, such as
/// the default implementation, hides every ordering that only a slow disk
/// exposes, so tests of the Raft core's vote handling use this.
pub struct SlowVoteFlush<S> {
    inner: S,
    delay: Duration,
}

impl<S> SlowVoteFlush<S> {
    /// Wrap `inner`; every vote save completes `delay` after it is submitted.
    pub fn new(inner: S, delay: Duration) -> Self {
        Self { inner, delay }
    }
}

// With `storage-v2`, every type is already `Sealed`.
#[cfg(not(feature = "storage-v2"))]
impl<S> Sealed for SlowVoteFlush<S> {}

impl<C, S> RaftLogReader<C> for SlowVoteFlush<S>
where
    C: RaftTypeConfig,
    S: RaftLogStorage<C>,
{
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<C::Entry>, StorageError<C::NodeId>> {
        self.inner.try_get_log_entries(range).await
    }
}

impl<C, S> RaftLogStorage<C> for SlowVoteFlush<S>
where
    C: RaftTypeConfig,
    S: RaftLogStorage<C>,
{
    type LogReader = S::LogReader;

    async fn get_log_state(&mut self) -> Result<LogState<C>, StorageError<C::NodeId>> {
        self.inner.get_log_state().await
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.inner.get_log_reader().await
    }

    async fn save_vote(&mut self, vote: &Vote<C::NodeId>) -> Result<(), StorageError<C::NodeId>> {
        self.inner.save_vote(vote).await
    }

    async fn save_vote_flushed(
        &mut self,
        vote: &Vote<C::NodeId>,
        callback: VoteFlushed<C>,
    ) -> Result<(), StorageError<C::NodeId>> {
        self.inner.save_vote(vote).await?;
        let delay = self.delay;
        // False positive lint warning(`non-binding `let` on a future`): https://github.com/rust-lang/rust-clippy/issues/9932
        #[allow(clippy::let_underscore_future)]
        let _ = C::spawn(async move {
            C::sleep(delay).await;
            callback.vote_io_completed(Ok(()));
        });
        Ok(())
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<C::NodeId>>, StorageError<C::NodeId>> {
        self.inner.read_vote().await
    }

    async fn save_committed(&mut self, committed: Option<LogId<C::NodeId>>) -> Result<(), StorageError<C::NodeId>> {
        self.inner.save_committed(committed).await
    }

    async fn read_committed(&mut self) -> Result<Option<LogId<C::NodeId>>, StorageError<C::NodeId>> {
        self.inner.read_committed().await
    }

    async fn append<I>(&mut self, entries: I, callback: LogFlushed<C>) -> Result<(), StorageError<C::NodeId>>
    where
        I: IntoIterator<Item = C::Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        self.inner.append(entries, callback).await
    }

    async fn truncate(&mut self, log_id: LogId<C::NodeId>) -> Result<(), StorageError<C::NodeId>> {
        self.inner.truncate(log_id).await
    }

    async fn purge(&mut self, log_id: LogId<C::NodeId>) -> Result<(), StorageError<C::NodeId>> {
        self.inner.purge(log_id).await
    }
}
