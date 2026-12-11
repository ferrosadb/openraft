//! Which local log entries are known to be on disk (ferrosa fork).
//!
//! `RaftCore` used to await every log flush inside command handling, so while
//! a flush ran the core handled no tick, heartbeat, vote or replication
//! response. A slow disk then looked like a dead peer: CheckQuorum stepped a
//! healthy leader down. Appends are now submitted and their flush completes
//! as a [`Notify::LogFlushed`](crate::core::notify::Notify) event; this type
//! records what those events have proved durable, and every reply or commit
//! that claims durability waits on it.
//!
//! Rules:
//! - Durability only grows from a flush event, and only for the epoch the append was submitted in.
//! - Truncating the log (a follower deleting conflicting entries) starts a new epoch and clamps the
//!   durable index below the truncation point: a flush event from before the truncation names
//!   entries that may no longer be the log's, so it proves nothing about the new ones.
//! - Storage flushes in submission order, so a flush event covers every append submitted before it.

/// What the log store has proved durable, as the highest durable log index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LogFlushProgress {
    epoch: u64,
    /// Highest log index known to be durable in this epoch; `None` if none.
    flushed: Option<u64>,
}

impl LogFlushProgress {
    /// Entries up to `durable` were read from storage at startup, so they are
    /// on disk.
    pub(crate) fn new(durable: Option<u64>) -> Self {
        Self {
            epoch: 0,
            flushed: durable,
        }
    }

    /// The epoch a new append is submitted in.
    pub(crate) fn epoch(&self) -> u64 {
        self.epoch
    }

    #[cfg(test)]
    pub(crate) fn flushed(&self) -> Option<u64> {
        self.flushed
    }

    /// An append submitted in `epoch` whose last entry is `index` is durable.
    /// Returns whether it raised the durable index.
    pub(crate) fn on_flushed(&mut self, epoch: u64, index: u64) -> bool {
        if epoch != self.epoch {
            return false;
        }
        if self.flushed.is_some_and(|f| f >= index) {
            return false;
        }
        self.flushed = Some(index);
        true
    }

    /// The log is truncated from `since` (inclusive).
    pub(crate) fn truncate(&mut self, since: u64) {
        self.epoch += 1;
        let below = since.checked_sub(1);
        self.flushed = match (self.flushed, below) {
            (Some(f), Some(b)) => Some(f.min(b)),
            _ => None,
        };
    }

    /// Is every entry up to `index` durable, counting entries covered by a
    /// snapshot that is already installed up to `snapshot`?
    pub(crate) fn is_durable(&self, index: Option<u64>, snapshot: Option<u64>) -> bool {
        let Some(index) = index else {
            return true;
        };
        self.flushed.is_some_and(|f| f >= index) || snapshot.is_some_and(|s| s >= index)
    }
}

#[cfg(test)]
mod tests {
    use super::LogFlushProgress;

    #[test]
    fn nothing_beyond_startup_is_durable_until_a_flush_reports_it() {
        let mut p = LogFlushProgress::new(Some(4));
        assert!(p.is_durable(Some(4), None));
        assert!(!p.is_durable(Some(5), None), "a submitted append is not durable");
        assert!(p.on_flushed(p.epoch(), 7));
        assert!(p.is_durable(Some(7), None));
        assert!(!p.is_durable(Some(8), None));
    }

    #[test]
    fn an_empty_log_claims_nothing_and_needs_nothing() {
        let p = LogFlushProgress::new(None);
        assert!(p.is_durable(None, None));
        assert!(!p.is_durable(Some(0), None));
    }

    #[test]
    fn a_late_earlier_flush_never_lowers_the_durable_index() {
        let mut p = LogFlushProgress::new(None);
        assert!(p.on_flushed(0, 9));
        assert!(!p.on_flushed(0, 3));
        assert_eq!(p.flushed(), Some(9));
    }

    #[test]
    fn a_flush_from_before_a_truncation_proves_nothing_after_it() {
        let mut p = LogFlushProgress::new(Some(5));
        let old = p.epoch();
        // Entries 6..=10 submitted, then entries from 8 conflict and are cut.
        p.truncate(8);
        assert_eq!(p.flushed(), Some(5), "the truncation clamps below `since`");
        // The flush of the old 6..=10 arrives late: it names entries that are
        // gone, so it must not mark the new 8..=10 durable.
        assert!(!p.on_flushed(old, 10));
        assert!(!p.is_durable(Some(8), None));
        assert!(p.on_flushed(p.epoch(), 9));
        assert!(p.is_durable(Some(9), None));
    }

    #[test]
    fn truncating_below_the_durable_index_lowers_it() {
        let mut p = LogFlushProgress::new(Some(10));
        p.truncate(3);
        assert_eq!(p.flushed(), Some(2));
        p.truncate(0);
        assert_eq!(p.flushed(), None);
    }

    #[test]
    fn an_installed_snapshot_covers_the_entries_it_replaced() {
        let p = LogFlushProgress::new(None);
        assert!(p.is_durable(Some(20), Some(20)));
        assert!(!p.is_durable(Some(21), Some(20)));
    }
}
