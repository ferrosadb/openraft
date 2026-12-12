//! Which vote saves are known to be on disk (ferrosa fork).
//!
//! `RaftCore` used to await every vote save inside command handling, so while
//! a save ran the core handled no tick, heartbeat, vote or replication
//! response. With a slow disk an election became a queue of saves on every
//! node: candidates timed out behind them, split the vote again, and the core
//! answered nothing for seconds. A save is now submitted and completes as a
//! [`Notify::VoteSaved`](crate::core::notify::Notify) event; this type records
//! which submitted saves those events have proved durable.
//!
//! Rules:
//! - While any submitted save is not yet durable, the core sends no reply: every reply is held
//!   until the vote it was decided under is on disk.
//! - The node counts its own vote only once that vote is durable.
//! - A save overwrites the one before it, so a durable save makes every earlier save moot: a later
//!   save proves the node's vote is at least that new.

/// Submitted vote saves, as sequence numbers, and the newest proved durable.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct VoteSaveProgress {
    submitted: u64,
    saved: u64,
}

impl VoteSaveProgress {
    /// Record a new save; returns its sequence number.
    pub(crate) fn submit(&mut self) -> u64 {
        self.submitted += 1;
        self.submitted
    }

    /// Save `seq` is durable. Returns whether it is newer than every save
    /// proved durable so far, i.e. whether its vote is now the node's
    /// durable vote.
    pub(crate) fn on_saved(&mut self, seq: u64) -> bool {
        debug_assert!(seq <= self.submitted, "save {} was never submitted", seq);
        if seq <= self.saved {
            return false;
        }
        self.saved = seq;
        true
    }

    /// Is a submitted save not yet durable?
    pub(crate) fn is_pending(&self) -> bool {
        self.saved < self.submitted
    }
}

#[cfg(test)]
mod tests {
    use super::VoteSaveProgress;

    #[test]
    fn nothing_is_pending_before_a_save() {
        assert!(!VoteSaveProgress::default().is_pending());
    }

    #[test]
    fn a_submitted_save_is_pending_until_it_is_durable() {
        let mut p = VoteSaveProgress::default();
        let s = p.submit();
        assert!(p.is_pending());
        assert!(p.on_saved(s));
        assert!(!p.is_pending());
    }

    #[test]
    fn an_earlier_save_does_not_clear_a_later_one() {
        let mut p = VoteSaveProgress::default();
        let first = p.submit();
        let second = p.submit();
        assert!(p.on_saved(first));
        assert!(p.is_pending(), "the newer vote is not on disk yet");
        assert!(p.on_saved(second));
        assert!(!p.is_pending());
    }

    #[test]
    fn a_later_save_makes_a_late_earlier_one_moot() {
        let mut p = VoteSaveProgress::default();
        let first = p.submit();
        let second = p.submit();
        assert!(p.on_saved(second));
        assert!(!p.is_pending());
        assert!(
            !p.on_saved(first),
            "an older vote must not replace the newer durable one"
        );
    }
}
