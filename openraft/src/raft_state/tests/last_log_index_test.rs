use crate::engine::LogIdList;
use crate::CommittedLeaderId;
use crate::LogId;
use crate::RaftState;
use crate::TokioInstant;

fn log_id(term: u64, index: u64) -> LogId<u64> {
    LogId::<u64> {
        leader_id: CommittedLeaderId::new(term, 0),
        index,
    }
}

#[test]
fn test_last_log_index_is_none_for_an_empty_log() {
    let rs = RaftState::<u64, (), TokioInstant>::default();
    assert_eq!(None, rs.last_log_index());
}

#[test]
fn test_last_log_index_is_the_last_held_entry_not_the_committed_one() {
    let rs = RaftState::<u64, (), TokioInstant> {
        log_ids: LogIdList::new([log_id(1, 1), log_id(2, 3), log_id(2, 7)]),
        committed: Some(log_id(2, 4)),
        ..Default::default()
    };
    assert_eq!(Some(7), rs.last_log_index());
}
