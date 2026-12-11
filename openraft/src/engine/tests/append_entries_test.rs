use std::sync::Arc;

use maplit::btreeset;
use pretty_assertions::assert_eq;

use crate::core::ServerState;
use crate::engine::testing::UTConfig;
use crate::engine::Command;
use crate::engine::Engine;
use crate::entry::RaftEntry;
use crate::error::RejectAppendEntries;
use crate::raft_state::LogStateReader;
use crate::testing::blank_ent;
use crate::testing::log_id;
use crate::utime::UTime;
use crate::EffectiveMembership;
use crate::Entry;
use crate::Membership;
use crate::MembershipState;
use crate::TokioInstant;
use crate::Vote;

fn m01() -> Membership<u64, ()> {
    Membership::<u64, ()>::new(vec![btreeset! {0,1}], None)
}

fn m23() -> Membership<u64, ()> {
    Membership::<u64, ()>::new(vec![btreeset! {2,3}], None)
}

fn m34() -> Membership<u64, ()> {
    Membership::<u64, ()>::new(vec![btreeset! {3,4}], None)
}

fn eng() -> Engine<UTConfig> {
    let mut eng = Engine::default();
    eng.state.enable_validation(false); // Disable validation for incomplete state

    eng.config.id = 2;
    eng.state.vote = UTime::new(TokioInstant::now(), Vote::new(2, 1));
    eng.state.log_ids.append(log_id(1, 1, 1));
    eng.state.log_ids.append(log_id(2, 1, 3));
    eng.state.committed = Some(log_id(0, 1, 0));
    eng.state.membership_state = MembershipState::new(
        Arc::new(EffectiveMembership::new(Some(log_id(1, 1, 1)), m01())),
        Arc::new(EffectiveMembership::new(Some(log_id(2, 1, 3)), m23())),
    );
    eng.state.server_state = eng.calc_server_state();
    eng
}

#[test]
fn test_append_entries_vote_is_rejected() -> anyhow::Result<()> {
    let mut eng = eng();

    let res = eng.append_entries(&Vote::new(1, 1), None, Vec::<Entry<UTConfig>>::new());

    assert_eq!(Err(RejectAppendEntries::ByVote(Vote::new(2, 1))), res);
    assert_eq!(
        &[
            log_id(1, 1, 1), //
            log_id(2, 1, 3),
        ],
        eng.state.log_ids.key_log_ids()
    );
    assert_eq!(Vote::new(2, 1), *eng.state.vote_ref());
    assert_eq!(Some(&log_id(2, 1, 3)), eng.state.last_log_id());
    assert_eq!(
        MembershipState::new(
            Arc::new(EffectiveMembership::new(Some(log_id(1, 1, 1)), m01())),
            Arc::new(EffectiveMembership::new(Some(log_id(2, 1, 3)), m23())),
        ),
        eng.state.membership_state
    );
    assert_eq!(ServerState::Follower, eng.state.server_state);
    assert_eq!(0, eng.output.take_commands().len());

    Ok(())
}

#[test]
fn test_append_entries_prev_log_id_is_applied() -> anyhow::Result<()> {
    // An applied log id has to be committed thus
    let mut eng = eng();
    eng.state.vote = UTime::new(TokioInstant::now(), Vote::new(1, 2));
    eng.output.take_commands();

    let res = eng.append_entries(
        &Vote::new_committed(2, 1),
        Some(log_id(0, 1, 0)),
        Vec::<Entry<UTConfig>>::new(),
    );

    assert_eq!(Ok(()), res);
    assert_eq!(
        &[
            log_id(1, 1, 1), //
            log_id(2, 1, 3), //
        ],
        eng.state.log_ids.key_log_ids()
    );
    assert_eq!(Vote::new_committed(2, 1), *eng.state.vote_ref());
    assert_eq!(Some(&log_id(2, 1, 3)), eng.state.last_log_id());
    assert_eq!(
        MembershipState::new(
            Arc::new(EffectiveMembership::new(Some(log_id(1, 1, 1)), m01())),
            Arc::new(EffectiveMembership::new(Some(log_id(2, 1, 3)), m23())),
        ),
        eng.state.membership_state
    );
    assert_eq!(ServerState::Follower, eng.state.server_state);
    assert_eq!(
        vec![Command::SaveVote {
            vote: Vote::new_committed(2, 1)
        },],
        eng.output.take_commands()
    );

    Ok(())
}

#[test]
fn test_append_entries_prev_log_id_conflict() -> anyhow::Result<()> {
    let mut eng = eng();

    let res = eng.append_entries(
        &Vote::new_committed(2, 1),
        Some(log_id(2, 1, 2)),
        Vec::<Entry<UTConfig>>::new(),
    );

    assert_eq!(
        Err(RejectAppendEntries::ByConflictingLogId {
            expect: log_id(2, 1, 2),
            local: Some(log_id(1, 1, 2)),
        }),
        res
    );
    assert_eq!(
        &[
            log_id(1, 1, 1), //
        ],
        eng.state.log_ids.key_log_ids()
    );
    assert_eq!(Vote::new_committed(2, 1), *eng.state.vote_ref());
    assert_eq!(Some(&log_id(1, 1, 1)), eng.state.last_log_id());
    assert_eq!(
        MembershipState::new(
            Arc::new(EffectiveMembership::new(Some(log_id(1, 1, 1)), m01())),
            Arc::new(EffectiveMembership::new(Some(log_id(1, 1, 1)), m01())),
        ),
        eng.state.membership_state
    );
    assert_eq!(ServerState::Learner, eng.state.server_state);
    assert_eq!(
        vec![
            Command::SaveVote {
                vote: Vote::new_committed(2, 1)
            },
            Command::DeleteConflictLog { since: log_id(1, 1, 2) },
        ],
        eng.output.take_commands()
    );

    Ok(())
}

#[test]
fn test_append_entries_prev_log_id_is_committed() -> anyhow::Result<()> {
    let mut eng = eng();

    let res = eng.append_entries(&Vote::new_committed(2, 1), Some(log_id(0, 1, 0)), vec![
        blank_ent(1, 1, 1),
        blank_ent(2, 1, 2),
    ]);

    assert_eq!(Ok(()), res);
    assert_eq!(
        &[
            log_id(1, 1, 1), //
            log_id(2, 1, 2), //
        ],
        eng.state.log_ids.key_log_ids()
    );
    assert_eq!(Vote::new_committed(2, 1), *eng.state.vote_ref());
    assert_eq!(Some(&log_id(2, 1, 2)), eng.state.last_log_id());
    assert_eq!(
        MembershipState::new(
            Arc::new(EffectiveMembership::new(Some(log_id(1, 1, 1)), m01())),
            Arc::new(EffectiveMembership::new(Some(log_id(1, 1, 1)), m01())),
        ),
        eng.state.membership_state
    );
    assert_eq!(ServerState::Learner, eng.state.server_state);
    assert_eq!(
        vec![
            Command::SaveVote {
                vote: Vote::new_committed(2, 1)
            },
            Command::DeleteConflictLog { since: log_id(1, 1, 2) },
            Command::AppendInputEntries {
                vote: Vote::new_committed(2, 1),
                entries: vec![blank_ent(2, 1, 2)]
            },
        ],
        eng.output.take_commands()
    );

    Ok(())
}

#[test]
fn test_append_entries_prev_log_id_not_exists() -> anyhow::Result<()> {
    let mut eng = eng();
    eng.state.vote = UTime::new(TokioInstant::now(), Vote::new(1, 2));
    eng.output.take_commands();

    let res = eng.append_entries(&Vote::new_committed(2, 1), Some(log_id(2, 1, 4)), vec![
        blank_ent(2, 1, 5),
        blank_ent(2, 1, 6),
    ]);

    assert_eq!(
        Err(RejectAppendEntries::ByConflictingLogId {
            expect: log_id(2, 1, 4),
            local: None,
        }),
        res
    );
    assert_eq!(
        &[
            log_id(1, 1, 1), //
            log_id(2, 1, 3), //
        ],
        eng.state.log_ids.key_log_ids()
    );
    assert_eq!(Vote::new_committed(2, 1), *eng.state.vote_ref());
    assert_eq!(Some(&log_id(2, 1, 3)), eng.state.last_log_id());
    assert_eq!(
        MembershipState::new(
            Arc::new(EffectiveMembership::new(Some(log_id(1, 1, 1)), m01())),
            Arc::new(EffectiveMembership::new(Some(log_id(2, 1, 3)), m23())),
        ),
        eng.state.membership_state
    );
    assert_eq!(ServerState::Follower, eng.state.server_state);
    assert_eq!(
        vec![Command::SaveVote {
            vote: Vote::new_committed(2, 1)
        },],
        eng.output.take_commands()
    );

    Ok(())
}

#[test]
fn test_append_entries_conflict() -> anyhow::Result<()> {
    // prev_log_id matches,
    // The second entry in entries conflict.
    // This request will replace the effective membership.
    // committed is greater than entries.
    // It is no longer a member, change to learner
    let mut eng = eng();

    let resp = eng.append_entries(&Vote::new_committed(2, 1), Some(log_id(1, 1, 1)), vec![
        blank_ent(1, 1, 2),
        Entry::new_membership(log_id(3, 1, 3), m34()),
    ]);

    assert_eq!(Ok(()), resp);
    assert_eq!(
        &[
            log_id(1, 1, 1), //
            log_id(3, 1, 3), //
        ],
        eng.state.log_ids.key_log_ids()
    );
    assert_eq!(Vote::new_committed(2, 1), *eng.state.vote_ref());
    assert_eq!(Some(&log_id(3, 1, 3)), eng.state.last_log_id());
    assert_eq!(
        MembershipState::new(
            Arc::new(EffectiveMembership::new(Some(log_id(1, 1, 1)), m01())),
            Arc::new(EffectiveMembership::new(Some(log_id(3, 1, 3)), m34())),
        ),
        eng.state.membership_state
    );
    assert_eq!(ServerState::Learner, eng.state.server_state);
    assert_eq!(
        vec![
            Command::SaveVote {
                vote: Vote::new_committed(2, 1)
            },
            Command::DeleteConflictLog { since: log_id(2, 1, 3) },
            Command::AppendInputEntries {
                vote: Vote::new_committed(2, 1),
                entries: vec![Entry::new_membership(log_id(3, 1, 3), m34())]
            },
        ],
        eng.output.take_commands()
    );

    Ok(())
}

/// The reply's condition after `handle_append_entries`, or `None` if no reply.
fn reply_condition(eng: &mut Engine<UTConfig>) -> Option<Option<crate::engine::Condition<u64>>> {
    eng.output
        .take_commands()
        .into_iter()
        .find(|c| matches!(c, Command::Respond { .. }))
        .map(|c| c.condition().cloned())
}

/// A successful reply waits until the request's last entry is on disk (the
/// core no longer awaits the flush itself), and claims no more than the
/// request: the leader sets matching to exactly that log id (ferrosa fork).
#[test]
fn test_append_entries_success_reply_waits_for_the_requests_last_entry() -> anyhow::Result<()> {
    let mut eng = eng();
    eng.output.take_commands();
    let (tx, _rx) = tokio::sync::oneshot::channel();
    eng.handle_append_entries(
        &Vote::new_committed(2, 1),
        Some(log_id(2, 1, 3)),
        vec![blank_ent(2, 1, 4), blank_ent(2, 1, 5)],
        Some(crate::async_runtime::TokioOneShotSender(tx)),
    );
    assert_eq!(
        Some(Some(crate::engine::Condition::LogFlushed {
            log_id: Some(log_id(2, 1, 5))
        })),
        reply_condition(&mut eng)
    );
    Ok(())
}

/// A heartbeat claims only `prev_log_id`, so a follower with a large append
/// still flushing answers it as soon as `prev_log_id` is durable.
#[test]
fn test_append_entries_heartbeat_reply_claims_only_prev_log_id() -> anyhow::Result<()> {
    let mut eng = eng();
    eng.output.take_commands();
    let (tx, _rx) = tokio::sync::oneshot::channel();
    eng.handle_append_entries(
        &Vote::new_committed(2, 1),
        Some(log_id(1, 1, 1)),
        Vec::<Entry<UTConfig>>::new(),
        Some(crate::async_runtime::TokioOneShotSender(tx)),
    );
    assert_eq!(
        Some(Some(crate::engine::Condition::LogFlushed {
            log_id: Some(log_id(1, 1, 1))
        })),
        reply_condition(&mut eng)
    );
    Ok(())
}

/// A rejection claims nothing stored, so it is sent at once.
#[test]
fn test_append_entries_rejection_reply_does_not_wait() -> anyhow::Result<()> {
    let mut eng = eng();
    eng.output.take_commands();
    let (tx, _rx) = tokio::sync::oneshot::channel();
    eng.handle_append_entries(
        &Vote::new(1, 1),
        None,
        Vec::<Entry<UTConfig>>::new(),
        Some(crate::async_runtime::TokioOneShotSender(tx)),
    );
    assert_eq!(Some(None), reply_condition(&mut eng));
    Ok(())
}
