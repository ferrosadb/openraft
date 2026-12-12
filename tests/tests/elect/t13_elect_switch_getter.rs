use std::sync::Arc;

use anyhow::Result;
use maplit::btreeset;
use openraft::Config;

use crate::fixtures::init_default_ut_tracing;
use crate::fixtures::RaftRouter;

/// `RuntimeConfigHandle::elect_enabled()` reports the election switch on a live node:
/// it starts from `Config::enable_elect` and follows every `elect(bool)` call.
#[async_entry::test(worker_threads = 4, init = "init_default_ut_tracing()", tracing_span = "debug")]
async fn elect_switch_getter_follows_the_switch() -> Result<()> {
    let config = Arc::new(
        Config {
            enable_elect: false,
            ..Default::default()
        }
        .validate()?,
    );

    let mut router = RaftRouter::new(config.clone());
    router.new_cluster(btreeset! {0}, btreeset! {}).await?;

    let n0 = router.get_raft_handle(&0)?;
    assert!(
        !n0.runtime_config().elect_enabled(),
        "Config::enable_elect=false starts with the switch off"
    );

    n0.runtime_config().elect(true);
    assert!(n0.runtime_config().elect_enabled(), "elect(true) turns it on");

    n0.runtime_config().elect(false);
    assert!(!n0.runtime_config().elect_enabled(), "elect(false) turns it off");

    Ok(())
}
