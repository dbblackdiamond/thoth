//! Fifty Replication groups in one process add no thread per group (thoth-ng-5eyq.3): every Raft
//! runs as tasks on the one runtime, and every Replication WAL is synced by the one Syncer. A
//! binary of its own, as it counts the process's threads.
mod common;
mod harness;

use harness::*;
use std::sync::Arc;

/// This process's threads.
fn threads() -> usize {
    #[cfg(target_os = "linux")]
    return std::fs::read_dir("/proc/self/task").unwrap().count();
    #[cfg(not(target_os = "linux"))]
    {
        let pid = std::process::id().to_string();
        let mut ps = std::process::Command::new("ps");
        let out = ps.args(["-M", "-p", &pid]).output().unwrap();
        // A header, then a line per thread.
        String::from_utf8_lossy(&out.stdout).lines().count() - 1
    }
}

#[test]
fn fifty_groups_in_one_process_add_no_thread_per_group() {
    run_threaded(async {
        let dir = tempfile::tempdir().unwrap();
        // Three Nodes, each an Engine holding one Shard of every group.
        let engines = engines(dir.path());
        let setup = Setup::threaded(50);
        let net = Net::new(50);
        let mut groups: Vec<Group> = (0..50)
            .map(|g| Group::open(setup.clone(), Arc::clone(&net), g, Some(&engines)))
            .collect();
        let before = threads();
        for group in &mut groups {
            group.start_replicas().await;
        }
        for group in &groups {
            group.initialize().await;
        }
        for group in &groups {
            let primary = group.wait_primary(None).await;
            group.write(primary, "w", "x").await.unwrap();
            group.wait_all_applied(primary).await;
        }
        let after = threads();
        // Each open writes its Replica's selection record on the runtime's blocking pool, one
        // open at a time here: one thread for every group.
        assert!(
            after <= before + 1,
            "{} threads for 150 Replicas",
            after - before
        );
    });
}
