//! `deploy/kubernetes/cluster/join.sh`, run by `sh` against pods, a clock and a network of each
//! test's making: when pod 0 on an empty volume starts a cluster of its own, and when it joins the
//! one its other pods are of (thoth-ng-5eyq.132).
#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;

/// What the script's commands are here, each a shell script: `date` and `sleep` tell and move the
/// clock in the file `now`; `curl` answers as `answer URL`, of the test, says, and waits 5 s where
/// it says nothing; `getent` lists what `others`, of the test, says, and this pod unless the test's
/// `dns` fails; each join asked for is noted in `joins`.
const COMMANDS: [(&str, &str); 5] = [
    ("date", "cat now"),
    ("sleep", "echo $(($(cat now) + $1)) > now"),
    (
        "hostname",
        "case ${1-} in -I) echo 10.0.0.9 ;; *) cat pod ;; esac",
    ),
    (
        "getent",
        "now=$(cat now); dns() { :; }; . ./world; dns || exit 2; for a in $(others) 10.0.0.9; do echo \"$a STREAM x\"; echo \"$a DGRAM\"; done",
    ),
    (
        "curl",
        "now=$(cat now); . ./world; for url; do :; done
case $url in */cluster/join) echo \"$now\" >> joins ;; esac
said=$(answer \"$url\"); [ -n \"$said\" ] || { sleep 5; exit 28; }
echo \"$said\"",
    ),
];

/// `pod`'s script run in `world`, a shell's `others`, the addresses of the other pods, and
/// `answer`, each at `$now`, seconds since its start: its exit code, when it ended, how often it
/// asked to join, and what it logged.
fn run(pod: &str, world: &str) -> (i32, u64, usize, String) {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name);
    for (name, body) in COMMANDS {
        std::fs::write(at(name), format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(at(name), PermissionsExt::from_mode(0o755)).unwrap();
    }
    std::fs::write(at("now"), "0\n").unwrap();
    std::fs::write(at("pod"), pod).unwrap();
    std::fs::write(at("world"), world).unwrap();
    let script = Path::new(env!("CARGO_MANIFEST_DIR"));
    let script = script.join("../deploy/kubernetes/cluster/join.sh");
    let path = format!(
        "{}:{}",
        dir.path().display(),
        std::env::var("PATH").unwrap()
    );
    let ran = (Command::new("sh").arg(script.canonicalize().unwrap()))
        .current_dir(dir.path())
        .env("PATH", path)
        .env(
            "THOTH_PODS",
            if world.contains("pods=1") { "1" } else { "3" },
        )
        .output()
        .unwrap();
    let read = |name| std::fs::read_to_string(at(name)).unwrap_or_default();
    (
        ran.status.code().unwrap(),
        read("now").trim().parse().unwrap(),
        read("joins").lines().count(),
        String::from_utf8(ran.stderr).unwrap(),
    )
}

/// This pod's own Server, new, and joins it asks for, which are taken.
const NEW: &str = "
own() { case $1 in
  http://127.0.0.1:8081/cluster/nodes) echo '{\"version\":0,\"nodes\":[]} 200' ;;
  http://127.0.0.1:8081/cluster/join) echo '{} 200' ;;
esac; }";

fn in_world(pod: &str, others: &str, answer: &str) -> (i32, u64, usize, String) {
    let world = format!(
        "{NEW}\nothers() {{ {others}; }}\nanswer() {{ own \"$1\"; case $1 in {answer} esac; }}"
    );
    run(pod, &world)
}

#[test]
fn pod_0_of_a_new_deploy_starts_its_cluster_as_soon_as_the_other_pods_say_they_are_new() {
    let new = "http://10.0.0.[12]:8081/*) echo '{\"version\":0} 200' ;;";
    let (code, took, joins, log) = in_world("thoth-0", "echo 10.0.0.1 10.0.0.2", new);
    assert_eq!((code, took, joins), (0, 0, 0), "{log}");
}

/// What the pod of a cluster at 10.0.0.1 answers: its Server starting until `from`, then past
/// version 0.
fn cluster_from(from: u64) -> String {
    let say = "'{\"starting\":true} 503'; else echo '{\"version\":7} 200'; fi ;;";
    format!("http://10.0.0.1:8081/*) if [ $now -lt {from} ]; then echo {say}")
}

/// Fails with only ready pods asked, as before: pod 0 started a cluster at once.
#[test]
fn pod_0_joins_a_cluster_whose_pods_are_still_starting() {
    let silent = "echo 10.0.0.1 10.0.0.2";
    let (code, took, joins, log) = in_world("thoth-0", silent, &cluster_from(90));
    assert_eq!((code, joins), (0, 1), "{log}");
    assert!((90..110).contains(&took), "{took}: {log}");
    assert!(log.contains("their Servers are starting"), "{log}");
}

/// A pod whose volume is being attached has no address, and the DNS may not answer: neither says
/// that there is no cluster, nor does another pod that is new too.
#[test]
fn pod_0_joins_a_cluster_whose_pods_it_cannot_see_yet() {
    let (code, took, joins, log) = in_world(
        "thoth-0",
        "[ $now -lt 200 ] || echo 10.0.0.1",
        &cluster_from(230),
    );
    assert_eq!((code, joins), (0, 1), "{log}");
    assert!((230..250).contains(&took), "{took}: {log}");
    let others = "echo 10.0.0.2; [ $now -lt 200 ] || echo 10.0.0.1";
    let new = "http://10.0.0.2:8081/*) echo '{\"version\":0} 200' ;;";
    let answer = format!("{new} {}", cluster_from(0));
    let (code, _, joins, log) = in_world("thoth-0", others, &answer);
    assert_eq!((code, joins), (0, 1), "{log}");
    assert!(log.contains("1 other pods have no address"), "{log}");
    let others = "echo 10.0.0.1; }; dns() { [ $now -ge 250 ]";
    let (code, took, joins, log) = in_world("thoth-0", others, &cluster_from(0));
    assert_eq!((code, joins), (0, 1), "{log}");
    assert!((250..260).contains(&took), "{took}: {log}");
}

/// Deployed as one pod, it has none to wait for.
#[test]
fn pod_0_deployed_alone_starts_its_cluster_at_once() {
    let (code, took, joins, log) = in_world("thoth-0", "pods=1", "");
    assert_eq!((code, took, joins), (0, 0, 0), "{log}");
}

/// A Server that keeps starting, or a DNS that never lists the pod, says nothing: pod 0 never starts
/// a cluster, and its container restarts to look again.
#[test]
fn pod_0_starts_no_cluster_while_a_pod_is_starting_or_the_dns_does_not_list_it() {
    let others = "echo 10.0.0.1 10.0.0.2";
    for (others, answer) in [
        (others, cluster_from(9_999)),
        ("}; dns() { false", String::new()),
    ] {
        let (code, took, joins, log) = in_world("thoth-0", others, &answer);
        assert_eq!((code, joins), (1, 0), "{log}");
        assert!((300..320).contains(&took), "{took}");
    }
}

/// Pods silent, or with no address, for 5 minutes: pod 0 starts a cluster without them, which its
/// log says. Counted from when the last of them went silent, not from the script's start.
#[test]
fn pod_0_starts_without_the_pods_silent_for_five_minutes() {
    let silent = "echo 10.0.0.1";
    let (code, took, joins, log) = in_world("thoth-0", silent, "");
    assert_eq!((code, joins), (0, 0), "{log}");
    assert!((300..315).contains(&took), "{took}: {log}");
    let said = "none of a cluster; no answer from 10.0.0.1; 1 other pods have no address";
    assert!(log.contains(said), "{log}");
    let starting = "http://10.0.0.1:8081/*) [ $now -ge 280 ] || echo '{\"starting\":true} 503' ;;";
    let (code, took, joins, log) = in_world("thoth-0", silent, starting);
    assert_eq!((code, joins), (0, 0), "{log}");
    assert!((575..600).contains(&took), "{took}: {log}");
}

/// A member does nothing, whatever the others answer; one of no cluster that is not pod 0 joins
/// without asking them.
#[test]
fn a_member_does_nothing_and_any_other_pod_joins() {
    let world = "others() { echo 10.0.0.1; }
answer() { case $1 in http://127.0.0.1:8081/cluster/nodes) [ $now -lt 7 ] || echo '{\"version\":12} 200' ;; esac; }";
    let (code, took, joins, log) = run("thoth-0", world);
    assert_eq!((code, joins), (0, 0), "{log}");
    assert!(took < 10, "{took}: {log}");
    let (code, took, joins, log) = in_world("thoth-1", "echo 10.0.0.1", "");
    assert_eq!((code, took, joins), (0, 0, 1), "{log}");
}
