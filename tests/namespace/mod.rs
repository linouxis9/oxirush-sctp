//! Tests that change their network, each in a network namespace of its own.

/// Whether this process is the one that `run` started.
pub fn is_own() -> bool {
    std::env::var_os("SCTP_RS_TEST_IN_NETNS").is_some()
}

/// Runs the ignored test `name` of this program in a new network namespace, after `setup` for `sh`.
/// Without the permission for a namespace the test is skipped, but not in the CI of GitHub.
pub fn run(name: &str, setup: &str) {
    let status = std::process::Command::new("unshare")
        .args(["--user", "--map-root-user", "--net", "--", "sh", "-c"])
        .arg(format!(
            "ip link set lo up && {setup} && exec \"$0\" \"$@\""
        ))
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", name, "--ignored"])
        .env("SCTP_RS_TEST_IN_NETNS", "1")
        .status();
    match status.map(|status| status.code()) {
        Ok(Some(0)) => {}
        // The test harness exits with 101 when a test fails
        Ok(Some(101)) => panic!("`{name}` failed"),
        other if std::env::var_os("GITHUB_ACTIONS").is_some() => {
            panic!("no network namespace with `ip`: {other:?}")
        }
        other => eprintln!("no network namespace with `ip` ({other:?}); skipping"),
    }
}
