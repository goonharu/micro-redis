//! Tests of the binary itself: command-line flags and startup errors (D4d, D4g).
// Allowed in test files only (D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::process::Command;

fn micro_redis() -> Command {
    Command::new(env!("CARGO_BIN_EXE_micro-redis"))
}

#[test]
fn version_matches_the_graded_tag_d4g() {
    // BUG-007: `--version` printed 0.1.0.
    let out = micro_redis().arg("--version").output().unwrap();
    assert!(out.status.success());
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "micro-redis 1.0.0");
}
