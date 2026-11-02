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

#[test]
fn a_port_in_use_gives_a_clear_message_d4g() {
    // BUG-008: this printed a Rust debug struct (`Os { code: 48, … }`).
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port().to_string();
    let out = micro_redis().args(["--port", &port]).output().unwrap();
    assert!(!out.status.success(), "must exit with an error");
    let text = String::from_utf8_lossy(&out.stdout) + String::from_utf8_lossy(&out.stderr);
    assert!(text.contains(&format!("cannot listen on 127.0.0.1:{port}")), "{text}");
    assert!(text.contains("already in use"), "{text}");
    assert!(text.contains("--port"), "names the flag to fix it: {text}");
    assert!(!text.contains("Os {"), "no debug struct: {text}");
}
