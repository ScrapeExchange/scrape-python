//! Checks that a panic takes the release process down with `SIGABRT`.
//!
//! The release profile sets `panic = "abort"`, so a panicking queue owner
//! must not leave a live process answering PING over a dead queue. This
//! test builds the release binary with the `test-panic` feature, runs the
//! hidden `debug-panic` subcommand, and asserts the process was killed by
//! `SIGABRT` (Unix signal 6) rather than exiting with the unwinding
//! status 101.
//!
//! Building a release binary is slow, so the test is `#[ignore]`d. Run it
//! with `cargo test --test panic_abort -- --ignored`.
#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus};

use std::os::unix::process::ExitStatusExt;

/// Build workspace root: the nearest ancestor of the package directory
/// whose `Cargo.toml` declares a `[workspace]`. Before the package is
/// moved under a workspace root this is the package directory itself.
fn workspace_root() -> PathBuf {
    let manifest: PathBuf = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let mut dir: &Path = &manifest;
    loop {
        let cargo_toml: PathBuf = dir.join("Cargo.toml");
        if let Ok(text) = std::fs::read_to_string(&cargo_toml)
            && text.contains("[workspace]")
        {
            return dir.to_path_buf();
        }
        match dir.parent() {
            Some(parent) => dir = parent,
            None => return manifest,
        }
    }
}

fn build_release_binary() -> PathBuf {
    let root: PathBuf = workspace_root();
    let manifest: PathBuf =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");
    let target_dir: PathBuf = root.join("target/panic-test");
    let status: ExitStatus = Command::new("cargo")
        .current_dir(&root)
        .args([
            "build",
            "--offline",
            "--release",
            "--features",
            "test-panic",
        ])
        .arg("--target-dir")
        .arg(&target_dir)
        .arg("--manifest-path")
        .arg(&manifest)
        .status()
        .expect("cargo build must start");
    assert!(status.success(), "release build with test-panic failed");
    target_dir.join("release/backlog-server")
}

#[test]
#[ignore = "builds a release binary; run with --ignored"]
fn panic_aborts_process() {
    let binary: PathBuf = build_release_binary();
    assert!(binary.exists(), "binary missing at {binary:?}");

    // Run in a temp directory so an abort's core dump (if the system
    // enables one) lands there instead of in the source tree.
    let scratch: tempfile::TempDir =
        tempfile::TempDir::new().expect("temp dir");
    let output = Command::new(&binary)
        .arg("debug-panic")
        .current_dir(scratch.path())
        .output()
        .expect("debug-panic must start");
    let status: ExitStatus = output.status;

    assert!(
        !status.success(),
        "debug-panic exited successfully: {status:?}"
    );
    assert_ne!(
        status.code(),
        Some(101),
        "panic unwound and exited 101 instead of aborting"
    );
    assert_eq!(
        status.signal(),
        Some(6),
        "expected death by SIGABRT (6), got {status:?}; stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}
