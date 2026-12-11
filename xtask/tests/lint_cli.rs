#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::process::Command;

use tempfile::tempdir;

#[test]
fn lint_reports_clippy_success_and_failure() {
    let dir = tempdir().unwrap();
    let cargo = dir.path().join("cargo");
    fs::write(&cargo, "#!/bin/sh\nexit 0\n").unwrap();
    fs::set_permissions(&cargo, fs::Permissions::from_mode(0o755)).unwrap();

    let run = || {
        Command::new(env!("CARGO_BIN_EXE_xtask"))
            .arg("lint")
            .env("CARGO", &cargo)
            .output()
            .unwrap()
    };
    assert!(run().status.success());

    fs::write(&cargo, "#!/bin/sh\nexit 42\n").unwrap();
    let failure = run();
    assert!(!failure.status.success());
    assert!(String::from_utf8_lossy(&failure.stderr).contains("workspace Clippy failed"));
}

#[test]
fn check_crate_paths_cli_accepts_the_workspace() {
    let result = Command::new(env!("CARGO_BIN_EXE_xtask"))
        .arg("check-crate-paths")
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}
