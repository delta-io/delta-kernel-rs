//! Development tasks for delta-kernel-rs, run with `cargo xtask <command>`.
//!
//! See <https://github.com/matklad/cargo-xtask> for the pattern. Commands:
//!
//! - `update-delta-error-catalog`: download the latest upstream catalog and source metadata.
//! - `generate-delta-error-conditions [--check]`: generate Rust from the local catalog and
//!   allowlist.
//! - `check-crate-paths`: require module-level imports for `crate::` paths.
//! - `lint`: check crate paths and run workspace Clippy.

use std::path::{Path, PathBuf};
use std::process::Command as ProcessCommand;

use clap::{Parser, Subcommand};

mod codegen;
mod crate_paths;
mod delta_error_catalog;

#[derive(Parser)]
struct Xtask {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Download the latest Delta error catalog from delta-io/delta master.
    UpdateDeltaErrorCatalog,
    /// Regenerate selected `DeltaErrorCondition` variants from the pinned local catalog.
    GenerateDeltaErrorConditions(delta_error_catalog::GenerateArgs),
    /// Require module-level imports for paths starting with `crate::`.
    CheckCratePaths,
    /// Check crate paths and run workspace Clippy.
    Lint,
}

fn main() -> anyhow::Result<()> {
    match Xtask::parse().command {
        Command::UpdateDeltaErrorCatalog => delta_error_catalog::download(&project_root()),
        Command::GenerateDeltaErrorConditions(args) => {
            delta_error_catalog::generate(&project_root(), args)
        }
        Command::CheckCratePaths => crate_paths::check(&project_root()),
        Command::Lint => lint(&project_root()),
    }
}

fn lint(root: &Path) -> anyhow::Result<()> {
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    lint_with_cargo(root, &cargo)
}

fn lint_with_cargo(root: &Path, cargo: &std::ffi::OsStr) -> anyhow::Result<()> {
    crate_paths::check(root)?;
    let status = clippy_command(root, cargo).status()?;
    anyhow::ensure!(status.success(), "workspace Clippy failed: {status}");
    Ok(())
}

fn clippy_command(root: &Path, cargo: &std::ffi::OsStr) -> ProcessCommand {
    let mut command = ProcessCommand::new(cargo);
    command.current_dir(root).args([
        "clippy",
        "--locked",
        "--workspace",
        "--benches",
        "--tests",
        "--all-features",
        "--",
        "-D",
        "warnings",
    ]);
    command
}

/// The workspace root, which is the parent of this crate's directory.
fn project_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask lives in a workspace subdirectory")
        .to_path_buf()
}

#[cfg(test)]
mod tests {
    use std::ffi::OsStr;
    use std::fs;
    use std::io::ErrorKind;
    use std::process::Command;

    use tempfile::tempdir;

    use super::lint_with_cargo;

    #[test]
    fn lint_reaches_cargo_when_crate_paths_are_clean() {
        // GIVEN: A clean repository and a Cargo executable that does not exist.
        let dir = tempdir().unwrap();
        assert!(
            Command::new("git")
                .args(["init", "-q"])
                .current_dir(dir.path())
                .status()
                .unwrap()
                .success()
        );
        fs::write(dir.path().join("clean.rs"), "use crate::item;").unwrap();
        let missing = dir.path().join("missing-cargo");

        // WHEN: The combined lint runs.
        let error = lint_with_cargo(dir.path(), missing.as_os_str()).unwrap_err();

        // THEN: It reaches Cargo and reports the missing executable.
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            ErrorKind::NotFound
        );
    }

    #[test]
    fn lint_checks_crate_paths_before_invoking_clippy() {
        // GIVEN: A repository containing a prohibited path and no usable Cargo executable.
        let dir = tempdir().unwrap();
        assert!(
            Command::new("git")
                .args(["init", "-q"])
                .current_dir(dir.path())
                .status()
                .unwrap()
                .success()
        );
        fs::write(dir.path().join("bad.rs"), "fn f() { crate::bad(); }").unwrap();

        // WHEN: The combined lint runs.
        let error = lint_with_cargo(dir.path(), OsStr::new("missing-cargo")).unwrap_err();
        // THEN: It reports the path before launching Clippy.
        assert!(error.to_string().contains("crate paths outside"));
    }
}
