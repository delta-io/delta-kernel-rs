#![feature(rustc_private)]

extern crate rustc_lint;
extern crate rustc_session;

use rustc_lint::LintStore;
use rustc_session::Session;

dylint_linting::dylint_library!();

/// Registers the repository's typed lints.
#[unsafe(no_mangle)]
pub fn register_lints(_sess: &Session, _store: &mut LintStore) {}
