#![feature(rustc_private)]

extern crate rustc_errors;
extern crate rustc_hir;
extern crate rustc_lexer;
extern crate rustc_lint;
extern crate rustc_middle;
extern crate rustc_session;
extern crate rustc_span;

mod helpers;
mod metadata_getter;

use rustc_lint::LintStore;
use rustc_session::Session;

dylint_linting::dylint_library!();

/// Registers the typed field-metadata lookup advisory.
#[unsafe(no_mangle)]
pub fn register_lints(_sess: &Session, store: &mut LintStore) {
    metadata_getter::register(store);
}
