# Clippy review audit

Run the opt-in review profile:

```sh
cargo clippy-review-audit
```

It checks the workspace, benches and tests with all features and reports
`manual_let_else`, `redundant_else`, `filter_map_next` and `flat_map_option`
as warnings. Ordinary Clippy diagnostics and compiler errors still apply.

The configuration allows let-else suggestions for all matched types and asks
applicable Clippy lints to preserve exported APIs. Review each suggestion for
error handling, evaluation order, ownership and test intent before changing code.

This advisory profile is independent from CI. Source fixes and any later
promotion to enforcement are separate changes. It introduces no source fixes
or claims that the workspace is clean for these checks.
