# Structural Rust check runner

This directory provides a small driver for ast-grep 0.37.0. No repository policy or root
rule catalog is enabled. CI tests the runner using rules and fixtures created only inside
temporary test directories.

Install the pinned CLI, or set AST_GREP to an installed executable of that version:

```sh
npm install --prefix /tmp/kernel-ast-grep --no-save --package-lock=false @ast-grep/cli@0.37.0
export AST_GREP=/tmp/kernel-ast-grep/node_modules/.bin/ast-grep
python3 -m unittest discover -s tools/kernel-lint -p 'test_*.py'
```

For a project that supplies its own sgconfig.yml and Rust rules, use the explicit project root:

```sh
python3 tools/kernel-lint/run.py --root /path/to/rule-project test
python3 tools/kernel-lint/run.py --root /path/to/rule-project check src
python3 tools/kernel-lint/run.py --root /path/to/rule-project scan src --format json
```

With no source paths, scan and check cover Git-tracked and untracked, nonignored Rust files
throughout the selected project. Pass paths for a targeted scan or when outside a Git checkout.
Check fails on every finding. The runner has no baseline or automatic rewrite. Native per-rule
ast-grep ignores are honored; use a nearby reason and review them with the source change.

The fixture command checks a project's valid/invalid examples and snapshots without updating
them. Tool version, parse and invocation failures fail the command. ast-grep inspects syntax;
it does not resolve Rust types, expand macros or establish semantic equivalence.
