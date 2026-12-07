# Use severity-based lint outcomes

The inspector succeeds when execution finishes without effective error-level diagnostics.
Each lint declares a fixed Warning/Error severity and its protocol, consistency or recommendation
basis. Config selects metadata/content checks and warnings_as_errors only; defaults are
metadata on, content off, promotion on. There are no per-lint levels, override maps or resolver.

All lints in a selected group run. Warning promotion changes effective severity without changing
factual basis. Advice remains advice. Blocked checks emit at their own severity and retain
incomplete coverage; shared-cause presentation does not remove independent findings.

Both checking groups off is an explicit no-op: zero checks, visible group exclusions, no Engine
capability lookup, table I/O or target discovery, and no invented head. This replaces all-Allow
selection and the earlier per-lint configuration design. No severity-independent certification
helper or incomplete-only waiver exists.

CLI exits are0 for success,1 for lint failure including promoted warnings, and2 for invalid CLI
input or operational failure. Successful acquisition of malformed evidence yields lint findings;
operational failures retain usable owned partial reports. Text/JSON render those results.

[ADR0008](0008-audit-log-history-in-one-ordered-replay.md) defines temporal scope. No-op retains
requested scope with unresolved head. Coverage/exclusions stay distinct from execution success;
no L1/L2 outcome implies unrequested physical or row evidence was inspected.
