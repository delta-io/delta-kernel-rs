# API naming conventions

Use function names and rustdoc to tell callers what a Kernel operation returns, what it changes,
and when it reads or writes data. The tables and examples cover data access and caching, operations
on values, and planning and writing.

Use verb phrases for actions, noun phrases for properties and collections, and predicates for
boolean queries. For example, prefer `features_that_accept_signals()` over
`signal_accepting_features()` so readers don't mistake `signal` for a command.

In rustdoc, distinguish returning a value from modifying the input.
For example, document `StructField::with_name` as "Returns a copy of the field with the given name."

In these tables, `*` stands for one or more words. For example, `validate_*` matches
`validate_schema_column_mapping`. Parentheses mark exact method names such as `build()`.
Examples may omit arguments.

## Lookups, reads, and caching

Keep accessors inexpensive. Document possible I/O and costly scans or copies, even for getters.

| Name | May read storage? | Intended behavior |
| --- | --- | --- |
| Property name, e.g. `version()` | No | Returns a value the object holds. |
| `get(key)` | No | Looks up an entry by key or index. |
| `get_*_if_present` | No | Returns the value if already available, or `None` without loading. |
| `read_*` | Yes | Reads from a named source, possibly during iteration. No cache guarantee. |
| `load_*` | Yes | Materializes the result on every call without caching it. |
| `get_or_load_*` | Only on a miss | Returns the cached result or loads and caches a new one. |
| `load_uncached_*` | Yes | Bypasses an existing cache and leaves it unchanged. |
| `reload_*` | Yes | Loads even on a cache hit and replaces the cached result on success. |
| `parse_*` | No | Interprets supplied text or bytes as a typed value. |
| `extract_*` | No | Selects part of the supplied structured data. |

Use the property name directly, as in `version()`. Kernel uses `get_` for lookups that check
availability without loading, such as `get_if_present(key)` on a cache or
`Snapshot::get_file_stats_if_present()`.

Caching means Kernel retains the requested result. When relevant, document the cache lifetime,
whether concurrent calls share a load, and whether Kernel caches missing values or errors.

- Prefer `load_*` over `read_*` when Kernel rebuilds the complete result on every call.
  For example, use `load_*` if Kernel decodes a deletion vector each time, even if the engine
  caches the bytes. Use `get_or_load_*` if Kernel caches the decoded row indexes.
- A `read_*` method may consult a checksum and replay the log on a miss without caching the result.
- Parse the JSON in `add.stats` or extract `numRecords` from the `add.stats_parsed` struct.

## Working with values

| Name | Guidance |
| --- | --- |
| `validate_*` | Name the rule the call enforces and how it reports violations. |
| `resolve_*` | Explain which source or rule takes precedence. |
| `compute_*` / `derive_*` | Calculate a result from the inputs. |
| `generate_*` | Produce a fresh value, such as a UUID. |
| `update_*` | Name the field. Prefer `set_*`, `replace_*`, or `append_*` when more precise. |
| `with_*` | Say whether repeated calls replace, merge, append, or clear settings. |

For example, `ScanBuilder::with_predicate(None)` clears a previous predicate.

Follow Rust's conventions for
[getters](https://rust-lang.github.io/api-guidelines/naming.html#c-getter)
and [`as_*`, `to_*`, and `into_*`](https://rust-lang.github.io/api-guidelines/naming.html#c-conv).

## Planning and writing

| Name | What happens during the call |
| --- | --- |
| `prepare_*` | Assemble inputs for a later operation. |
| `build()` | Construct a configured result. Mention any I/O this requires. |
| `plan_*` | Decide what to execute later. Planning may read metadata. |
| `stage_*` | Record a pending change to apply later. |
| `execute()` | Run the operation. Identify work deferred until iteration. |
| `serialize_*` | Encode a value into a specified representation. |
| `emit_*` | Include an action, event, or record in a named output. |
| `write_*` | Send data to a named destination, possibly a buffer. |
| `persist_*` | Store data for retrieval after the operation ends. |

For example, `PlanBuilder::write_json` builds a plan. The executor writes the file when it runs
the plan.
