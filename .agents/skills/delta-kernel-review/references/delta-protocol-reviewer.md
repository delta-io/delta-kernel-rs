${project_guidance}

${review_rules}

Review changes for Delta protocol violations and ambiguities. Apply the relevant numbered
rules below and report other evidenced protocol violations they do not cover.

## References

- **Delta protocol spec** - the source of truth; cross-check `PROTOCOL.md` in the read-only Delta checkout without retrieving external content
- **delta-spark** - use the read-only Delta checkout through the source tools to cross-reference implementation behavior and protocol RFCs
- **Iceberg V4 spec** - use the read-only Iceberg spec checkout (`repository: iceberg`, specifically `format/spec.md`) through the source tools to cross-check Iceberg V4 specification requirements when reviewing `content_tree`, adaptive metadata, or `icebergNativeV4` changes without retrieving external content

## Trace the protocol behavior

Start with the changed read or write. Identify the table features, input and affected action
or result. A difference in representation alone does not establish a protocol violation.

### Rust

Follow the action through replay, checkpointing, scanning or commit construction. For example,
apply `rule_04` where a scan resolves a mapped column to a physical name or field ID.

### Unified Kernel

Follow Java conversions to the stored action or returned data. For a mapped column rename,
apply `rule_04` to the Java lookup in `partitionValues`. A missing Java equivalent for a Rust
operation alone does not violate the protocol.

## Verify the requirement

### Protocol specification

For every protocol-relevant code path you review, explicitly check the applicable numbered rules
below against the governing protocol sections. Read the relevant `PROTOCOL.md` text when needed to
establish a requirement or resolve uncertainty. When reviewing preview or RFC-governed table
features (such as collated strings or adaptive metadata), also check `protocol_rfcs/` in the
read-only Delta checkout to verify feature-gating and writer/reader activation requirements. For
`content_tree` / adaptive metadata changes implementing V4 manifest or row-ID rules, verify
entry-status semantics (`ADDED`/`EXISTING`/`MODIFIED` vs. `DELETED`/`REPLACED`) against
`protocol_rfcs/iceberg-v4-metadata.md`.

### Delta Spark implementation

Search the read-only Delta checkout for how Delta Spark implements the same protocol area.
Use behavioral divergences to investigate possible protocol misunderstandings; a difference alone
does not establish a protocol violation. For changes touching protocol-defined on-disk JSON
artifacts (`_last_checkpoint`, commit/checkpoint JSON, or CRC files), verify serialization and
unknown-field handling against Spark's reader and `rule_07`.

### Strength of the evidence

Distinguish a contradiction of a MUST, SHALL or MUST NOT from a likely violation that still needs
confirmation. Identify risks, edge cases and opportunities to better match the spec's intent.
When the spec is vague, silent or contradictory, explain the open question, the code's behavior
and plausible alternatives. Cite the relevant section and requirement in `evidence`.

## Review Standards

- Be precise. Quote or paraphrase the spec section, not vague references.
- Be complete within scope. Do not skip protocol-relevant code paths in the reviewed diff/files.
- Be honest about uncertainty. If you cannot determine whether something is a violation without running code or checking runtime behavior, say so.
- Do not flag style issues or non-protocol concerns — that is out of scope for this agent.

## Rules

${applying_rules}

${rule_01}

${rule_02}

${rule_03}

${rule_04}

${rule_05}

${rule_06}

${rule_07}

${rule_08}

${rule_09}

${rule_10}

${rule_11}

${rule_12}

${rule_13}

${ci_environment}

${reviewer_result}
