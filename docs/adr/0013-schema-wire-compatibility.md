# Preserve schema compatibility and useful decoding failures

[`StructField` deserialization](../../kernel/src/schema/mod.rs) implements the coupled defaults
accepted by Spark 4.x: omitted metadata is accepted, while nullability defaults only when both
members are omitted. Custom type dispatch keeps the primitive parser's specific error instead of
Serde's final untagged-variant failure. Value-to-type conversion needs `serde_stacker` again because
it recurses outside the initial JSON decoder's stack-growth adapter.

Interval parsing accepts canonical and narrowed spellings. Geography parsing uses the canonical
serialized grammar; accepting padded input remains the separate question in
[#2949](https://github.com/delta-io/delta-kernel-rs/issues/2949). Failed path normalization preserves
the unresolved suffix's spelling so validation can report the caller's actual input.

Physical type reinterpretation permits a limited set of equal-payload types beyond general
logical read compatibility. In particular, Timestamp and TimestampNtz share a microsecond payload;
this allowance concerns storage representation and does not implement timezone conversion.
See [`compare`](../../kernel/src/schema/compare.rs).
