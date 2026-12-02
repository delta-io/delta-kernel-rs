# Resolve ambiguous REST writes before retrying them

Idempotent REST requests can retry transient transport or server failures. Create-only PUTs need
a separate policy: a failed response can conceal a write that landed. With verification enabled,
the store reads back the object and compares its bytes. Matching content succeeds, different
content reports a conflict, and absence or a transient read-back failure can consume another
bounded retry. This relies on atomic, verbatim backend writes and writer-unique commit bodies.
A first-attempt conflict is terminal; a conflict after a retry is ambiguous because the earlier
write may have succeeded. Auth headers are obtained per attempt so retries can refresh credentials.

Pagination sends the starting offset only on its first request and uses continuation tokens
afterward. Offsets sent to the REST API are directory-relative, while the client retains the full
path to enforce exclusivity. Listings validate path parsing and ascending object order instead
of silently publishing partial or misordered log listings. The nonrecursive `list_with_offset`
implementation's deviation from the object-store trait is tracked in a local issue draft.

HEAD requests return metadata without downloading a body. Ranged requests require a partial
response and validated `Content-Range`; a full response cannot silently stand in for a requested
slice. Conditional preconditions are checked against resolved metadata. Compare-and-set updates
and other unsupported operations return `NotSupported`, since the REST API has no corresponding
atomic primitive.

Source: [`rest_store/store.rs`](../../default-engine/src/rest_store/store.rs),
`send_idempotent`, `put_create_verified`, `list_paginated`, and its `ObjectStore` implementation;
[`rest_store/config.rs`](../../default-engine/src/rest_store/config.rs), `parse_list`.
