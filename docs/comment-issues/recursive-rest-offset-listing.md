Restore the recursive ObjectStore list_with_offset contract for REST stores

`default-engine/src/rest_store/store.rs::RestObjectStore::list_with_offset` calls
`list_paginated(..., recursive = false)`. Its removed TODO acknowledges that the trait promises
the recursive `list(prefix)` result filtered by an exclusive offset. Delta log continuation
needs direct children, but that narrower use does not implement the general trait contract.

Separate the direct-child Delta-log listing operation from the trait implementation, or provide
equivalent recursive behavior through the configured REST dialect. Preserve directory-relative
request offsets, full-path exclusivity checks, pagination, and ascending object-key order.

Acceptance: add nested-directory and multi-page cases comparing `list_with_offset` with
`list(prefix)` filtered after the same offset. Verify that Delta log continuation still avoids
unneeded subdirectory traversal through its dedicated operation.
