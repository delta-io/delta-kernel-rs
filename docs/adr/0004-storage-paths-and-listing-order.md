# Compare object keys in their native ordering and preserve literal path text

`list_from_impl` derives the listing directory from the original URL's trailing slash because
`object_store::path::Path` normalizes away that distinction. It reconstructs returned URLs through
`path_segments_mut`, escaping literal percent characters in object keys. Using `set_path` would
allow text such as `%2F` to acquire a different meaning when a listed URL is read back. File URLs
use OS path conversion; other schemes use object-store URL-path decoding.

Upper bounds and continuation offsets are interpreted in object-key space. Comparing escaped URL
strings could reorder Unicode or percent-encoded names and terminate an ordered listing early.
Ordered stores stream until the exclusive upper bound. Unordered stores, including local
filesystems, filter before collecting and sorting, keeping protocol subdirectories out of that
sort. S3 directory buckets and their access points are recognized by `--x-s3` and `-xa-s3` host
markers and use the unordered path.

Atomic copying reads an immutable source and creates the destination with `PutMode::Create`.
Atomicity relies on exclusive destination creation and source immutability; GET followed by PUT
is not a general transaction over mutable source data.

Source: [`filesystem.rs`](../../default-engine/src/filesystem.rs), `list_from_impl`,
`read_files_impl`, `supports_ordered_listing`, and `copy_atomic_impl`.
