Reassess the Azure-specific Parquet footer HEAD workaround

`default-engine/src/parquet.rs::open_parquet_file` issues a HEAD when file size is unknown and
the location is Azure. The removed HACK comment attributes this to missing suffix-range support
and cites the closed issue #968. Another removed comment notes that HEAD and the later GET are
separate operations whose observations can differ for a mutable object.

Check whether the supported Parquet/object-store versions still require the workaround. Remove
it if the underlying range support makes it unnecessary. Otherwise isolate the capability check
and document the required immutability or version-consistency assumption. Preserve handling of
Remove actions that omit size and therefore arrive with a zero size hint.

Acceptance: exercise Azure reads with known and unknown sizes against the supported backend,
verify footer request counts, and retain the footer-reuse and zero-size regression tests. If
metadata/data consistency relies on immutable Delta files, make that supported scope explicit.
