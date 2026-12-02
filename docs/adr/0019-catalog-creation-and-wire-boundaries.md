# Keep catalog transport independent of Kernel protocol handling

[`unity-catalog-delta-client-api`](../../unity-catalog-delta-client-api/src/models.rs) owns
transport-independent wire models, including a serializable Protocol distinct from Kernel's
Protocol. The [Kernel integration](../../delta-kernel-unity-catalog/src/utils/create_table.rs)
converts between them. Create requests carry typed protocol separately from raw properties so
server-derived feature/version keys do not leak into configuration. Only the UC-recognized
clustering and row-tracking domains are forwarded, and clustering uses committed physical paths.
UC catalog-managed commits require `vacuumProtocolCheck` in both feature lists.

Connectors currently orchestrate staging reservation, storage setup, Kernel's version-zero commit,
and catalog registration. Version zero is written directly to published storage before registration;
later commits use catalog ratification. A combined helper remains tracked in
[#3032](https://github.com/delta-io/delta-kernel-rs/issues/3032). The existing credential-options
helper translates S3 names only; callers can supply other providers' object-store options directly.
Cloud-generalized translation is tracked in
[#3016](https://github.com/delta-io/delta-kernel-rs/issues/3016).

Wire models retain UniForm metadata as opaque JSON until there is a consumer for a typed shape.
Local storage credentials may legitimately contain an empty provider config and no expiration.
The [in-memory client](../../unity-catalog-delta-client-api/src/clients/in_memory.rs) identifies
test tables by the asserted UUID rather than the transport routing identifier.
