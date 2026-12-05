# unity-catalog-delta-client-api

> [!WARNING]
> This crate is experimental and under construction. It is not intended for production use.

A crate defining the client API contract for the Unity Catalog Delta Tables API.

It has no network dependencies, so any transport can implement it. The REST implementation lives in
[`unity-catalog-delta-rest-client`], and [`delta-kernel-unity-catalog`] depends on this crate rather
than on a concrete client.

It provides:

- `LoadTableClient`: loads table metadata and catalog-retained commits as `LoadTableResponse`.
- `UpdateTableClient`: commits a new version to a UC-managed table.
- Serde wire models for the UC Delta Tables endpoints: `load_table`, credential vending, `/config`,
  table and staging-table creation, `update_table`, and metrics reporting.

The traits are independent, so a transport can support reads, writes, or both. Connectors can hand
table-load responses to `delta-kernel-unity-catalog` helpers to build snapshots.

[`unity-catalog-delta-rest-client`]: https://github.com/delta-io/delta-kernel-rs/tree/main/unity-catalog-delta-rest-client
[`delta-kernel-unity-catalog`]: https://github.com/delta-io/delta-kernel-rs/tree/main/delta-kernel-unity-catalog
