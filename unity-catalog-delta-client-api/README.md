# unity-catalog-delta-client-api

> [!WARNING]
> This crate is experimental and under construction. It is not intended for production use.

A crate defining the client API contract for the Unity Catalog Delta Tables API.

It has no network dependencies, so any transport can implement it. The REST implementation lives in
[`unity-catalog-delta-rest-client`], and [`delta-kernel-unity-catalog`] depends on this crate rather
than on a concrete client.

The crates share the API contract as follows:

```text
+---------------------------------+  +---------------------------------+
| delta-kernel-unity-catalog      |  | unity-catalog-delta-rest-client |
| UCCommitter<C>                  |  | UCDeltaTableClient              |
+---------------------------------+  +---------------------------------+
                 | C: UpdateTableClient                | implements both traits
                 v                                    v
+----------------------------------------------------------------------+
| unity-catalog-delta-client-api                                       |
| LoadTableClient + UpdateTableClient; request and response models     |
+----------------------------------------------------------------------+
```

It provides:

- `UpdateTableClient`: the trait for committing a new version to a UC-managed table, which
  `delta-kernel-unity-catalog`'s `UCCommitter` dispatches through.
- `LoadTableClient`: the trait for loading table metadata and catalog-tracked commits by name.
- Serde wire models for the UC Delta Tables endpoints: `load_table`, credential vending, `/config`,
  table and staging-table creation, `update_table`, and metrics reporting.

Table loading is available through `LoadTableClient` or concrete client methods. Credential-vending
and other table operations remain connector-driven: connectors call concrete client methods, or
bring their own HTTP plumbing, then hand the responses to `delta-kernel-unity-catalog` helpers.

[`unity-catalog-delta-rest-client`]: https://github.com/delta-io/delta-kernel-rs/tree/main/unity-catalog-delta-rest-client
[`delta-kernel-unity-catalog`]: https://github.com/delta-io/delta-kernel-rs/tree/main/delta-kernel-unity-catalog
