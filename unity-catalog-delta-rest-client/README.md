# unity-catalog-delta-rest-client

> [!WARNING]
> This crate is experimental and under construction. It is not intended for production use.

A Rust client for the Unity Catalog Delta APIs.

It provides `UCDeltaTableClient` for the Delta-Tables endpoints:

- Concrete HTTP methods for `load_table`, credential vending, `/config`, table and staging-table
  creation, and metrics reporting.
- An implementation of the `UpdateTableClient` trait (from `unity-catalog-delta-client-api`) for
  ratification requests through `update_table`.
- An implementation of `LoadTableClient` for loading table metadata and catalog-tracked commits.

`UCDeltaTableClient` keeps the existing table operations and implements the
`LoadTableClient` and `UpdateTableClient` traits from `unity-catalog-delta-client-api`.
`delta-kernel-unity-catalog::UCCommitter<C>` only requires `UpdateTableClient`.

```text
+------------------------------------------------------------+
| unity-catalog-delta-rest-client                            |
| UCDeltaTableClient                                         |
| load_table                     update_table (trait impl)   |
+--------------+------------------------------+--------------+
               |                              |
               | GET table                    | POST ratification request
               v                              v
+------------------------------------------------------------+
| Unity Catalog Delta Tables API                             |
| load_table response:                                       |
| table metadata + ratified catalog-managed commits          |
+------------------------------------------------------------+
```

## Example

```rust,no_run
use unity_catalog_delta_client_api::Operation;
use unity_catalog_delta_rest_client::{ClientConfig, UCDeltaTableClient};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Configure against a UC workspace (URL + token + identity).
    let config = ClientConfig::build("https://some.uc.org", "your-token")
        .with_additional_user_agent([("MyEngine", "1.0.0"), ("MyConnector", "1.0.0")])
        .build()?;
    let client = UCDeltaTableClient::new(config)?;

    // Load a table by its three-part name. The response carries the table
    // metadata and ratified catalog-managed commits.
    let table = client.load_table("catalog", "schema", "table").await?;
    println!("table id: {}", table.metadata.table_uuid);
    println!("location: {}", table.metadata.location);

    // Vend temporary storage credentials for reads.
    let creds = client
        .get_table_credentials("catalog", "schema", "table", Operation::Read)
        .await?;
    println!("vended {} credential(s)", creds.storage_credentials.len());

    Ok(())
}
```

Use `LoadTableClient::load_table(&client, &target, &expected_table_uuid)` for trait-based table
loads and `UpdateTableClient::update_table` for ratification requests. The load implementation
delegates to the concrete method and returns the server response unchanged. See the
`LoadTableClient` rustdoc for identity validation. Table loads retain their configured retries;
ratification requests are sent once.
