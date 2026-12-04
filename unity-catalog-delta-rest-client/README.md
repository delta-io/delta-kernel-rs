# unity-catalog-delta-rest-client

> [!WARNING]
> This crate is experimental and under construction. It is not intended for production use.

A Rust client for the Unity Catalog Delta APIs.

The REST clients separate table loads from commit submissions:

- `UCDeltaTableClient`: concrete HTTP methods for the connector-driven endpoints:
  `load_table`, credential vending, `/config`, table and staging-table creation, and
  metrics reporting. It implements `LoadTableClient` using its existing `load_table` method.
- `UCUpdateTableRestClient`: implements `UpdateTableClient` for commit submissions.
- `UCClientAdapter`: combines these clients and implements both `LoadTableClient` and
  `UpdateTableClient`. Each client keeps its own configuration.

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
    // metadata and any inline (unpublished) commits.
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

To supply both read and write capabilities to a committer, combine the clients:

```rust,no_run
# use unity_catalog_delta_rest_client::{ClientConfig, UCClientAdapter, UCDeltaTableClient, UCUpdateTableRestClient};
# fn example(config: ClientConfig) -> unity_catalog_delta_rest_client::Result<()> {
let client = UCClientAdapter::new(
    UCDeltaTableClient::new(config.clone())?,
    UCUpdateTableRestClient::new(config)?,
);
# Ok(())
# }
```

Table loads use the loader's retry configuration. Set `with_max_retries(0)` when the caller should
control retries. Commit submissions make one request.
