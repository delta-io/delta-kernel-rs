# Implementing a catalog committer

To commit transactions on catalog-managed tables, you implement the `Committer` trait with
your catalog's staging and ratification logic. For filesystem-managed tables, the built-in
`FileSystemCommitter` writes delta files directly via PUT-if-absent. For catalog-managed
tables, you provide your own `Committer` that routes commits through your catalog.

> [!WARNING]
> Kernel rejects `FileSystemCommitter` on a catalog-managed table at `txn.commit()`
> time. You must pass a catalog committer to `txn.commit()`.

Before reading this page, make sure you understand [Catalog-managed tables](./overview.md).

## The Committer trait

```rust,ignore
pub trait Committer: Send {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse>;

    fn is_catalog_committer(&self) -> bool;

    fn publish(
        &self,
        engine: &dyn Engine,
        publish_metadata: PublishMetadata,
    ) -> KernelResult<()>;
}
```

To write and publish a commit through your catalog, implement the methods shown above.

1. **`commit()`** atomically commits the given actions at the version specified in
   `CommitMetadata`. Returns `CommitResponse::Committed` on success or
   `CommitResponse::Conflict { version }` if another writer already committed this
   version.

2. **`is_catalog_committer()`** returns `true` for catalog committers. Kernel checks
   this flag on both commit and publish paths and enforces the pairing in both
   directions: it rejects a `FileSystemCommitter` on a catalog-managed table, and
   it rejects a catalog committer on a filesystem-managed table.

3. **`publish()`** copies ratified catalog commits from `_staged_commits/` to the main
   `_delta_log/` directory as published delta files. Some catalogs publish
   server-side, in which case `publish()` only notifies the catalog; others use
   PUT-if-absent copies from the client.

## CommitMetadata

Kernel constructs `CommitMetadata` and passes it to your `commit()` method. Key methods:

```rust,ignore
impl CommitMetadata {
    pub fn published_commit_path(&self) -> KernelResult<Url>;
    pub fn generate_staged_commit_path(&self) -> KernelResult<Url>;
    pub fn version(&self) -> Version;
    pub fn commit_type(&self) -> CommitType;
    pub fn in_commit_timestamp(&self) -> i64;
    pub fn max_published_version(&self) -> Option<Version>;
    pub fn table_root(&self) -> &Url;
}
```

This block is a subset of `CommitMetadata`'s public surface. See the rustdoc for
the full list.

- `published_commit_path()` returns the final delta log path (e.g.,
  `s3://bucket/table/_delta_log/00000000000000000001.json`).
- `generate_staged_commit_path()` generates a URL for the staged commit file (e.g.,
  `s3://bucket/table/_delta_log/_staged_commits/00000000000000000001.<uuid>.json`).
- `commit_type()` returns a `CommitType` variant indicating whether this is a table
  creation or a write, and whether the table is catalog-managed.
- `in_commit_timestamp()` returns the timestamp (milliseconds since the Unix epoch,
  UTC) Kernel will record in the `CommitInfo` action as `inCommitTimestamp`. Kernel
  also writes a fresh `txnId` (UUID) on every `CommitInfo` it generates; the Delta
  spec requires `txnId` on catalog-managed commits, and Kernel emits it
  unconditionally.
- `max_published_version()` returns the highest version already published to the delta
  log, if any. Your catalog may need this to determine which commits still require
  publishing.

> [!WARNING]
> When staging a commit file, call `generate_staged_commit_path()` once per commit attempt.
> Use the URL with Kernel's generated UUID for both the file write and catalog registration.
> Substituting a different UUID during registration would point the catalog at a missing file.

## CommitResponse

```rust,ignore
pub enum CommitResponse {
    Committed { file_meta: FileMeta },
    Conflict { version: Version },
}
```

Return `Committed` with the `FileMeta` of the staged commit file on success. Return
`Conflict` with the attempted version if another writer already committed that version.

A committer that resends a write internally must not return `Conflict` for its own repeated
request. Return an IO error instead, so Kernel reports a retryable result. Kernel returns
`KernelError::CommitOutcomeUnknown` when any retried commit call conflicts. A resent write can
still make the transaction's own commit the first winner. See the
[`ConflictView`
rustdoc](https://docs.rs/delta_kernel/latest/delta_kernel/transaction/struct.ConflictView.html).

## Implementing a catalog committer

The typical implementation follows four steps. Steps 1 and 2 form the body of
`commit()`. Step 3 is the `is_catalog_committer()` flag. Step 4 is `publish()`.

### Step 1: Stage the commit

Write the actions to a staged commit file in `_staged_commits/`:

```rust,ignore
fn commit(
    &self,
    engine: &dyn Engine,
    actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
    commit_metadata: CommitMetadata,
) -> KernelResult<CommitResponse> {
    // Write actions to _staged_commits/<version>.<uuid>.json. `actions` is
    // already a Box<dyn KernelResultIterator<...>>, so pass it directly (do not re-box).
    let staged_path = commit_metadata.generate_staged_commit_path()?;
    let written_size = engine
        .json_handler()
        .write_json_file(&staged_path, actions, false)?;
    // ...
```

### Step 2: Ratify through the catalog

Call your catalog's commit API to ratify the file you wrote. For example, the
Unity Catalog committer includes the filename from the generated URL in its
`UpdateTableRequest`. Pass the same location to your catalog's ratification API.

```rust,ignore
    // Tell the catalog about the staged commit.
    // Replace this with your catalog's ratification API. Forward the
    // commit_metadata.in_commit_timestamp() value so the catalog records the
    // same timestamp Kernel writes into the CommitInfo action.
    self.catalog_client.ratify_commit(
        &self.table_id,
        commit_metadata.version(),
        &staged_path,
        commit_metadata.in_commit_timestamp(),
        commit_metadata.max_published_version(),
    )?;

    // Return the staged file metadata on success and use
    // the in-commit timestamp as the logical commit time (not the filesystem
    // mtime, which reflects when the file was written rather than when the
    // commit took effect).
    Ok(CommitResponse::Committed {
        file_meta: FileMeta::new(
            staged_path,
            commit_metadata.in_commit_timestamp(),
            written_size,
        ),
    })
}
```

Map your catalog's "another writer won this version" error to `CommitResponse::Conflict { version:
commit_metadata.version() }` rather than propagating it as an `Err`. Implement
`get_winning_commits` as well, so that Kernel can list the winners for the `ConflictView`. Without
it, a conflict makes `commit` return `KernelError::ConflictWinnersUnavailable`. Return other
errors as `Err(...)`. Kernel classifies only `KernelError::IOError` as retryable (surfaced as
`CommitResult::Retryable`); return `IOError` for transient storage failures and other variants for
everything else. Do not disguise non-I/O errors as `IOError` to opt into retry semantics.

### Step 3: Mark as catalog committer

```rust,ignore
fn is_catalog_committer(&self) -> bool {
    true
}
```

### Step 4: Implement publish

Publishing copies staged commits from `_staged_commits/` to the main `_delta_log/`.
Kernel passes the commits to publish as a contiguous ascending batch via
`PublishMetadata::commits_to_publish()`. Your implementation must:

- Copy the commits **in the order Kernel provides** (version `v-1` before version `v`).
  Do not reorder.
- Be **idempotent**. Treat `FileAlreadyExists` as success; a previous publish may have
  already copied some entries.

```rust,ignore
use delta_kernel::KernelError;

fn publish(
    &self,
    engine: &dyn Engine,
    publish_metadata: PublishMetadata,
) -> KernelResult<()> {
    for catalog_commit in publish_metadata.commits_to_publish() {
        let src = catalog_commit.location();            // _staged_commits/<v>.<uuid>.json
        let dest = catalog_commit.published_location(); // _delta_log/<v>.json
        match engine.storage_handler().copy_atomic(src, dest) {
            Ok(()) | Err(KernelError::FileAlreadyExists(_)) => (), // already published
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
```

## Putting it all together

Here is the full skeleton for a catalog committer. Replace `MyCatalogClient` with your
catalog's client type and fill in the ratification logic:

```rust,ignore
// Imports elided for brevity. In addition to the ones below, you will need
// Committer, CommitMetadata, CommitResponse, PublishMetadata, KernelResult,
// FilteredEngineData, Engine, Version, and WinningCommits from delta_kernel, and Url from the
// url crate.
use delta_kernel::{KernelError, FileMeta};

pub struct MyCatalogCommitter {
    catalog_client: Arc<MyCatalogClient>,
    table_id: String,
}

impl Committer for MyCatalogCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        // 1. Stage: write actions to _staged_commits/
        let staged_path = commit_metadata.generate_staged_commit_path()?;
        let written_size = engine
            .json_handler()
            .write_json_file(&staged_path, actions, false)?;

        // 2. Ratify: register the staged commit with the catalog. ratify_commit
        //    is an imagined example API; your catalog's signature will differ.
        self.catalog_client.ratify_commit(
            &self.table_id,
            commit_metadata.version(),
            &staged_path,
            commit_metadata.in_commit_timestamp(),
            commit_metadata.max_published_version(),
        )?;

        // 3. Return success and use the in-commit timestamp as the logical commit time (not
        //    the filesystem mtime).
        Ok(CommitResponse::Committed {
            file_meta: FileMeta::new(
                staged_path,
                commit_metadata.in_commit_timestamp(),
                written_size,
            ),
        })
    }

    fn get_winning_commits(
        &self,
        _engine: &dyn Engine,
        _table_root: &Url,
        _conflict_version: Version,
    ) -> delta_kernel::Result<WinningCommits> {
        // Sketch: list the ratified commits from the catalog, merge them with the published
        // files from `conflict_version`, and return the range through the latest catalog
        // version. Follow the range rules in `Committer::get_winning_commits`.
        Err(KernelError::unsupported("list the winning commits from MyCatalogClient").into())
    }

    fn is_catalog_committer(&self) -> bool {
        true
    }

    fn publish(
        &self,
        engine: &dyn Engine,
        publish_metadata: PublishMetadata,
    ) -> KernelResult<()> {
        for catalog_commit in publish_metadata.commits_to_publish() {
            let src = catalog_commit.location();
            let dest = catalog_commit.published_location();
            match engine.storage_handler().copy_atomic(src, dest) {
                Ok(()) | Err(KernelError::FileAlreadyExists(_)) => (),
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}
```

For a complete Unity Catalog implementation, see
[Unity Catalog integration](../unity_catalog/overview.md).

## What's next

- [Reading catalog-managed tables](./reading.md) covers how the catalog client
  provides commits for snapshot construction.
- [Writing: the commit and publish flow](./writing.md) walks through the complete write
  lifecycle including publishing.
