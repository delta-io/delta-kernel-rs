# Keep ratification recovery above HTTP and secrets out of Debug

[`UCUpdateTableRestClient`](../../unity-catalog-delta-rest-client/src/clients/commits.rs) submits
ratification once: a successful request whose response was lost can conflict on resubmission.
Recovery belongs to transaction logic rather than automatic HTTP replay. HTTP 429 needs its
structured error type: `ResourceExhaustedException` means the unpublished-commit queue is full,
while ordinary throttling uses `TooManyRequestsException`. The former maps to a publish-before-retry
condition. Conflict classification itself remains tracked in
[#2970](https://github.com/delta-io/delta-kernel-rs/issues/2970).

[`ClientConfig`](../../unity-catalog-delta-rest-client/src/config.rs) places its client identity
first in User-Agent, then caller-supplied versions so connectors can identify their engine,
connector, and Kernel. The REST crate uses rustls, matching the integration engine's configuration;
alternate TLS backend selection is not exposed here. Its manual Debug redacts the bearer token.
[`StorageCredential`](../../unity-catalog-delta-client-api/src/credentials.rs) likewise redacts
provider configuration because it can contain access keys and temporary tokens. Keep these
redactions when changing fields or replacing manual formatting with derives.
