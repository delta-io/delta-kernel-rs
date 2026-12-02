# Match TLS identity construction to the selected backend

When both TLS features are enabled, the REST client explicitly selects rustls so the backend
matches the constructed identity. Rustls consumes a combined PEM certificate/key bundle;
native-tls receives separate certificate and key buffers. Native-tls is selected only when
rustls is absent. Partial mutual-TLS configuration is rejected rather than ignored.

Rustls hostname-check bypass uses reqwest's certificate-only verifier. System roots are loaded
explicitly because this switches away from the platform verifier, and chain validation remains
enabled. An empty system root set is acceptable only when the configured CA will be added before
the client is built. The public option documentation retains these caller-visible constraints.

`RefreshingHeaderProvider` holds its mutex while producing refreshed headers so simultaneous
requests do not trigger duplicate refreshes. A TTL that overflows `Instant` skips caching rather
than panicking. `HeaderMap` is re-exported so consumers can name the auth trait's argument/result
type through the engine crate's public API.

Source: [`rest_store/client.rs`](../../default-engine/src/rest_store/client.rs),
`configure_mtls`, `pin_tls_backend`, and `hostname_bypass_roots`;
[`rest_store/auth.rs`](../../default-engine/src/rest_store/auth.rs),
`RefreshingHeaderProvider::headers`; [`rest_store/mod.rs`](../../default-engine/src/rest_store/mod.rs).
