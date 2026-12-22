//! REST [`RestObjectStore`] wiring for [`FfiEngineBuilder`](crate::FfiEngineBuilder).
//!
//! Call [`builder_with_rest_object_store`](crate::builder_with_rest_object_store) with a
//! [`CRestEndpointConfig`] to select the REST backend. The builder `url` must be the REST service
//! base URL, not a Delta table path.
//!
//! TLS, retries, and static auth use [`builder_with_option`](crate::builder_with_option) with the
//! `REST_BUILDER_OPTION_*` keys below. Pass a [`CAuthHeaderCallback`] when headers expire; with
//! `callback = NULL`, set static headers via `header.<Name>` options instead. See
//! [`CAuthHeaderCallback`] for the callback contract.

use std::collections::HashMap;
use std::mem::MaybeUninit;
use std::ptr;
use std::sync::Arc;
use std::time::Duration;

use delta_kernel::object_store::{Error as ObjectStoreError, ObjectStore};
use delta_kernel::{KernelError, KernelResult};
use delta_kernel_default_engine::rest_store::{
    AuthHeaderProvider, HeaderMap, RefreshingHeaderProvider, RestClientOptions, RestEndpointConfig,
    RestObjectStore, StaticHeaderProvider, build_rest_client, headers_from_pairs,
};
use derive_more::Constructor;
use url::Url;

use crate::error::ErrorAllocators;
use crate::handle::Handle;
use crate::{ExclusiveRustString, KernelStringSlice, NullableCvoid, TryFromStringSlice};

/// Max `(name, value)` pairs in a [`CAuthHeaders`] struct.
pub const AUTH_MAX_NUM_HEADERS: usize = 8;

// === `builder_with_option` keys for REST engines ===
//
// Each `REST_BUILDER_OPTION_*` is the Rust `&str` key. The matching `*_KEY` static is a
// null-terminated byte array exported to C via cbindgen (`extern const uint8_t ...`).

/// Prefix for static auth header options: `header.<Name>` (append the HTTP header name).
///
/// Example: `header.Authorization` with value `Bearer <token>`. Ignored when a
/// [`CAuthHeaderCallback`] is passed to
/// [`builder_with_rest_object_store`](crate::builder_with_rest_object_store).
pub const REST_BUILDER_OPTION_HEADER_PREFIX: &str = "header.";
#[unsafe(no_mangle)]
pub static REST_BUILDER_OPTION_HEADER_PREFIX_KEY: [u8; 8] = *b"header.\0";

/// PEM client-certificate path. mTLS is enabled only when cert, key, and CA paths are all set.
pub const REST_BUILDER_OPTION_TLS_CERT_PATH: &str = "tls.cert_path";
#[unsafe(no_mangle)]
pub static REST_BUILDER_OPTION_TLS_CERT_PATH_KEY: [u8; 14] = *b"tls.cert_path\0";

/// PEM client-private-key path (required with [`REST_BUILDER_OPTION_TLS_CERT_PATH`] and
/// [`REST_BUILDER_OPTION_TLS_CA_PATH`] for mTLS).
pub const REST_BUILDER_OPTION_TLS_KEY_PATH: &str = "tls.key_path";
#[unsafe(no_mangle)]
pub static REST_BUILDER_OPTION_TLS_KEY_PATH_KEY: [u8; 13] = *b"tls.key_path\0";

/// PEM CA-bundle path used to verify the server (required with cert and key for mTLS).
pub const REST_BUILDER_OPTION_TLS_CA_PATH: &str = "tls.ca_path";
#[unsafe(no_mangle)]
pub static REST_BUILDER_OPTION_TLS_CA_PATH_KEY: [u8; 12] = *b"tls.ca_path\0";

/// Accept server certificate hostname mismatches (default `false`). Certificate trust and
/// validity checks remain enabled. Intended for test environments.
pub const REST_BUILDER_OPTION_TLS_ALLOW_INVALID_HOSTNAMES: &str = "tls.allow_invalid_hostnames";
#[unsafe(no_mangle)]
pub static REST_BUILDER_OPTION_TLS_ALLOW_INVALID_HOSTNAMES_KEY: [u8; 28] =
    *b"tls.allow_invalid_hostnames\0";

/// Comma-separated DNS overrides as `host=ip:port` entries (bypasses system resolver; SNI
/// unchanged).
pub const REST_BUILDER_OPTION_TLS_DNS_OVERRIDE: &str = "tls.dns_override";
#[unsafe(no_mangle)]
pub static REST_BUILDER_OPTION_TLS_DNS_OVERRIDE_KEY: [u8; 17] = *b"tls.dns_override\0";

/// HTTP request timeout in seconds; unset uses the reqwest default.
pub const REST_BUILDER_OPTION_TLS_TIMEOUT_SECS: &str = "tls.timeout_secs";
#[unsafe(no_mangle)]
pub static REST_BUILDER_OPTION_TLS_TIMEOUT_SECS_KEY: [u8; 17] = *b"tls.timeout_secs\0";

/// Opaque request identifier enabling REST metrics. Leave unset for a shared engine.
/// The identifier stays local and is never added to HTTP headers.
pub const REST_BUILDER_OPTION_METRICS_CORRELATION_ID: &str = "metrics.correlation_id";
#[unsafe(no_mangle)]
pub static REST_BUILDER_OPTION_METRICS_CORRELATION_ID_KEY: [u8; 23] = *b"metrics.correlation_id\0";

/// Maximum automatic retries for transient failures (5xx, connect/timeout) on idempotent REST
/// requests; defaults to `0` when unset. Ambiguous `Create` puts use
/// [`REST_BUILDER_OPTION_PUT_VERIFY_ON_AMBIGUOUS`] instead.
pub const REST_BUILDER_OPTION_RETRY_MAX_RETRIES: &str = "retry.max_retries";
#[unsafe(no_mangle)]
pub static REST_BUILDER_OPTION_RETRY_MAX_RETRIES_KEY: [u8; 18] = *b"retry.max_retries\0";

/// After an ambiguous PUT, verify object existence before treating the write as successful.
/// Value: `true` or `false`; defaults to `false` when unset.
pub const REST_BUILDER_OPTION_PUT_VERIFY_ON_AMBIGUOUS: &str = "put.verify_on_ambiguous";
#[unsafe(no_mangle)]
pub static REST_BUILDER_OPTION_PUT_VERIFY_ON_AMBIGUOUS_KEY: [u8; 24] =
    *b"put.verify_on_ambiguous\0";

/// REST file API dialect passed to
/// [`builder_with_rest_object_store`](crate::builder_with_rest_object_store).
///
/// Each [`KernelStringSlice`] must remain valid for the duration of that call; the kernel copies
/// the strings into the built engine. Optional fields (the prefixes and `entry_strip_prefix`) may
/// be empty, which the kernel treats as unset.
#[repr(C)]
pub struct CRestEndpointConfig {
    pub files_prefix: KernelStringSlice,
    pub directories_prefix: KernelStringSlice,
    pub page_token_param: KernelStringSlice,
    pub start_from_param: KernelStringSlice,
    pub recursive_param: KernelStringSlice,
    pub overwrite_param: KernelStringSlice,
    pub contents_field: KernelStringSlice,
    pub next_page_token_field: KernelStringSlice,
    pub entry_path_field: KernelStringSlice,
    pub entry_size_field: KernelStringSlice,
    pub entry_is_directory_field: KernelStringSlice,
    pub entry_last_modified_field: KernelStringSlice,
    pub entry_strip_prefix: KernelStringSlice,
}

/// One HTTP header name/value pair produced by a [`CAuthHeaderCallback`].
///
/// Set each field with [`allocate_kernel_string`](crate::allocate_kernel_string); ownership
/// transfers to the kernel when the callback returns.
#[repr(C)]
pub struct CAuthHeaderPair {
    pub name: Handle<ExclusiveRustString>,
    pub value: Handle<ExclusiveRustString>,
}

/// Output buffer for a [`CAuthHeaderCallback`] invocation.
///
/// Set `count`, fill `headers[0..count]` with
/// [`allocate_kernel_string`](crate::allocate_kernel_string) handles, and optionally set `ttl_ms`.
#[repr(C)]
pub struct CAuthHeaders {
    pub count: u32,
    pub headers: [CAuthHeaderPair; AUTH_MAX_NUM_HEADERS],
    /// How long (in milliseconds) the headers stay valid. `0` means refresh on every request.
    pub ttl_ms: u64,
}

/// Supplies auth headers for a REST-backed engine.
///
/// The kernel invokes this when it needs fresh headers. For each entry in `headers[0..count]`,
/// set `name` and `value` via [`allocate_kernel_string`](crate::allocate_kernel_string) using the
/// supplied `error_allocators` callback table (the same allocator the engine registered on
/// [`get_engine_builder`](crate::get_engine_builder)). Set `ttl_ms` to report how long those
/// headers stay valid. With a non-zero TTL the kernel caches them and re-invokes near expiry; with
/// `ttl_ms = 0` it invokes the callback on every request.
///
/// `context` is the opaque pointer registered via
/// [`builder_with_rest_object_store`](crate::builder_with_rest_object_store). `error_allocators` is
/// forwarded on each invocation so the callback can pass it to
/// [`allocate_kernel_string`](crate::allocate_kernel_string). The table pointer is valid only
/// until this callback returns. Copying the table does not extend the lifetime of its context
/// or callback code.
pub type CAuthHeaderCallback = extern "C" fn(
    context: NullableCvoid,
    out: *mut CAuthHeaders,
    error_allocators: *const ErrorAllocators,
);

/// State for [`crate::ObjectStoreBackend::Rest`], stored on
/// [`FfiEngineBuilder`](crate::FfiEngineBuilder)
/// after [`builder_with_rest_object_store`](crate::builder_with_rest_object_store).
pub(crate) struct RestBuilderState {
    endpoint_config: RestEndpointConfig,
    auth_callback: Option<FfiAuthHeaderProvider>,
}

/// Upcalls a [`CAuthHeaderCallback`] whenever the REST client needs fresh auth headers.
///
/// Registered via [`builder_with_rest_object_store`](crate::builder_with_rest_object_store).
#[derive(Clone, Copy, Constructor)]
pub(crate) struct FfiAuthHeaderProvider {
    callback: CAuthHeaderCallback,
    context: NullableCvoid,
    error_allocators: ErrorAllocators,
}
// SAFETY: see [`builder_with_rest_object_store`](crate::builder_with_rest_object_store): `context`
// and `callback` must be safe to invoke from any thread concurrently.
unsafe impl Send for FfiAuthHeaderProvider {}
unsafe impl Sync for FfiAuthHeaderProvider {}

impl FfiAuthHeaderProvider {
    fn collect(&self) -> KernelResult<(HeaderMap, Option<Duration>)> {
        let mut headers = MaybeUninit::<CAuthHeaders>::uninit();
        let out = headers.as_mut_ptr();
        // SAFETY: `out` is valid for writes here. The callback initializes `headers[0..count]`;
        // only those slots are read below.
        unsafe { (*out).count = 0 };
        unsafe { (*out).ttl_ms = 0 };
        (self.callback)(self.context, out, &self.error_allocators);
        let ttl_ms = unsafe { (*out).ttl_ms };
        let ttl = (ttl_ms != 0).then(|| Duration::from_millis(ttl_ms));
        let pairs = unsafe { take_auth_pairs_from_c(out)? };
        Ok((headers_from_pairs(pairs)?, ttl))
    }
}

/// Build REST builder state from FFI endpoint config and optional auth callback.
pub(crate) fn rest_builder_state_from_ffi(
    endpoint_config: &CRestEndpointConfig,
    callback: Option<CAuthHeaderCallback>,
    context: NullableCvoid,
    error_allocators: ErrorAllocators,
) -> KernelResult<RestBuilderState> {
    Ok(RestBuilderState {
        endpoint_config: rest_endpoint_config_from_c(endpoint_config)?,
        auth_callback: callback.map(|cb| FfiAuthHeaderProvider::new(cb, context, error_allocators)),
    })
}

/// Take ownership of initialized `(name, value)` handles in `headers[0..count]`.
///
/// # Safety
///
/// `(*headers).count` must not exceed [`AUTH_MAX_NUM_HEADERS`], and every slot in
/// `headers[0..count]` must hold handles produced by
/// [`allocate_kernel_string`](crate::allocate_kernel_string). Padding slots are never read or
/// dropped.
unsafe fn take_auth_pairs_from_c(
    headers: *mut CAuthHeaders,
) -> KernelResult<Vec<(String, String)>> {
    let count = unsafe { (*headers).count } as usize;
    if count > AUTH_MAX_NUM_HEADERS {
        return Err(KernelError::generic(format!(
            "auth header count {count} exceeds max {AUTH_MAX_NUM_HEADERS}"
        )));
    }

    let mut pairs = Vec::with_capacity(count);
    for i in 0..count {
        let slot = unsafe { ptr::read(ptr::addr_of_mut!((*headers).headers[i])) };
        // SAFETY: each handle is moved out of `CAuthHeaders` exactly once.
        let name = unsafe { *slot.name.into_inner() };
        let value = unsafe { *slot.value.into_inner() };
        pairs.push((name, value));
    }
    Ok(pairs)
}

/// Copy a [`CRestEndpointConfig`] into an owned [`RestEndpointConfig`].
pub(crate) fn rest_endpoint_config_from_c(
    config: &CRestEndpointConfig,
) -> KernelResult<RestEndpointConfig> {
    Ok(RestEndpointConfig {
        files_prefix: copy_optional_string(&config.files_prefix)?,
        directories_prefix: copy_optional_string(&config.directories_prefix)?,
        page_token_param: copy_required_string(&config.page_token_param, "page_token_param")?,
        start_from_param: copy_required_string(&config.start_from_param, "start_from_param")?,
        recursive_param: copy_required_string(&config.recursive_param, "recursive_param")?,
        overwrite_param: copy_required_string(&config.overwrite_param, "overwrite_param")?,
        contents_field: copy_required_string(&config.contents_field, "contents_field")?,
        next_page_token_field: copy_required_string(
            &config.next_page_token_field,
            "next_page_token_field",
        )?,
        entry_path_field: copy_required_string(&config.entry_path_field, "entry_path_field")?,
        entry_size_field: copy_required_string(&config.entry_size_field, "entry_size_field")?,
        entry_is_directory_field: copy_required_string(
            &config.entry_is_directory_field,
            "entry_is_directory_field",
        )?,
        entry_last_modified_field: copy_required_string(
            &config.entry_last_modified_field,
            "entry_last_modified_field",
        )?,
        entry_strip_prefix: {
            let prefix = copy_optional_string(&config.entry_strip_prefix)?;
            (!prefix.is_empty()).then_some(prefix)
        },
    })
}

fn copy_optional_string(slice: &KernelStringSlice) -> KernelResult<String> {
    // SAFETY: caller keeps slice memory valid until `builder_with_rest_object_store` returns.
    unsafe { String::try_from_slice(slice) }
}

fn copy_required_string(slice: &KernelStringSlice, field: &str) -> KernelResult<String> {
    let value = copy_optional_string(slice)?;
    if value.is_empty() {
        return Err(KernelError::generic(format!("`{field}` must be non-empty")));
    }
    Ok(value)
}

/// Build a [`RestObjectStore`] from an engine builder's URL, options, and REST state.
pub(crate) fn build_rest_object_store(
    base_url: &Url,
    options: &HashMap<String, String>,
    rest: &RestBuilderState,
) -> KernelResult<Arc<dyn ObjectStore>> {
    let config = rest.endpoint_config.clone();

    let auth: Arc<dyn AuthHeaderProvider> = match rest.auth_callback {
        Some(cb) => {
            let provider = cb;
            Arc::new(RefreshingHeaderProvider::new(move || {
                provider.collect().map_err(|e| ObjectStoreError::Generic {
                    store: "RestObjectStore",
                    source: e.into(),
                })
            }))
        }
        None => {
            let header_pairs = options.iter().filter_map(|(k, v)| {
                k.strip_prefix(REST_BUILDER_OPTION_HEADER_PREFIX)
                    .map(|name| (name.to_string(), v.clone()))
            });
            Arc::new(StaticHeaderProvider::from_pairs(header_pairs)?)
        }
    };

    let tls = rest_client_options(options)?;
    let max_retries = options
        .get(REST_BUILDER_OPTION_RETRY_MAX_RETRIES)
        .map(|s| {
            s.parse::<u32>().map_err(|e| {
                KernelError::generic(format!(
                    "invalid {} `{s}`: {e}",
                    REST_BUILDER_OPTION_RETRY_MAX_RETRIES
                ))
            })
        })
        .transpose()?
        .unwrap_or(0);
    let verify = parse_bool_option(
        REST_BUILDER_OPTION_PUT_VERIFY_ON_AMBIGUOUS,
        options.get(REST_BUILDER_OPTION_PUT_VERIFY_ON_AMBIGUOUS),
    )?;

    // Validate every option before building the client: constructing the reqwest/rustls client
    // initializes a crypto provider, which is minutes of work under the Miri interpreter.
    let client = build_rest_client(&tls)?;

    let mut store = RestObjectStore::new(base_url.to_string(), client, auth, Arc::new(config))
        .with_max_retries(max_retries)
        .with_verify_on_ambiguous(verify);
    if let Some(id) = options.get(REST_BUILDER_OPTION_METRICS_CORRELATION_ID) {
        store = store.with_metrics_correlation_id(id.as_str());
    }
    Ok(Arc::new(store))
}

fn rest_client_options(options: &HashMap<String, String>) -> KernelResult<RestClientOptions> {
    Ok(RestClientOptions {
        cert_path: options.get(REST_BUILDER_OPTION_TLS_CERT_PATH).cloned(),
        key_path: options.get(REST_BUILDER_OPTION_TLS_KEY_PATH).cloned(),
        ca_path: options.get(REST_BUILDER_OPTION_TLS_CA_PATH).cloned(),
        allow_invalid_hostnames: parse_bool_option(
            REST_BUILDER_OPTION_TLS_ALLOW_INVALID_HOSTNAMES,
            options.get(REST_BUILDER_OPTION_TLS_ALLOW_INVALID_HOSTNAMES),
        )?,
        dns_overrides: options
            .get(REST_BUILDER_OPTION_TLS_DNS_OVERRIDE)
            .map(|s| s.split(',').map(str::to_string).collect())
            .unwrap_or_default(),
        timeout_secs: options
            .get(REST_BUILDER_OPTION_TLS_TIMEOUT_SECS)
            .map(|s| {
                s.parse::<u64>().map_err(|e| {
                    KernelError::generic(format!(
                        "invalid {} `{s}`: {e}",
                        REST_BUILDER_OPTION_TLS_TIMEOUT_SECS
                    ))
                })
            })
            .transpose()?,
    })
}

fn parse_bool_option(key: &str, value: Option<&String>) -> KernelResult<bool> {
    match value {
        None => Ok(false),
        Some(v) => match v.as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            other => Err(KernelError::generic(format!(
                "invalid {key} `{other}`: expected `true` or `false`"
            ))),
        },
    }
}

#[cfg(test)]
mod tests {
    use delta_kernel::metrics::{MetricEvent, RestOperation};
    use delta_kernel::object_store::ObjectStoreExt as _;
    use delta_kernel::object_store::path::Path;
    use test_utils::{CapturingReporter, install_thread_local_metrics_reporter};
    use url::Url;

    use super::*;
    use crate::ffi_test_utils::TEST_ERROR_ALLOCATORS;
    use crate::kernel_string_slice;

    // Miri policy for this module. See ffi/AGENTS.md "Testing under Miri" for the policy;
    // tests below are grouped by their relationship to `unsafe`, in file order:
    //
    //   1. Pure-logic tests: no `unsafe`. Run under Miri.
    //   2. Unsafe-FFI tests: exercise this module's `unsafe` directly. Run under Miri.
    //   3. Client-build tests: reach `build_rest_client`. Their `unsafe` is a subset of what groups
    //      1-2 run under Miri, so the slow ones are `#[cfg_attr(miri, ignore)]`.

    fn test_error_allocators() -> ErrorAllocators {
        TEST_ERROR_ALLOCATORS
    }

    fn test_auth_header_pair(name: &str, value: &str) -> CAuthHeaderPair {
        CAuthHeaderPair {
            name: Box::new(name.to_string()).into(),
            value: Box::new(value.to_string()).into(),
        }
    }

    fn option_key_bytes_match_const(key: &[u8], expected: &str) {
        let without_nul = &key[..key.len() - 1];
        assert_eq!(
            std::str::from_utf8(without_nul).expect("option key bytes should be valid UTF-8"),
            expected
        );
    }

    fn test_base_url() -> Url {
        Url::parse("http://localhost/").unwrap()
    }

    static EMPTY: &str = "";

    fn test_c_rest_endpoint_config() -> CRestEndpointConfig {
        let page_token = "page_token";
        let start_from = "start_from";
        let recursive = "recursive";
        let overwrite = "overwrite";
        let contents = "contents";
        let next_page_token = "next_page_token";
        let path = "path";
        let size = "size";
        let is_directory = "is_directory";
        let last_modified = "last_modified";
        CRestEndpointConfig {
            files_prefix: kernel_string_slice!(EMPTY),
            directories_prefix: kernel_string_slice!(EMPTY),
            page_token_param: kernel_string_slice!(page_token),
            start_from_param: kernel_string_slice!(start_from),
            recursive_param: kernel_string_slice!(recursive),
            overwrite_param: kernel_string_slice!(overwrite),
            contents_field: kernel_string_slice!(contents),
            next_page_token_field: kernel_string_slice!(next_page_token),
            entry_path_field: kernel_string_slice!(path),
            entry_size_field: kernel_string_slice!(size),
            entry_is_directory_field: kernel_string_slice!(is_directory),
            entry_last_modified_field: kernel_string_slice!(last_modified),
            entry_strip_prefix: kernel_string_slice!(EMPTY),
        }
    }

    fn test_rest_builder_state() -> RestBuilderState {
        rest_builder_state_from_ffi(
            &test_c_rest_endpoint_config(),
            None,
            None,
            test_error_allocators(),
        )
        .unwrap()
    }

    fn write_test_auth_headers(pairs: &[(&str, &str)], out: *mut CAuthHeaders) {
        unsafe {
            (*out).count = pairs.len() as u32;
            (*out).ttl_ms = 0;
            for (i, (name, value)) in pairs.iter().enumerate() {
                (*out).headers[i] = test_auth_header_pair(name, value);
            }
        }
    }

    // === Group 1: pure-logic tests (no unsafe; run under Miri, cheap) ===

    #[rstest::rstest]
    #[case::default(None, false)]
    #[case::enabled(Some("true"), true)]
    #[case::disabled(Some("false"), false)]
    fn rest_client_options_preserve_hostname_verification_setting(
        #[case] value: Option<&str>,
        #[case] expected: bool,
    ) {
        let options = value
            .map(|value| {
                (
                    REST_BUILDER_OPTION_TLS_ALLOW_INVALID_HOSTNAMES.to_string(),
                    value.to_string(),
                )
            })
            .into_iter()
            .collect();
        assert_eq!(
            rest_client_options(&options)
                .unwrap()
                .allow_invalid_hostnames,
            expected
        );
    }

    #[test]
    fn rest_builder_option_keys_match_c_exports() {
        option_key_bytes_match_const(
            &REST_BUILDER_OPTION_HEADER_PREFIX_KEY,
            REST_BUILDER_OPTION_HEADER_PREFIX,
        );
        option_key_bytes_match_const(
            &REST_BUILDER_OPTION_TLS_CERT_PATH_KEY,
            REST_BUILDER_OPTION_TLS_CERT_PATH,
        );
        option_key_bytes_match_const(
            &REST_BUILDER_OPTION_TLS_KEY_PATH_KEY,
            REST_BUILDER_OPTION_TLS_KEY_PATH,
        );
        option_key_bytes_match_const(
            &REST_BUILDER_OPTION_TLS_CA_PATH_KEY,
            REST_BUILDER_OPTION_TLS_CA_PATH,
        );
        option_key_bytes_match_const(
            &REST_BUILDER_OPTION_TLS_ALLOW_INVALID_HOSTNAMES_KEY,
            REST_BUILDER_OPTION_TLS_ALLOW_INVALID_HOSTNAMES,
        );
        option_key_bytes_match_const(
            &REST_BUILDER_OPTION_TLS_DNS_OVERRIDE_KEY,
            REST_BUILDER_OPTION_TLS_DNS_OVERRIDE,
        );
        option_key_bytes_match_const(
            &REST_BUILDER_OPTION_TLS_TIMEOUT_SECS_KEY,
            REST_BUILDER_OPTION_TLS_TIMEOUT_SECS,
        );
        option_key_bytes_match_const(
            &REST_BUILDER_OPTION_METRICS_CORRELATION_ID_KEY,
            REST_BUILDER_OPTION_METRICS_CORRELATION_ID,
        );
        option_key_bytes_match_const(
            &REST_BUILDER_OPTION_RETRY_MAX_RETRIES_KEY,
            REST_BUILDER_OPTION_RETRY_MAX_RETRIES,
        );
        option_key_bytes_match_const(
            &REST_BUILDER_OPTION_PUT_VERIFY_ON_AMBIGUOUS_KEY,
            REST_BUILDER_OPTION_PUT_VERIFY_ON_AMBIGUOUS,
        );
    }

    #[test]
    fn rest_endpoint_config_from_c_copies_fields() {
        let config = rest_endpoint_config_from_c(&test_c_rest_endpoint_config()).unwrap();
        assert_eq!(config.page_token_param, "page_token");
        assert_eq!(config.entry_path_field, "path");
        assert!(config.entry_strip_prefix.is_none());
    }

    #[test]
    fn rest_endpoint_config_from_c_rejects_empty_required_field() {
        let mut config = test_c_rest_endpoint_config();
        config.page_token_param = kernel_string_slice!(EMPTY);
        assert!(rest_endpoint_config_from_c(&config).is_err());
    }

    // === Group 2: unsafe-FFI tests (kept under Miri) ===
    //
    // These exercise `take_auth_pairs_from_c` (raw-pointer reads of a C-filled `*mut CAuthHeaders`)
    // and `FfiAuthHeaderProvider::collect` (which upcalls the C callback and dereferences its
    // output): the undefined-behavior surface Miri checks here.

    #[test]
    fn auth_pairs_from_c_takes_handles() {
        let mut storage = MaybeUninit::<CAuthHeaders>::uninit();
        write_test_auth_headers(
            &[
                ("Authorization", "Bearer t"),
                ("X-Databricks-Org-Id", "123"),
            ],
            storage.as_mut_ptr(),
        );
        let pairs = unsafe { take_auth_pairs_from_c(storage.as_mut_ptr()).unwrap() };
        assert_eq!(
            pairs,
            vec![
                ("Authorization".to_string(), "Bearer t".to_string()),
                ("X-Databricks-Org-Id".to_string(), "123".to_string()),
            ]
        );
    }

    #[test]
    fn auth_pairs_from_c_rejects_excess_count() {
        let mut storage = MaybeUninit::<CAuthHeaders>::uninit();
        unsafe {
            (*storage.as_mut_ptr()).count = (AUTH_MAX_NUM_HEADERS + 1) as u32;
        }
        assert!(unsafe { take_auth_pairs_from_c(storage.as_mut_ptr()).is_err() });
    }

    extern "C" fn fill_auth_direct(
        _: NullableCvoid,
        out: *mut CAuthHeaders,
        _: *const ErrorAllocators,
    ) {
        write_test_auth_headers(&[("authorization", "Bearer t")], out);
        unsafe {
            (*out).ttl_ms = 60_000;
        }
    }

    #[test]
    fn auth_callback_collects_direct_fill_and_ttl() {
        let provider = FfiAuthHeaderProvider {
            callback: fill_auth_direct,
            context: None,
            error_allocators: test_error_allocators(),
        };
        let (headers, ttl) = provider.collect().unwrap();
        assert_eq!(headers.get("authorization").unwrap(), "Bearer t");
        assert_eq!(headers.len(), 1);
        assert_eq!(ttl, Some(Duration::from_millis(60_000)));
    }

    // === Group 3: client-build tests (call build_rest_object_store) ===
    //
    // These execute no `unsafe` beyond what groups 1-2 already run under Miri.
    // `build_rest_object_store` has no `unsafe`; the `try_from_slice` in their config setup
    // (via `rest_endpoint_config_from_c`) is covered by group 1, and
    // `FfiAuthHeaderProvider::collect` by group 2 (it sits behind a per-request closure these
    // build-only tests never fire). Their only Miri-relevant cost is `build_rest_client`, which
    // builds the reqwest/rustls client and initializes the crypto provider: minutes of safe
    // arithmetic under the interpreter.
    //
    // Split accordingly:
    //
    //   3a. Rejected cheaply, before rustls crypto init. Kept under Miri.
    //
    //   3b. Client built fully (the success cases). Marked `#[cfg_attr(miri, ignore)]`: skipping
    //       drops no coverage (groups 1-2 already cover their `unsafe`). They still run under
    //       `cargo test` / nextest.

    // === 3a: rejected before rustls crypto init (cheap; run under Miri) ===
    //
    // `build_rest_object_store` validates every option before building the client, so a bad option
    // rejects without paying crypto init. Partial mTLS rejects inside `build_rest_client` itself,
    // but before `builder.build()`, so no crypto stack is built either.

    #[test]
    fn build_rejects_invalid_timeout() {
        let mut options = HashMap::new();
        options.insert(REST_BUILDER_OPTION_TLS_TIMEOUT_SECS.into(), "nope".into());
        assert!(
            build_rest_object_store(&test_base_url(), &options, &test_rest_builder_state())
                .is_err()
        );
    }

    #[test]
    fn build_rejects_invalid_header_value() {
        let mut options = HashMap::new();
        options.insert(
            format!("{}X", REST_BUILDER_OPTION_HEADER_PREFIX),
            "bad\nvalue".into(),
        );
        assert!(
            build_rest_object_store(&test_base_url(), &options, &test_rest_builder_state())
                .is_err()
        );
    }

    #[test]
    fn build_rejects_partial_mtls() {
        let mut options = HashMap::new();
        options.insert(
            REST_BUILDER_OPTION_TLS_CERT_PATH.into(),
            "/x/cert.pem".into(),
        );
        assert!(
            build_rest_object_store(&test_base_url(), &options, &test_rest_builder_state())
                .is_err()
        );
    }

    #[test]
    fn build_rejects_invalid_max_retries() {
        let mut options = HashMap::new();
        options.insert(REST_BUILDER_OPTION_RETRY_MAX_RETRIES.into(), "nope".into());
        assert!(
            build_rest_object_store(&test_base_url(), &options, &test_rest_builder_state())
                .is_err()
        );
    }

    #[rstest::rstest]
    #[case(REST_BUILDER_OPTION_PUT_VERIFY_ON_AMBIGUOUS)]
    #[case(REST_BUILDER_OPTION_TLS_ALLOW_INVALID_HOSTNAMES)]
    fn build_rejects_invalid_boolean_option(#[case] key: &str) {
        let mut options = HashMap::new();
        options.insert(key.into(), "nope".into());
        let error = build_rest_object_store(&test_base_url(), &options, &test_rest_builder_state())
            .err()
            .unwrap();
        assert!(error.to_string().contains(key));
    }

    // === 3b: build the reqwest/rustls client (~minutes under Miri, so skipped) ===
    //
    // Every test below is `#[cfg_attr(miri, ignore)]` because it builds the client and pays the
    // full rustls crypto-init cost under the interpreter. Their `unsafe` is already run under Miri
    // by groups 1-2, so skipping drops no coverage. See the group-3 banner above.
    //
    // DO NOT ADD NEW `unsafe` TO A TEST BELOW (unsafe groups 1-2 don't already run). Miri never
    // runs them, so unsafe unique to them goes unchecked for undefined behavior and nothing in CI
    // reports the gap. Put it in a group 1-2 test.

    extern "C" fn invalid_headers(
        _: NullableCvoid,
        out: *mut CAuthHeaders,
        _: *const ErrorAllocators,
    ) {
        write_test_auth_headers(&[("invalid header", "value")], out);
    }

    #[tokio::test]
    #[cfg_attr(
        miri,
        ignore = "builds a reqwest client with expensive crypto initialization"
    )]
    async fn rest_builder_attributes_header_failure_before_first_send() {
        // GIVEN: a request-scoped REST store whose provider fails before HTTP dispatch.
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let rest = rest_builder_state_from_ffi(
            &test_c_rest_endpoint_config(),
            Some(invalid_headers),
            None,
            test_error_allocators(),
        )
        .unwrap();
        let options = HashMap::from([(
            REST_BUILDER_OPTION_METRICS_CORRELATION_ID.to_string(),
            "request-1".to_string(),
        )]);
        let store = build_rest_object_store(&test_base_url(), &options, &rest).unwrap();

        // WHEN: HEAD fails while acquiring its headers.
        store.head(&Path::from("file")).await.unwrap_err();

        // THEN: preserve the failure and caller ID without counting a send or retry.
        let events = reporter.events();
        let [MetricEvent::RestRequestCompleted(event)] = events.as_slice() else {
            panic!("unexpected events: {events:?}");
        };
        assert_eq!(event.ctx.correlation_id.as_deref(), Some("request-1"));
        assert_eq!(event.operation, RestOperation::Head);
        assert!(!event.success);
        assert_eq!(event.attempts, 0);
        assert!(event.backoff.is_zero());
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "builds reqwest/rustls client (no unsafe); crypto init is minutes under Miri"
    )]
    fn build_succeeds_with_refreshing_auth_callback() {
        let rest = rest_builder_state_from_ffi(
            &test_c_rest_endpoint_config(),
            Some(fill_auth_direct),
            None,
            test_error_allocators(),
        )
        .unwrap();
        assert!(build_rest_object_store(&test_base_url(), &HashMap::new(), &rest).is_ok());
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "builds reqwest/rustls client (no unsafe); crypto init is minutes under Miri"
    )]
    fn build_succeeds_with_header_options_fallback() {
        let mut options = HashMap::new();
        options.insert(
            format!("{}Authorization", REST_BUILDER_OPTION_HEADER_PREFIX),
            "Bearer x".into(),
        );
        assert!(
            build_rest_object_store(&test_base_url(), &options, &test_rest_builder_state()).is_ok()
        );
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "builds reqwest/rustls client (no unsafe); crypto init is minutes under Miri"
    )]
    fn build_succeeds_with_prefixes_and_resilience_options() {
        let prefix = "/TablesById/u";
        let mut config = test_c_rest_endpoint_config();
        config.files_prefix = kernel_string_slice!(prefix);
        config.entry_strip_prefix = kernel_string_slice!(prefix);
        let rest =
            rest_builder_state_from_ffi(&config, None, None, test_error_allocators()).unwrap();

        let mut options = HashMap::new();
        options.insert(
            format!("{}Authorization", REST_BUILDER_OPTION_HEADER_PREFIX),
            "Bearer x".into(),
        );
        options.insert(REST_BUILDER_OPTION_RETRY_MAX_RETRIES.into(), "3".into());
        options.insert(
            REST_BUILDER_OPTION_PUT_VERIFY_ON_AMBIGUOUS.into(),
            "true".into(),
        );
        assert!(build_rest_object_store(&test_base_url(), &options, &rest).is_ok());
    }
}
