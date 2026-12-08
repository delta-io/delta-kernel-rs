//! REST file API request construction, response decoding, and ordered pagination.

mod response;
mod store;
mod transport;

pub use store::RestStore;
pub use transport::{RestRequest, RestResponse, RestTransport, SendError};

use crate::object_store::path::Path;
use crate::object_store::{ObjectMeta, Result as ObjectStoreResult};

/// Attach the native REST store identity and preserve the source error.
pub fn generic_error(
    source: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> crate::object_store::Error {
    crate::object_store::Error::Generic {
        store: "RestObjectStore",
        source: source.into(),
    }
}

/// One page of a list response: the objects on this page plus an optional token for the next.
pub struct RestListPage {
    /// The (file) objects on this page. Directories are filtered out, since
    /// [`ObjectStore::list`](crate::object_store::ObjectStore::list) yields only objects.
    pub objects: Vec<ObjectMeta>,
    /// Opaque token to fetch the next page, or `None` when this is the last page.
    pub next_page_token: Option<String>,
}

/// Per-backend HTTP/JSON settings for the REST file store.
///
/// Names URL path prefixes and list-response JSON fields so the store can talk to a REST file API
/// without service-specific code. The HTTP transport supplies credentials.
#[derive(Debug, Clone, serde::Deserialize)]
pub struct RestEndpointConfig {
    /// Path prefix for file (object) operations; the URL is `{base_url}/{files_prefix}/{path}`.
    pub files_prefix: String,
    /// Path prefix for directory (list) operations.
    pub directories_prefix: String,
    /// Query-param name carrying the pagination token.
    pub page_token_param: String,
    /// Query-param name carrying the list start offset.
    pub start_from_param: String,
    /// Query-param name (value `"true"`) requesting a recursive listing.
    pub recursive_param: String,
    /// Query-param name controlling overwrite-vs-create on `PUT` (value `"true"`/`"false"`).
    pub overwrite_param: String,
    /// List-response JSON field holding the array of entries.
    pub contents_field: String,
    /// List-response JSON field holding the next-page token.
    pub next_page_token_field: String,
    /// Per-entry JSON field holding the path.
    pub entry_path_field: String,
    /// Per-entry JSON field holding the size in bytes.
    pub entry_size_field: String,
    /// Per-entry JSON field holding the directory flag; truthy entries are skipped, since
    /// [`ObjectStore::list`](crate::object_store::ObjectStore::list) yields only objects.
    pub entry_is_directory_field: String,
    /// Per-entry JSON field holding the last-modified time as epoch milliseconds.
    pub entry_last_modified_field: String,
    /// If set, every list-entry path must start with this prefix; it is stripped to yield the
    /// store-relative path, and an entry outside the prefix is rejected (a scope check). Use when
    /// the backend returns absolute keys but the store is rooted at a sub-path.
    pub entry_strip_prefix: Option<String>,
}

/// Join `base_url`, a path `prefix`, and a store-relative `path` into a single URL, trimming
/// stray slashes at each seam. Empty `prefix` or `path` segments are omitted so an empty prefix
/// does not produce a double slash (`{base}//{path}`).
fn join_url(base_url: &str, prefix: &str, path: &str) -> String {
    let mut segments = vec![base_url.trim_end_matches('/')];
    let prefix = prefix.trim_matches('/');
    if !prefix.is_empty() {
        segments.push(prefix);
    }
    let path = path.trim_start_matches('/');
    if !path.is_empty() {
        segments.push(path);
    }
    segments.join("/")
}

impl RestEndpointConfig {
    /// Build the URL for file (object) operations on `path`.
    pub fn file_url(&self, base_url: &str, path: &str) -> String {
        join_url(base_url, &self.files_prefix, path)
    }

    /// Build the URL for directory (list) operations on `path`.
    pub fn directory_url(&self, base_url: &str, path: &str) -> String {
        join_url(base_url, &self.directories_prefix, path)
    }

    /// Query parameters for a list request. `page_token` drives pagination; `start_from` is an
    /// optional offset (see
    /// [`ObjectStore::list_with_offset`](crate::object_store::ObjectStore::list_with_offset));
    /// `recursive` requests a recursive listing.
    pub fn list_query(
        &self,
        page_token: Option<&str>,
        start_from: Option<&str>,
        recursive: bool,
    ) -> Vec<(String, String)> {
        let mut q = Vec::new();
        if let Some(t) = page_token {
            q.push((self.page_token_param.clone(), t.to_string()));
        }
        if let Some(s) = start_from {
            q.push((self.start_from_param.clone(), s.to_string()));
        }
        if recursive {
            q.push((self.recursive_param.clone(), "true".to_string()));
        }
        q
    }

    /// Parse a list-response body into a [`RestListPage`].
    ///
    /// Entries **must** be ordered by ascending full path, and that order must hold *across*
    /// pages (a page's first entry sorts after the previous page's last).
    /// The REST file store relies on this for Delta log replay and does not
    /// re-sort: it checks the order as it streams pages and fails the listing with an error if an
    /// entry arrives out of order, rather than silently producing a wrong snapshot.
    pub fn parse_list(&self, body: &[u8]) -> ObjectStoreResult<RestListPage> {
        let root: serde_json::Value = serde_json::from_slice(body).map_err(generic_error)?;
        let mut objects = Vec::new();
        if let Some(entries) = root.get(&self.contents_field).and_then(|v| v.as_array()) {
            for entry in entries {
                let is_dir = entry
                    .get(&self.entry_is_directory_field)
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                if is_dir {
                    continue;
                }
                let Some(path) = entry.get(&self.entry_path_field).and_then(|v| v.as_str()) else {
                    return Err(generic_error(format!(
                        "list entry is missing the `{}` field",
                        self.entry_path_field
                    )));
                };
                let path = match &self.entry_strip_prefix {
                    Some(prefix) => match path.strip_prefix(prefix.as_str()) {
                        Some(rest) => rest.trim_start_matches('/'),
                        None => {
                            return Err(generic_error(format!(
                                "list entry `{path}` is outside the configured prefix `{prefix}`"
                            )));
                        }
                    },
                    None => path,
                };
                let size = match entry.get(&self.entry_size_field) {
                    None => 0,
                    Some(v) => v.as_u64().ok_or_else(|| {
                        generic_error(format!(
                            "list entry field `{}` is not a non-negative integer",
                            self.entry_size_field
                        ))
                    })?,
                };
                let last_modified = match entry.get(&self.entry_last_modified_field) {
                    None => chrono::DateTime::UNIX_EPOCH,
                    Some(v) => {
                        let ms = v.as_u64().ok_or_else(|| {
                            generic_error(format!(
                                "list entry field `{}` is not a non-negative integer",
                                self.entry_last_modified_field
                            ))
                        })?;
                        (std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_millis(ms))
                            .into()
                    }
                };
                // Fail loudly on an unparseable path rather than silently dropping it, so a
                // misbehaving backend cannot corrupt log replay with a partial listing.
                let location = Path::parse(path).map_err(|e| {
                    generic_error(format!("list entry path `{path}` is not a valid path: {e}"))
                })?;
                objects.push(ObjectMeta {
                    location,
                    last_modified,
                    size,
                    e_tag: None,
                    version: None,
                });
            }
        }
        let next_page_token = root
            .get(&self.next_page_token_field)
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string());
        Ok(RestListPage {
            objects,
            next_page_token,
        })
    }

    /// Query parameters for a `PUT`. `overwrite` selects overwrite-vs-create semantics via the
    /// configured [`overwrite_param`](Self::overwrite_param).
    pub fn put_query(&self, overwrite: bool) -> Vec<(String, String)> {
        vec![(self.overwrite_param.clone(), overwrite.to_string())]
    }
}

/// Tracks offset filtering and ordering across the pages of a REST directory listing.
pub struct RestListing {
    start_from: Option<String>,
    offset: Option<Path>,
    last_path: Option<Path>,
    token: Option<String>,
}

impl RestListing {
    /// An offset is exclusive and requests direct children. No offset requests a recursive list.
    pub fn new(prefix: &str, offset: Option<Path>) -> Self {
        let start_from = offset.as_ref().map(|path| {
            let raw = path.as_ref();
            if !prefix.is_empty()
                && let Some(leaf) = raw.strip_prefix(prefix)
            {
                return leaf.trim_start_matches('/').to_string();
            }
            raw.to_string()
        });
        Self {
            start_from,
            offset,
            last_path: None,
            token: None,
        }
    }

    /// The offset applies to the first page. A continuation token selects each subsequent page.
    pub fn query(&mut self, config: &RestEndpointConfig) -> Vec<(String, String)> {
        config.list_query(
            self.token.as_deref(),
            self.start_from.take().as_deref(),
            self.offset.is_none(),
        )
    }

    /// Current continuation token, used to distinguish a missing directory from a missing page.
    pub fn token(&self) -> Option<&str> {
        self.token.as_deref()
    }

    /// Records the response token and returns whether another page is needed.
    pub fn advance(&mut self, token: Option<String>) -> bool {
        self.token = token;
        self.token.is_some()
    }

    /// Returns whether to yield the object. Reports the first entry that violates ordering.
    pub fn accept(&mut self, path: &Path) -> ObjectStoreResult<bool> {
        if self.offset.as_ref().is_some_and(|off| path <= off) {
            return Ok(false);
        }
        if let Some(last) = &self.last_path
            && path < last
        {
            return Err(generic_error(format!(
                "REST listing returned out-of-order entry `{path}` after `{last}`; \
                 RestEndpointConfig must return lexicographically sorted paths"
            )));
        }
        self.last_path = Some(path.clone());
        Ok(true)
    }
}

/// Parse retry and create-verification settings for the REST object store.
pub fn write_retry_options(
    options: &std::collections::HashMap<String, String>,
) -> crate::KernelResult<(u32, bool)> {
    use crate::KernelError;
    const REST_BUILDER_OPTION_RETRY_MAX_RETRIES: &str = "retry.max_retries";
    const REST_BUILDER_OPTION_PUT_VERIFY_ON_AMBIGUOUS: &str = "put.verify_on_ambiguous";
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

    Ok((max_retries, verify))
}

/// Decode a strict lowercase boolean REST option.
pub fn parse_bool_option(key: &str, value: Option<&String>) -> crate::KernelResult<bool> {
    match value {
        None => Ok(false),
        Some(v) => match v.as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            other => Err(crate::KernelError::generic(format!(
                "invalid {key} `{other}`: expected `true` or `false`"
            ))),
        },
    }
}

/// Transport settings for a REST file store.
/// By default, server certificates are verified and no client certificate is sent. When
/// `cert_path`, `key_path`, and `ca_path` are all set, mutual TLS is enabled.
#[derive(Debug, Clone, Default)]
pub struct RestClientOptions {
    /// PEM client-certificate path. mTLS is enabled only when cert, key, and CA are all set.
    pub cert_path: Option<String>,
    /// PEM client-private-key path.
    pub key_path: Option<String>,
    /// PEM CA-bundle path used to verify the server.
    pub ca_path: Option<String>,
    /// Accept certificates whose names do not match the server hostname. Defaults to `false`.
    /// Certificate trust and validity checks remain enabled. Intended for test environments.
    /// With rustls, enabling this switches from the platform verifier to webpki, using a snapshot
    /// of system roots loaded by `rustls-native-certs` plus the configured `ca_path` certificate.
    pub allow_invalid_hostnames: bool,
    /// DNS overrides as `host=ip:port` entries: connect to the given address for `host`,
    /// bypassing the system resolver. Does not change TLS SNI or the hostname used for
    /// verification.
    pub dns_overrides: Vec<String>,
    /// Request timeout in seconds; `None` uses reqwest's default.
    pub timeout_secs: Option<u64>,
}
impl RestClientOptions {
    /// Parse the options received by a REST engine factory.
    pub fn parse(options: &std::collections::HashMap<String, String>) -> crate::KernelResult<Self> {
        Ok(RestClientOptions {
            cert_path: options.get("tls.cert_path").cloned(),
            key_path: options.get("tls.key_path").cloned(),
            ca_path: options.get("tls.ca_path").cloned(),
            allow_invalid_hostnames: parse_bool_option(
                "tls.allow_invalid_hostnames",
                options.get("tls.allow_invalid_hostnames"),
            )?,
            dns_overrides: options
                .get("tls.dns_override")
                .map(|s| s.split(',').map(str::to_string).collect())
                .unwrap_or_default(),
            timeout_secs: options
                .get("tls.timeout_secs")
                .map(|s| {
                    s.parse::<u64>().map_err(|e| {
                        crate::KernelError::generic(format!(
                            "invalid {} `{s}`: {e}",
                            "tls.timeout_secs"
                        ))
                    })
                })
                .transpose()?,
        })
    }

    /// Return the complete mTLS file set, rejecting a partially configured client identity.
    pub fn mtls_paths(&self) -> ObjectStoreResult<Option<(&str, &str, &str)>> {
        match (
            self.cert_path.as_deref(),
            self.key_path.as_deref(),
            self.ca_path.as_deref(),
        ) {
            (Some(cert), Some(key), Some(ca)) => Ok(Some((cert, key, ca))),
            (None, None, None) => Ok(None),
            _ => Err(generic_error(
                "partial mTLS config: cert_path, key_path, and ca_path must be set together (or all omitted)",
            )),
        }
    }

    /// Resolve configured override strings into host names and socket addresses.
    pub fn dns_entries(
        &self,
    ) -> impl Iterator<Item = ObjectStoreResult<(&str, std::net::SocketAddr)>> {
        self.dns_overrides
            .iter()
            .map(|v| v.trim())
            .filter(|v| !v.is_empty())
            .map(|entry| {
                let (host, addr) = entry.split_once('=').ok_or_else(|| {
                    generic_error(format!(
                        "invalid DNS override (expected `host=ip:port`): {entry}"
                    ))
                })?;
                Ok((host, addr.parse().map_err(generic_error)?))
            })
    }
}
