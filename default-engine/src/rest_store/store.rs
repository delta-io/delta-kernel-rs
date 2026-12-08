//! [`RestObjectStore`]: a generic REST/HTTP-backed
//! [`ObjectStore`](delta_kernel::object_store::ObjectStore). See the [module docs](super).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use delta_kernel::engine::rest::{
    RestEndpointConfig, RestRequest, RestResponse, RestStore, RestTransport, SendError,
};
use delta_kernel::object_store::path::Path;
use delta_kernel::object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as ObjectStoreResult,
};
use futures::stream::BoxStream;
use reqwest::Client;
use reqwest::header::HeaderMap;

use super::auth::AuthHeaderProvider;
use super::generic_error;

#[derive(Debug, Clone)]
struct NativeTransport {
    client: Client,
    auth: Arc<dyn AuthHeaderProvider>,
}

struct NativeResponse(reqwest::Response);

impl RestResponse for NativeResponse {
    fn status(&self) -> reqwest::StatusCode {
        self.0.status()
    }
    fn headers(&self) -> &HeaderMap {
        self.0.headers()
    }
    fn error_for_status(self) -> ObjectStoreResult<Self> {
        self.0.error_for_status().map(Self).map_err(generic_error)
    }
    async fn bytes(self) -> ObjectStoreResult<Bytes> {
        self.0.bytes().await.map_err(generic_error)
    }
}

impl RestTransport for NativeTransport {
    type Response = NativeResponse;

    async fn send(&self, request: RestRequest<'_>) -> Result<NativeResponse, SendError> {
        let mut headers = self.auth.headers().map_err(SendError::Terminal)?;
        if let Some(range) = request.range {
            headers.insert(reqwest::header::RANGE, range);
        }
        let mut req = self
            .client
            .request(request.method, request.url)
            .headers(headers);
        if !request.query.is_empty() {
            req = req.query(request.query);
        }
        if let Some(body) = request.body {
            req = req.body(body);
        }
        req.send().await.map(NativeResponse).map_err(|e| {
            if e.is_timeout()
                || e.is_connect()
                || ((e.is_request() || e.is_body()) && e.status().is_none())
            {
                SendError::Transient(generic_error(e))
            } else {
                SendError::Terminal(generic_error(e))
            }
        })
    }

    async fn sleep(&self, delay: Duration) {
        tokio::time::sleep(delay).await;
    }
}

/// REST file store backed by the default HTTP client.
#[derive(Debug, Clone)]
pub struct RestObjectStore(RestStore<NativeTransport>);

impl std::fmt::Display for RestObjectStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl RestObjectStore {
    /// Create an authenticated store for the configured REST file API.
    pub fn new(
        base_url: impl Into<String>,
        client: Client,
        auth: Arc<dyn AuthHeaderProvider>,
        config: Arc<RestEndpointConfig>,
    ) -> Self {
        Self(RestStore::new(
            base_url,
            NativeTransport { client, auth },
            config,
        ))
    }
    /// Retry transient failures on idempotent requests up to `n` times.
    pub fn with_max_retries(self, n: u32) -> Self {
        Self(self.0.with_max_retries(n))
    }
    /// Read back a create on an ambiguous outcome to establish whether the write landed.
    pub fn with_verify_on_ambiguous(self, verify: bool) -> Self {
        Self(self.0.with_verify_on_ambiguous(verify))
    }
}

#[async_trait]
impl ObjectStore for RestObjectStore {
    async fn get_opts(&self, location: &Path, options: GetOptions) -> ObjectStoreResult<GetResult> {
        self.0.get_opts(location, options).await
    }
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> ObjectStoreResult<PutResult> {
        self.0.put_opts(location, payload, opts).await
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        self.0.list(prefix)
    }
    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        self.0.list_with_offset(prefix, offset)
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, ObjectStoreResult<Path>>,
    ) -> BoxStream<'static, ObjectStoreResult<Path>> {
        self.0.delete_stream(locations)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> ObjectStoreResult<ListResult> {
        self.0.list_with_delimiter(prefix).await
    }
    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
        self.0.put_multipart_opts(location, opts).await
    }
    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> ObjectStoreResult<()> {
        self.0.copy_opts(from, to, options).await
    }
}
