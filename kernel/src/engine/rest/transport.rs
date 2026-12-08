//! Transport boundary for the REST file store.
use std::fmt::Debug;
use std::future::Future;
use std::time::Duration;

use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, StatusCode};

use crate::object_store::{Error, Result};

/// One HTTP exchange. A transport attaches current authentication headers on every attempt.
pub struct RestRequest<'a> {
    /// HTTP method for this attempt.
    pub method: Method,
    /// Endpoint URL before adding query parameters.
    pub url: &'a str,
    /// Query parameters to append using URL form encoding.
    pub query: &'a [(String, String)],
    /// Optional Range header, overriding any value supplied by the transport.
    pub range: Option<HeaderValue>,
    /// Payload for an upload, including zero-length uploads.
    pub body: Option<Bytes>,
}

/// A transport distinguishes a connection that can be retried from a terminal request failure.
pub enum SendError {
    /// A connection or timeout failure eligible for retry.
    Transient(Error),
    /// A request that failed before sending or cannot be retried.
    Terminal(Error),
}

/// Headers are available before body I/O, so failed statuses can be handled without reading a body.
pub trait RestResponse: Sized + Send {
    /// HTTP response status.
    fn status(&self) -> StatusCode;
    /// Headers returned by the server.
    fn headers(&self) -> &HeaderMap;
    /// Convert HTTP client/server errors to the transport's diagnostic, retaining the request URL.
    fn error_for_status(self) -> Result<Self>;
    /// Read the response body once.
    fn bytes(self) -> impl Future<Output = Result<Bytes>> + Send;
}

/// Perform a single exchange or wait for the requested delay. The store owns retry and write
/// policy.
pub trait RestTransport: Clone + Debug + Send + Sync + 'static {
    /// Response returned by a completed exchange.
    type Response: RestResponse;
    /// Send one request with the current authentication material.
    fn send(
        &self,
        request: RestRequest<'_>,
    ) -> impl Future<Output = std::result::Result<Self::Response, SendError>> + Send;
    /// Wait before the next attempt.
    fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + Send;
}
