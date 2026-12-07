//! Kernel's connector [`Request`]s and their operation payloads.
//!
//! Variants are added in lockstep with connector support and the Kernel operations that issue them.

use derive_more::From;

use crate::coroutine::{PageRequest, PagedOperation};
#[cfg(feature = "declarative-plans")]
pub use crate::plans::Operation as PlanOperation;
use crate::{EngineData, KernelResult};

/// Operations Kernel can request from a connector.
#[derive(From)]
pub enum Request {
    /// Execute a declarative plan operation.
    ExecutePlan(PlanRequest),
}

/// Declarative plan operations with result-specific reply types.
pub enum PlanRequest {
    /// Executes a query plan in connector-selected pages.
    Query(PageRequest<PlanOperation>),
}

impl From<PageRequest<PlanOperation>> for Request {
    fn from(request: PageRequest<PlanOperation>) -> Self {
        Self::ExecutePlan(PlanRequest::Query(request))
    }
}

impl PagedOperation for PlanOperation {
    type Page = Vec<KernelResult<Box<dyn EngineData>>>;
}

/// Uninhabited plan operation used when declarative plans are disabled.
#[cfg(not(feature = "declarative-plans"))]
pub enum PlanOperation {}
