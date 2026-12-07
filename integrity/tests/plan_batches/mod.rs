use std::sync::Mutex;

use delta_kernel::plans::{Operation, PlanExecutor, PlanResult};
use delta_kernel::{EngineData, KernelResult};

type PlanBatches = Vec<KernelResult<Box<dyn EngineData>>>;

pub(super) struct BatchExecutor(pub(super) Mutex<Option<PlanBatches>>);

impl PlanExecutor for BatchExecutor {
    fn execute_op(&self, operation: Operation) -> KernelResult<PlanResult> {
        assert!(matches!(operation, Operation::QueryPlan(_)));
        Ok(PlanResult::Data(Box::new(
            self.0.lock().unwrap().take().unwrap().into_iter(),
        )))
    }
}
