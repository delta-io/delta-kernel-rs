use std::backtrace::Backtrace;
use std::iter;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use rstest::rstest;
use url::Url;

use super::*;
use crate::coroutine::{Cursor, Page, PageRequest};
use crate::engine::sync::SyncEngine;
use crate::plans::{Operation, PlanBuilder, PlanExecutor, PlanResult};
use crate::schema::{ToSchema, schema_ref};
use crate::unit_test_utils::assert_result_error_with_message;
use crate::{Engine, EngineData, FileMeta};

const PATH: &str = "memory:///commit.json";

struct QueryExecutor<F>(F);

impl<F: Fn(Plan) -> KernelResult<PlanResult> + Send + Sync + 'static> PlanExecutor
    for QueryExecutor<F>
{
    fn execute_op(&self, _: Operation) -> KernelResult<PlanResult> {
        panic!("the driver must call execute_plan")
    }

    fn execute_plan(&self, plan: Plan) -> KernelResult<PlanResult> {
        (self.0)(plan)
    }
}

fn file_meta_plan() -> KernelResult<Plan> {
    PlanBuilder::values(
        FileMeta::schema_ref().clone(),
        vec![vec![PATH.into(), 12i64.into(), 7i64.into()]],
    )?
    .build()
}

fn file_meta_query() -> KernelResult<StaticWorkflow<FileMeta>> {
    let plan = file_meta_plan()?;
    Ok(static_workflow!(|channel| execute_query_plan_into(
        channel, plan
    )))
}

fn file_meta_batch(size: i64) -> KernelResult<Box<dyn EngineData>> {
    SyncEngine::new().evaluation_handler().create_many(
        FileMeta::schema_ref().clone(),
        vec![vec![PATH.into(), size.into(), 7i64.into()]],
    )
}

#[test]
fn typed_query_rejects_mismatched_schema_before_prepare() -> KernelResult<()> {
    let plan = PlanBuilder::values(schema_ref! { not_null "id": LONG }, vec![vec![1i64.into()]])?
        .build()?;
    let mut workflow: StaticWorkflow<FileMeta> =
        static_workflow!(|channel| execute_query_plan_into(channel, plan));
    assert_result_error_with_message(
        workflow.try_advance().map(|_| ()),
        "Plan output schema does not match requested schema",
    );
    Ok(())
}

#[rstest]
#[case::prepare(true)]
#[case::pull(false)]
fn plan_driver_delivers_cancellation_and_abandons_workflow(
    #[case] cancel_on_prepare: bool,
    #[values(false, true)] request_more: bool,
) -> KernelResult<()> {
    // GIVEN: an executor that cancels on prepare or on the first pull.
    let pulls = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let executor = QueryExecutor({
        let pulls = pulls.clone();
        let calls = calls.clone();
        move |_: Plan| {
            calls.fetch_add(1, Ordering::Relaxed);
            let cancelled = || KernelError::Backtraced {
                source: Box::new(KernelError::Cancelled),
                backtrace: Box::new(Backtrace::disabled()),
            };
            if cancel_on_prepare {
                return Err(cancelled());
            }
            let pulls = pulls.clone();
            Ok(PlanResult::Data(Box::new(iter::from_fn(move || {
                assert_eq!(pulls.fetch_add(1, Ordering::Relaxed), 0);
                Some(Err(cancelled()))
            }))))
        }
    });

    // WHEN: the workflow catches the failed request and succeeds or requests more work.
    let plan = file_meta_plan()?;
    let observed = Arc::new(AtomicBool::new(false));
    let workflow: StaticWorkflow<()> = static_workflow!({
        let observed = observed.clone();
        async move |channel: &Channel| {
            let result = match channel.prepare_paged(plan.clone()).await {
                Ok(cursor) => {
                    assert!(!cancel_on_prepare);
                    channel.next_page(cursor).await.map(drop)
                }
                Err(error) => {
                    assert!(cancel_on_prepare);
                    Err(error)
                }
            };
            let Err(error) = result else {
                panic!("expected cancellation as a request error, not a page item");
            };
            assert!(matches!(error.without_backtrace(), KernelError::Cancelled));
            observed.store(true, Ordering::Relaxed);

            if request_more {
                let _ = channel.prepare_paged(plan).await;
                panic!("workflow resumed after its cleanup poll");
            }
            Ok(())
        }
    });
    let result = drive_with_plan_executor(&executor, workflow);

    // THEN: the workflow observes cancellation, but the caller gets the wrapped error and no
    // further work reaches the executor.
    assert!(observed.load(Ordering::Relaxed));
    let Err(KernelError::Backtraced { source, .. }) = result else {
        panic!("expected wrapped cancellation, got {result:?}");
    };
    assert!(matches!(*source, KernelError::Cancelled));
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(
        pulls.load(Ordering::Relaxed),
        usize::from(!cancel_on_prepare)
    );
    Ok(())
}

#[rstest]
#[case::malformed_second_row(&[12, -1], false, "Write returned negative file size")]
#[case::item_error(&[12], true, "batch failed")]
fn plan_driver_stops_pulling_at_first_output_error(
    #[case] sizes: &'static [i64],
    #[case] emit_error: bool,
    #[case] message: &str,
) -> KernelResult<()> {
    // GIVEN: an override that yields metadata batches and can fail before exhausting the stream.
    let pulls = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let executor = QueryExecutor({
        let pulls = pulls.clone();
        let calls = calls.clone();
        move |_: Plan| {
            calls.fetch_add(1, Ordering::Relaxed);
            let pulls = pulls.clone();
            Ok(PlanResult::Data(Box::new(iter::from_fn(move || {
                let index = pulls.fetch_add(1, Ordering::Relaxed);
                assert!(index < 2, "pulled another batch after the error");
                match sizes.get(index) {
                    Some(&size) => Some(file_meta_batch(size)),
                    None if emit_error => Some(Err(KernelError::generic("batch failed"))),
                    None => None,
                }
            }))))
        }
    });

    // WHEN: the synchronous driver runs the typed query.
    let result = drive_with_plan_executor(&executor, file_meta_query()?);

    // THEN: it calls the override once and stops when the second pull causes an output error.
    assert_result_error_with_message(result, message);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(pulls.load(Ordering::Relaxed), 2);
    Ok(())
}

#[test]
fn typed_query_reads_empty_live_page_and_final_payload() -> KernelResult<()> {
    // GIVEN: a typed query whose connector controls the page boundaries.
    let mut workflow = file_meta_query()?;
    let WorkflowStep::Request(Request::ExecutePlan(PlanRequest::Query(PageRequest::Prepare(
        _plan,
        reply,
    )))) = workflow.try_advance()?
    else {
        panic!("expected query preparation");
    };
    reply.send(Ok(Cursor::new(1u8)));

    // WHEN: the connector returns an empty page with a continuation.
    let WorkflowStep::Request(Request::ExecutePlan(PlanRequest::Query(PageRequest::Next(
        cursor,
        reply,
    )))) = workflow.try_advance()?
    else {
        panic!("expected first page request");
    };
    assert_eq!(cursor.into_inner::<u8>()?, 1);
    reply.send(Ok(Page::new(vec![], Some(Cursor::new(2u8)))));

    // THEN: the workflow requests the next page and decodes its data before finishing.
    let WorkflowStep::Request(Request::ExecutePlan(PlanRequest::Query(PageRequest::Next(
        cursor,
        reply,
    )))) = workflow.try_advance()?
    else {
        panic!("expected second page request");
    };
    assert_eq!(cursor.into_inner::<u8>()?, 2);
    reply.send(Ok(Page::new(vec![file_meta_batch(12)], None)));
    let WorkflowStep::Done(file_meta) = workflow.try_advance()? else {
        panic!("expected completion");
    };
    assert_eq!(
        file_meta,
        FileMeta::new(
            Url::parse(PATH)?,
            7,  /* last_modified */
            12  /* size */
        )
    );
    Ok(())
}
