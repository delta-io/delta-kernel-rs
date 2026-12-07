use std::borrow::Borrow;
use std::future::poll_fn;
use std::ops::Deref;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use futures::future::{Either, join, select};
use futures::stream::{FuturesUnordered, StreamExt as _};
use rstest::rstest;
use tracing::field::Empty;
use tracing::info_span;
use url::Url;

use super::generator::{generator, generator_fn};
use super::*;
use crate::metrics::MetricEvent;
use crate::unit_test_utils::{
    CapturingReporter, assert_result_error_with_message, install_thread_local_metrics_reporter,
};
use crate::{Error, FileSlice, KernelError};

enum Request {
    ReadSmallFile(FileSlice, Reply<Option<Bytes>>),
}

#[derive(Clone, Copy)]
enum ReplyOutcome {
    Ok,
    Err,
    Drop,
}

#[test]
fn static_workflow_is_send() {
    fn assert_send<T: Send>(_: T) {}

    let workflow: StaticWorkflow<Request, ()> =
        crate::coroutine::static_workflow!(Request, |_channel| std::future::ready(Ok(())));

    assert_send(workflow);
}

#[test]
fn static_coroutine_is_send() {
    fn assert_send<T: Send>(_: T) {}

    let coroutine: StaticCoroutine<Request, ()> =
        static_coroutine!(Request, |_channel| std::future::ready(Ok(())));

    assert_send(coroutine);
}

#[tokio::test(flavor = "multi_thread")]
async fn async_generator_resumes_after_cross_task_reply() {
    // GIVEN: A coroutine that requests a read before yielding the length of the reply.
    let location = Url::parse("memory:///async-generator").unwrap();
    let mut generator = static_coroutine!(Request, async move |channel| {
        let bytes = channel
            .exchange((location, None), Request::ReadSmallFile)
            .await?
            .ok_or_else(|| KernelError::generic("empty read"))?;
        channel.yield_item(bytes.len()).await
    });
    let CoroutineStep::Request(Request::ReadSmallFile(_file, reply)) =
        generator.advance().await.unwrap()
    else {
        panic!("generator did not produce its request");
    };

    // WHEN: A different task sends the reply while the driver awaits the next step.
    let reply_task = tokio::spawn(async move {
        tokio::task::yield_now().await;
        reply.send(Ok(Some(Bytes::from_static(b"response"))));
    });

    // THEN: The coroutine resumes and yields the reply length.
    let CoroutineStep::Yield(output) = generator.advance().await.unwrap() else {
        panic!("generator did not yield");
    };
    reply_task.await.unwrap();
    assert_eq!(output, 8);
}

#[rstest]
#[case::single(1)]
#[case::concurrent(2)]
fn selectively_polled_yields_resume_after_delivery(#[case] count: u32) {
    // GIVEN: A producer whose scheduler polls pending children only when they wake.
    let mut coroutine = static_coroutine!(Request, async move |channel| {
        let mut children = FuturesUnordered::new();
        for item in 0..count {
            children.push(channel.yield_item(item));
        }
        while let Some(result) = children.next().await {
            result?;
        }
        Ok(())
    });

    // WHEN: The driver takes one item from each child.
    let mut items = Vec::new();
    for _ in 0..count {
        let CoroutineStep::Yield(item) = coroutine.try_advance().unwrap() else {
            panic!("expected a yielded item");
        };
        items.push(item);
    }

    // THEN: Each child yielded once, and all children can finish on the next step.
    items.sort_unstable();
    let expected: Vec<_> = (0..count).collect();
    assert_eq!(items, expected);
    assert!(matches!(
        coroutine.try_advance().unwrap(),
        CoroutineStep::Done(())
    ));
}

#[test]
fn concurrent_yields_are_drained_before_generator_resumes() {
    // GIVEN: A coroutine that offers two yields before it can resume.
    let resumed = Arc::new(AtomicBool::new(false));
    let generator_resumed = Arc::clone(&resumed);
    let mut generator = static_coroutine!(Request, async move |channel| {
        let (first, second) = join(channel.yield_item(1), channel.yield_item(2)).await;
        first?;
        second?;
        generator_resumed.store(true, Ordering::Relaxed);
        Ok(3)
    });

    // WHEN: The driver advances to the first yield.
    // THEN: It receives the first item without letting the coroutine resume.
    assert!(matches!(
        generator.try_advance().unwrap(),
        CoroutineStep::Yield(1)
    ));
    assert!(!resumed.load(Ordering::Relaxed));

    // WHEN: The driver advances again.
    // THEN: It drains the second item without letting the coroutine resume.
    assert!(matches!(
        generator.try_advance().unwrap(),
        CoroutineStep::Yield(2)
    ));
    assert!(!resumed.load(Ordering::Relaxed));

    // WHEN: The driver advances with no pending yield.
    // THEN: The coroutine resumes and produces its terminal output.
    assert!(matches!(
        generator.try_advance().unwrap(),
        CoroutineStep::Done(3)
    ));
    assert!(resumed.load(Ordering::Relaxed));
}

#[test]
fn dropped_yield_future_remains_committed_before_terminal_output() {
    // GIVEN: A coroutine that polls a yield future once and completes without awaiting it.
    let mut generator = static_coroutine!(Request, async move |channel| {
        let mut offered = pin!(channel.yield_item("item"));
        poll_fn(|context| {
            assert!(offered.as_mut().poll(context).is_pending());
            Poll::Ready(())
        })
        .await;
        Ok(42)
    });

    // WHEN: The driver advances the coroutine to completion.
    // THEN: It receives the committed item before the terminal output.
    assert!(matches!(
        generator.try_advance().unwrap(),
        CoroutineStep::Yield("item")
    ));
    assert!(matches!(
        generator.try_advance().unwrap(),
        CoroutineStep::Done(42)
    ));
}

#[test]
fn parent_intercepts_child_items_while_child_io_reaches_connector() {
    // GIVEN: A workflow that consumes items from a child generator sharing its request channel.
    async fn parent(channel: &Channel<Request>) -> KernelResult<Vec<Bytes>> {
        let first = Url::parse("memory:///first")?;
        let second = Url::parse("memory:///second")?;
        let mut child = generator!(channel, async move |channel| {
            for location in [first, second] {
                let item = channel
                    .exchange((location, None), Request::ReadSmallFile)
                    .await?
                    .ok_or_else(|| KernelError::generic("empty read"))?;
                channel.yield_item(item).await?;
            }
            Ok(())
        });
        let mut items = Vec::new();
        while let Some(item) = child.next().await? {
            items.push(item);
        }
        Ok(items)
    }

    // WHEN: The driver answers each request with the bytes of its path.
    let mut connector_inputs = Vec::new();
    let mut workflow = workflow!(Request, |channel| parent(channel));
    let output = loop {
        match workflow.try_advance().unwrap() {
            WorkflowStep::Done(output) => break output,
            WorkflowStep::Request(Request::ReadSmallFile((location, range), reply)) => {
                assert_eq!(range, None);
                connector_inputs.push(location.path().to_string());
                reply.send(Ok(Some(Bytes::copy_from_slice(location.path().as_bytes()))));
            }
        }
    };

    // THEN: The driver sees both requests and receives the child items in the workflow output.
    assert_eq!(connector_inputs, vec!["/first", "/second"]);
    assert_eq!(
        output,
        vec![
            Bytes::from_static(b"/first"),
            Bytes::from_static(b"/second")
        ]
    );
}

#[test]
fn join_style_inner_requests_surface_before_any_reply() {
    // GIVEN: A generator that awaits two reads on its parent workflow's channel.
    let source = generator_fn!(async move |channel| {
        let first = channel.exchange(
            (Url::parse("memory:///first")?, None),
            Request::ReadSmallFile,
        );
        let second = channel.exchange(
            (Url::parse("memory:///second")?, None),
            Request::ReadSmallFile,
        );
        let (first, second) = join(first, second).await;
        first?;
        second?;
        channel.yield_item(0).await?;
        channel.yield_item(1).await
    });
    let mut workflow = workflow!(Request, async move |channel| {
        let mut view = source.bind(channel);
        let mut items = Vec::new();
        while let Some(item) = view.next().await? {
            items.push(item);
        }
        Ok(items)
    });

    // WHEN: The driver takes both requests before sending either reply.
    let mut replies = Vec::new();
    for path in ["memory:///first", "memory:///second"] {
        let WorkflowStep::Request(Request::ReadSmallFile((url, _), reply)) =
            workflow.try_advance().unwrap()
        else {
            panic!("expected an outstanding read for {path}");
        };
        assert_eq!(url.as_str(), path);
        replies.push(reply);
    }
    assert!(matches!(
        workflow.try_advance(),
        Err(KernelError::WouldBlock)
    ));
    for reply in replies {
        reply.send(Ok(Some(Bytes::new())));
    }

    // THEN: The workflow collects both items and completes.
    let WorkflowStep::Done(items) = workflow.try_advance().unwrap() else {
        panic!("parent workflow did not complete");
    };
    assert_eq!(items, [0, 1]);
}

#[test]
fn generator_fn_erasure_preserves_requests_and_items() {
    // GIVEN: An erased generator that requests a read and yields the reply length.
    let items = generator_fn!(async move |channel| {
        let bytes = channel
            .exchange(
                (Url::parse("memory:///boxed")?, None),
                Request::ReadSmallFile,
            )
            .await?
            .ok_or_else(|| KernelError::generic("empty read"))?;
        channel.yield_item(bytes.len()).await
    });
    let mut generator = Coroutine::from_generator(items);

    // WHEN: The driver advances the coroutine and replies to the request.
    let CoroutineStep::Request(Request::ReadSmallFile(_, reply)) = generator.try_advance().unwrap()
    else {
        panic!("generator did not request a read");
    };
    reply.send(Ok(Some(Bytes::from_static(b"boxed"))));

    // THEN: It receives the item and terminal step, and advancing further fails.
    assert!(matches!(
        generator.try_advance().unwrap(),
        CoroutineStep::Yield(5)
    ));
    assert!(matches!(
        generator.try_advance().unwrap(),
        CoroutineStep::Done(())
    ));
    assert_result_error_with_message(generator.try_advance(), "advanced after completion");
}

#[test]
fn channel_taking_generator_supports_static_and_borrowed_state() {
    // GIVEN: A generator body that accepts a channel and a prefix by ownership or by borrow.
    fn operation<'a>(
        channel: impl Deref<Target = Channel<Request>> + Send + 'a,
        prefix: impl Borrow<str> + Send + 'a,
    ) -> GeneratorBody<'a, String> {
        generator!(channel, async move |channel| {
            channel
                .yield_item(format!("{} item", prefix.borrow()))
                .await?;
            assert!(!prefix.borrow().is_empty());
            Ok(())
        })
    }

    // WHEN: A static coroutine wraps the body with an owned channel and prefix.
    let mut generator =
        StaticCoroutine::new(move |channel| operation(channel, String::from("root")));

    // THEN: The driver receives the item and terminal step.
    assert!(matches!(
        generator.try_advance().unwrap(),
        CoroutineStep::Yield(ref item) if item == "root item"
    ));
    assert!(matches!(
        generator.try_advance().unwrap(),
        CoroutineStep::Done(())
    ));

    // WHEN: A workflow drives the same body with its channel and a local prefix.
    async fn parent(channel: &Channel<Request>) -> KernelResult<Vec<String>> {
        let prefix = "scoped".to_string();
        let mut child = operation(channel, prefix.as_str());
        let mut items = Vec::new();
        while let Some(item) = child.next().await? {
            items.push(item);
        }
        Ok(items)
    }
    let mut workflow = workflow!(Request, |channel| parent(channel));

    // THEN: The workflow collects the item from the borrowed prefix.
    let WorkflowStep::Done(items) = workflow.try_advance().unwrap() else {
        panic!("parent workflow did not complete");
    };
    assert_eq!(items, ["scoped item"]);
}

#[test]
fn static_coroutine_try_advance_before_request_reply_would_block() {
    // GIVEN: An unpolled coroutine that requests one read before completion.
    let ran = Arc::new(AtomicBool::new(false));
    let generator_ran = Arc::clone(&ran);
    let location = Url::parse("memory:///item").unwrap();
    let mut generator: StaticCoroutine<Request, ()> =
        static_coroutine!(Request, async move |channel| {
            generator_ran.store(true, Ordering::Relaxed);
            channel
                .exchange((location, None), Request::ReadSmallFile)
                .await?;
            Ok(())
        });
    assert!(!ran.load(Ordering::Relaxed));

    // WHEN: The driver begins the operation and receives the read request.
    let CoroutineStep::Request(Request::ReadSmallFile(_file, reply)) =
        generator.try_advance().unwrap()
    else {
        panic!("generator did not request a read");
    };

    // THEN: The coroutine has run and cannot advance while the reply is outstanding.
    assert!(ran.load(Ordering::Relaxed));
    assert!(matches!(
        generator.try_advance(),
        Err(KernelError::WouldBlock)
    ));

    // WHEN: The driver replies to the request.
    reply.send(Ok(Some(Bytes::new())));

    // THEN: The coroutine completes on the next advance.
    assert!(matches!(
        generator.try_advance().unwrap(),
        CoroutineStep::Done(())
    ));
}

#[test]
fn sync_driver_supports_borrowed_workflow_state() -> KernelResult<()> {
    let value = String::from(" and borrowed state");
    let value = value.as_str();
    let location = Url::parse("memory:///request").unwrap();
    let workflow = workflow!(Request, async move |channel| {
        let bytes = channel
            .exchange((location, None), Request::ReadSmallFile)
            .await?
            .ok_or_else(|| KernelError::generic("empty read"))?;
        Ok(bytes.len() + value.len())
    });
    let length = drive_workflow!(workflow, |request| match request {
        Request::ReadSmallFile((location, _), reply) => {
            reply.send(Ok(Some(Bytes::copy_from_slice(location.path().as_bytes()))));
        }
    });
    assert_eq!(length, "/request and borrowed state".len());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn async_workflow_resumes_after_cross_task_reply() {
    let location = Url::parse("memory:///async-task").unwrap();
    let mut workflow = workflow!(Request, |channel| channel
        .exchange((location, None), Request::ReadSmallFile));
    let WorkflowStep::Request(Request::ReadSmallFile(_file, reply)) =
        workflow.advance().await.unwrap()
    else {
        panic!("workflow did not produce its request");
    };
    let reply_task = tokio::spawn(async move {
        tokio::task::yield_now().await;
        reply.send(Ok(Some(Bytes::from_static(b"response"))));
    });

    let WorkflowStep::Done(output) = workflow.advance().await.unwrap() else {
        panic!("workflow did not complete");
    };
    reply_task.await.unwrap();
    assert_eq!(output, Some(Bytes::from_static(b"response")));
}

#[tokio::test]
async fn selectively_polled_channel_futures_keep_every_request_live() -> KernelResult<()> {
    // GIVEN: A workflow that waits for replies through a selectively polled stream.
    let first = Url::parse("memory:///first").unwrap();
    let second = Url::parse("memory:///second").unwrap();
    let workflow = workflow!(Request, async move |channel| {
        let mut reads = FuturesUnordered::new();
        reads.push(channel.exchange((first, None), Request::ReadSmallFile));
        reads.push(channel.exchange((second, None), Request::ReadSmallFile));
        let mut lengths = Vec::new();
        while let Some(bytes) = reads.next().await {
            lengths.push(
                bytes?
                    .ok_or_else(|| KernelError::generic("empty read"))?
                    .len(),
            );
        }
        Ok(lengths)
    });

    // WHEN: The driver answers each request with the bytes of its path.
    let mut requests = 0;
    let mut lengths = drive_workflow_async!(workflow, |request| match request {
        Request::ReadSmallFile((location, _), reply) => {
            requests += 1;
            reply.send(Ok(Some(Bytes::copy_from_slice(location.path().as_bytes()))));
        }
    });

    // THEN: The workflow receives both replies.
    lengths.sort_unstable();
    assert_eq!(requests, 2);
    assert_eq!(lengths, [6, 7]);
    Ok(())
}

#[test]
fn workflow_try_advance_before_reply_would_block() {
    let ran = Arc::new(AtomicBool::new(false));
    let workflow_ran = Arc::clone(&ran);
    let location = Url::parse("memory:///async-task").unwrap();
    let mut workflow = workflow!(Request, async move |channel| {
        workflow_ran.store(true, Ordering::Relaxed);
        channel
            .exchange((location, None), Request::ReadSmallFile)
            .await
    });
    assert!(!ran.load(Ordering::Relaxed));
    let WorkflowStep::Request(Request::ReadSmallFile(_file, reply)) =
        workflow.try_advance().unwrap()
    else {
        panic!("workflow did not produce its request");
    };
    assert!(ran.load(Ordering::Relaxed));
    assert!(matches!(
        workflow.try_advance(),
        Err(KernelError::WouldBlock)
    ));
    reply.send(Ok(Some(Bytes::new())));
    assert!(matches!(
        workflow.try_advance().unwrap(),
        WorkflowStep::Done(_)
    ));
    assert_result_error_with_message(workflow.try_advance(), "advanced after completion");
}

#[test]
fn try_advance_would_block_then_finishes_in_the_chosen_error_type() {
    async fn read(channel: &Channel<Request>, location: Url) -> crate::Result<Option<Bytes>> {
        Ok(channel
            .exchange((location, None), Request::ReadSmallFile)
            .await?)
    }

    // GIVEN: A scoped workflow that forwards a future returning the top-level error.
    let location = Url::parse("memory:///request").unwrap();
    let mut workflow = workflow!(Request, |channel| read(channel, location));
    let WorkflowStep::Request(Request::ReadSmallFile(_, reply)) = workflow.try_advance().unwrap()
    else {
        panic!("workflow did not offer its request");
    };

    // WHEN: The driver tries to advance with no reply.
    let waiting = workflow.try_advance();

    // THEN: The workflow returns a wrapped WouldBlock without completing.
    assert!(matches!(
        waiting,
        Err(Error::Kernel(KernelError::WouldBlock))
    ));

    // WHEN: The driver drops the reply and advances.
    drop(reply);

    // THEN: The wrapped rejection is terminal.
    assert!(matches!(
        workflow.try_advance(),
        Err(Error::Kernel(KernelError::RequestRejected))
    ));
    assert_result_error_with_message(workflow.try_advance(), "advanced after completion");
}

#[test]
fn ready_reply_can_cancel_queued_request_before_driver_acceptance() {
    // GIVEN: A workflow with two competing requests and a follow-up to the winning reply.
    let first = Url::parse("memory:///winner").unwrap();
    let second = Url::parse("memory:///discard").unwrap();
    let follow_up = Url::parse("memory:///follow-up").unwrap();
    let mut workflow = workflow!(Request, async move |channel| {
        {
            let first = pin!(channel.exchange((first, None), Request::ReadSmallFile));
            let second = pin!(channel.exchange((second, None), Request::ReadSmallFile));
            match select(first, second).await {
                Either::Left((bytes, _)) => bytes?,
                Either::Right(_) => panic!("the driver replied to the wrong request"),
            };
        }
        channel
            .exchange((follow_up, None), Request::ReadSmallFile)
            .await
    });
    let WorkflowStep::Request(Request::ReadSmallFile((location, _), reply)) =
        workflow.try_advance().unwrap()
    else {
        panic!("workflow did not offer its first request");
    };
    assert_eq!(location.path(), "/winner");

    // WHEN: The driver answers the first request and immediately advances.
    reply.send(Ok(None));
    let step = workflow.try_advance().unwrap();

    // THEN: The driver skips the cancelled request and receives the follow-up.
    let WorkflowStep::Request(Request::ReadSmallFile((location, _), reply)) = step else {
        panic!("workflow did not offer its follow-up request");
    };
    assert_eq!(location.path(), "/follow-up");
    let response = Bytes::from_static(b"follow-up");
    reply.send(Ok(Some(response.clone())));
    assert!(matches!(
        workflow.try_advance(),
        Ok(WorkflowStep::Done(Some(bytes))) if bytes == response
    ));
    assert_result_error_with_message(workflow.try_advance(), "advanced after completion");
}

#[rstest]
#[case::ok(ReplyOutcome::Ok)]
#[case::err(ReplyOutcome::Err)]
#[case::drop(ReplyOutcome::Drop)]
fn reporting_span_tracks_single_reply_outcome(#[case] outcome: ReplyOutcome) {
    // GIVEN: A workflow that captures a reporting span at construction.
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    // Any lifecycle span with `report` works; this is not a CRC-read test.
    let span = info_span!("crc_read_completed", report = Empty);
    let location = Url::parse("memory:///toy").unwrap();
    let mut workflow = span.in_scope(|| {
        workflow!(Request, |channel| channel
            .exchange((location, None), Request::ReadSmallFile))
    });
    drop(span);

    // WHEN: The driver completes, fails, or abandons the workflow outside that span.
    let WorkflowStep::Request(Request::ReadSmallFile(_file, reply)) =
        workflow.try_advance().unwrap()
    else {
        panic!("toy workflow should suspend once on ReadSmallFile");
    };
    match outcome {
        ReplyOutcome::Ok => {
            reply.send(Ok(Some(Bytes::from_static(b"ok"))));
            assert!(matches!(
                workflow.try_advance(),
                Ok(WorkflowStep::Done(Some(bytes))) if bytes.as_ref() == b"ok"
            ));
        }
        ReplyOutcome::Err => {
            let message = "connector failed the read";
            reply.send(Err(KernelError::generic(message)));
            assert!(matches!(
                workflow.try_advance(),
                Err(KernelError::Generic(actual)) if actual == message
            ));
        }
        ReplyOutcome::Drop => drop(reply),
    }
    drop(workflow);

    // THEN: The captured span reports exactly one event of the expected kind.
    let events = reporter.events();
    let expected = match outcome {
        ReplyOutcome::Ok => matches!(events.as_slice(), [MetricEvent::CrcReadSuccess(_)]),
        ReplyOutcome::Err | ReplyOutcome::Drop => {
            matches!(events.as_slice(), [MetricEvent::CrcReadFailure(_)])
        }
    };
    assert!(expected, "unexpected lifecycle events: {events:?}");
}

#[test]
fn reporting_span_marks_never_polled_workflow_abandoned() {
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let span = info_span!("crc_read_completed", report = Empty);
    let location = Url::parse("memory:///toy").unwrap();
    let workflow = span.in_scope(|| {
        workflow!(Request, |channel| channel
            .exchange((location, None), Request::ReadSmallFile))
    });
    drop(span);
    drop(workflow);

    let events = reporter.events();
    assert!(
        matches!(events.as_slice(), [MetricEvent::CrcReadFailure(_)]),
        "expected one CrcReadFailure; got: {events:?}"
    );
}

struct NumberPages;

impl PagedOperation for NumberPages {
    type Page = Vec<i32>;
}

#[test]
fn cursor_rejects_wrong_state_type() {
    let wrong_type = Cursor::<NumberPages>::new(0_usize);
    assert!(wrong_type.into_inner::<String>().is_err());
}
