//! Transport primitives for connector-driven coroutines.
//!
//! A connector-driven coroutine owns a [`Channel`] alongside the future or generator that posts
//! requests through it. Advancing the coroutine polls its body so it can start or resume running,
//! then checks the channel for requests offered by that poll.
//!
//! # Outbound request
//!
//! The coroutine body offloads a request by calling [`ChannelExchange::exchange`]. That call is
//! synchronous: it creates an [`Exchange`] in the [`Outbound`](ExchangeState::Outbound) state and
//! returns a [`Wait`] future that holds the strong reference to the `Exchange` (1). The body awaits
//! the `Wait`. Its first poll stores the task's [`Waker`], creates a `Weak` reference to the
//! `Exchange` upcast to `dyn` [`Accept`], [pushes](Channel::push) it onto the `Channel` (2), and
//! returns [`Poll::Pending`].
//!
//! The `Pending` result suspends the future and unwinds the poll stack up to the driver (3). The
//! driver calls [`Channel::pop`] (4). The pop upgrades the `Weak` reference and calls
//! [`Accept::accept`], which moves the `Exchange` to the [`Waiting`](ExchangeState::Waiting) state
//! and creates a `Weak` `dyn` [`Complete`] reference. The driver receives the request payload and
//! a [`Reply`] that wraps that `Complete` reference (5).
//!
#![doc = include_str!("doc/outbound-request.drawio.svg")]
//!
//! # Inbound response
//!
//! The connector answers by calling [`Reply::send`]. That call writes the response into the
//! `Exchange`, moving it to the [`Inbound`](ExchangeState::Inbound) state (1), and then wakes the
//! registered [`Waker`] (2). Writing the response before waking prevents a missed wakeup. Dropping
//! an unused `Reply` rejects the request and delivers [`KernelError::RequestRejected`] as the
//! response.
//!
//! The driver then polls the coroutine (3). An async driver polls with a runtime-provided
//! [`Context`], whose [`Waker`] was registered by `Wait::poll` and woken in (2). A synchronous
//! driver polls with [`Waker::noop`] and must advance the coroutine itself after it sends the
//! reply. Either way, polling the `Wait` returns [`Poll::Ready`] with the response (4), and the
//! body resumes at its `await` (5).
//!
#![doc = include_str!("doc/inbound-response.drawio.svg")]
//!
//! Coroutines may create and wait on multiple requests concurrently. Drivers can fetch those
//! requests without waiting for replies to previously received requests. Coroutines may also
//! abandon requests through failed speculative execution or unneeded prefetching. If a request is
//! abandoned while still in the channel, its weak reference expires and [`Channel::pop`] skips it.
//! If it was already delivered to the connector, [`Reply::send`] silently drops the response.
//!
//! # Ownership
//!
//! The diagram shows which types own each part of a request. Box titles link to their rustdoc
//! pages. The numbered notes explain the callouts.
//!
#![doc = include_str!("doc/ownership-graph.drawio.svg")]
//!
//! 1. [`Channel<P>`](Channel): `P` is the request vocabulary enum. Each variant carries outbound
//!    data and a [`Reply`].
//! 2. [`Exchange`]: one allocation behind `Arc<Mutex<_>>`, seen through two trait-object lenses,
//!    `dyn Accept<P>` for the channel and `dyn Complete<In>` for the reply. [`Wait`] holds the
//!    only strong reference, so dropping it expires both weak references.
//! 3. `Reply<In>`: minted by `Accept::accept` when the channel pops the exchange. The connector
//!    consumes it once with [`Reply::send`], or it rejects the request on drop.
//! 4. `GeneratorChannel<P, Y>`: bundles the two-way request channel with the one-way
//!    `YieldQueue<Y>`. A yield creates no [`Exchange`].

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::task::{Context, Poll, Waker};

use delta_kernel_derive::internal_api;

use crate::utils::PhantomType;
use crate::{KernelError, KernelResult};

/// Sendable future whose output uses Kernel's error type.
pub trait KernelFuture<T>: Future<Output = KernelResult<T>> + Send {}

impl<T, F> KernelFuture<T> for F where F: Future<Output = KernelResult<T>> + Send {}

/// Routes typed requests from coroutine and generator bodies to their connector driver.
///
/// Kernel futures use a `Channel<P>` to post requests from vocabulary `P` and await replies. Those
/// requests surface to the connector as steps from the enclosing coroutine, and the
/// connector chooses whether/how to execute each request.
///
/// A generator bound to its parent's channel routes requests through the same connector-owned
/// driver. The parent consumes the generator's yielded items and completion value.
///
/// Most connectors use channels only indirectly through Kernel entry points. Custom coroutine
/// implementations use them directly in concert with [`ChannelExchange`].
pub struct Channel<P: 'static>(Mutex<VecDeque<Weak<dyn Accept<P>>>>);

impl<P: 'static> Default for Channel<P> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

impl<P: 'static> Channel<P> {
    /// Push a new outbound [`Exchange`] just before suspending.
    fn push(&self, request: Weak<dyn Accept<P>>) {
        if let Some(mut requests) = self.try_lock() {
            requests.push_back(request);
        }
    }

    /// Pop the oldest outbound [`Exchange`] after the poll stack unwinds.
    pub(crate) fn pop(&self) -> Option<P> {
        loop {
            let request = self.try_lock()?.pop_front()?;
            if let Some(request) = request.upgrade().and_then(Accept::accept) {
                return Some(request);
            }
        }
    }

    /// Lock the mutex and return the resulting guard.
    ///
    /// Channels are never accessed concurrently, so the mutex should always be free; a held or
    /// poisoned mutex produces `None` and effectively disables the channel.
    fn try_lock(&self) -> Option<MutexGuard<'_, VecDeque<Weak<dyn Accept<P>>>>> {
        self.0.try_lock().ok().or_else(|| {
            debug_assert!(false, "channel mutex already held or poisoned");
            None
        })
    }
}

/// Single-use capability to complete a connector request.
///
/// Sending or dropping this capability wakes the executor task that last polled the request
/// future. Dropping delivers [`KernelError::RequestRejected`] to the waiting Kernel operation.
#[must_use = "dropping a reply rejects its connector request"]
pub struct Reply<In: Send + 'static>(Weak<dyn Complete<In>>);

impl<In: Send + 'static> Reply<In> {
    /// Deliver `result` to the suspended Kernel operation.
    ///
    /// The result is silently discarded if that operation has been abandoned. Otherwise its
    /// executor task is notified that the operation can make progress.
    pub fn send(mut self, result: KernelResult<In>) {
        let disarm_drop = Weak::<Mutex<Exchange<(), In, (), ()>>>::new();
        if let Some(exchange) = std::mem::replace(&mut self.0, disarm_drop).upgrade() {
            exchange.complete(result);
        }
    }
}

impl<In: Send + 'static> Drop for Reply<In> {
    fn drop(&mut self) {
        if let Some(exchange) = self.0.upgrade() {
            exchange.complete(Err(KernelError::RequestRejected));
        }
    }
}

/// Request/reply primitive for vocabulary-specific [`Channel`] extension traits.
///
/// Downstream crates cannot add inherent methods to [`Channel`]. Instead, a request vocabulary
/// author can define an extension trait with `ChannelExchange<P>` as a supertrait, implement
/// request methods in the trait body using [`Self::exchange`], and provide an empty blanket
/// implementation for `Channel<P>`.
///
/// # Example
///
/// ```
/// use delta_kernel::coroutine::{
///     Channel, ChannelExchange, KernelFuture, Reply, drive_workflow, workflow,
/// };
///
/// enum Request {
///     Length(String, Reply<usize>),
/// }
///
/// trait ChannelExt: ChannelExchange<Request> {
///     fn length(&self, value: String) -> impl KernelFuture<usize> {
///         self.exchange(value, Request::Length)
///     }
/// }
///
/// impl ChannelExt for Channel<Request> {}
///
/// let operation = workflow!(Request, |channel| channel.length("abc".into()));
/// let length = drive_workflow!(operation, |request| match request {
///     Request::Length(value, reply) => reply.send(Ok(value.len())),
/// });
/// assert_eq!(length, 3);
/// # Ok::<_, delta_kernel::KernelError>(())
/// ```
#[internal_api]
pub(crate) trait ChannelExchange<P: Send + 'static> {
    /// Create a lazy request/reply exchange.
    ///
    /// Polling the returned future offers the request produced by passing `outbound` and a
    /// single-use [`Reply<In>`](Reply) to `make_request`. The future resolves to the result sent
    /// through that reply. Dropping the reply resolves the future with
    /// [`KernelError::RequestRejected`]; dropping the future abandons the exchange, and any later
    /// reply is silently discarded.
    fn exchange<Out: Send + 'static, In: Send + 'static, R: Into<P>>(
        &self,
        outbound: Out,
        make_request: impl FnOnce(Out, Reply<In>) -> R + Send + 'static,
    ) -> impl KernelFuture<In>;
}

impl<P: Send + 'static> ChannelExchange<P> for Channel<P> {
    fn exchange<Out: Send + 'static, In: Send + 'static, R: Into<P>>(
        &self,
        outbound: Out,
        make_request: impl FnOnce(Out, Reply<In>) -> R + Send + 'static,
    ) -> impl KernelFuture<In> {
        let make_request = move |outbound, reply| make_request(outbound, reply).into();
        Wait {
            channel: self,
            exchange: Arc::new(Mutex::new(Exchange::new(outbound, make_request))),
        }
    }
}

/// Offers an outbound [`Exchange`] to a [`Channel`] driver.
///
/// `accept` moves the exchange from `Outbound` to `Waiting` and builds the vocabulary request
/// around a new [`Reply`]. It returns `None` if the exchange is no longer outbound.
trait Accept<P>: Send + Sync {
    fn accept(self: Arc<Self>) -> Option<P>;
}

/// Completes an [`Exchange`] that a [`Reply`] refers to.
///
/// `complete` stores `result` and wakes the executor task that last polled the [`Wait`]. It does
/// nothing unless the exchange is `Waiting`.
trait Complete<In>: Send + Sync {
    fn complete(&self, result: KernelResult<In>);
}

/// Lifecycle of an [`Exchange`].
///
/// - `Outbound` holds the request until a driver pops it from the [`Channel`].
/// - `Waiting` marks the request as offered to the connector.
/// - `Inbound` holds the connector's result until the [`Wait`] polls it.
enum ExchangeState<Out, In, Make> {
    Outbound(Out, Make),
    Waiting,
    Inbound(KernelResult<In>),
}

/// Shared state of one request and reply round trip.
///
/// The [`Wait`] future holds the only strong reference, behind `Arc<Mutex<_>>`. The channel and
/// the [`Reply`] hold `Weak` references, so dropping the `Wait` expires both.
struct Exchange<Out, In, Make, P> {
    state: ExchangeState<Out, In, Make>,
    waker: Option<Waker>,
    _request_type: PhantomType<P>,
}

impl<Out, In, Make, P> Exchange<Out, In, Make, P> {
    /// Creates a new outbound request
    fn new(outbound: Out, make_request: Make) -> Self {
        Self {
            state: ExchangeState::Outbound(outbound, make_request),
            waker: None,
            _request_type: PhantomType::default(),
        }
    }
}

impl<P, Out: Send, In: Send, Make: Send> Complete<In> for Mutex<Exchange<Out, In, Make, P>> {
    fn complete(&self, result: KernelResult<In>) {
        if let Some(mut exchange) = lock_exchange(self)
            && matches!(exchange.state, ExchangeState::Waiting)
        {
            exchange.state = ExchangeState::Inbound(result);
            let waker = exchange.waker.take();
            drop(exchange);
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }
}

impl<Out, In, Make, P> Accept<P> for Mutex<Exchange<Out, In, Make, P>>
where
    Make: FnOnce(Out, Reply<In>) -> P + Send + 'static,
    Out: Send + 'static,
    In: Send + 'static,
    P: 'static,
{
    fn accept(self: Arc<Self>) -> Option<P> {
        let mut exchange = lock_exchange(&self)?;
        match std::mem::replace(&mut exchange.state, ExchangeState::Waiting) {
            ExchangeState::Outbound(outbound, make_request) => {
                drop(exchange);
                let completion = Arc::downgrade(&self);
                Some(make_request(outbound, Reply(completion)))
            }
            invalid => {
                exchange.state = invalid;
                drop(exchange);
                debug_assert!(false, "channel contained a non-outbound exchange");
                None
            }
        }
    }
}

/// Future returned by [`ChannelExchange::exchange`].
///
/// The first poll offers the exchange to the [`Channel`] and returns `Poll::Pending`. Each later
/// poll stores the current waker, then returns `Poll::Ready` once the connector replies.
pub(super) struct Wait<'a, P: 'static, Out, In, Make> {
    channel: &'a Channel<P>,
    exchange: Arc<Mutex<Exchange<Out, In, Make, P>>>,
}

impl<P, Out, In, Make> Future for Wait<'_, P, Out, In, Make>
where
    Make: FnOnce(Out, Reply<In>) -> P + Send + 'static,
    P: Send + 'static,
    Out: Send + 'static,
    In: Send + 'static,
{
    type Output = KernelResult<In>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        // Cloning and dropping a Waker may invoke arbitrary executor code, so we clone it before
        // acquiring the lock; `let _waker = ...` keeps it alive until after we release the lock.
        let waker = context.waker().clone();
        let Some(mut exchange) = lock_exchange(&self.exchange) else {
            return Poll::Pending;
        };
        let _waker = exchange.waker.replace(waker);
        match std::mem::replace(&mut exchange.state, ExchangeState::Waiting) {
            ExchangeState::Outbound(outbound, make_request) => {
                // Read the weak count while holding the lock to prevent a race where the weak count
                // of an already-offered exchange drops to zero just after we release the lock.
                let weak_count = Arc::weak_count(&self.exchange);
                exchange.state = ExchangeState::Outbound(outbound, make_request);
                drop(exchange);
                if weak_count == 0 {
                    let acceptor = Arc::downgrade(&self.exchange);
                    self.channel.push(acceptor);
                }
                Poll::Pending
            }
            ExchangeState::Waiting => {
                drop(exchange);
                Poll::Pending
            }
            ExchangeState::Inbound(inbound) => {
                let _waker = exchange.waker.take();
                drop(exchange);
                Poll::Ready(inbound)
            }
        }
    }
}

/// Locks an [`Exchange`], returning `None` if the mutex is poisoned.
///
/// Kernel never runs connector code while it holds an exchange lock, so the poisoned case is
/// unreachable in practice.
fn lock_exchange<T>(mutex: &Mutex<T>) -> Option<MutexGuard<'_, T>> {
    mutex.lock().ok().or_else(|| {
        debug_assert!(false, "coroutine exchange mutex was poisoned");
        None
    })
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::task::Wake;

    use super::*;
    use crate::coroutine::noop_context;
    use crate::engine::RelaxedCounter;

    enum Request {
        Ping(&'static str, Reply<usize>),
    }

    #[derive(Default)]
    struct WakeCounter(RelaxedCounter);

    impl Wake for WakeCounter {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.inc();
        }
    }

    impl WakeCounter {
        fn count(&self) -> u64 {
            self.0.get()
        }
    }

    #[test]
    fn reply_wakes_the_latest_registered_waker() {
        let channel = Channel::default();
        let mut future = pin!(channel.exchange("request", Request::Ping));
        let first = Arc::new(WakeCounter::default());
        let first_waker = Waker::from(Arc::clone(&first));
        let mut first_context = Context::from_waker(&first_waker);
        assert!(future.as_mut().poll(&mut first_context).is_pending());
        let Some(Request::Ping(_outbound, reply)) = channel.pop() else {
            panic!("live exchange was not accepted");
        };

        let second = Arc::new(WakeCounter::default());
        let second_waker = Waker::from(Arc::clone(&second));
        let mut second_context = Context::from_waker(&second_waker);
        assert!(future.as_mut().poll(&mut second_context).is_pending());
        reply.send(Ok(7));

        assert_eq!(first.count(), 0);
        assert_eq!(second.count(), 1);
        assert!(matches!(
            future.as_mut().poll(&mut second_context),
            Poll::Ready(Ok(7))
        ));
    }

    #[test]
    fn dropping_reply_wakes_the_waiter_with_an_error() {
        // GIVEN: A request polled by two distinct wakers.
        let channel = Channel::default();
        let mut future = pin!(channel.exchange("request", Request::Ping));
        let first = Arc::new(WakeCounter::default());
        let first_waker = Waker::from(Arc::clone(&first));
        let mut first_context = Context::from_waker(&first_waker);
        assert!(future.as_mut().poll(&mut first_context).is_pending());
        let Some(Request::Ping(_outbound, reply)) = channel.pop() else {
            panic!("live exchange was not accepted");
        };
        let second = Arc::new(WakeCounter::default());
        let second_waker = Waker::from(Arc::clone(&second));
        let mut second_context = Context::from_waker(&second_waker);
        assert!(future.as_mut().poll(&mut second_context).is_pending());

        // WHEN: The driver drops the reply.
        drop(reply);

        // THEN: Only the latest waker is notified, and the request is rejected.
        assert_eq!(first.count(), 0);
        assert_eq!(second.count(), 1);
        let Poll::Ready(Err(err)) = future.as_mut().poll(&mut second_context) else {
            panic!("dropped reply did not reject its request");
        };
        assert!(matches!(err, KernelError::RequestRejected));
    }

    #[test]
    fn overlapping_requests_remain_queued_first_in_first_out() {
        // GIVEN: Two queued requests within the same channel.
        let channel = Channel::default();
        let mut first = pin!(channel.exchange("first", Request::Ping));
        let mut second = pin!(channel.exchange("second", Request::Ping));
        assert!(first.as_mut().poll(&mut noop_context()).is_pending());
        assert!(second.as_mut().poll(&mut noop_context()).is_pending());

        // WHEN: The driver accepts both requests without replying in between.
        let first_request = channel.pop();
        let second_request = channel.pop();

        // THEN: The driver receives them in order and can reply in reverse order.
        let Some(Request::Ping(outbound, first_reply)) = first_request else {
            panic!("first exchange was not accepted");
        };
        assert_eq!(outbound, "first");

        let Some(Request::Ping(outbound, second_reply)) = second_request else {
            panic!("second exchange was not retained");
        };
        assert_eq!(outbound, "second");

        second_reply.send(Ok(6));
        first_reply.send(Ok(5));
        assert!(matches!(
            first.as_mut().poll(&mut noop_context()),
            Poll::Ready(Ok(5))
        ));
        assert!(matches!(
            second.as_mut().poll(&mut noop_context()),
            Poll::Ready(Ok(6))
        ));
    }

    #[test]
    fn abandoned_waiters_expire_queued_offers_and_accepted_replies() {
        let channel = Channel::default();
        let mut expired = Box::pin(channel.exchange("expired", Request::Ping));
        let mut live = Box::pin(channel.exchange("live", Request::Ping));
        assert!(expired.as_mut().poll(&mut noop_context()).is_pending());
        assert!(live.as_mut().poll(&mut noop_context()).is_pending());
        drop(expired);

        let Some(Request::Ping(outbound, reply)) = channel.pop() else {
            panic!("live exchange after expired offer was not accepted");
        };
        assert_eq!(outbound, "live");
        drop(live);
        reply.send(Ok(4));
        assert!(channel.pop().is_none());
    }
}
