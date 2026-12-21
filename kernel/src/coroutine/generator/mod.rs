//! Internal generator pipelines, channel binding, and yield machinery.
//!
//! A [`Generator`] is a resumable computation that can yield items incrementally to its caller and
//! eventually finish with a final output. A [`Coroutine`] embeds a generator with its own request
//! [`Channel`], letting the connector advance it to receive requests, yielded items, or the final
//! output. Kernel functions can return [`Generator`] values before a request [`Channel`] exists.
//!
//! # Binding
//!
//! [`Generator::bind`] attaches a borrowed parent channel and produces a [`BoundGenerator`].
//! [`Generator::bind_to`] can instead attach the owned channel held by a [`Coroutine`].
//! [`BoundGenerator::poll_step`] returns [`GeneratorStep::Yield`] or [`GeneratorStep::Done`],
//! while connector requests travel through the bound channel. [`BoundGenerator::next`] treats
//! `Output = ()` completion as exhaustion.
//!
//! Use [`generator!`] when the parent already has a channel. Use [`generator_fn!`] when the caller
//! chooses which channel to bind, including when a [`Coroutine`] drives the generator
//! independently.
//!
//! # Composition
//!
//! A parent generator can bind a child generator to the same request [`Channel`] and consume the
//! child's items with [`BoundGenerator::next`]. Requests and yields take different paths. A request
//! goes into the shared channel, and the coroutine hands it to the connector. A yield goes to the
//! immediate consumer: the parent for the child's items, and the connector for the parent's items.
//! `Poll::Pending` unwinds the poll stack until the coroutine checks the channel.
//!
//! The child yields the bytes of `a.txt`. The parent yields the length of those bytes. The
//! connector sees the read, then `5`, the length of `b"hello"`. It does not see the bytes.
//!
//! ```
//! use delta_kernel::coroutine::generator::{BoundGenerator, Generator, generator_fn};
//! use delta_kernel::coroutine::{ChannelExchange, CoroutineStep, Reply, coroutine};
//! use delta_kernel::KernelError;
//!
//! enum Request {
//!     ReadFile(String, Reply<Vec<u8>>),
//! }
//!
//! let child = generator_fn!(async move |channel| {
//!     let bytes = channel
//!         .exchange("a.txt".to_owned(), Request::ReadFile)
//!         .await?;
//!     channel.yield_item(bytes).await;
//!     Ok(())
//! });
//!
//! let mut coroutine = coroutine!(Request, async move |channel| {
//!     let mut child = child.bind(&channel);
//!     let bytes = child.next().await?.expect("child item");
//!     channel.yield_item(bytes.len()).await;
//!     Ok(())
//! });
//!
//! // The child's read reaches the connector.
//! let CoroutineStep::Request(Request::ReadFile(path, reply)) = coroutine.try_advance()? else {
//!     panic!("expected the child's read");
//! };
//! assert_eq!(path, "a.txt");
//! reply.send(Ok(b"hello".to_vec()));
//!
//! // The parent received the bytes and yielded their length.
//! assert!(matches!(coroutine.try_advance()?, CoroutineStep::Yield(5)));
//! // The parent is finished.
//! assert!(matches!(coroutine.try_advance()?, CoroutineStep::Done(())));
//! # Ok::<(), KernelError>(())
//! ```
//!
//! [`generator!`]: macro@crate::coroutine::generator::generator
//! [`generator_fn!`]: macro@crate::coroutine::generator::generator_fn

use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::ops::{AsyncFnOnce, Deref};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker, ready};

use delta_kernel_derive::internal_api;
use tracing::{Instrument as _, Span, error};

use super::witness::invoke_witness;
use super::{Channel, KernelFuture, lock_unpoisoned};
use crate::utils::PhantomType;
use crate::{KernelError, KernelResult};

// === Core generator protocol ===

/// Yield or completion produced by polling a bound [`BoundGenerator`].
pub enum GeneratorStep<Y, O> {
    /// A yielded item.
    Yield(Y),
    /// The generator completed.
    Done(O),
}

/// Request-type-independent extension trait for unbound [`Generator`] pipelines.
pub trait GeneratorExt {}

/// Lazy generator pipeline.
///
/// Functions return `impl Generator<P, Item = ...>`.
pub trait Generator<P: Send + 'static>: GeneratorExt + Send {
    /// Type of the yielded items.
    type Item: Send;

    /// Type of the completion value.
    type Output: Send + 'static;

    /// Type-erases this generator as `Box<dyn Generator<...>>`.
    fn into_boxed<'a>(self) -> Box<dyn Generator<P, Item = Self::Item, Output = Self::Output> + 'a>
    where
        Self: Sized + 'a,
        Self::Item: 'a,
    {
        Box::new(self)
    }

    /// Binds this generator to `channel`, which receives its connector requests.
    fn bind<'a>(
        self,
        channel: &'a Channel<P>,
    ) -> impl BoundGenerator<Item = Self::Item, Output = Self::Output> + Unpin + 'a
    where
        Self: Sized + 'a,
        Self::Item: 'a,
    {
        self.bind_to(ChannelBinding::Borrowed(channel))
    }

    /// Binds this generator to a borrowed or owned request channel.
    fn bind_to<'a>(
        self,
        channel: ChannelBinding<'a, P>,
    ) -> impl BoundGenerator<Item = Self::Item, Output = Self::Output> + Unpin + 'a
    where
        Self: Sized + 'a,
        Self::Item: 'a;

    /// Object-safe binding used after type erasure.
    fn bind_boxed<'a>(
        self: Box<Self>,
        channel: ChannelBinding<'a, P>,
    ) -> BoxedBoundGenerator<'a, Self::Item, Self::Output>
    where
        Self: 'a,
        Self::Item: 'a;
}

/// Pollable generator bound to a request channel.
pub trait BoundGenerator: Send {
    /// Type of the yielded items.
    type Item: Send;

    /// Type of the completion value.
    type Output: Send + 'static;

    /// Polls for the next yield or completion.
    fn poll_step(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<KernelResult<GeneratorStep<Self::Item, Self::Output>>>;

    /// Waits for the next item, returning `Ok(None)` when the generator is exhausted.
    ///
    /// Restricted to [`Self::Output`] `()` so a real completion value cannot vanish in a
    /// `while let Some` loop. Callers that need `Output` poll [`Self::poll_step`] or drive a
    /// [`Coroutine`](super::Coroutine).
    fn next(&mut self) -> impl KernelFuture<Option<Self::Item>> + '_
    where
        Self: Sized + Unpin + BoundGenerator<Output = ()>,
    {
        poll_fn(move |context| {
            let step = ready!(Pin::new(&mut *self).poll_step(context));
            Poll::Ready(step.map(|step| match step {
                GeneratorStep::Yield(item) => Some(item),
                GeneratorStep::Done(()) => None,
            }))
        })
    }
}

/// Type-erased generator with a pinned address and a caller-selected lifetime.
pub type BoxedBoundGenerator<'a, Y, O = ()> =
    Box<dyn BoundGenerator<Item = Y, Output = O> + Unpin + 'a>;

impl<'g, P: Send + 'static, Y: Send + 'g, O: Send + 'static> GeneratorExt
    for Box<dyn Generator<P, Item = Y, Output = O> + 'g>
{
}

impl<G: BoundGenerator + Unpin + ?Sized> BoundGenerator for Box<G> {
    type Item = G::Item;
    type Output = G::Output;

    fn poll_step(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<KernelResult<GeneratorStep<G::Item, G::Output>>> {
        Pin::new(&mut **self.get_mut()).poll_step(context)
    }
}

impl<'g, P: Send + 'static, Y: Send + 'g, O: Send + 'static> Generator<P>
    for Box<dyn Generator<P, Item = Y, Output = O> + 'g>
{
    type Item = Y;
    type Output = O;

    fn bind_to<'a>(
        self,
        channel: ChannelBinding<'a, P>,
    ) -> impl BoundGenerator<Item = Y, Output = O> + Unpin + 'a
    where
        Self: 'a,
        Y: 'a,
    {
        self.bind_boxed(channel)
    }

    fn into_boxed<'a>(self) -> Box<dyn Generator<P, Item = Y, Output = O> + 'a>
    where
        Self: 'a,
        Y: 'a,
    {
        self
    }

    fn bind_boxed<'a>(
        self: Box<Self>,
        channel: ChannelBinding<'a, P>,
    ) -> BoxedBoundGenerator<'a, Y, O>
    where
        Self: 'a,
        Y: 'a,
    {
        (*self).bind_boxed(channel)
    }
}

// === Bound generator body ===

/// Bound generator that yields zero or more items to its caller before producing a final value.
///
/// Connector requests surface through the driver that owns the supplied channel, while
/// [`Self::next`] returns yielded items and reports successful completion as exhaustion. The `'a`
/// lifetime covers the channel binding and any state borrowed by the operation.
// This struct's manual `impl Unpin` is valid because it does not use structural field pinning;
// `body` holds its future in a pin-box.
pub struct GeneratorBody<'a, Y: Send + 'a, O = ()> {
    body: Option<Pin<Box<dyn KernelFuture<O> + 'a>>>,
    yields: Arc<YieldQueue<Y>>,
    terminal: Option<KernelResult<O>>,
}

impl<'a, Y: Send + 'a, O> Unpin for GeneratorBody<'a, Y, O> {}

impl<'a, Y: Send + 'a> GeneratorBody<'a, Y> {
    /// Waits for the next item, returning `None` if the generator is exhausted.
    ///
    /// Connector requests made while producing the item flow through the generator's channel.
    ///
    /// Calling this method after receiving anything other than `Ok(Some(_))` is a logic error.
    pub async fn next(&mut self) -> KernelResult<Option<Y>> {
        BoundGenerator::next(self).await
    }
}

impl<'a, Y: Send + 'a, O> GeneratorBody<'a, Y, O> {
    fn new_with_witness<State, F, Fut>(state: State, witness: F) -> Self
    where
        F: FnOnce(State, Arc<YieldQueue<Y>>) -> Fut,
        Fut: KernelFuture<O> + 'a,
    {
        let yields = Arc::default();
        Self {
            body: Some(Box::pin(invoke_witness(witness, state, Arc::clone(&yields))) as _),
            yields,
            terminal: None,
        }
    }

    /// Returns the next queued yield. Once no yields remain, returns the terminal result if the
    /// body has finished.
    fn take_ready_step(&mut self) -> Option<KernelResult<GeneratorStep<Y, O>>> {
        if let Some(item) = self.yields.pop() {
            return Some(Ok(GeneratorStep::Yield(item)));
        }
        Some(self.terminal.take()?.map(GeneratorStep::Done))
    }

    /// Returns a ready step if one is queued. Otherwise polls the body once and returns the step
    /// it produced, or `Pending`. Queued yields always drain before the terminal result.
    fn poll_step(&mut self, context: &mut Context<'_>) -> Poll<KernelResult<GeneratorStep<Y, O>>> {
        if let Some(result) = self.take_ready_step() {
            return Poll::Ready(result);
        }
        let Some(body) = self.body.as_mut() else {
            return Poll::Ready(Err(KernelError::internal_error(
                "generator advanced after completion",
            )));
        };
        if let Poll::Ready(result) = body.as_mut().poll(context) {
            self.body = None;
            self.terminal = Some(result);
        }
        self.take_ready_step().map_or(Poll::Pending, Poll::Ready)
    }
}

impl<'a, Y: Send + 'a, O: Send + 'static> BoundGenerator for GeneratorBody<'a, Y, O> {
    type Item = Y;
    type Output = O;

    fn poll_step(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<KernelResult<GeneratorStep<Y, O>>> {
        self.get_mut().poll_step(context)
    }
}

// === Construction macros ===

/// Creates a bound generator using an existing request channel.
///
/// The generator yields items to its caller while forwarding all requests to the provided channel.
/// The generator can borrow both the channel and closed-over caller state.
///
/// ```
/// use delta_kernel::coroutine::generator::{GeneratorBody, generator};
/// use delta_kernel::coroutine::{Channel, drive_workflow, workflow};
/// use delta_kernel::KernelError;
///
/// enum Request {}
///
/// fn lengths<'a>(channel: &'a Channel<Request>, value: &'a str) -> GeneratorBody<'a, usize> {
///     generator!(channel, async move |channel| {
///         for word in value.split_whitespace() {
///             channel.yield_item(word.len()).await;
///         }
///         Ok(())
///     })
/// }
///
/// let value = String::from("delta lake");
/// let workflow = workflow!(Request, async move |channel| {
///     let mut lengths = lengths(channel, &value);
///     assert_eq!(lengths.next().await?, Some(5));
///     assert_eq!(lengths.next().await?, Some(4));
///     assert_eq!(lengths.next().await?, None);
///     Ok(())
/// });
/// drive_workflow!(workflow, |request| match request {});
/// # Ok::<(), KernelError>(())
/// ```
#[internal_api]
macro_rules! generator {
    ($channel:expr, $body:expr) => {
        $crate::coroutine::generator::BodyFn::<_, _, _, _>::new($body)
            .into_generator_with($channel, $crate::coroutine::generator::BodyFn::witness)
    };
}

/// Creates a [`Generator`] from an async closure.
///
/// Move inputs into the closure. The caller supplies the request channel through
/// [`Generator::bind`] or [`Coroutine::from_generator`](super::Coroutine::from_generator).
///
/// ```
/// use delta_kernel::coroutine::generator::generator_fn;
/// use delta_kernel::coroutine::{Coroutine, CoroutineStep, Generator};
/// use delta_kernel::KernelError;
///
/// enum Request {}
///
/// fn lengths(value: String) -> impl Generator<Request, Item = usize, Output = ()> {
///     generator_fn!(async move |channel| {
///         channel.yield_item(value.len()).await;
///         Ok(())
///     })
/// }
///
/// let generator = lengths(String::from("delta"));
/// let mut coroutine = Coroutine::from_generator(generator);
/// assert!(matches!(coroutine.try_advance()?, CoroutineStep::Yield(5)));
/// assert!(matches!(coroutine.try_advance()?, CoroutineStep::Done(())));
/// # Ok::<(), KernelError>(())
/// ```
#[internal_api]
macro_rules! generator_fn {
    ($body:expr) => {
        $crate::coroutine::generator::box_generator(move |channel| {
            $crate::coroutine::generator::generator!(channel, $body)
        })
    };
}

// === Channel binding and type erasure ===

/// Request-channel ownership supplied when binding a generator.
pub enum ChannelBinding<'a, P: 'static> {
    /// Bind to a borrowed parent request channel.
    Borrowed(&'a Channel<P>),
    /// Bind to an independently driven request channel.
    Owned(Arc<Channel<P>>),
}

impl<P: 'static> Deref for ChannelBinding<'_, P> {
    type Target = Channel<P>;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Borrowed(channel) => channel,
            Self::Owned(channel) => channel,
        }
    }
}

/// Hidden expansion state for [`generator_fn!`].
///
/// Stores an uninvoked binder until the generator is bound or erased. This type is public only so
/// exported macros can name it.
#[doc(hidden)]
#[internal_api]
pub(crate) struct GeneratorFn<F, P, Y, O> {
    bind: F,
    _type_signature: PhantomType<(P, Y, O)>,
}

impl<F, P, Y, O> GeneratorFn<F, P, Y, O> {
    /// Store `bind` without invoking it.
    #[internal_api]
    pub(crate) fn new(bind: F) -> Self {
        Self {
            bind,
            _type_signature: PhantomType::default(),
        }
    }
}

/// Erase a channel binder as `Box<dyn Generator<...>>`.
#[internal_api]
pub(crate) fn box_generator<P, Y, O, F>(bind: F) -> Box<dyn Generator<P, Item = Y, Output = O>>
where
    F: for<'a> FnOnce(ChannelBinding<'a, P>) -> GeneratorBody<'a, Y, O> + Send + 'static,
    P: Send + 'static,
    Y: Send + 'static,
    O: Send + 'static,
{
    Box::new(GeneratorFn::new(bind))
}

impl<F, P, Y, O> GeneratorExt for GeneratorFn<F, P, Y, O> {}

impl<F, P, Y, O> Generator<P> for GeneratorFn<F, P, Y, O>
where
    F: for<'a> FnOnce(ChannelBinding<'a, P>) -> GeneratorBody<'a, Y, O> + Send + 'static,
    P: Send + 'static,
    Y: Send + 'static,
    O: Send + 'static,
{
    type Item = Y;
    type Output = O;

    fn bind_to<'a>(
        self,
        channel: ChannelBinding<'a, P>,
    ) -> impl BoundGenerator<Item = Y, Output = O> + Unpin + 'a
    where
        Self: 'a,
    {
        (self.bind)(channel)
    }

    fn bind_boxed<'a>(
        self: Box<Self>,
        channel: ChannelBinding<'a, P>,
    ) -> BoxedBoundGenerator<'a, Y, O>
    where
        Self: 'a,
    {
        Box::new((*self).bind_to(channel))
    }
}

// === Yield plumbing ===

/// Generator access to connector requests and yielded output.
#[derive(derive_more::Deref)]
#[internal_api]
pub(crate) struct GeneratorChannel<'a, P: Send + 'static, Y: Send> {
    #[deref]
    channel: &'a Channel<P>,
    yields: Arc<YieldQueue<Y>>,
}

/// Yielded items waiting for the parent to take them.
///
/// Each item carries the waker of the poll that yielded it. `pop` wakes that waker after it
/// releases the queue lock.
#[doc(hidden)]
#[internal_api]
pub(crate) struct YieldQueue<Y>(Mutex<VecDeque<(Y, Waker)>>);

impl<Y> Default for YieldQueue<Y> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

impl<Y> YieldQueue<Y> {
    fn push(&self, item: Y, waker: Waker) {
        lock_unpoisoned(&self.0, "generator yield queue").push_back((item, waker));
    }

    fn pop(&self) -> Option<Y> {
        let mut queue = lock_unpoisoned(&self.0, "generator yield queue");
        let entry = queue.pop_front();
        // A waker can invoke executor code, so release the queue lock before calling it.
        drop(queue);
        let (item, waker) = entry?;
        waker.wake();
        Some(item)
    }
}

impl<'a, P: Send + 'static, Y: Send> GeneratorChannel<'a, P, Y> {
    fn new(channel: &'a Channel<P>, yields: Arc<YieldQueue<Y>>) -> Self {
        Self { channel, yields }
    }

    /// Queue one item and suspend the yielding future.
    ///
    /// Taking the item wakes the future. If the driver polls the future before taking the item,
    /// the item remains queued for delivery.
    #[internal_api]
    pub(crate) async fn yield_item(&self, item: Y) {
        let mut item = Some(item);
        poll_fn(|context| {
            let Some(item) = item.take() else {
                return Poll::Ready(());
            };
            self.yields.push(item, context.waker().clone());
            Poll::Pending
        })
        .await
    }
}

/// Hidden expansion state for [`generator!`].
///
/// `span` captures the caller's current tracing span when the body is created. The body future
/// runs inside that span, so its events stay under the `generator!` call site.
#[doc(hidden)]
#[internal_api]
pub(crate) struct BodyFn<F, P, Y, O> {
    body: F,
    span: Span,
    _type_signature: PhantomType<(P, Y, O)>,
}

impl<F, P: Send + 'static, Y: Send, O> BodyFn<F, P, Y, O> {
    /// Store `body` without choosing its call-future proof path.
    #[internal_api]
    pub(crate) fn new(body: F) -> Self
    where
        F: for<'channel> AsyncFnOnce(GeneratorChannel<'channel, P, Y>) -> KernelResult<O>,
    {
        Self {
            body,
            span: Span::current(),
            _type_signature: PhantomType::default(),
        }
    }

    /// Create a generator using the concrete call-future proof supplied by `witness`.
    #[internal_api]
    pub(crate) fn into_generator_with<'generator, C, Fut>(
        self,
        channel: C,
        witness: impl FnOnce(Self, C, Arc<YieldQueue<Y>>) -> Fut,
    ) -> GeneratorBody<'generator, Y, O>
    where
        C: Deref<Target = Channel<P>> + Send + 'generator,
        Fut: KernelFuture<O> + 'generator,
        Y: 'generator,
        O: 'generator,
    {
        let witness = move |(this, channel), yields| witness(this, channel, yields);
        GeneratorBody::new_with_witness((self, channel), witness)
    }

    /// Run the body while exposing its concrete future to [`Self::into_generator_with`].
    #[internal_api]
    pub(crate) fn witness(
        self,
        channel: impl Deref<Target = Channel<P>> + Send,
        yields: Arc<YieldQueue<Y>>,
    ) -> impl Future<Output = KernelResult<O>>
    where
        F: for<'channel> AsyncFnOnce(GeneratorChannel<'channel, P, Y>) -> KernelResult<O>,
    {
        let future = async move {
            let channel = GeneratorChannel::new(&channel, yields);
            let output = (self.body)(channel).await;
            output.inspect_err(|err| error!(error = %err, "generator failed"))
        };
        future.instrument(self.span)
    }
}
