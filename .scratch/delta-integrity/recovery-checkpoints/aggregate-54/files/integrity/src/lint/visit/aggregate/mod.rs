//! Declare a query with `aggregate::<T>(query)`, then finish with `assert_expr(predicate, name)` or
//! install providers first and use `on_commit(check).finish_commit()` on the typed summary.
//!
//! Commit adapters keep actual source cohorts separate. Whole-graph history uses the visitor's
//! explicit bounds and `on_history(check).finish_history()`; branch recipes expose no aggregate
//! adapter. `T` uses `ToSchema` and standard `TryFromStructData`, with exact field names, logical
//! types and nullability. Shared preparation retains input and fuses compatible queries; finished
//! checks consume saved results at their own diagnostic positions. See the owning
//! [`data_change`](crate::lint::content::data_change::data_change) and
//! [`history`](crate::lint::log::history) recipes for complete declarations.

mod assertions;
mod input;
mod jobs;
mod output;

use std::marker::PhantomData;

use delta_kernel::KernelError;
use delta_kernel::expressions::{Predicate, StructData, TryFromStructRows};
use delta_kernel::plans::{Plan, PlanBuilder};
use delta_kernel::schema::{SchemaRef, ToSchema};

pub(in crate::lint) use assertions::{AggregatePass, ExpressionCheck, fail};
pub(in crate::lint) use input::Input;
pub(in crate::lint) use jobs::PreparedQueries;
pub(in crate::lint) use output::Output;

use super::typed::{CommitRoot, Diagnostics, Provider, Root, State};
use crate::lint::Location;

/// Builds a Kernel query over the entire input provided by the enclosing visitor.
pub(in crate::lint) type BuildQuery = fn(PlanBuilder) -> delta_kernel::KernelResult<Plan>;

/// Only roots with a concrete complete input adapter expose aggregate authoring methods.
pub(in crate::lint) trait InputRoot: Root {
    /// Retains this root's actual population, independently of action hook selection.
    fn aggregate_input(frame: &Self::Frame<'_>) -> delta_kernel::KernelResult<Input>;
}

impl InputRoot for CommitRoot {
    fn aggregate_input(frame: &super::typed::Prepared<'_>) -> delta_kernel::KernelResult<Input> {
        Input::actions(frame.commit.actions, frame.commit.closed)?
            .with_original(frame.commit.version, frame.original)
    }
}

/// A query declaration carries the consumer's derived output schema, never a separate decoder.
pub(in crate::lint) struct Query<K: Root> {
    pub(super) input: for<'a> fn(&K::Frame<'a>) -> delta_kernel::KernelResult<Input>,
    pub(super) build: BuildQuery,
    pub(super) schema: SchemaRef,
    pub(super) validate_decode: fn() -> delta_kernel::KernelResult<()>,
    pub(super) terminal: Option<Predicate>,
    pub(super) ready: for<'a> fn(&K::Frame<'a>) -> Result<(), String>,
}

/// Aggregation changes the callback input and still requires a terminal checking operation.
#[must_use = "install a summary check or terminal assertion before registration"]
pub(in crate::lint) struct AggregateVisitor<P, T, K: Root = CommitRoot, C = ()> {
    query: Query<K>,
    check: C,
    marker: PhantomData<BuilderTypes<P, T, K>>,
}

impl<P: Provider<K>, T, K: InputRoot> AggregateVisitor<P, T, K>
where
    T: ToSchema + TryFrom<StructData, Error = KernelError>,
{
    /// Declares exact derived output fields for a query over this visitor's complete bounds.
    pub(in crate::lint) fn new(build: BuildQuery) -> Self {
        Self {
            query: Query {
                input: K::aggregate_input,
                build,
                schema: T::schema_ref().clone(),
                validate_decode: || Vec::<T>::collect_batches(std::iter::empty()).map(|_| ()),
                terminal: None,
                ready: |frame| P::get(frame).map(|_| ()),
            },
            check: (),
            marker: PhantomData,
        }
    }

    /// Finishes one predicate evaluated independently for every decoded group.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Aggregate expression terminals are exercised by authoring contract tests"
        )
    )]
    pub(in crate::lint) fn assert_expr(
        self,
        predicate: Predicate,
        name: impl Into<String>,
    ) -> AggregatePass<P, T, K, ExpressionCheck> {
        AggregatePass {
            query: Query {
                terminal: Some(predicate.clone()),
                ..self.query
            },
            check: ExpressionCheck {
                predicate,
                name: name.into(),
            },
            partial: None,
            order: None,
            marker: PhantomData,
        }
    }
}

impl<P: Provider<K>, T: ToSchema, K: InputRoot> AggregateVisitor<P, T, K> {
    pub(super) fn on_summary<F>(self, check: F) -> AggregateVisitor<P, T, K, (F,)>
    where
        F: Fn(&T, &State<'_, P, K>, &mut Diagnostics<'_, '_>) + Sync,
    {
        AggregateVisitor {
            query: self.query,
            check: (check,),
            marker: PhantomData,
        }
    }
}

impl<P: Provider, T: ToSchema> AggregateVisitor<P, T> {
    /// Checks each structured result with the providers installed before aggregation.
    pub(in crate::lint) fn on_commit<F>(self, check: F) -> AggregateVisitor<P, T, CommitRoot, (F,)>
    where
        F: Fn(&T, &State<'_, P>, &mut Diagnostics<'_, '_>) + Sync,
    {
        self.on_summary(check)
    }
}

impl<P: Provider<K>, T, K: InputRoot, F> AggregateVisitor<P, T, K, (F,)>
where
    F: Fn(&T, &State<'_, P, K>, &mut Diagnostics<'_, '_>) + Sync,
{
    pub(super) fn finish_summary(self) -> AggregatePass<P, T, K, (F,)> {
        AggregatePass {
            query: self.query,
            check: self.check,
            partial: None,
            order: None,
            marker: PhantomData,
        }
    }
}

impl<P: Provider, T, F> AggregateVisitor<P, T, CommitRoot, (F,)>
where
    F: Fn(&T, &State<'_, P>, &mut Diagnostics<'_, '_>) + Sync,
{
    /// Finishes construction; every applicable group still receives the checking hook.
    pub(in crate::lint) fn finish_commit(self) -> AggregatePass<P, T, CommitRoot, (F,)> {
        self.finish_summary()
    }
}

type BuilderTypes<P, T, K> = fn() -> (P, T, K);

type Partial<P, K> = fn(&State<'_, P, K>, &[Location], &mut Diagnostics<'_, '_>);

#[cfg(test)]
pub(in crate::lint) mod observations {
    use std::cell::RefCell;

    #[derive(Clone, Debug, Default, PartialEq, Eq)]
    pub struct Counts {
        pub retained: usize,
        pub executed_aggregates: Vec<usize>,
        pub decodes: usize,
    }

    thread_local! {
        static ACTIVE: RefCell<Option<Counts>> = const { RefCell::new(None) };
    }

    pub fn record(update: impl FnOnce(&mut Counts)) {
        ACTIVE.with(|active| {
            if let Some(counts) = active.borrow_mut().as_mut() {
                update(counts);
            }
        });
    }

    pub fn observe<T>(run: impl FnOnce() -> T) -> (T, Counts) {
        struct Restore(Option<Counts>);
        impl Drop for Restore {
            fn drop(&mut self) {
                ACTIVE.with(|active| *active.borrow_mut() = self.0.take());
            }
        }
        let _restore = Restore(ACTIVE.with(|active| active.replace(Some(Counts::default()))));
        let result = run();
        let counts = ACTIVE.with(|active| active.borrow_mut().take().unwrap());
        (result, counts)
    }
}

#[cfg(test)]
mod tests;
