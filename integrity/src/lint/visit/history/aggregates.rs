//! Whole-graph queries retain the history visitor's declared bounds and source population.

use std::marker::PhantomData;

use delta_kernel::KernelError;
use delta_kernel::expressions::{Predicate, StructData};
use delta_kernel::schema::ToSchema;

use super::{Graph, HistoryPass, HistoryRoot, HistoryVisitor};
use crate::lint::visit::aggregate::{
    AggregatePass, AggregateVisitor, BuildQuery, ExpressionCheck, Input, InputRoot,
};
use crate::lint::visit::typed::{Diagnostics, Provider, State};

impl InputRoot for HistoryRoot {
    fn aggregate_input(frame: &Graph<'_>) -> delta_kernel::KernelResult<Input> {
        Input::history(frame)
    }
}

impl<P: Provider<HistoryRoot>> HistoryVisitor<P> {
    /// Declares a query over this bounded source graph, independently of reconstructed paths.
    pub fn aggregate<T>(
        self,
        build: BuildQuery,
    ) -> HistoryVisitor<P, AggregateVisitor<P, T, HistoryRoot>>
    where
        T: ToSchema + TryFrom<StructData, Error = KernelError>,
    {
        HistoryVisitor {
            marker: PhantomData,
            check: AggregateVisitor::new(build),
            settings: self.settings,
        }
    }
}

impl<P: Provider<HistoryRoot>, T> HistoryVisitor<P, AggregateVisitor<P, T, HistoryRoot>>
where
    T: ToSchema + TryFrom<StructData, Error = KernelError>,
{
    /// Finishes one expression requirement for every graph-summary group.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "History expression terminals are exercised by authoring contract tests"
        )
    )]
    pub fn assert_expr(
        self,
        predicate: Predicate,
        name: impl Into<String>,
    ) -> HistoryPass<P, AggregatePass<P, T, HistoryRoot, ExpressionCheck>> {
        HistoryPass {
            check: self.check.assert_expr(predicate, name),
            settings: self.settings,
            marker: PhantomData,
        }
    }

    /// Checks each structured summary with providers scoped to the same bounded graph.
    pub fn on_history<F>(
        self,
        check: F,
    ) -> HistoryVisitor<P, AggregateVisitor<P, T, HistoryRoot, (F,)>>
    where
        F: Fn(&T, &State<'_, P, HistoryRoot>, &mut Diagnostics<'_, '_>) + Sync,
    {
        HistoryVisitor {
            marker: PhantomData,
            check: self.check.on_summary(check),
            settings: self.settings,
        }
    }
}

impl<P: Provider<HistoryRoot>, T, F> HistoryVisitor<P, AggregateVisitor<P, T, HistoryRoot, (F,)>>
where
    F: Fn(&T, &State<'_, P, HistoryRoot>, &mut Diagnostics<'_, '_>) + Sync,
{
    /// Finishes a bounded whole-graph summary check without enabling path-local aggregation.
    pub fn finish_history(self) -> HistoryPass<P, AggregatePass<P, T, HistoryRoot, (F,)>> {
        HistoryPass {
            check: self.check.finish_summary(),
            settings: self.settings,
            marker: PhantomData,
        }
    }
}
