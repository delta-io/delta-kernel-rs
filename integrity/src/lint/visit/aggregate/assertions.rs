//! Typed aggregate terminals preserve exact consumer contracts and diagnostic context.

use std::marker::PhantomData;

use delta_kernel::KernelError;
use delta_kernel::arrow::array::{Array, RecordBatch};
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine::arrow_expression::evaluate_expression::evaluate_predicate;
use delta_kernel::expressions::{Predicate, StructData, TryFromStructRows};
use delta_kernel::schema::ToSchema;

#[cfg(test)]
use super::observations;
use super::{InputRoot, Output, Partial, PreparedQueries, Query};
use crate::lint::rules::RuleRun;
use crate::lint::visit::typed::{
    Diagnostics, Finished, FunctionRun, Provider, Root, Running, State,
};

/// A finished summary check retains the root and declared provider capability types.
pub(in crate::lint) struct AggregatePass<P: Provider<K>, T, K: InputRoot, C> {
    pub(super) query: Query<K>,
    pub(super) check: C,
    pub(in crate::lint) partial: Option<Partial<P, K>>,
    pub(in crate::lint) order: Option<fn(&T, &T) -> std::cmp::Ordering>,
    pub(super) marker: PhantomData<fn() -> T>,
}

/// One expression assertion, whose operands are the declared summary fields.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "Expression terminals are exercised by aggregate authoring contract tests"
    )
)]
pub(in crate::lint) struct ExpressionCheck {
    pub(super) predicate: Predicate,
    pub(super) name: String,
}

pub(in crate::lint) trait CheckSummary<P: Provider<K>, T, K: Root>: Sync {
    fn check(
        &self,
        summary: &T,
        row: &RecordBatch,
        state: &State<'_, P, K>,
        d: &mut Diagnostics<'_, '_>,
    );
}

impl<P: Provider<K>, T, K: Root, F> CheckSummary<P, T, K> for (F,)
where
    F: Fn(&T, &State<'_, P, K>, &mut Diagnostics<'_, '_>) + Sync,
{
    fn check(
        &self,
        summary: &T,
        _: &RecordBatch,
        state: &State<'_, P, K>,
        d: &mut Diagnostics<'_, '_>,
    ) {
        (self.0)(summary, state, d);
    }
}

impl<P: Provider<K>, T, K: Root> CheckSummary<P, T, K> for ExpressionCheck {
    fn check(&self, _: &T, row: &RecordBatch, _: &State<'_, P, K>, d: &mut Diagnostics<'_, '_>) {
        match evaluate_predicate(&self.predicate, row, false) {
            Ok(result) if result.len() != 1 => {
                d.definition_error("aggregate assertion did not return exactly one row".into());
            }
            Ok(result) if !result.is_null(0) => {
                if !result.value(0) {
                    let observed = row
                        .schema()
                        .fields()
                        .iter()
                        .zip(row.columns())
                        .map(|(field, array)| {
                            delta_kernel::arrow::util::display::array_value_to_string(
                                array.as_ref(),
                                0,
                            )
                            .map(|value| format!("{} = {value}", field.name()))
                        })
                        .collect::<Result<Vec<_>, _>>();
                    let observed = match observed {
                        Ok(values) => values.join(", "),
                        Err(error) => {
                            d.definition_error(format!("aggregate operand display: {error}"));
                            return;
                        }
                    };
                    d.violation_here(&self.name, observed);
                }
                d.evaluated_here();
            }
            Ok(_) => d.gap_here("aggregate assertion result is NULL or not one Boolean row"),
            Err(error) => d.definition_error(format!("aggregate assertion: {error}")),
        }
    }
}

impl<P, T, K, C> Finished<K> for AggregatePass<P, T, K, C>
where
    P: Provider<K>,
    T: ToSchema + TryFrom<StructData, Error = KernelError>,
    K: InputRoot,
    C: CheckSummary<P, T, K>,
{
    fn aggregate_query(&self) -> Option<&Query<K>> {
        Some(&self.query)
    }

    fn start<'a>(&'a self, frame: &'a K::Frame<'_>) -> Box<dyn Running<K> + 'a> {
        Box::new(FunctionRun(
            move |_: &K::Frame<'_>, run: &mut RuleRun<'_>| match PreparedQueries::one(
                &self.query,
                frame,
            ) {
                Ok(prepared) => self.evaluate(frame, prepared.get(&self.query), run),
                Err(error) => fail(run, error),
            },
        ))
    }

    fn start_aggregated<'a>(
        &'a self,
        frame: &'a K::Frame<'_>,
        output: &'a Output,
    ) -> Box<dyn Running<K> + 'a> {
        Box::new(FunctionRun(
            move |_: &K::Frame<'_>, run: &mut RuleRun<'_>| {
                self.evaluate(frame, Some(output), run);
            },
        ))
    }
}

pub(in crate::lint) fn fail(run: &mut RuleRun<'_>, error: KernelError) {
    run.builder.fail(vec![crate::lint::ExecutionError {
        operation: "aggregate query".into(),
        source: None,
        message: error.to_string(),
    }]);
}

impl<P, T, K, C> AggregatePass<P, T, K, C>
where
    P: Provider<K>,
    T: ToSchema + TryFrom<StructData, Error = KernelError>,
    K: InputRoot,
    C: CheckSummary<P, T, K>,
{
    fn evaluate(&self, frame: &K::Frame<'_>, output: Option<&Output>, run: &mut RuleRun<'_>) {
        let Some(output) = output else {
            fail(
                run,
                KernelError::internal_error("aggregate result was not prepared"),
            );
            return;
        };
        if let Err(reason) = &output.provider {
            P::block(frame, P::anchor(frame), run, reason.clone());
            return;
        }
        let state = match P::get(frame) {
            Ok(value) => State {
                value,
                closed: K::closed(frame),
                marker: PhantomData,
            },
            Err(reason) => {
                P::block(frame, P::anchor(frame), run, reason);
                return;
            }
        };
        let mut d = Diagnostics {
            node: P::anchor(frame),
            protocol: K::anchor(frame),
            related: K::related(frame),
            run,
        };
        if let Some(reason) = &output.unsupported {
            d.gap_here(reason);
            return;
        }
        if output.incomplete {
            if let Some(partial) = self.partial {
                partial(&state, &output.unknown, &mut d);
            } else {
                d.with_origins(&output.unknown, |d| {
                    d.gap_here("aggregate contributors are incomplete or ambiguous");
                });
            }
        }
        let mut ordered = Vec::new();
        for (batch, mapping, origins) in &output.batches {
            let projected = match output.project(batch, mapping, &self.query.schema) {
                Ok(batch) => batch,
                Err(error) => {
                    fail(d.run, error);
                    return;
                }
            };
            #[cfg(test)]
            observations::record(|counts| counts.decodes += 1);
            let rows = Vec::<T>::collect_batches(std::iter::once(Ok(
                Box::new(ArrowEngineData::new(projected.clone()))
                    as Box<dyn delta_kernel::EngineData>,
            )));
            match rows {
                Ok(rows) => {
                    for (index, summary) in rows.into_iter().enumerate() {
                        let row = projected.slice(index, 1);
                        if self.order.is_some() {
                            ordered.push((summary, row, origins));
                        } else {
                            d.with_origins(origins, |d| {
                                self.check.check(&summary, &row, &state, d)
                            });
                        }
                    }
                }
                Err(error) => {
                    fail(d.run, error);
                    return;
                }
            }
        }
        if let Some(compare) = self.order {
            ordered.sort_by(|left, right| compare(&left.0, &right.0));
            for (summary, row, origins) in ordered {
                d.with_origins(origins, |d| self.check.check(&summary, &row, &state, d));
            }
        }
        output.finish::<K>(frame, &mut d);
    }
}
