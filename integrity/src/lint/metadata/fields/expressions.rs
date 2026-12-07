//! SQL input qualification and analysis over the selected Fields' shared parse outcomes.

use delta_kernel::schema::DataType;
use sqlparser::ast::Expr;

use super::{Fields, Kind, Node};
use crate::lint::metadata::expressions::{self, Issue, Type};
use crate::lint::metadata::schema;
use crate::lint::visit::typed::Diagnostics;

impl Fields {
    /// Supplies inference results and canonical assignment operands for qualified SQL.
    pub(in crate::lint::metadata) fn expression_types(
        &self,
        check: impl Fn(Option<Type>, Option<&DataType>, bool, &[Issue], &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.expression_inputs(
            |node, expected, d| {
                let Some(expression) = self.parsed_expression(node, d) else {
                    return;
                };
                d.with_source(node, |d| {
                    expressions::identifiers(
                        expression,
                        d,
                        &mut |path, d| {
                            let field = schema::resolve(&self.governing, path, false);
                            if field.absent() {
                                d.gap_here(&format!("SQL column path does not exist: {path:?}"));
                            } else if !field.kind(Kind::Object) {
                                d.gap_here(&format!(
                                    "SQL column resolution is ambiguous or unavailable: {path:?}"
                                ));
                            } else {
                                d.evaluated_here();
                            }
                        },
                        0,
                    );
                    let mut issues = Vec::new();
                    let actual = expressions::infer(expression, &self.governing, 0, &mut issues);
                    let target = expected
                        .and_then(|name| serde_json::from_value::<DataType>(name.into()).ok());
                    let exact = expressions::direct_column_type(expression, &self.governing)
                        .as_deref()
                        == expected;
                    check(actual, target.as_ref(), exact, &issues, d);
                });
            },
            d,
        );
    }

    /// Resolves each independently traversable reference without gating on type inference.
    pub(in crate::lint::metadata) fn expression_references(
        &self,
        check: impl Fn(&[Vec<String>], &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.expression_inputs(
            |node, _, d| {
                let Some(expression) = self.parsed_expression(node, d) else {
                    return;
                };
                d.with_source(node, |d| {
                    let mut missing = Vec::new();
                    expressions::identifiers(
                        expression,
                        d,
                        &mut |path, d| {
                            let field = schema::resolve(&self.governing, path, false);
                            if field.absent() {
                                missing.push(path.to_vec());
                            } else if !field.kind(Kind::Object) {
                                d.gap_here(&format!(
                                    "SQL column resolution is ambiguous or unavailable: {path:?}"
                                ));
                            } else {
                                d.evaluated_here();
                            }
                        },
                        0,
                    );
                    check(&missing, d);
                });
            },
            d,
        );
    }

    /// Supplies bounded SQL support issues without converting type errors into coverage violations.
    pub(in crate::lint::metadata) fn expression_support(
        &self,
        check: impl Fn(&[Issue], &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.expression_inputs(
            |node, _, d| {
                let Some(expression) = self.parsed_expression(node, d) else {
                    return;
                };
                d.with_source(node, |d| {
                    expressions::identifiers(expression, d, &mut |_, _| {}, 0);
                    let mut issues = Vec::new();
                    expressions::infer(expression, &self.governing, 0, &mut issues);
                    check(&issues, d);
                });
            },
            d,
        );
    }

    fn recovered_invariant(
        &self,
        node: &Node,
        check: &impl Fn(&Node, Option<&str>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) -> bool {
        let [origin] = node.origins() else {
            return false;
        };
        if !origin.unique {
            return false;
        }
        let key = super::expression_key(&node.subject, node.origins());
        let mut matches = self
            .invariants
            .range(key.clone()..)
            .take_while(|(subject, _)| match (subject, &key) {
                (
                    crate::lint::Subject::Occurrence(left),
                    crate::lint::Subject::Occurrence(right),
                ) => left.origin == right.origin,
                _ => *subject == &key,
            });
        let Some((_, invariant)) = matches.next() else {
            return false;
        };
        if matches.next().is_some() {
            d.source_block(node, "invariant document association is ambiguous");
            return true;
        }
        if d.raw_source_usable(invariant, Kind::Object) {
            let wrapper = invariant.field("expression");
            if d.raw_source_usable(&wrapper, Kind::Object) {
                let sql = super::prepare::annotation_node(&wrapper.field("expression"));
                check(&sql, Some("boolean"), d);
            }
        }
        true
    }

    fn parsed_expression<'a>(
        &'a self,
        node: &Node,
        d: &mut Diagnostics<'_, '_>,
    ) -> Option<&'a Expr> {
        if !d.source_usable(node, Kind::String) {
            return None;
        }
        let sql = node.string()?;
        if sql.trim().is_empty() {
            d.source_block(node, "empty SQL expression prevents semantic checking");
            return None;
        }
        match self.sql_expression(&node.subject, node.origins()) {
            Some(Ok(expression)) => Some(expression),
            Some(Err(reason)) => {
                d.source_block(node, reason.clone());
                None
            }
            None => {
                d.source_block(node, "SQL expression parse outcome was not prepared");
                None
            }
        }
    }

    fn expression_inputs(
        &self,
        check: impl Fn(&Node, Option<&str>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let config = self.metadata.field("configuration");
        if d.source_usable(&config, Kind::Object) {
            for (key, expression) in config.members() {
                if key.starts_with("delta.constraints.") {
                    let qualified = config.field(&key);
                    if qualified.uncertain() {
                        d.source_block(&qualified, "constraint expression is ambiguous");
                    } else {
                        check(&expression, Some("boolean"), d);
                    }
                }
            }
        }
        annotation_inputs(self, &self.governing, &check, d);
    }
}

fn annotation_inputs(
    fields: &Fields,
    dtype: &Node,
    check: &impl Fn(&Node, Option<&str>, &mut Diagnostics<'_, '_>),
    d: &mut Diagnostics<'_, '_>,
) {
    if dtype.string().is_some() || !d.source_usable(dtype, Kind::Object) {
        return;
    }
    let tag = dtype.field("type");
    if !d.source_usable(&tag, Kind::String) {
        return;
    }
    if !matches!(tag.string(), Some("struct" | "array" | "map" | "variant")) {
        d.source_block(
            dtype,
            "annotation enumeration for this schema type is not implemented",
        );
        return;
    }
    match tag.string() {
        Some("struct") => {
            d.source_usable(&dtype.field("fields"), Kind::Array);
        }
        Some(kind @ ("array" | "map")) => {
            for (key, _) in super::prepare::collection_children(kind) {
                usable_type(&dtype.field(key), d);
            }
        }
        _ => {}
    }
    for (key, child) in dtype.members() {
        if dtype.field(&key).uncertain() {
            continue;
        }
        if key == "fields" && tag.string() == Some("struct") {
            if !d.source_usable(&child, Kind::Array) {
                continue;
            }
            for field in child.elements() {
                if !d.source_usable(&field, Kind::Object) {
                    continue;
                }
                column_inputs(fields, &field, check, d);
                let dtype = field.field("type");
                if usable_type(&dtype, d) {
                    annotation_inputs(fields, &dtype, check, d);
                }
            }
        } else if super::prepare::collection_children(tag.string().unwrap_or_default())
            .iter()
            .any(|(name, _)| *name == key)
        {
            annotation_inputs(fields, &child, check, d);
        }
    }
    d.source_evaluated(dtype);
}

fn column_inputs(
    fields: &Fields,
    field: &Node,
    check: &impl Fn(&Node, Option<&str>, &mut Diagnostics<'_, '_>),
    d: &mut Diagnostics<'_, '_>,
) {
    let metadata = field.field("metadata");
    if metadata.absent() {
        d.source_inapplicable(&metadata);
        return;
    }
    if !d.source_usable(&metadata, Kind::Object) {
        return;
    }
    for (key, expression) in metadata.members() {
        if matches!(
            key.as_str(),
            "delta.generationExpression"
                | "CURRENT_DEFAULT"
                | "EXISTS_DEFAULT"
                | "delta.invariants"
        ) && metadata.field(&key).uncertain()
        {
            d.source_block(
                &metadata.field(&key),
                "column expression annotation is ambiguous",
            );
            continue;
        }
        match key.as_str() {
            "delta.generationExpression" | "CURRENT_DEFAULT" | "EXISTS_DEFAULT" => {
                let expected = field.field("type");
                check(&expression, expected.string(), d);
            }
            "delta.invariants" => {
                if fields.recovered_invariant(&expression, check, d) {
                    continue;
                }
                let invariant = expression.embedded();
                if d.source_usable(&invariant, Kind::Object) {
                    let wrapper = invariant.field("expression");
                    if d.source_usable(&wrapper, Kind::Object) {
                        check(&wrapper.field("expression"), Some("boolean"), d);
                    }
                }
            }
            _ => {}
        }
    }
}

fn usable_type(node: &Node, d: &mut Diagnostics<'_, '_>) -> bool {
    if node.kind(Kind::String) || node.kind(Kind::Object) {
        d.source_evaluated(node);
        true
    } else {
        d.source_block(
            node,
            "traversal requires an unambiguous type name or type object",
        );
        false
    }
}
