use super::super::fields::Fields;
use super::{Kind, Node, SourceFacts};
use crate::lint::rules::RuleRun;

/// Checks raw SQL occurrences independently of semantic container binding.
pub(in crate::lint::metadata) fn check(
    facts: &SourceFacts<'_>,
    fields: &Fields,
    run: &mut RuleRun<'_>,
) {
    for metadata in facts.metadata_inputs() {
        for config in field_inputs(metadata, "configuration") {
            if config.usable(Kind::Object, run) {
                for (key, expression) in config.members() {
                    if key.starts_with("delta.constraints.") {
                        validate(&expression, fields, run);
                    }
                }
            }
        }
    }
    facts.expression_schema_syntax(fields, run);
}

impl SourceFacts<'_> {
    /// Checks actual serialized schema occurrences independently of canonical schema acceptance.
    pub(in crate::lint::metadata) fn expression_schema_syntax(
        &self,
        fields: &Fields,
        run: &mut RuleRun<'_>,
    ) {
        for schema in self.schema_inputs() {
            annotations(schema, self, fields, run);
        }
    }
}

fn field_inputs(parent: &Node, key: &str) -> Vec<Node> {
    let values: Vec<_> = parent
        .members()
        .into_iter()
        .filter(|(name, _)| name == key)
        .map(|(_, value)| value)
        .collect();
    if !values.is_empty() {
        return values;
    }
    vec![parent.field(key)]
}

fn annotations(dtype: &Node, facts: &SourceFacts<'_>, fields: &Fields, run: &mut RuleRun<'_>) {
    if dtype.string().is_some() {
        return;
    }
    if !dtype.usable(Kind::Object, run) {
        return;
    }
    let tag = dtype.field("type");
    let known_tag = tag.usable(Kind::String, run);
    if known_tag && !matches!(tag.string(), Some("struct" | "array" | "map" | "variant")) {
        dtype.block(
            run,
            "annotation enumeration for this schema type is not implemented",
        );
    }
    match tag.string() {
        Some("struct") => {
            dtype.field("fields").usable(Kind::Array, run);
        }
        Some("array" | "map") => {
            let required = if tag.string() == Some("array") {
                &["elementType"][..]
            } else {
                &["keyType", "valueType"][..]
            };
            for key in required {
                super::schema::usable_type(&dtype.field(key), run);
            }
        }
        _ => {}
    }
    for (key, child) in dtype.members() {
        if key == "fields" && tag.string() == Some("struct") {
            if !child.usable(Kind::Array, run) {
                continue;
            }
            for field in child.elements() {
                if !field.usable(Kind::Object, run) {
                    continue;
                }
                for metadata in field_inputs(&field, "metadata") {
                    if metadata.absent() {
                        metadata.inapplicable(run);
                        continue;
                    }
                    if !metadata.usable(Kind::Object, run) {
                        continue;
                    }
                    for (key, expression) in metadata.members() {
                        match key.as_str() {
                            "delta.generationExpression" | "CURRENT_DEFAULT" | "EXISTS_DEFAULT" => {
                                validate(&expression, fields, run);
                            }
                            "delta.invariants" => {
                                let invariant = facts.embedded(&expression);
                                if invariant.usable(Kind::Object, run) {
                                    for wrapper in field_inputs(&invariant, "expression") {
                                        if wrapper.usable(Kind::Object, run) {
                                            for sql in field_inputs(&wrapper, "expression") {
                                                validate(&sql, fields, run);
                                            }
                                        }
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                }
                let dtype = field.field("type");
                super::schema::usable_type(&dtype, run);
                for dtype in field_inputs(&field, "type") {
                    annotations(&dtype, facts, fields, run);
                }
            }
        } else if super::super::fields::prepare::collection_children(
            tag.string().unwrap_or_default(),
        )
        .iter()
        .any(|(name, _)| *name == key)
        {
            annotations(&child, facts, fields, run);
        }
    }
    dtype.evaluated(run);
}

fn validate(node: &Node, fields: &Fields, run: &mut RuleRun<'_>) {
    if !node.usable(Kind::String, run) {
        return;
    }
    let Some(sql) = node.string() else {
        return;
    };
    if sql.trim().is_empty() {
        node.violation(run, "nonempty SQL expression", "empty expression");
        return;
    }
    match fields.sql_expression(&node.subject, node.origins()) {
        Some(Ok(_)) => node.evaluated(run),
        Some(Err(reason)) => node.block(run, reason.clone()),
        None => node.block(run, "SQL expression parse outcome was not prepared"),
    }
}
