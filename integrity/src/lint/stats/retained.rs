use crate::lint::actions::Action;
use crate::lint::artifacts::actions::{file_key, unavailable};
use crate::lint::artifacts::replay::State;
use crate::lint::metadata::Node;

use super::{Sources, emission_metadata, prepare_actions};
use delta_kernel::expressions::Scalar;
use delta_kernel::schema::{DataType, StructType};

/// Parses each retained JSON document once, before either schema binding or evaluation.
pub(in crate::lint) fn prepare_retained(actions: &mut [Action], sources: &mut Sources) {
    for action in actions {
        if let Some(source) = sources.get(&action.node.subject) {
            action.node = source.fixed(&action.node);
        } else {
            sources.extend(prepare_actions(
                std::slice::from_mut(action),
                &unavailable(&[], "emission not yet bound"),
            ));
        }
    }
}

pub(in crate::lint) fn prepare_collection(root: &mut Node, sources: &mut Sources) {
    for node in root.field("allFiles").elements() {
        let mut actions = [Action {
            name: "add".into(),
            node,
        }];
        prepare_retained(&mut actions, sources);
        *root = root.clone().with_documents_from(&actions[0].node);
    }
}

/// Uses only the independent original association and the actual checkpoint-version metadata.
pub(in crate::lint) fn bind_retained(actions: &mut [Action], state: &State, sources: &Sources) {
    let schema = super::prepare::physical_schema(&state.metadata);
    for action in actions.iter_mut().filter(|action| action.name == "add") {
        let expected = file_key(&action.node).and_then(|key| state.files.get(&key));
        if let Some(source) = sources.get(&action.node.subject) {
            let metadata = expected.and_then(emission_metadata).unwrap_or_else(|| {
                unavailable(
                    action.node.origins(),
                    "independent retained stats emission unavailable",
                )
            });
            action.node = source.bind(&action.node, &metadata);
        }
        action.node = action
            .node
            .clone()
            .with_document(super::materialization_key(&action.node), &state.metadata);
        if let Some(schema) = &schema {
            let witness = state.metadata.field("schemaString").embedded();
            for field in ["minValues", "maxValues"] {
                let projection = action.node.field("stats_parsed").field(field);
                action.node = attach_types(
                    action.node.clone(),
                    &projection,
                    schema,
                    &witness,
                    &mut Vec::new(),
                );
            }
            let partitions = action.node.field("partitionValues_parsed");
            action.node = attach_types(
                action.node.clone(),
                &partitions,
                schema,
                &witness,
                &mut Vec::new(),
            );
        }
    }
}

pub(in crate::lint) fn bind_collection(root: &mut Node, state: &State, sources: &Sources) {
    for node in root.field("allFiles").elements() {
        let mut actions = [Action {
            name: "add".into(),
            node,
        }];
        bind_retained(&mut actions, state, sources);
        *root = root.clone().with_documents_from(&actions[0].node);
    }
}

fn attach_types(
    mut action: Node,
    values: &Node,
    schema: &StructType,
    witness: &Node,
    path: &mut Vec<String>,
) -> Node {
    for (name, node) in values.members() {
        path.push(name.clone());
        if let Some(field) = schema.field(&name) {
            if let DataType::Struct(schema) = field.data_type() {
                action = attach_types(action, &node, schema, witness, path);
            } else {
                let key = super::type_key(&action, path);
                action = action.with_document(
                    key,
                    &witness.parsed_scalar(Scalar::Null(field.data_type().clone())),
                );
            }
        }
        path.pop();
    }
    action
}
