use delta_kernel::schema::{ArrayType, DataType, MapType, MetadataValue, StructField, StructType};

use super::schema::walk;

#[test]
fn schema_walk_separates_selection_from_pruning_and_preserves_literal_paths() {
    // GIVEN: a literal dotted name and a nested field reached through both collection kinds.
    let leaf = StructType::try_new([StructField::nullable("leaf.name", DataType::LONG)
        .with_metadata([("comment", MetadataValue::String("kept".into()))])])
    .unwrap();
    let schema = StructType::try_new([
        StructField::nullable(
            "outer",
            ArrayType::new(MapType::new(DataType::STRING, leaf, true), true),
        ),
        StructField::nullable("last", DataType::LONG),
    ])
    .unwrap();
    let mut events = Vec::new();
    // WHEN: only atomic fields are selected while no subtree is pruned.
    walk(
        &schema,
        &mut events,
        |_, field, _| matches!(field.data_type(), DataType::Primitive(_)),
        |_, _, _| false,
        |path, field, events| {
            if field.name() == "leaf.name" {
                assert_eq!(
                    field.metadata().get("comment"),
                    Some(&MetadataValue::String("kept".into()))
                );
            }
            events.push(("enter", path.to_vec()));
        },
        |path, _, events| events.push(("exit", path.to_vec())),
    );
    // THEN: unselected containers are traversed and the literal dotted leaf stays one segment.
    let events: Vec<_> = events
        .into_iter()
        .map(|(event, path)| (event, path.join("/")))
        .collect();
    assert_eq!(
        events,
        vec![
            ("enter", "outer/element/value/leaf.name".into()),
            ("exit", "outer/element/value/leaf.name".into()),
            ("enter", "last".into()),
            ("exit", "last".into()),
        ]
    );
}

#[test]
fn schema_walk_brackets_children_and_prunes_only_the_requested_subtree() {
    // GIVEN: two parent fields have the same child layout.
    let child = StructType::try_new([StructField::nullable("child", DataType::LONG)]).unwrap();
    let schema = StructType::try_new([
        StructField::nullable("keep", child.clone()),
        StructField::nullable("prune", child),
    ])
    .unwrap();
    let mut events = Vec::new();
    // WHEN: both Fn hooks mutate the same explicit accumulator, pruning one parent's children.
    walk(
        &schema,
        &mut events,
        |_, _, _| true,
        |path, _, _| path == ["prune"],
        |path, _, events| events.push(format!("enter {}", path.join("/"))),
        |path, _, events| events.push(format!("exit {}", path.join("/"))),
    );
    // THEN: enter/exit bracket the retained children and still visit the pruned parent itself.
    assert_eq!(
        events,
        [
            "enter keep",
            "enter keep/child",
            "exit keep/child",
            "exit keep",
            "enter prune",
            "exit prune",
        ]
    );
}
