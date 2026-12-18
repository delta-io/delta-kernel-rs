//! [`SchemaChange`]: how a commit changed the schema of its table.

use crate::expressions::ColumnName;
use crate::schema::diff::{
    DataTypePathStep, FieldChangeKind, SchemaDiff, SchemaDiffError, UpdatedField,
};
use crate::schema::{DataType, StructType};
use crate::table_features::ColumnMappingMode;
use crate::{KernelError, KernelResult};

/// A change that a commit made to the schema of its table.
///
/// A column is the same column before and after a commit if the table's data files store it under
/// the same name and, when both schemas use column mapping, with the same column mapping ID. Its
/// name in the schema does not decide that: a column can be renamed without touching the data
/// files, and a column that was dropped and added back under the same name is a new column that
/// older data files do not hold. The first is reported as a [`SchemaChange::RenameColumn`], the
/// second as a [`SchemaChange::DropColumn`] and a [`SchemaChange::AddColumn`], even though the
/// schema names the same columns before and after. On a table that cannot rename columns, a field
/// whose name changes, even if only in case, is reported as a [`SchemaChange::DropColumn`] and a
/// [`SchemaChange::AddColumn`]. A nested field is the same field only under the same parent: if a
/// commit replaces a struct, for example by giving it a new column mapping ID and physical name,
/// the struct is dropped and added, and so is each field inside it that keeps its own ID and
/// physical name, at its own paths.
///
/// Some commits change how the table's data files store its columns. After such a commit, data
/// files written before it may not be readable as the columns of the schema after it, and
/// Kernel cannot tell from the commit whether they are. Such a commit reports every top-level
/// column as a [`SchemaChange::DropColumn`] and a [`SchemaChange::AddColumn`], whether or not
/// its name or type changed.
///
/// Paths use the field names from before the commit, even if the commit also renamed the field
/// or one of its ancestors: a change to `a.x` stays `a.x` when `a` is renamed to `b`. Only the
/// [`SchemaChange::AddColumn`] of a column that moved or got a new column mapping ID or physical
/// name uses its path after the commit. Array elements and map keys and values use the segments
/// `element`, `key`, and `value`, both as the target of a change (`tags.element` for a changed
/// element type) and on the way to a nested field (`tags.element.id`). The changes describe the
/// difference between two schemas; they are not a sequence to apply in order. The order of the
/// fields of a struct is not part of that difference: a commit that only reorders fields changes
/// nothing.
///
/// The changes are only reported: which changes a reader of the commits tolerates is up to
/// the connector.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub enum SchemaChange {
    /// A column or nested field was added. A struct added with all its fields is one change.
    AddColumn {
        /// The path of the added field.
        column: ColumnName,
        /// Whether the added field is nullable.
        nullable: bool,
    },
    /// A column or nested field was removed. A struct removed with all its fields is one change.
    DropColumn { column: ColumnName },
    /// A column or nested field was given the name `new_name` within the same struct.
    RenameColumn {
        column: ColumnName,
        new_name: String,
    },
    /// The data type of a column, nested field, array element, map key, or map value changed
    /// from `old_type` to `new_type`. The change is reported at the innermost path where the two
    /// types differ in kind.
    ChangeColumnType {
        column: ColumnName,
        old_type: DataType,
        new_type: DataType,
    },
    /// A column, nested field, array element, or map value changed from NOT NULL to nullable.
    SetNullable { column: ColumnName },
    /// A column, nested field, array element, or map value changed from nullable to NOT NULL.
    SetNotNull { column: ColumnName },
}

impl SchemaChange {
    /// The path of the field that this change is about.
    pub fn column(&self) -> &ColumnName {
        match self {
            Self::AddColumn { column, .. }
            | Self::DropColumn { column }
            | Self::RenameColumn { column, .. }
            | Self::ChangeColumnType { column, .. }
            | Self::SetNullable { column }
            | Self::SetNotNull { column } => column,
        }
    }
}

/// Returns the changes between the schema `before`, of a table with the column mapping mode
/// `before_mode`, and the schema `after`, of the same table with the mode `after_mode`.
///
/// [`SchemaDiff::try_new`] pairs the fields of the two schemas, including across a change of the
/// mode, and fails only if a schema is invalid for its mode. A pair whose column mapping ID,
/// physical name, or parent differs is a new column: it is dropped and added, and its other changes
/// are not reported. The order of the fields of a struct is not compared, and changes to field
/// metadata are not reported.
pub(super) fn diff_schemas(
    before: &StructType,
    before_mode: ColumnMappingMode,
    after: &StructType,
    after_mode: ColumnMappingMode,
) -> KernelResult<Vec<SchemaChange>> {
    let diff = SchemaDiff::try_new(before, before_mode, after, after_mode)
        .map_err(invalid_schema_error)?;
    let dropped = diff
        .removed_fields
        .into_iter()
        .map(|removed| SchemaChange::DropColumn {
            column: removed.before_path,
        });
    let added = diff
        .added_fields
        .into_iter()
        .map(|added| SchemaChange::AddColumn {
            column: added.before_path,
            nullable: added.field.is_nullable(),
        });
    let updated = diff.updated_fields.into_iter().flat_map(update_changes);
    Ok(dropped.chain(added).chain(updated).collect())
}

/// The error for a schema that [`SchemaDiff::try_new`] rejects: the message of the failed check,
/// with the schema it is about.
fn invalid_schema_error(error: SchemaDiffError) -> KernelError {
    match error.source.without_backtrace() {
        KernelError::Schema(message) => KernelError::schema(format!(
            "Invalid schema {} the commit: {message}",
            error.side
        )),
        _ => error.source,
    }
}

/// Whether an update pairs two different columns in the context of a CommitSummary. A new column
/// mapping ID, physical name, or parent are reported as a new column.
fn is_new_column(update: &UpdatedField) -> bool {
    update.changes.iter().any(|change| {
        matches!(
            change,
            FieldChangeKind::PhysicalNameChanged
                | FieldChangeKind::IdChanged
                | FieldChangeKind::ParentChanged
        )
    })
}

/// The changes of an updated field. A new column is dropped at its path before the commit and
/// added at its path after it. The other changes are at the paths from before the commit, and
/// changes to field metadata are not reported.
fn update_changes(update: UpdatedField) -> Vec<SchemaChange> {
    if is_new_column(&update) {
        return vec![
            SchemaChange::DropColumn {
                column: update.before_path,
            },
            SchemaChange::AddColumn {
                column: update.after_path,
                nullable: update.after.is_nullable(),
            },
        ];
    }
    let column = update.before_path;
    let new_name = update.after.name().clone();
    update
        .changes
        .into_iter()
        .filter_map(|change| match change {
            FieldChangeKind::Renamed => Some(SchemaChange::RenameColumn {
                column: column.clone(),
                new_name: new_name.clone(),
            }),
            FieldChangeKind::NullabilityLoosened => Some(SchemaChange::SetNullable {
                column: column.clone(),
            }),
            FieldChangeKind::NullabilityTightened => Some(SchemaChange::SetNotNull {
                column: column.clone(),
            }),
            FieldChangeKind::TypeChanged {
                position,
                before,
                after,
            } => Some(SchemaChange::ChangeColumnType {
                column: path_with_steps(&column, &position),
                old_type: before,
                new_type: after,
            }),
            FieldChangeKind::ContainerNullabilityLoosened { position } => {
                Some(SchemaChange::SetNullable {
                    column: path_with_steps(&column, &position),
                })
            }
            FieldChangeKind::ContainerNullabilityTightened { position } => {
                Some(SchemaChange::SetNotNull {
                    column: path_with_steps(&column, &position),
                })
            }
            FieldChangeKind::MetadataChanged { .. }
            | FieldChangeKind::PhysicalNameChanged
            | FieldChangeKind::IdChanged
            | FieldChangeKind::ParentChanged => None,
        })
        .collect()
}

/// The path of the type that `steps` lead to from the type of the field at `path`.
fn path_with_steps(path: &ColumnName, steps: &[DataTypePathStep]) -> ColumnName {
    path.join(&ColumnName::new(steps.iter().map(|step| step.as_str())))
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use test_utils::assert_result_error_with_message;

    use super::*;
    use crate::commit_range::tests::{mapped, mapped_int, stored_as};
    use crate::schema::{ArrayType, MapType, StructField, schema};

    const NONE: ColumnMappingMode = ColumnMappingMode::None;
    const NAME: ColumnMappingMode = ColumnMappingMode::Name;
    const ID: ColumnMappingMode = ColumnMappingMode::Id;

    /// Asserts that `actual` holds the changes `expected` in any order: the changes describe a
    /// difference, not a sequence.
    fn assert_same_changes(actual: &[SchemaChange], expected: &[SchemaChange]) {
        assert_eq!(actual.len(), expected.len(), "{actual:?} != {expected:?}");
        for change in expected {
            assert!(actual.contains(change), "{actual:?} lacks {change:?}");
        }
    }

    /// The path of `field`, a field of the struct at `parent`.
    fn field_path(parent: &ColumnName, field: &StructField) -> ColumnName {
        parent.join(&ColumnName::new([field.name()]))
    }

    fn column(path: &[&str]) -> ColumnName {
        ColumnName::new(path.iter().copied())
    }

    fn drop_column(path: &[&str]) -> SchemaChange {
        SchemaChange::DropColumn {
            column: column(path),
        }
    }

    fn add(parent: &[&str], field: StructField) -> SchemaChange {
        SchemaChange::AddColumn {
            column: field_path(&column(parent), &field),
            nullable: field.is_nullable(),
        }
    }

    fn rename(path: &[&str], new_name: &str) -> SchemaChange {
        SchemaChange::RenameColumn {
            column: column(path),
            new_name: new_name.to_string(),
        }
    }

    fn change_type(
        path: &[&str],
        old_type: impl Into<DataType>,
        new_type: impl Into<DataType>,
    ) -> SchemaChange {
        SchemaChange::ChangeColumnType {
            column: column(path),
            old_type: old_type.into(),
            new_type: new_type.into(),
        }
    }

    fn set_nullable(path: &[&str]) -> SchemaChange {
        SchemaChange::SetNullable {
            column: column(path),
        }
    }

    fn set_not_null(path: &[&str]) -> SchemaChange {
        SchemaChange::SetNotNull {
            column: column(path),
        }
    }

    /// A schema whose column `map` maps `key` to `value`.
    fn map_schema(key: DataType, value: DataType, value_contains_null: bool) -> StructType {
        let map = MapType::new(key, value, value_contains_null);
        StructType::try_new([StructField::nullable("map", map)]).unwrap()
    }

    fn mapped_struct(name: &str, id: i64, fields: Vec<StructField>) -> StructField {
        let fields = StructType::try_new(fields).unwrap();
        mapped(StructField::nullable(name, fields), id)
    }

    fn mapped_array_of_struct(name: &str, id: i64, fields: Vec<StructField>) -> StructField {
        let element = StructType::try_new(fields).unwrap();
        mapped(
            StructField::nullable(name, ArrayType::new(element, true)),
            id,
        )
    }

    #[rstest]
    #[case::unchanged(
        schema! { nullable "a": INTEGER },
        schema! { nullable "a": INTEGER },
        vec![],
    )]
    #[case::added_and_dropped(
        schema! { nullable "a": INTEGER, nullable "b": STRING },
        schema! { nullable "a": INTEGER, nullable "c": STRING },
        vec![drop_column(&["b"]), add(&[], StructField::nullable("c", DataType::STRING))],
    )]
    #[case::nullability_and_type(
        schema! { not_null "a": INTEGER, nullable "b": INTEGER },
        schema! { nullable "a": LONG, not_null "b": INTEGER },
        vec![
            set_nullable(&["a"]),
            change_type(&["a"], DataType::INTEGER, DataType::LONG),
            set_not_null(&["b"]),
        ],
    )]
    #[case::nested_struct_is_compared_field_by_field(
        schema! {
            nullable "s": { nullable "x": INTEGER, not_null "y": INTEGER, nullable "z": INTEGER },
        },
        schema! {
            nullable "s": { nullable "x": LONG, nullable "y": INTEGER, nullable "new": INTEGER },
        },
        vec![
            change_type(&["s", "x"], DataType::INTEGER, DataType::LONG),
            set_nullable(&["s", "y"]),
            drop_column(&["s", "z"]),
            add(&["s"], StructField::nullable("new", DataType::INTEGER)),
        ],
    )]
    #[case::struct_field_added_inside_an_array(
        schema! { nullable "list": [ nullable { nullable "x": INTEGER } ] },
        schema! { nullable "list": [ nullable { nullable "x": INTEGER, nullable "y": INTEGER } ] },
        vec![add(&["list", "element"], StructField::nullable("y", DataType::INTEGER))],
    )]
    #[case::element_type_and_nullability_change_at_the_element(
        schema! { nullable "list": [ not_null INTEGER ] },
        schema! { nullable "list": [ nullable LONG ] },
        vec![
            set_nullable(&["list", "element"]),
            change_type(&["list", "element"], DataType::INTEGER, DataType::LONG),
        ],
    )]
    #[case::inner_element_changes_of_nested_arrays_are_at_the_inner_element(
        schema! { nullable "m": [ nullable [ not_null INTEGER ] ] },
        schema! { nullable "m": [ nullable [ nullable LONG ] ] },
        vec![
            set_nullable(&["m", "element", "element"]),
            change_type(&["m", "element", "element"], DataType::INTEGER, DataType::LONG),
        ],
    )]
    #[case::map_key_and_value_change_at_the_key_and_value(
        map_schema(DataType::INTEGER, DataType::INTEGER, true),
        map_schema(DataType::LONG, DataType::STRING, false),
        vec![
            change_type(&["map", "key"], DataType::INTEGER, DataType::LONG),
            set_not_null(&["map", "value"]),
            change_type(&["map", "value"], DataType::INTEGER, DataType::STRING),
        ],
    )]
    #[case::different_kind_of_type_is_one_change(
        schema! { nullable "a": { nullable "x": INTEGER } },
        schema! { nullable "a": [ nullable INTEGER ] },
        vec![change_type(
            &["a"],
            StructType::try_new([StructField::nullable("x", DataType::INTEGER)]).unwrap(),
            ArrayType::new(DataType::INTEGER, true),
        )],
    )]
    #[case::void_column_given_a_type(
        schema! { nullable "a": VOID },
        schema! { nullable "a": STRING },
        vec![change_type(&["a"], DataType::VOID, DataType::STRING)],
    )]
    #[case::field_moved_to_another_struct_is_dropped_and_added(
        schema! {
            nullable "s": { nullable "x": INTEGER },
            nullable "t": { nullable "y": INTEGER },
        },
        schema! {
            nullable "s": {},
            nullable "t": { nullable "y": INTEGER, nullable "x": INTEGER },
        },
        vec![drop_column(&["s", "x"]), add(&["t"], StructField::nullable("x", DataType::INTEGER))],
    )]
    #[case::name_that_only_changes_case_is_dropped_and_added(
        schema! { nullable "id": INTEGER },
        schema! { nullable "ID": INTEGER },
        vec![drop_column(&["id"]), add(&[], StructField::nullable("ID", DataType::INTEGER))],
    )]
    #[case::reordered_fields_are_not_a_change(
        schema! { nullable "a": INTEGER, nullable "b": INTEGER },
        schema! { nullable "b": INTEGER, nullable "a": INTEGER },
        vec![],
    )]
    fn changes_without_column_mapping(
        #[case] before: StructType,
        #[case] after: StructType,
        #[case] expected: Vec<SchemaChange>,
    ) {
        let changes = diff_schemas(&before, NONE, &after, NONE).unwrap();
        assert_same_changes(&changes, &expected);
    }

    #[rstest]
    #[case::unchanged(vec![mapped_int("a", 1)], vec![mapped_int("a", 1)], vec![])]
    #[case::dropped_and_added_back_under_the_same_name(
        vec![mapped_int("a", 1)],
        vec![mapped_int("a", 2)],
        vec![drop_column(&["a"]), add(&[], mapped_int("a", 2))],
    )]
    #[case::names_swapped(
        vec![mapped_int("a", 1), mapped_int("b", 2)],
        vec![mapped_int("b", 1), mapped_int("a", 2)],
        vec![rename(&["a"], "b"), rename(&["b"], "a")],
    )]
    #[case::paths_under_a_renamed_parent_use_its_name_before_the_commit(
        vec![mapped_struct("z", 1, vec![mapped_int("x", 2), mapped_int("gone", 3)])],
        vec![mapped_struct("s", 1, vec![mapped_int("y", 2), mapped_int("new", 4)])],
        vec![
            rename(&["z"], "s"),
            rename(&["z", "x"], "y"),
            drop_column(&["z", "gone"]),
            add(&["z"], mapped_int("new", 4)),
        ],
    )]
    #[case::type_and_nullability(
        vec![mapped(StructField::not_null("a", DataType::INTEGER), 1)],
        vec![mapped(StructField::nullable("a", DataType::LONG), 1)],
        vec![
            set_nullable(&["a"]),
            change_type(&["a"], DataType::INTEGER, DataType::LONG),
        ],
    )]
    #[case::field_renamed_inside_an_array(
        vec![mapped_array_of_struct("list", 1, vec![mapped_int("x", 2)])],
        vec![mapped_array_of_struct("list", 1, vec![mapped_int("y", 2)])],
        vec![rename(&["list", "element", "x"], "y")],
    )]
    #[case::field_moved_to_another_struct_is_dropped_and_added(
        vec![mapped_struct("s", 1, vec![mapped_int("x", 3)]), mapped_struct("t", 2, vec![])],
        vec![mapped_struct("s", 1, vec![]), mapped_struct("t", 2, vec![mapped_int("x", 3)])],
        vec![drop_column(&["s", "x"]), add(&["t"], mapped_int("x", 3))],
    )]
    #[case::replaced_parent_is_dropped_and_added_with_a_child_that_keeps_its_id(
        vec![mapped_struct("s", 1, vec![mapped_int("x", 2), mapped_int("y", 3)])],
        vec![mapped_struct("s", 4, vec![
            mapped_int("x", 2),
            mapped(StructField::nullable("y", DataType::STRING), 5),
        ])],
        vec![
            drop_column(&["s"]),
            drop_column(&["s", "x"]),
            add(&["s"], mapped_int("x", 2)),
            add(&[], mapped_struct("s", 4, vec![
                mapped_int("x", 2),
                mapped(StructField::nullable("y", DataType::STRING), 5),
            ])),
        ],
    )]
    #[case::new_physical_name_for_an_id_is_a_new_column(
        vec![mapped_int("a", 1)],
        vec![stored_as("a", 1, "other")],
        vec![drop_column(&["a"]), add(&[], stored_as("a", 1, "other"))],
    )]
    #[case::new_id_on_a_physical_name_is_a_new_column(
        vec![mapped_int("a", 1)],
        vec![stored_as("a", 2, "col-1")],
        vec![drop_column(&["a"]), add(&[], stored_as("a", 2, "col-1"))],
    )]
    #[case::identity_change_and_rename_is_only_a_drop_and_an_add(
        vec![mapped_int("a", 1)],
        vec![stored_as("b", 1, "other")],
        vec![drop_column(&["a"]), add(&[], stored_as("b", 1, "other"))],
    )]
    #[case::parent_with_a_new_id_is_dropped_and_added_and_its_child_renamed(
        vec![mapped_struct("s", 1, vec![mapped_int("x", 2), mapped_int("y", 3)])],
        vec![mapped(
            StructField::nullable(
                "s",
                StructType::try_new([mapped_int("x", 2), mapped_int("z", 3)]).unwrap(),
            ),
            4,
        )
        .add_metadata([("delta.columnMapping.physicalName", "col-1")])],
        vec![
            drop_column(&["s"]),
            rename(&["s", "y"], "z"),
            add(
                &[],
                mapped(
                    StructField::nullable(
                        "s",
                        StructType::try_new([mapped_int("x", 2), mapped_int("z", 3)]).unwrap(),
                    ),
                    4,
                )
                .add_metadata([("delta.columnMapping.physicalName", "col-1")]),
            ),
        ],
    )]
    #[case::field_moved_into_a_renamed_parent_is_added_at_its_path_after_the_commit(
        vec![mapped_struct("a", 1, vec![]), mapped_int("x", 2)],
        vec![mapped_struct("b", 1, vec![mapped_int("x", 2)])],
        vec![rename(&["a"], "b"), drop_column(&["x"]), add(&["b"], mapped_int("x", 2))],
    )]
    #[case::field_inside_a_type_that_changes_its_kind_is_dropped_and_added(
        vec![mapped_struct("s", 1, vec![mapped_int("x", 2)])],
        vec![mapped_array_of_struct("s", 1, vec![mapped_int("x", 2)])],
        vec![
            change_type(
                &["s"],
                StructType::try_new([mapped_int("x", 2)]).unwrap(),
                ArrayType::new(StructType::try_new([mapped_int("x", 2)]).unwrap(), true),
            ),
            drop_column(&["s", "x"]),
            add(&["s", "element"], mapped_int("x", 2)),
        ],
    )]
    #[case::field_metadata_change_is_not_reported(
        vec![mapped_int("a", 1)],
        vec![mapped_int("a", 1).add_metadata([("comment", "a comment")])],
        vec![],
    )]
    fn changes_with_column_mapping(
        #[case] before: Vec<StructField>,
        #[case] after: Vec<StructField>,
        #[case] expected: Vec<SchemaChange>,
        #[values(NAME, ID)] mode: ColumnMappingMode,
    ) {
        let before = StructType::try_new(before).unwrap();
        let after = StructType::try_new(after).unwrap();
        let changes = diff_schemas(&before, mode, &after, mode).unwrap();
        assert_same_changes(&changes, &expected);
    }

    #[rstest]
    #[case::before(
        vec![stored_as("a", 1, "col-1"), stored_as("b", 2, "col-1")],
        vec![mapped_int("a", 1)],
    )]
    #[case::after(
        vec![mapped_int("a", 1)],
        vec![stored_as("a", 1, "col-1"), stored_as("b", 2, "col-1")],
    )]
    fn fields_of_a_struct_that_share_a_physical_name_are_an_error(
        #[case] before: Vec<StructField>,
        #[case] after: Vec<StructField>,
    ) {
        let before = StructType::try_new(before).unwrap();
        let after = StructType::try_new(after).unwrap();
        assert_result_error_with_message(
            diff_schemas(&before, NAME, &after, NAME),
            "Duplicate `delta.columnMapping.physicalName` 'col-1' assigned to both 'a' and 'b'",
        );
    }

    #[rstest]
    #[case::columns_keep_their_names(
        vec![stored_as("a", 1, "a"), stored_as("b", 2, "b")],
        vec![],
    )]
    #[case::column_renamed_by_the_same_commit(
        vec![stored_as("a", 1, "a"), stored_as("c", 2, "b")],
        vec![rename(&["b"], "c")],
    )]
    #[case::column_added_by_the_same_commit(
        vec![stored_as("a", 1, "a"), stored_as("b", 2, "b"), mapped_int("c", 3)],
        vec![add(&[], mapped_int("c", 3))],
    )]
    #[case::column_replaced_under_its_name_by_the_same_commit(
        vec![stored_as("a", 1, "a"), mapped_int("b", 2)],
        vec![drop_column(&["b"]), add(&[], mapped_int("b", 2))],
    )]
    fn turning_column_mapping_on_in_name_mode_keeps_the_columns_stored_under_their_names(
        #[case] after: Vec<StructField>,
        #[case] expected: Vec<SchemaChange>,
    ) {
        let before = schema! { nullable "a": INTEGER, nullable "b": INTEGER };
        let after = StructType::try_new(after).unwrap();
        let changes = diff_schemas(&before, NONE, &after, NAME).unwrap();
        assert_same_changes(&changes, &expected);
    }

    #[test]
    fn switching_from_id_mode_to_name_mode_keeps_every_column() {
        // GIVEN: a schema whose columns keep their IDs and physical names
        let nested = mapped_struct("s", 2, vec![stored_as("x", 3, "x")]);
        let schema = StructType::try_new([stored_as("a", 1, "a"), nested]).unwrap();

        // WHEN: the table switches from `id` to `name` mode
        let changes = diff_schemas(&schema, ID, &schema, NAME).unwrap();

        // THEN: the columns are paired by ID, so nothing changes
        assert_same_changes(&changes, &[]);
    }

    #[rstest]
    #[case::turned_off_from_name_mode(NAME, NONE)]
    #[case::turned_off_from_id_mode(ID, NONE)]
    #[case::name_mode_to_id_mode(NAME, ID)]
    #[case::turned_on_in_id_mode(NONE, ID)]
    fn other_column_mapping_mode_change_replaces_every_top_level_column(
        #[case] before_mode: ColumnMappingMode,
        #[case] after_mode: ColumnMappingMode,
    ) {
        // The columns keep their names, types, and physical names: only the mode changes.
        let nested = mapped_struct("s", 2, vec![stored_as("x", 3, "x")]);
        let schema = StructType::try_new([stored_as("a", 1, "a"), nested.clone()]).unwrap();

        let changes = diff_schemas(&schema, before_mode, &schema, after_mode).unwrap();

        let expected = vec![
            drop_column(&["a"]),
            drop_column(&["s"]),
            add(&[], stored_as("a", 1, "a")),
            add(&[], nested),
        ];
        assert_same_changes(&changes, &expected);
    }
}
