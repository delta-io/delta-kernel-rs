//! [`SchemaChange`]: how a commit changed the schema of its table.

use std::collections::{HashMap, HashSet};

use crate::expressions::ColumnName;
use crate::schema::{DataType, StructField, StructType};
use crate::table_features::ColumnMappingMode;
use crate::{KernelError, KernelResult};

/// A change that a commit made to the schema of its table.
///
/// A column is the same column before and after a commit if the table's data files store it
/// under the same name. Its name in the schema does not decide that: a column can be renamed
/// without touching the data files, and a column that was dropped and added back under the same
/// name is a new column that older data files do not hold. The first is reported as a
/// [`SchemaChange::RenameColumn`], the second as a [`SchemaChange::DropColumn`] and a
/// [`SchemaChange::AddColumn`], even though the schema names the same columns before and after.
/// On a table that cannot rename columns, a field whose name changes, even if only in case, is
/// reported as a [`SchemaChange::DropColumn`] and a [`SchemaChange::AddColumn`].
///
/// Some commits change how the table's data files store its columns. After such a commit, data
/// files written before it may not be readable as the columns of the schema after it, and
/// Kernel cannot tell from the commit whether they are. Such a commit reports every top-level
/// column as a [`SchemaChange::DropColumn`] and a [`SchemaChange::AddColumn`], whether or not
/// its name or type changed.
///
/// Paths use the field names from before the commit, even if the commit also renamed the field
/// or one of its ancestors: a change to `a.x` stays `a.x` when `a` is renamed to `b`. Array
/// elements and map keys and values use the segments `element`, `key`, and `value`, both as the
/// target of a change (`tags.element` for a changed element type) and on the way to a nested
/// field (`tags.element.id`). The changes describe the difference between two schemas; they are
/// not a sequence to apply in order. The order of the fields of a struct is not part of that
/// difference: a commit that only reorders fields changes nothing.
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
/// [`SchemaChange`] describes how fields are matched. In terms of column mapping, a field is
/// matched within the struct that holds it by its physical name, which without column mapping is
/// its name. Fields keep their identity within one mode. When column mapping is turned on in
/// `name` mode, a field keeps it if its physical name is the name it had before. Across any other
/// change of the mode, every top-level field is reported as a [`SchemaChange::DropColumn`] and
/// a [`SchemaChange::AddColumn`].
///
/// The order of the fields of a struct is not compared, and changes to field metadata are not
/// reported.
pub(super) fn diff_schemas(
    before: &StructType,
    before_mode: ColumnMappingMode,
    after: &StructType,
    after_mode: ColumnMappingMode,
) -> KernelResult<Vec<SchemaChange>> {
    let keeps_field_identity = before_mode == after_mode
        || (before_mode == ColumnMappingMode::None && after_mode == ColumnMappingMode::Name);
    if !keeps_field_identity {
        return Ok(replace_all_columns(before, after));
    }
    let mut changes = Vec::new();
    SchemaComparison {
        before_mode,
        after_mode,
    }
    .compare_structs(before, after, &ColumnName::default(), &mut changes)?;
    Ok(changes)
}

/// Reports every top-level field of `before` as dropped and every top-level field of `after` as
/// added.
fn replace_all_columns(before: &StructType, after: &StructType) -> Vec<SchemaChange> {
    let dropped = before.fields().map(|field| SchemaChange::DropColumn {
        column: ColumnName::new([field.name()]),
    });
    let added = after.fields().map(|field| SchemaChange::AddColumn {
        column: ColumnName::new([field.name()]),
        nullable: field.is_nullable(),
    });
    dropped.chain(added).collect()
}

/// Compares two schemas of a table whose fields keep their identity between them.
struct SchemaComparison {
    before_mode: ColumnMappingMode,
    after_mode: ColumnMappingMode,
}

impl SchemaComparison {
    /// Appends the changes between the structs at `path` to `changes`.
    fn compare_structs(
        &self,
        before: &StructType,
        after: &StructType,
        path: &ColumnName,
        changes: &mut Vec<SchemaChange>,
    ) -> KernelResult<()> {
        // Fields are matched by their physical name.
        let mut unmatched = HashMap::with_capacity(after.num_fields());
        for field in after.fields() {
            if unmatched
                .insert(field.physical_name(self.after_mode), field)
                .is_some()
            {
                return Err(shared_physical_name_error(path, field));
            }
        }
        let mut seen = HashSet::new();
        for before_field in before.fields() {
            let physical_name = before_field.physical_name(self.before_mode);
            if !seen.insert(physical_name) {
                return Err(shared_physical_name_error(path, before_field));
            }
            let column = field_path(path, before_field);
            match unmatched.remove(physical_name) {
                Some(after_field) => {
                    self.compare_fields(before_field, after_field, column, changes)?
                }
                None => changes.push(SchemaChange::DropColumn { column }),
            }
        }
        for field in after.fields() {
            if unmatched.contains_key(field.physical_name(self.after_mode)) {
                let column = field_path(path, field);
                let nullable = field.is_nullable();
                changes.push(SchemaChange::AddColumn { column, nullable });
            }
        }
        Ok(())
    }

    /// Appends the changes between two versions of the field at `column` to `changes`.
    fn compare_fields(
        &self,
        before: &StructField,
        after: &StructField,
        column: ColumnName,
        changes: &mut Vec<SchemaChange>,
    ) -> KernelResult<()> {
        if before.name() != after.name() {
            changes.push(SchemaChange::RenameColumn {
                column: column.clone(),
                new_name: after.name().clone(),
            });
        }
        compare_nullability(before.is_nullable(), after.is_nullable(), &column, changes);
        self.compare_types(before.data_type(), after.data_type(), &column, changes)
    }

    /// Appends the changes between two versions of the type at `path` to `changes`.
    fn compare_types(
        &self,
        before: &DataType,
        after: &DataType,
        path: &ColumnName,
        changes: &mut Vec<SchemaChange>,
    ) -> KernelResult<()> {
        let nested = |segment: &str| child_path(path, segment);
        match (before, after) {
            (DataType::Struct(before), DataType::Struct(after)) => {
                self.compare_structs(before, after, path, changes)?
            }
            (DataType::Array(before), DataType::Array(after)) => {
                let element = nested("element");
                compare_nullability(
                    before.contains_null(),
                    after.contains_null(),
                    &element,
                    changes,
                );
                self.compare_types(
                    before.element_type(),
                    after.element_type(),
                    &element,
                    changes,
                )?
            }
            (DataType::Map(before), DataType::Map(after)) => {
                self.compare_types(before.key_type(), after.key_type(), &nested("key"), changes)?;
                let value = nested("value");
                compare_nullability(
                    before.value_contains_null(),
                    after.value_contains_null(),
                    &value,
                    changes,
                );
                self.compare_types(before.value_type(), after.value_type(), &value, changes)?
            }
            (before, after) if before == after => {}
            (before, after) => changes.push(SchemaChange::ChangeColumnType {
                column: path.clone(),
                old_type: before.clone(),
                new_type: after.clone(),
            }),
        }
        Ok(())
    }
}

/// The path of `field`, a field of the struct at `parent`.
fn field_path(parent: &ColumnName, field: &StructField) -> ColumnName {
    child_path(parent, field.name())
}

/// The path of the segment `name` below `parent`.
fn child_path(parent: &ColumnName, name: &str) -> ColumnName {
    ColumnName::new(parent.path().iter().map(String::as_str).chain([name]))
}

fn shared_physical_name_error(parent: &ColumnName, field: &StructField) -> KernelError {
    KernelError::schema(format!(
        "Field '{}' shares its physical name with another field of its struct",
        field_path(parent, field)
    ))
}

/// Appends the change in nullability of the field, array element, or map value at `column` to
/// `changes`.
fn compare_nullability(
    before: bool,
    after: bool,
    column: &ColumnName,
    changes: &mut Vec<SchemaChange>,
) {
    match (before, after) {
        (false, true) => changes.push(SchemaChange::SetNullable {
            column: column.clone(),
        }),
        (true, false) => changes.push(SchemaChange::SetNotNull {
            column: column.clone(),
        }),
        (true, true) | (false, false) => {}
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use test_utils::assert_result_error_with_message;

    use super::*;
    use crate::commit_range::tests::{mapped, mapped_int, stored_as};
    use crate::schema::{ArrayType, MapType, schema};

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

    fn column(path: &[&str]) -> ColumnName {
        ColumnName::new(path.iter().copied())
    }

    fn drop_column(path: &[&str]) -> SchemaChange {
        SchemaChange::DropColumn {
            column: column(path),
        }
    }

    fn add(parent: &[&str], field: StructField) -> SchemaChange {
        let column = field_path(&column(parent), &field);
        let nullable = field.is_nullable();
        SchemaChange::AddColumn { column, nullable }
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
        let field = StructField::nullable(name, ArrayType::new(element, true));
        mapped(field, id)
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
    #[case::before(vec![mapped_int("a", 1), mapped_int("b", 1)], vec![mapped_int("a", 1)])]
    #[case::after(vec![mapped_int("a", 1)], vec![mapped_int("a", 1), mapped_int("b", 1)])]
    fn fields_of_a_struct_that_share_a_physical_name_are_an_error(
        #[case] before: Vec<StructField>,
        #[case] after: Vec<StructField>,
    ) {
        let before = StructType::try_new(before).unwrap();
        let after = StructType::try_new(after).unwrap();
        assert_result_error_with_message(
            diff_schemas(&before, NAME, &after, NAME),
            "Field 'b' shares its physical name with another field of its struct",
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

    #[rstest]
    #[case::turned_off_from_name_mode(NAME, NONE)]
    #[case::turned_off_from_id_mode(ID, NONE)]
    #[case::name_mode_to_id_mode(NAME, ID)]
    #[case::id_mode_to_name_mode(ID, NAME)]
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
