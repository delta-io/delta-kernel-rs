//! Closure-based observation of canonical Kernel schemas.

use delta_kernel::schema::{DataType, StructField, StructType};
use delta_kernel::transforms::SchemaTransform;

/// Visits selected fields in schema order, with independent subtree pruning and enter/exit hooks.
///
/// Paths retain literal field-name segments. Array elements and map keys/values contribute
/// `element`, `key`, and `value` segments. Not selecting a field still traverses its children;
/// pruning skips its children but preserves that field's selected enter/exit pair.
/// All mutable pass state is supplied explicitly to the callbacks.
pub(in crate::lint) fn walk<'a, L>(
    schema: &'a StructType,
    local: &mut L,
    select: impl Fn(&[String], &'a StructField, &L) -> bool,
    prune: impl Fn(&[String], &'a StructField, &L) -> bool,
    enter: impl Fn(&[String], &'a StructField, &mut L),
    exit: impl Fn(&[String], &'a StructField, &mut L),
) {
    Walk {
        path: Vec::new(),
        local,
        select,
        prune,
        enter,
        exit,
    }
    .transform_struct(schema);
}

/// Visits every named field and type, including unnamed collection children, in one traversal.
pub(in crate::lint) fn walk_all<'a, L>(
    schema: &'a StructType,
    local: &mut L,
    field: impl Fn(&[String], &'a StructField, &mut L),
    dtype: impl Fn(&[String], &'a DataType, &mut L),
) {
    InventoryWalk {
        path: Vec::new(),
        local,
        field,
        dtype,
    }
    .transform_struct(schema);
}

/// Observes one independently qualified field without constructing a substitute table schema.
pub(in crate::lint) fn walk_field<'a, L>(
    value: &'a StructField,
    parent: &[String],
    local: &mut L,
    field: impl Fn(&[String], &'a StructField, &mut L),
    dtype: impl Fn(&[String], &'a DataType, &mut L),
) {
    InventoryWalk {
        path: parent.to_vec(),
        local,
        field,
        dtype,
    }
    .transform_struct_field(value);
}

/// Observes an independently qualified collection or primitive type and its actual children.
pub(in crate::lint) fn walk_type<'a, L>(
    value: &'a DataType,
    path: &[String],
    local: &mut L,
    field: impl Fn(&[String], &'a StructField, &mut L),
    dtype: impl Fn(&[String], &'a DataType, &mut L),
) {
    dtype(path, value, local);
    InventoryWalk {
        path: path.to_vec(),
        local,
        field,
        dtype,
    }
    .transform(value);
}

struct Walk<'a, L, S, P, E, X> {
    path: Vec<String>,
    local: &'a mut L,
    select: S,
    prune: P,
    enter: E,
    exit: X,
}

impl<'a, L, S, P, E, X> SchemaTransform<'a> for Walk<'_, L, S, P, E, X>
where
    S: Fn(&[String], &'a StructField, &L) -> bool,
    P: Fn(&[String], &'a StructField, &L) -> bool,
    E: Fn(&[String], &'a StructField, &mut L),
    X: Fn(&[String], &'a StructField, &mut L),
{
    type Output<T: ToOwned + ?Sized + 'a> = ();
    type Residual = ();

    fn transform_struct_field(&mut self, field: &'a StructField) {
        self.path.push(field.name().clone());
        let selected = (self.select)(&self.path, field, self.local);
        if selected {
            (self.enter)(&self.path, field, self.local);
        }
        if !(self.prune)(&self.path, field, self.local) {
            self.recurse_into_struct_field(field);
        }
        if selected {
            (self.exit)(&self.path, field, self.local);
        }
        self.path.pop();
    }

    fn transform_array_element(&mut self, data_type: &'a DataType) {
        self.child("element", data_type);
    }

    fn transform_map_key(&mut self, data_type: &'a DataType) {
        self.child("key", data_type);
    }

    fn transform_map_value(&mut self, data_type: &'a DataType) {
        self.child("value", data_type);
    }
}

impl<L, S, P, E, X> Walk<'_, L, S, P, E, X> {
    fn child<'a>(&mut self, segment: &str, data_type: &'a DataType)
    where
        Self: SchemaTransform<'a, Output<DataType> = ()>,
    {
        self.path.push(segment.into());
        self.transform(data_type);
        self.path.pop();
    }
}

struct InventoryWalk<'a, L, F, T> {
    path: Vec<String>,
    local: &'a mut L,
    field: F,
    dtype: T,
}
impl<'a, L, F, T> SchemaTransform<'a> for InventoryWalk<'_, L, F, T>
where
    F: Fn(&[String], &'a StructField, &mut L),
    T: Fn(&[String], &'a DataType, &mut L),
{
    type Output<U: ToOwned + ?Sized + 'a> = ();
    type Residual = ();
    fn transform_struct_field(&mut self, field: &'a StructField) {
        self.path.push(field.name().clone());
        (self.field)(&self.path, field, self.local);
        (self.dtype)(&self.path, field.data_type(), self.local);
        self.transform(field.data_type());
        self.path.pop();
    }
    fn transform_array_element(&mut self, dtype: &'a DataType) {
        self.child("element", dtype);
    }
    fn transform_map_key(&mut self, dtype: &'a DataType) {
        self.child("key", dtype);
    }
    fn transform_map_value(&mut self, dtype: &'a DataType) {
        self.child("value", dtype);
    }
    fn transform_variant(&mut self, _: &'a StructType) {}
    fn transform_file(&mut self, _: &'a StructType) {}
}

impl<L, F, T> InventoryWalk<'_, L, F, T> {
    fn child<'a>(&mut self, name: &str, dtype: &'a DataType)
    where
        Self: SchemaTransform<'a, Output<DataType> = ()>,
        T: Fn(&[String], &'a DataType, &mut L),
    {
        self.path.push(name.into());
        (self.dtype)(&self.path, dtype, self.local);
        self.transform(dtype);
        self.path.pop();
    }
}
