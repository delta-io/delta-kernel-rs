#pragma once

#include "delta_kernel_ffi.h"
#include "../common/kernel_utils.h"
#include <assert.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

/**
 * This module defines a very simple model of an expression, used only to be able to print the
 * provided expression. It consists of an "ExpressionBuilder" which is our user data that gets
 * passed into each visit_x call. This simply keeps track of all the lists we are asked to allocate.
 *
 * Each "ExpressionItem" tracks the type and pointer to the expression.
 *
 * Each complex type is made of an "ExpressionItemList", which tracks its  length and an array of
 * "ExpressionItems" that make up the complex type. The top level expression is in a length 1
 * "ExpressionItemList".
 */

/*************************************************************
 * Data Types
 ************************************************************/
enum OpType {
  Add,
  Minus,
  Divide,
  Multiply,
  LessThan,
  GreaterThan,
  Equal,
  Distinct,
  In,
  MapHasKey,
};
enum LitType {
  Integer,
  Long,
  Short,
  Byte,
  Float,
  Double,
  String,
  Boolean,
  Timestamp,
  TimestampNtz,
  Date,
  IntervalYearMonth,
  IntervalDayTime,
  Binary,
  Decimal,
  Null,
  Struct,
  Array,
  Map
};
enum ExpressionType {
  BinOp,
  Variadic,
  Literal,
  Unary,
  Column,
  StructPatch,
  FieldPatch,
  OpaqueExpression,
  OpaquePredicate,
  Unknown,
  MapToStruct,
  CaseWhen,
};
enum VariadicType {
  And,
  Or,
  StructExpression,
  Coalesce,
  ArrayConstructor,
};
enum UnaryType { Not, IsNull, HasUriScheme, UriEncodeFileLocation, MapLen };
typedef struct {
  void* ref;
  enum ExpressionType type;
} ExpressionItem;
typedef struct {
  uint32_t len;
  ExpressionItem* list;
} ExpressionItemList;
struct BinOp {
  enum OpType op;
  ExpressionItemList exprs;
};
struct Variadic {
  enum VariadicType op;
  ExpressionItemList exprs;
};
struct Unary {
  enum UnaryType type;
  ExpressionItemList sub_expr;
};
struct StructPatchExpression {
  ExpressionItemList input_path;
  ExpressionItemList prepended_fields;
  ExpressionItemList field_patches;
  ExpressionItemList appended_fields;
};
struct FieldPatch {
  char* field_name;
  ExpressionItemList insertions;
  bool keep_input;
  bool optional;
};
struct OpaqueExpression {
  HandleSharedOpaqueExpressionOp op;
  ExpressionItemList exprs;
};
struct OpaquePredicate {
  HandleSharedOpaquePredicateOp op;
  ExpressionItemList exprs;
};
struct Unknown {
  char* name;
};
// A column is a list of field-name parts. Keeping the parts structured (rather than a single
// dotted string) lets a field name that itself contains a period survive the FFI round-trip.
struct ColumnPart {
  char* ptr;
  size_t len;
};
struct Column {
  struct ColumnPart* parts;
  size_t len;
};
struct MapToStructExpr {
  ExpressionItemList child_expr;
  char* timestamp_timezone;
};
struct CaseWhenExpr {
  ExpressionItemList conditions;
  ExpressionItemList results;
  ExpressionItemList else_expr;
};
struct BinaryData {
  uint8_t* buf;
  uintptr_t len;
};
struct Decimal {
  int64_t hi;
  uint64_t lo;
  uint8_t precision;
  uint8_t scale;
};
struct IntervalYearMonth {
  int32_t months;
  enum FfiIntervalYearToMonthType qualifier;
};
struct IntervalDayTime {
  int64_t micros;
  enum FfiIntervalDayToSecondType qualifier;
};
typedef struct {
  size_t list_count;
  ExpressionItemList* lists;
} ExpressionBuilder;
struct Struct {
  ExpressionItemList fields;
  ExpressionItemList values;
};
struct ArrayData {
  ExpressionItemList exprs;
};
struct MapData {
  ExpressionItemList keys;
  ExpressionItemList vals;
};
struct NullTypeInfo {
  struct FfiTypeDescriptor nullable_type;
};
struct Literal {
  enum LitType type;
  union LiteralValue {
    int32_t integer_data;
    int64_t long_data;
    struct IntervalYearMonth interval_year_month;
    struct IntervalDayTime interval_day_time;
    int16_t short_data;
    int8_t byte_data;
    float float_data;
    double double_data;
    bool boolean_data;
    char* string_data;
    struct Struct struct_data;
    struct ArrayData array_data;
    struct MapData map_data;
    struct BinaryData binary;
    struct Decimal decimal;
    struct NullTypeInfo null_type;
  } value;
};

/*************************************************************
 * Utility functions
 ************************************************************/
void put_expr_item(void* data, size_t sibling_list_id, void* ref, enum ExpressionType type) {
  ExpressionBuilder* data_ptr = (ExpressionBuilder*)data;
  ExpressionItem expr = { .ref = ref, .type = type };
  ExpressionItemList* list = &data_ptr->lists[sibling_list_id];
  list->list[list->len++] = expr;
}
ExpressionItemList get_expr_list(void* data, size_t list_id) {
  ExpressionBuilder* data_ptr = (ExpressionBuilder*)data;
  assert(list_id != 0);
  assert(list_id < data_ptr->list_count);
  return data_ptr->lists[list_id];
}

/*************************************************************
 * Binary Operations
 ************************************************************/
#define DEFINE_BINOP(fun_name, op)                                                                 \
  void fun_name(void* data, uintptr_t sibling_list_id, uintptr_t child_list_id) {                  \
    visit_expr_binop(data, sibling_list_id, op, child_list_id);                                    \
  }
void visit_expr_binop(void* data,
                      uintptr_t sibling_id_list,
                      enum OpType op,
                      uintptr_t child_id_list) {
  struct BinOp* binop = malloc(sizeof(struct BinOp));
  binop->op = op;
  binop->exprs = get_expr_list(data, child_id_list);
  put_expr_item(data, sibling_id_list, binop, BinOp);
}
DEFINE_BINOP(visit_expr_add, Add)
DEFINE_BINOP(visit_expr_minus, Minus)
DEFINE_BINOP(visit_expr_multiply, Multiply)
DEFINE_BINOP(visit_expr_divide, Divide)
DEFINE_BINOP(visit_expr_lt, LessThan)
DEFINE_BINOP(visit_expr_gt, GreaterThan)
DEFINE_BINOP(visit_expr_eq, Equal)
DEFINE_BINOP(visit_expr_distinct, Distinct)
DEFINE_BINOP(visit_expr_in, In)
DEFINE_BINOP(visit_expr_map_has_key, MapHasKey)
#undef DEFINE_BINOP

/*************************************************************
 * Literal Values
 ************************************************************/
#define DEFINE_SIMPLE_SCALAR(fun_name, enum_member, c_type, literal_field)                         \
  void fun_name(void* data, uintptr_t sibling_list_id, c_type val) {                               \
    struct Literal* lit = malloc(sizeof(struct Literal));                                          \
    lit->type = enum_member;                                                                       \
    lit->value.literal_field = val;                                                                \
    put_expr_item(data, sibling_list_id, lit, Literal);                                            \
  }                                                                                                \
  _Static_assert(sizeof(c_type) <= sizeof(uintptr_t),                                              \
                 "The provided type is not a valid simple scalar")
DEFINE_SIMPLE_SCALAR(visit_expr_int_literal, Integer, int32_t, integer_data);
DEFINE_SIMPLE_SCALAR(visit_expr_long_literal, Long, int64_t, long_data);
DEFINE_SIMPLE_SCALAR(visit_expr_short_literal, Short, int16_t, short_data);
DEFINE_SIMPLE_SCALAR(visit_expr_byte_literal, Byte, int8_t, byte_data);
DEFINE_SIMPLE_SCALAR(visit_expr_float_literal, Float, float, float_data);
DEFINE_SIMPLE_SCALAR(visit_expr_double_literal, Double, double, double_data);
DEFINE_SIMPLE_SCALAR(visit_expr_boolean_literal, Boolean, _Bool, boolean_data);
DEFINE_SIMPLE_SCALAR(visit_expr_timestamp_literal, Timestamp, int64_t, long_data);
DEFINE_SIMPLE_SCALAR(visit_expr_timestamp_ntz_literal, TimestampNtz, int64_t, long_data);
DEFINE_SIMPLE_SCALAR(visit_expr_date_literal, Date, int32_t, integer_data);
void visit_expr_interval_year_month_literal(
    void* data,
    uintptr_t sibling_list_id,
    int32_t months,
    enum FfiIntervalYearToMonthType qualifier) {
  struct Literal* lit = malloc(sizeof(struct Literal));
  lit->type = IntervalYearMonth;
  lit->value.interval_year_month.months = months;
  lit->value.interval_year_month.qualifier = qualifier;
  put_expr_item(data, sibling_list_id, lit, Literal);
}
void visit_expr_interval_day_time_literal(
    void* data,
    uintptr_t sibling_list_id,
    int64_t micros,
    enum FfiIntervalDayToSecondType qualifier) {
  struct Literal* lit = malloc(sizeof(struct Literal));
  lit->type = IntervalDayTime;
  lit->value.interval_day_time.micros = micros;
  lit->value.interval_day_time.qualifier = qualifier;
  put_expr_item(data, sibling_list_id, lit, Literal);
}
#undef DEFINE_SIMPLE_SCALAR

void visit_expr_string_literal(void* data, uintptr_t sibling_list_id, KernelStringSlice string) {
  struct Literal* literal = malloc(sizeof(struct Literal));
  literal->type = String;
  literal->value.string_data = allocate_string(string);
  put_expr_item(data, sibling_list_id, literal, Literal);
}
void visit_expr_decimal_literal(void* data,
                                uintptr_t sibling_list_id,
                                int64_t value_ms,
                                uint64_t value_ls,
                                uint8_t precision,
                                uint8_t scale) {
  struct Literal* literal = malloc(sizeof(struct Literal));
  literal->type = Decimal;
  struct Decimal* dec = &literal->value.decimal;
  dec->hi = value_ms;
  dec->lo = value_ls;
  dec->precision = precision;
  dec->scale = scale;
  put_expr_item(data, sibling_list_id, literal, Literal);
}
void visit_expr_binary_literal(void* data,
                               uintptr_t sibling_list_id,
                               const uint8_t* buf,
                               uintptr_t len) {
  struct Literal* literal = malloc(sizeof(struct Literal));
  literal->type = Binary;
  struct BinaryData* bin = &literal->value.binary;
  bin->buf = malloc(len);
  bin->len = len;
  memcpy(bin->buf, buf, len);
  put_expr_item(data, sibling_list_id, literal, Literal);
}
void visit_expr_struct_literal(void* data,
                               uintptr_t sibling_list_id,
                               uintptr_t child_field_list_id,
                               uintptr_t child_value_list_id) {
  struct Literal* literal = malloc(sizeof(struct Literal));
  literal->type = Struct;
  struct Struct* struct_data = &literal->value.struct_data;
  struct_data->fields = get_expr_list(data, child_field_list_id);
  struct_data->values = get_expr_list(data, child_value_list_id);
  put_expr_item(data, sibling_list_id, literal, Literal);
}
void visit_expr_null_literal(
    void* data,
    uintptr_t sibling_id_list,
    struct FfiTypeDescriptor nullable_type) {
  struct Literal* literal = malloc(sizeof(struct Literal));
  literal->type = Null;
  literal->value.null_type.nullable_type = nullable_type;
  put_expr_item(data, sibling_id_list, literal, Literal);
}

/*************************************************************
 * Variadic Expressions
 ************************************************************/
#define DEFINE_VARIADIC(fun_name, enum_member)                                                     \
  void fun_name(void* data, uintptr_t sibling_list_id, uintptr_t child_list_id) {                  \
    visit_expr_variadic(data, sibling_list_id, enum_member, child_list_id);                        \
  }

void visit_expr_variadic(void* data,
                         uintptr_t sibling_list_id,
                         enum VariadicType op,
                         uintptr_t child_list_id) {
  struct Variadic* var = malloc(sizeof(struct Variadic));
  var->op = op;
  var->exprs = get_expr_list(data, child_list_id);
  put_expr_item(data, sibling_list_id, var, Variadic);
}
DEFINE_VARIADIC(visit_expr_and, And)
DEFINE_VARIADIC(visit_expr_or, Or)
DEFINE_VARIADIC(visit_expr_struct_expr, StructExpression)
DEFINE_VARIADIC(visit_expr_coalesce, Coalesce)
DEFINE_VARIADIC(visit_expr_array, ArrayConstructor)
#undef DEFINE_VARIADIC

void visit_expr_case_when(void* data,
                          uintptr_t sibling_list_id,
                          uintptr_t condition_list_id,
                          uintptr_t result_list_id,
                          uintptr_t else_list_id) {
  struct CaseWhenExpr* case_when = malloc(sizeof(struct CaseWhenExpr));
  case_when->conditions = get_expr_list(data, condition_list_id);
  case_when->results = get_expr_list(data, result_list_id);
  case_when->else_expr = get_expr_list(data, else_list_id);
  put_expr_item(data, sibling_list_id, case_when, CaseWhen);
}

// Sort by field name, breaking ties by pointer address to ensure stability.
int patch_op_cmp(const void* a, const void* b) {
  const struct FieldPatch* op_a = ((ExpressionItem*)a)->ref;
  const struct FieldPatch* op_b = ((ExpressionItem*)b)->ref;
  int cmp = strcmp(op_a->field_name, op_b->field_name);
  if (cmp != 0) {
    return cmp;
  }
  if (op_a < op_b) {
    return -1;
  } else if (op_a > op_b) {
    return 1;
  } else {
    return 0;
  }
}

void visit_struct_patch_expr(
    void* data,
    uintptr_t sibling_list_id,
    uintptr_t input_path_list_id,
    uintptr_t prepended_field_list_id,
    uintptr_t field_patch_list_id,
    uintptr_t appended_field_list_id)
{
  struct StructPatchExpression* patch = malloc(sizeof(struct StructPatchExpression));
  patch->input_path = get_expr_list(data, input_path_list_id);
  patch->prepended_fields = get_expr_list(data, prepended_field_list_id);
  patch->field_patches = get_expr_list(data, field_patch_list_id);
  patch->appended_fields = get_expr_list(data, appended_field_list_id);

  // stable sort the ops by field name to ensure deterministic output
  qsort(
      patch->field_patches.list,
      patch->field_patches.len,
      sizeof(ExpressionItem),
      patch_op_cmp);

  put_expr_item(data, sibling_list_id, patch, StructPatch);
}
void visit_field_patch(
    void* data,
    uintptr_t sibling_list_id,
    KernelStringSlice field_name,
    uintptr_t insertion_expr_list_id,
    bool keep_input,
    bool optional)
{
  struct FieldPatch* field_patch = malloc(sizeof(struct FieldPatch));
  field_patch->field_name = allocate_string(field_name);
  field_patch->insertions = get_expr_list(data, insertion_expr_list_id);
  field_patch->keep_input = keep_input;
  field_patch->optional = optional;
  put_expr_item(data, sibling_list_id, field_patch, FieldPatch);
}
void visit_opaque_expr(
    void *data,
    uintptr_t sibling_list_id,
    HandleSharedOpaqueExpressionOp op,
    uintptr_t child_list_id)
{
  struct OpaqueExpression* opaque = malloc(sizeof(struct OpaqueExpression));
  opaque->op = op;
  opaque->exprs = get_expr_list(data, child_list_id);
  put_expr_item(data, sibling_list_id, opaque, OpaqueExpression);
}

void visit_opaque_pred(
    void *data,
    uintptr_t sibling_list_id,
    HandleSharedOpaquePredicateOp op,
    uintptr_t child_list_id)
{
  struct OpaquePredicate* opaque = malloc(sizeof(struct OpaquePredicate));
  opaque->op = op;
  opaque->exprs = get_expr_list(data, child_list_id);
  put_expr_item(data, sibling_list_id, opaque, OpaquePredicate);
}

void visit_unknown(void *data, uintptr_t sibling_list_id, struct KernelStringSlice name) {
  struct Unknown* unknown = malloc(sizeof(struct Unknown));
  unknown->name = allocate_string(name);
  put_expr_item(data, sibling_list_id, unknown, Unknown);
}

void visit_map_to_struct_expr(void* data,
                              uintptr_t sibling_list_id,
                              uintptr_t child_list_id,
                              const struct FfiMapToStructOptions* options) {
  struct MapToStructExpr* m2s = malloc(sizeof(struct MapToStructExpr));
  m2s->child_expr = get_expr_list(data, child_list_id);
  m2s->timestamp_timezone = options->timestamp_timezone.tag == SomeKernelStringSlice
      ? allocate_string(options->timestamp_timezone.some)
      : NULL;
  put_expr_item(data, sibling_list_id, m2s, MapToStruct);
}

void visit_expr_array_literal(void* data, uintptr_t sibling_list_id, uintptr_t child_list_id) {
  struct Literal* literal = malloc(sizeof(struct Literal));
  literal->type = Array;
  struct ArrayData* arr = &(literal->value.array_data);
  arr->exprs = get_expr_list(data, child_list_id);
  put_expr_item(data, sibling_list_id, literal, Literal);
}

void visit_expr_map_literal(void* data,
                            uintptr_t sibling_list_id,
                            uintptr_t key_list_id,
                            uintptr_t value_list_id) {
  struct Literal* literal = malloc(sizeof(struct Literal));
  literal->type = Map;
  struct MapData* map = &(literal->value.map_data);
  map->keys = get_expr_list(data, key_list_id);
  map->vals = get_expr_list(data, value_list_id);
  put_expr_item(data, sibling_list_id, literal, Literal);
}

/*************************************************************
 * Unary Expressions
 ************************************************************/
#define DEFINE_UNARY(fun_name, op)                                                                 \
  void fun_name(void* data, uintptr_t sibling_list_id, uintptr_t child_list_id) {                  \
    visit_expr_unary(data, sibling_list_id, op, child_list_id);                                    \
  }

void visit_expr_unary(void* data,
                      uintptr_t sibling_list_id,
                      enum UnaryType type,
                      uintptr_t child_list_id) {
  struct Unary* unary = malloc(sizeof(struct Unary));
  unary->type = type;
  unary->sub_expr = get_expr_list(data, child_list_id);
  put_expr_item(data, sibling_list_id, unary, Unary);
}
DEFINE_UNARY(visit_expr_is_null, IsNull)
DEFINE_UNARY(visit_expr_has_uri_scheme, HasUriScheme)
DEFINE_UNARY(visit_expr_uri_encode_file_location, UriEncodeFileLocation)
DEFINE_UNARY(visit_expr_map_len, MapLen)
DEFINE_UNARY(visit_expr_not, Not)
#undef DEFINE_UNARY

/*************************************************************
 * Column Expression
 ************************************************************/
void visit_expr_column(void* data,
                       uintptr_t sibling_id_list,
                       const KernelStringSlice* parts,
                       uintptr_t parts_len) {
  struct Column* column = malloc(sizeof(struct Column));
  column->len = parts_len;
  column->parts = malloc(sizeof(struct ColumnPart) * parts_len);
  for (size_t i = 0; i < parts_len; i++) {
    column->parts[i].ptr = allocate_string(parts[i]);
    column->parts[i].len = parts[i].len;
  }
  put_expr_item(data, sibling_id_list, column, Column);
}

/*************************************************************
 * EngineExpressionVisitor Implementation
 ************************************************************/
uintptr_t make_field_list(void* data, uintptr_t reserve) {
  ExpressionBuilder* builder = data;
  int id = builder->list_count;
  builder->list_count++;
  builder->lists = realloc(builder->lists, sizeof(ExpressionItemList) * builder->list_count);
  ExpressionItem* list = reserve? calloc(reserve, sizeof(ExpressionItem)) : NULL;
  builder->lists[id].len = 0;
  builder->lists[id].list = list;
  return id;
}

ExpressionItemList construct_expression(SharedExpression* expression) {
  ExpressionBuilder data = { .list_count = 1 };

  EngineExpressionVisitor visitor = {
    .data = &data,
    .make_field_list = make_field_list,
    .visit_literal_int = visit_expr_int_literal,
    .visit_literal_long = visit_expr_long_literal,
    .visit_literal_short = visit_expr_short_literal,
    .visit_literal_byte = visit_expr_byte_literal,
    .visit_literal_float = visit_expr_float_literal,
    .visit_literal_double = visit_expr_double_literal,
    .visit_literal_bool = visit_expr_boolean_literal,
    .visit_literal_timestamp = visit_expr_timestamp_literal,
    .visit_literal_timestamp_ntz = visit_expr_timestamp_ntz_literal,
    .visit_literal_date = visit_expr_date_literal,
    .visit_literal_interval_year_month = visit_expr_interval_year_month_literal,
    .visit_literal_interval_day_time = visit_expr_interval_day_time_literal,
    .visit_literal_binary = visit_expr_binary_literal,
    .visit_literal_null = visit_expr_null_literal,
    .visit_literal_decimal = visit_expr_decimal_literal,
    .visit_literal_string = visit_expr_string_literal,
    .visit_literal_struct = visit_expr_struct_literal,
    .visit_literal_array = visit_expr_array_literal,
    .visit_literal_map = visit_expr_map_literal,
    .visit_and = visit_expr_and,
    .visit_or = visit_expr_or,
    .visit_not = visit_expr_not,
    .visit_is_null = visit_expr_is_null,
    .visit_has_uri_scheme = visit_expr_has_uri_scheme,
    .visit_uri_encode_file_location = visit_expr_uri_encode_file_location,
    .visit_map_len = visit_expr_map_len,
    .visit_lt = visit_expr_lt,
    .visit_gt = visit_expr_gt,
    .visit_eq = visit_expr_eq,
    .visit_distinct = visit_expr_distinct,
    .visit_in = visit_expr_in,
    .visit_map_has_key = visit_expr_map_has_key,
    .visit_add = visit_expr_add,
    .visit_minus = visit_expr_minus,
    .visit_multiply = visit_expr_multiply,
    .visit_divide = visit_expr_divide,
    .visit_column = visit_expr_column,
    .visit_struct_expr = visit_expr_struct_expr,
    .visit_struct_patch_expr = visit_struct_patch_expr,
    .visit_field_patch = visit_field_patch,
    .visit_opaque_pred = visit_opaque_pred,
    .visit_opaque_expr = visit_opaque_expr,
    .visit_unknown = visit_unknown,
    .visit_map_to_struct = visit_map_to_struct_expr,
    .visit_coalesce = visit_expr_coalesce,
    .visit_array = visit_expr_array,
    .visit_case_when = visit_expr_case_when,
  };
  uintptr_t top_level_id = visit_expression(&expression, &visitor);
  ExpressionItemList top_level_expr = data.lists[top_level_id];
  free(data.lists);
  return top_level_expr;
}

ExpressionItemList construct_predicate(SharedPredicate* predicate) {
  ExpressionBuilder data = { .list_count = 1 };
  EngineExpressionVisitor visitor = {
    .data = &data,
    .make_field_list = make_field_list,
    .visit_literal_int = visit_expr_int_literal,
    .visit_literal_long = visit_expr_long_literal,
    .visit_literal_short = visit_expr_short_literal,
    .visit_literal_byte = visit_expr_byte_literal,
    .visit_literal_float = visit_expr_float_literal,
    .visit_literal_double = visit_expr_double_literal,
    .visit_literal_bool = visit_expr_boolean_literal,
    .visit_literal_timestamp = visit_expr_timestamp_literal,
    .visit_literal_timestamp_ntz = visit_expr_timestamp_ntz_literal,
    .visit_literal_date = visit_expr_date_literal,
    .visit_literal_interval_year_month = visit_expr_interval_year_month_literal,
    .visit_literal_interval_day_time = visit_expr_interval_day_time_literal,
    .visit_literal_binary = visit_expr_binary_literal,
    .visit_literal_null = visit_expr_null_literal,
    .visit_literal_decimal = visit_expr_decimal_literal,
    .visit_literal_string = visit_expr_string_literal,
    .visit_literal_struct = visit_expr_struct_literal,
    .visit_literal_array = visit_expr_array_literal,
    .visit_and = visit_expr_and,
    .visit_or = visit_expr_or,
    .visit_not = visit_expr_not,
    .visit_is_null = visit_expr_is_null,
    .visit_has_uri_scheme = visit_expr_has_uri_scheme,
    .visit_uri_encode_file_location = visit_expr_uri_encode_file_location,
    .visit_map_len = visit_expr_map_len,
    .visit_lt = visit_expr_lt,
    .visit_gt = visit_expr_gt,
    .visit_eq = visit_expr_eq,
    .visit_distinct = visit_expr_distinct,
    .visit_in = visit_expr_in,
    .visit_map_has_key = visit_expr_map_has_key,
    .visit_add = visit_expr_add,
    .visit_minus = visit_expr_minus,
    .visit_multiply = visit_expr_multiply,
    .visit_divide = visit_expr_divide,
    .visit_column = visit_expr_column,
    .visit_struct_expr = visit_expr_struct_expr,
    .visit_opaque_pred = visit_opaque_pred,
    .visit_opaque_expr = visit_opaque_expr,
    .visit_unknown = visit_unknown,
    .visit_map_to_struct = visit_map_to_struct_expr,
    .visit_coalesce = visit_expr_coalesce,
    .visit_array = visit_expr_array,
    .visit_case_when = visit_expr_case_when,
  };
  uintptr_t top_level_id = visit_predicate(&predicate, &visitor);
  ExpressionItemList top_level_expr = data.lists[top_level_id];
  free(data.lists);
  return top_level_expr;
}

void free_expression_list(ExpressionItemList list);
void free_expression_item(ExpressionItem ref) {
  switch (ref.type) {
    case BinOp: {
      struct BinOp* op = ref.ref;
      free_expression_list(op->exprs);
      free(op);
      break;
    }
    case Variadic: {
      struct Variadic* var = ref.ref;
      free_expression_list(var->exprs);
      free(var);
      break;
    };
    case StructPatch: {
      struct StructPatchExpression* patch = ref.ref;
      free_expression_list(patch->input_path);
      free_expression_list(patch->prepended_fields);
      free_expression_list(patch->field_patches);
      free_expression_list(patch->appended_fields);
      free(patch);
      break;
    }
    case FieldPatch: {
      struct FieldPatch* field_patch = ref.ref;
      free(field_patch->field_name);
      free_expression_list(field_patch->insertions);
      free(field_patch);
      break;
    }
    case OpaqueExpression: {
      struct OpaqueExpression* opaque = ref.ref;
      free_kernel_opaque_expression_op(opaque->op);
      free_expression_list(opaque->exprs);
      free(opaque);
      break;
    };
    case OpaquePredicate: {
      struct OpaquePredicate* opaque = ref.ref;
      free_kernel_opaque_predicate_op(opaque->op);
      free_expression_list(opaque->exprs);
      free(opaque);
      break;
    };
    case Unknown: {
      struct Unknown* unknown = ref.ref;
      free(unknown->name);
      free(unknown);
      break;
    };
    case Literal: {
      struct Literal* lit = ref.ref;
      switch (lit->type) {
        case Struct: {
          struct Struct* struct_data = &lit->value.struct_data;
          free_expression_list(struct_data->values);
          free_expression_list(struct_data->fields);
          break;
        }
        case Array: {
          struct ArrayData* array = &lit->value.array_data;
          free_expression_list(array->exprs);
          break;
        }
        case Map: {
          struct MapData* map = &lit->value.map_data;
          free_expression_list(map->keys);
          free_expression_list(map->vals);
          break;
        }
        case String: {
          free(lit->value.string_data);
          break;
        }
        case Binary: {
          struct BinaryData* binary = &lit->value.binary;
          free(binary->buf);
          break;
        }
        case Integer:
        case Long:
        case Short:
        case Byte:
        case Float:
        case Double:
        case Boolean:
        case Timestamp:
        case TimestampNtz:
        case Date:
        case IntervalYearMonth:
        case IntervalDayTime:
        case Decimal:
        case Null:
          break;
      }
      free(lit);
      break;
    };
    case Unary: {
      struct Unary* unary = ref.ref;
      free_expression_list(unary->sub_expr);
      free(unary);
      break;
    }
    case Column: {
      struct Column* column = ref.ref;
      for (size_t i = 0; i < column->len; i++) {
        free(column->parts[i].ptr);
      }
      free(column->parts);
      free(column);
      break;
    }
    case MapToStruct: {
      struct MapToStructExpr* m2s = ref.ref;
      free_expression_list(m2s->child_expr);
      free(m2s->timestamp_timezone);
      free(m2s);
      break;
    }
    case CaseWhen: {
      struct CaseWhenExpr* case_when = ref.ref;
      free_expression_list(case_when->conditions);
      free_expression_list(case_when->results);
      free_expression_list(case_when->else_expr);
      free(case_when);
      break;
    }
  }
}
void free_expression_list(ExpressionItemList list) {
  for (size_t i = 0; i < list.len; i++) {
    free_expression_item(list.list[i]);
  }
  free(list.list);
}
