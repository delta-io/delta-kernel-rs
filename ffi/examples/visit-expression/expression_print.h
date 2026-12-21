#pragma once

#include "expression.h"

/**
 * This module defines a function `print_tree` to recursively print an ExpressionItem.
 */

void print_tree_helper(ExpressionItem ref, int depth);
void print_n_spaces(int n) {
  if (n == 0)
    return;
  printf("  ");
  print_n_spaces(n - 1);
}
void print_expression_item_list(ExpressionItemList list, int depth) {
  for (size_t i = 0; i < list.len; i++) {
    print_tree_helper(list.list[i], depth);
  }
}
void print_expression_item_list_field(const char* field_name, ExpressionItemList list, int depth) {
  print_n_spaces(depth);
  printf("%s\n", field_name);
  print_expression_item_list(list, depth + 1);
}
void print_non_empty_expression_item_list_field(
    const char* field_name, ExpressionItemList list, int depth) {
  if (list.len == 0) {
    return;
  }
  print_expression_item_list_field(field_name, list, depth);
}
void print_bool_field(const char* field_name, bool value, int depth) {
  print_n_spaces(depth);
  printf("%s: %s\n", field_name, value ? "true" : "false");
}
void print_opaque_op_name(void* op_type, KernelStringSlice name) {
  int len = name.len & 0x7fffffff; // truncate to 31 bits to ensure a positive value
  printf("%s(%.*s)\n", (char*) op_type, len, name.ptr);
}

static const char* interval_year_month_qualifier_name(
    enum FfiIntervalYearToMonthType qualifier) {
  switch (qualifier) {
    case FfiIntervalYearToMonthTypeIntervalYear:
      return "IntervalYear";
    case FfiIntervalYearToMonthTypeIntervalMonth:
      return "IntervalMonth";
    case FfiIntervalYearToMonthTypeIntervalYearToMonth:
      return "IntervalYearToMonth";
  }
  return "UnknownIntervalYearMonth";
}

static const char* interval_day_time_qualifier_name(
    enum FfiIntervalDayToSecondType qualifier) {
  switch (qualifier) {
    case FfiIntervalDayToSecondTypeIntervalDay:
      return "IntervalDay";
    case FfiIntervalDayToSecondTypeIntervalHour:
      return "IntervalHour";
    case FfiIntervalDayToSecondTypeIntervalMinute:
      return "IntervalMinute";
    case FfiIntervalDayToSecondTypeIntervalSecond:
      return "IntervalSecond";
    case FfiIntervalDayToSecondTypeIntervalDayToHour:
      return "IntervalDayToHour";
    case FfiIntervalDayToSecondTypeIntervalDayToMinute:
      return "IntervalDayToMinute";
    case FfiIntervalDayToSecondTypeIntervalDayToSecond:
      return "IntervalDayToSecond";
    case FfiIntervalDayToSecondTypeIntervalHourToMinute:
      return "IntervalHourToMinute";
    case FfiIntervalDayToSecondTypeIntervalHourToSecond:
      return "IntervalHourToSecond";
    case FfiIntervalDayToSecondTypeIntervalMinuteToSecond:
      return "IntervalMinuteToSecond";
  }
  return "UnknownIntervalDayTime";
}

static const char* nullable_type_name(
    struct FfiTypeDescriptor nullable_type, char* name_buffer, size_t name_buffer_size) {
  switch (nullable_type.tag) {
    case FfiTypeDescriptorBoolean:
      return "Boolean";
    case FfiTypeDescriptorByte:
      return "Byte";
    case FfiTypeDescriptorShort:
      return "Short";
    case FfiTypeDescriptorInteger:
      return "Integer";
    case FfiTypeDescriptorLong:
      return "Long";
    case FfiTypeDescriptorFloat:
      return "Float";
    case FfiTypeDescriptorDouble:
      return "Double";
    case FfiTypeDescriptorString:
      return "String";
    case FfiTypeDescriptorBinary:
      return "Binary";
    case FfiTypeDescriptorDate:
      return "Date";
    case FfiTypeDescriptorTimestamp:
      return "Timestamp";
    case FfiTypeDescriptorTimestampNtz:
      return "TimestampNtz";
    case FfiTypeDescriptorDecimal:
      snprintf(
          name_buffer,
          name_buffer_size,
          "Decimal(%u,%u)",
          (unsigned int)nullable_type.decimal.precision,
          (unsigned int)nullable_type.decimal.scale);
      return name_buffer;
    case FfiTypeDescriptorIntervalYearMonth:
      snprintf(
          name_buffer,
          name_buffer_size,
          "IntervalYearMonth(%s)",
          interval_year_month_qualifier_name(nullable_type.interval_year_month.qualifier));
      return name_buffer;
    case FfiTypeDescriptorIntervalDayTime:
      snprintf(
          name_buffer,
          name_buffer_size,
          "IntervalDayTime(%s)",
          interval_day_time_qualifier_name(nullable_type.interval_day_time.qualifier));
      return name_buffer;
    case FfiTypeDescriptorNonPrimitive:
      return "NonPrimitive";
  }
  return "Unknown";
}

void print_tree_helper(ExpressionItem ref, int depth) {
  print_n_spaces(depth);
  switch (ref.type) {
    case BinOp: {
      struct BinOp* op = ref.ref;
      switch (op->op) {
        case Add: {
          printf("Add\n");
          break;
        }
        case Minus: {
          printf("Minus\n");
          break;
        };
        case Divide: {
          printf("Divide\n");
          break;
        };
        case Multiply: {
          printf("Multiply\n");
          break;
        };
        case LessThan: {
          printf("LessThan\n");
          break;
        };
        case GreaterThan: {
          printf("GreaterThan\n");
          break;
        };
        case Equal: {
          printf("Equal\n");
          break;
        };
        case In: {
          printf("In\n");
          break;
        };
        case Distinct:
          printf("Distinct\n");
          break;
        case MapHasKey:
          printf("MapHasKey\n");
          break;
      }
      print_expression_item_list(op->exprs, depth + 1);
      break;
    }
    case Variadic: {
      struct Variadic* var = ref.ref;
      switch (var->op) {
        case And:
          printf("And\n");
          break;
        case Or:
          printf("Or\n");
          break;
        case StructExpression:
          printf("StructExpression\n");
          break;
        case Coalesce:
          printf("Coalesce\n");
          break;
        case ArrayConstructor:
          printf("ArrayConstructor\n");
          break;
      }
      print_expression_item_list(var->exprs, depth + 1);
      break;
    }
    case StructPatch: {
      struct StructPatchExpression* patch = ref.ref;
      printf("StructPatch\n");
      print_non_empty_expression_item_list_field(
          "input_path", patch->input_path, depth + 1);
      print_non_empty_expression_item_list_field(
          "prepended_fields", patch->prepended_fields, depth + 1);
      print_non_empty_expression_item_list_field(
          "field_patches", patch->field_patches, depth + 1);
      print_non_empty_expression_item_list_field(
          "appended_fields", patch->appended_fields, depth + 1);
      break;
    }
    case FieldPatch: {
      struct FieldPatch* field_patch = ref.ref;
      printf("FieldPatch\n");
      print_n_spaces(depth + 1);
      printf("field_name: %s\n", field_patch->field_name);
      print_non_empty_expression_item_list_field(
          "insertions", field_patch->insertions, depth + 1);
      print_bool_field("keep_input", field_patch->keep_input, depth + 1);
      print_bool_field("optional", field_patch->optional, depth + 1);
      break;
    }
    case OpaqueExpression: {
      struct OpaqueExpression* opaque = ref.ref;
      visit_kernel_opaque_expression_op_name(opaque->op, "OpaqueExpression", print_opaque_op_name);
      print_expression_item_list(opaque->exprs, depth + 1);
      break;
    }
    case OpaquePredicate: {
      struct OpaquePredicate* opaque = ref.ref;
      visit_kernel_opaque_predicate_op_name(opaque->op, "OpaquePredicate", print_opaque_op_name);
      print_expression_item_list(opaque->exprs, depth + 1);
      break;
    }
    case Unknown: {
      struct Unknown* unknown = ref.ref;
      printf("Unknown(%s)\n", unknown->name);
      break;
    }
    case Literal: {
      struct Literal* lit = ref.ref;
      switch (lit->type) {
        case Integer:
          printf("Integer(%d)\n", lit->value.integer_data);
          break;
        case Long:
          printf("Long(%lld)\n", (long long)lit->value.long_data);
          break;
        case Short:
          printf("Short(%hd)\n", lit->value.short_data);
          break;
        case Byte:
          printf("Byte(%hhd)\n", lit->value.byte_data);
          break;
        case Float:
          printf("Float(%f)\n", (float)lit->value.float_data);
          break;
        case Double:
          printf("Double(%f)\n", lit->value.double_data);
          break;
        case String: {
          printf("String(%s)\n", lit->value.string_data);
          break;
        }
        case Boolean:
          printf("Boolean(%d)\n", lit->value.boolean_data);
          break;
        case Timestamp:
          printf("Timestamp(%lld)\n", (long long)lit->value.long_data);
          break;
        case TimestampNtz:
          printf("TimestampNtz(%lld)\n", (long long)lit->value.long_data);
          break;
        case Date:
          printf("Date(%d)\n", lit->value.integer_data);
          break;
        case IntervalYearMonth:
          printf("IntervalYearMonth(%d,%s)\n",
                 lit->value.interval_year_month.months,
                 interval_year_month_qualifier_name(lit->value.interval_year_month.qualifier));
          break;
        case IntervalDayTime:
          printf("IntervalDayTime(%lld,%s)\n",
                 (long long)lit->value.interval_day_time.micros,
                 interval_day_time_qualifier_name(lit->value.interval_day_time.qualifier));
          break;
        case Binary: {
          printf("Binary(");
          for (size_t i = 0; i < lit->value.binary.len; i++) {
            printf("%02x", lit->value.binary.buf[i]);
          }
          printf(")\n");
          break;
        }
        case Decimal: {
          struct Decimal* dec = &lit->value.decimal;
          printf("Decimal(%lld,%llu,%d,%d)\n",
                 (long long)dec->hi,
                 (unsigned long long)dec->lo,
                 dec->precision,
                 dec->scale);
          break;
        }
        case Null: {
          struct NullTypeInfo* nt = &lit->value.null_type;
          const struct FfiTypeDescriptor nullable_type = nt->nullable_type;
          char name_buffer[64];
          const char* name = nullable_type_name(nullable_type, name_buffer, sizeof(name_buffer));
          printf("Null(%s)\n", name);
          break;
        }
        case Struct:
          printf("Struct\n");
          struct Struct* struct_data = &lit->value.struct_data;
          for (size_t i = 0; i < struct_data->values.len; i++) {
            print_n_spaces(depth + 1);

            // Extract field name from field
            ExpressionItem item = struct_data->fields.list[i];
            assert(item.type == Literal);
            struct Literal* lit = item.ref;
            assert(lit->type == String);

            printf("Field: %s\n", lit->value.string_data);
            print_tree_helper(struct_data->values.list[i], depth + 2);
          }
          break;
        case Array:
          printf("Array\n");
          struct ArrayData* array = &lit->value.array_data;
          print_expression_item_list(array->exprs, depth + 1);
          break;
        case Map:
          printf("Map\n");
          struct MapData* map_data = &lit->value.map_data;
          for (size_t i = 0; i < map_data->keys.len; i++) {
            print_n_spaces(depth + 1);

            // Extract key
            ExpressionItem key = map_data->keys.list[i];
            assert(key.type == Literal);
            struct Literal* key_lit = key.ref;
            assert(key_lit->type == String);
            // Extract val
            ExpressionItem val = map_data->vals.list[i];
            assert(val.type == Literal);
            struct Literal* val_lit = val.ref;
            assert(val_lit->type == String);

            // instead of recursing (which forces newlines) we just directly print strings here
            printf("String(%s): String(%s)\n", key_lit->value.string_data, val_lit->value.string_data);
          }
          break;
      }
      break;
    }
    case Unary: {
      struct Unary* unary = ref.ref;
      switch (unary->type) {
        case Not:
          printf("Not\n");
          break;
        case IsNull:
          printf("IsNull\n");
          break;
        case HasUriScheme:
          printf("HasUriScheme\n");
          break;
        case UriEncodeFileLocation:
          printf("UriEncodeFileLocation\n");
          break;
        case MapLen:
          printf("MapLen\n");
          break;
      }

      print_expression_item_list(unary->sub_expr, depth + 1);
      break;
    }
    case Column: {
      struct Column* column = ref.ref;
      printf("Column(");
      for (size_t i = 0; i < column->len; i++) {
        printf("%s", i > 0 ? ", " : "");
        fwrite(column->parts[i].ptr, sizeof(char), column->parts[i].len, stdout);
      }
      printf(")\n");
      break;
    }
    case MapToStruct: {
      struct MapToStructExpr* m2s = ref.ref;
      if (m2s->timestamp_timezone == NULL) {
        printf("MapToStruct\n");
      } else {
        printf("MapToStruct(timestamp_timezone=%s)\n", m2s->timestamp_timezone);
      }
      print_expression_item_list(m2s->child_expr, depth + 1);
      break;
    }
    case CaseWhen: {
      struct CaseWhenExpr* case_when = ref.ref;
      printf("CaseWhen\n");
      for (size_t i = 0; i < case_when->conditions.len; i++) {
        print_tree_helper(case_when->conditions.list[i], depth + 1);
        print_tree_helper(case_when->results.list[i], depth + 1);
      }
      print_expression_item_list(case_when->else_expr, depth + 1);
      break;
    }
  }
}

void print_expression(ExpressionItemList expression) {
  print_expression_item_list(expression, 0);
}
