### rule_14: fix confirmed lint findings

**Applies when:** A change has applicable lints or supplied lint output.

**Question:** Does the fix improve correctness or performance, or reduce lines of code?
A shorter rewrite must preserve evaluation order, drop scopes and errors. Keep loops that express
state changes more clearly.

In tests, use `assert_result_error_with_message` for substrings and `assert_batches_sorted_eq!`
for unordered display rows. Preserve checks for exact errors, types, nulls and ordering.

**A finding must show:** The lint ID, location, and recommended fix. Note exceptions as they come up.

**Do not flag:** Lints that don't improve correctness or performance and don't reduce lines of
code.

**Example input (illustrative):** An Arrow test reads a required `id` column and asserts its value.

**Incorrect:** Suggest this patch. It adds a line without improving correctness or performance:

```diff
     .unwrap();
+
 assert_eq!(ids.value(0), 42);
```

**Correct:** The `typed-test-column` fix removes the downcast boilerplate.

```text
warning[typed-test-column]: Use get_column! for required typed Arrow columns in tests.
Note:
Apply only to test code on an Arrow RecordBatch or StructArray with access to test_utils.
```

```diff
-let ids = batch
-    .column_by_name("id")
-    .unwrap()
-    .as_any()
-    .downcast_ref::<Int64Array>()
-    .unwrap();
+let ids = test_utils::get_column!(batch, "id", Int64Array);
 assert_eq!(ids.value(0), 42);
```

**Basis:** [ast-grep configuration](../../sgconfig.yml) and [finding-scope policy](review_rules.md).
