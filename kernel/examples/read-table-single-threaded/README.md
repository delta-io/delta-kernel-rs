Read Table Single-Threaded
=========================

# About
This example shows a program that reads a table using a single thread. It uses the "all-in-one"
`Scan::execute` method, which simplifies reading, but does not allow for distributing the work of
reading the table.

`Scan::execute` filters out rows marked as deleted by a deletion vector before returning each
batch. The example uses the default engine, converts each batch to an Arrow `RecordBatch`, and
prints the rows.

You can run this example from anywhere in this repository by running `cargo run -p read-table-single-threaded -- [args]` or by navigating to this directory and running `cargo run -- [args]`.

# Examples

Assuming you're running in the directory of this example:

- Read and print the table in `kernel/tests/data/table-with-dv-small/`:

`cargo run -- ../../../kernel/tests/data/table-with-dv-small/`

- Get usage info:

`cargo run -- --help`

## selecting specific columns

To select specific columns you need a `--` after the column list specification.

Build the pinned DAT corpus with `cargo build -p acceptance` from the repository root.

- Read `id` and `value` columns from the `reads_oss_partitioned` DAT table:

`cargo run -- --columns id,value -- ../../../acceptance/workloads/reads_oss_partitioned/delta/`
