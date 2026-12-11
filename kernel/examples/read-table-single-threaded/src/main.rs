use std::process::ExitCode;
use std::sync::Arc;

use clap::Parser;
use common::{LocationArgs, ParseWithExamples, ScanArgs, get_engine, get_scan, truncate_batch};
use delta_kernel::arrow::record_batch::RecordBatch;
use delta_kernel::arrow::util::pretty::print_batches;
use delta_kernel::engine::arrow_data::EngineDataArrowExt;
use delta_kernel::{KernelError, Result, Snapshot, try_parse_uri};
use env_logger::init;
use itertools::Itertools;

/// An example program that dumps out the data of a delta table.
#[derive(Parser)]
#[command(author, version, about, long_about = None)]
#[command(propagate_version = true)]
struct Cli {
    // today we don't have any args unique to this version, but we keep this as flattened this way
    // for consistency with the multi-threaded version and to make it easy to add unique options in
    // the future
    #[command(flatten)]
    location_args: LocationArgs,

    #[command(flatten)]
    scan_args: ScanArgs,
}

fn main() -> ExitCode {
    init();
    match try_main() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            println!("{e:#?}");
            ExitCode::FAILURE
        }
    }
}

fn try_main() -> Result<()> {
    let cli = Cli::parse_with_examples(env!("CARGO_PKG_NAME"), "Read", "read", "");
    let url = try_parse_uri(&cli.location_args.path)?;
    println!("Reading {url}");
    let engine = get_engine(&url, &cli.location_args)?;
    let snapshot = Snapshot::builder_for(url).build(&engine)?;
    let Some(scan) = get_scan(snapshot, &cli.scan_args)? else {
        return Ok(());
    };

    let mut rows_so_far = 0;
    let batches: Vec<RecordBatch> = scan
        .execute(Arc::new(engine))?
        .map(|batch| batch.and_then(|batch| batch.try_into_record_batch().map_err(Into::into)))
        .scan(&mut rows_so_far, |rows_so_far, record_batch| {
            // handle truncation if we've specified a limit
            let Ok(batch) = record_batch else {
                return Some(record_batch); // just forward the error
            };
            let batch_rows = batch.num_rows();
            let result = match cli.scan_args.limit {
                // over the limit, stop iteration
                Some(limit) if **rows_so_far >= limit => return None,
                Some(limit) => {
                    let batch = if **rows_so_far + batch_rows > limit {
                        truncate_batch(batch, limit - **rows_so_far)
                    } else {
                        batch
                    };
                    Ok(batch)
                }
                None => Ok(batch),
            };
            **rows_so_far += batch_rows;
            Some(result)
        })
        .try_collect()?;
    if let Some(limit) = cli.scan_args.limit {
        if limit >= rows_so_far {
            println!("Printing all {rows_so_far} rows.");
        } else {
            println!("Printing first {limit} rows of at least {rows_so_far} total rows.");
        }
    }
    print_batches(&batches).map_err(KernelError::from)?;
    Ok(())
}
