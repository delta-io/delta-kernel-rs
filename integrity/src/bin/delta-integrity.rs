use std::io::{self, Write};
use std::process::ExitCode;

use clap::{Parser, ValueEnum};
use delta_integrity::lint::{self, Config};

#[derive(Parser)]
#[command(
    about = "Inspect an explicit version of a local Delta table",
    after_help = "Implemented metadata checks cover protocol/features, metadata fields, schemas, \
column mapping, supported expressions, properties, domains, transactions, and transitions.\n\
Shared syntax checks LOG.JSON, LOG.ACTION, LOG.DUPLICATE_KEY, and LOG.UNKNOWN_FIELD run with \
either checking group. LOG.UNKNOWN_FIELD and log.commitInfo.presence are recommendations \
(Warning).\n\
Content checks compare command/action claims and prepared statistics, and read referenced objects \
for lengths, Parquet footer metadata and supported portable DV payloads. DV cardinality and \
row-index bounds are checked without decoding data rows. Unsupported \
obligations retain coverage gaps.\n\
Metadata is selected by default; content is independent. Every lint has a fixed catalog severity.\n\
Warnings are promoted by default; --no-warnings-as-errors opts out. Success can coexist with \
incomplete coverage. Disabling both groups skips all I/O and certifies no table version.\n\
--version is required; earlier commits are witnesses, not audit targets. Latest and history \
selection are not implemented. \
Exits: 0 success, 1 lint failure, 2 configuration or operational failure."
)]
struct Cli {
    /// Local table path or file URL.
    table: String,
    /// Selected table version; earlier commits are prerequisite witnesses only.
    #[arg(long, value_name = "N")]
    version: u64,
    /// Select metadata checks (the default).
    #[arg(long, conflicts_with = "no_metadata")]
    metadata: bool,
    /// Disable metadata checks independently of content selection.
    #[arg(long)]
    no_metadata: bool,
    /// Select content checks independently of metadata selection.
    #[arg(long, conflicts_with = "no_content")]
    content: bool,
    /// Disable content checks (the default).
    #[arg(long)]
    no_content: bool,
    /// Promote warnings to errors (the default).
    #[arg(long, conflicts_with = "no_warnings_as_errors")]
    warnings_as_errors: bool,
    /// Keep Warning diagnostics as warnings and permit a successful lint outcome.
    #[arg(long)]
    no_warnings_as_errors: bool,
    /// Report format; reports go to stdout.
    #[arg(long, value_enum, default_value = "text")]
    format: Format,
}

#[derive(Clone, Copy, ValueEnum)]
enum Format {
    Text,
    Json,
}

fn main() -> ExitCode {
    match run(Cli::parse()) {
        Ok(code) => ExitCode::from(code),
        Err(error) => {
            let _ = writeln!(io::stderr().lock(), "error: {error}");
            ExitCode::from(2)
        }
    }
}

fn run(cli: Cli) -> Result<u8, Box<dyn std::error::Error>> {
    let config = Config {
        metadata: cli.metadata || !cli.no_metadata,
        content: cli.content && !cli.no_content,
        warnings_as_errors: cli.warnings_as_errors || !cli.no_warnings_as_errors,
    };
    let result = lint::inspect_local(&cli.table, cli.version, &config);
    let (report, exit) = match &result {
        Ok(report) => (report, report.exit_code()),
        Err(failure) => (failure.partial_report(), 2),
    };
    let output = match cli.format {
        Format::Text => report.to_text(),
        Format::Json => format!("{}\n", report.to_json()?),
    };
    let mut stdout = io::stdout().lock();
    stdout.write_all(output.as_bytes())?;
    stdout.flush()?;
    Ok(exit)
}
