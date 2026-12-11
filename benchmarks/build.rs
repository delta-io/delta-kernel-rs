//! Build script for benchmark workloads

use std::error::Error;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use std::{env, fs, thread};

use flate2::read::GzDecoder;
use fs::File;
use sha2::{Digest, Sha256};
use tar::Archive;
use ureq::Error::StatusCode;
use ureq::tls::{RootCerts, TlsConfig, TlsProvider};
use ureq::{Agent, Proxy};

const VERSION: &str = "0.0.5-preview"; // release tag
const WORKLOADS_VERSION: &str = "0.0.5"; // version in filename
const WORKLOAD_CHECKSUM: &str = "ddac5359eca42e7ec65b4a7cfc6f4bc1d629d9c204ba714ec15e4ae830c37ba2"; // benchmarks checksum
const DOWNLOAD_ATTEMPTS: usize = 5;
const INITIAL_RETRY_DELAY: Duration = Duration::from_secs(1);
// Bounds one attempt, so a stalled connection becomes a retry instead of a hung build.
const DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(120);
// A wrong body no larger than this is an error page rather than a tarball, so its text is quoted
// in the checksum error to make the failure diagnosable from the CI log.
const BODY_PREVIEW_MAX_LEN: usize = 64 * 1024;

fn main() {
    let manifest_dir = env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR not set");
    let output_dir = PathBuf::from(manifest_dir).join("workloads");
    let done_marker = output_dir.join(".done");

    println!("cargo::rerun-if-changed={}", done_marker.display());

    if fs::read_to_string(&done_marker).is_ok_and(|checksum| checksum == WORKLOAD_CHECKSUM) {
        return;
    }

    let tarball_data = download_workloads();
    if output_dir.exists() {
        fs::remove_dir_all(&output_dir).expect("Failed to remove stale benchmark workloads");
    }
    extract_tarball(tarball_data, &output_dir);
    write_done_file(&done_marker);
}

fn download_workloads() -> Vec<u8> {
    let tarball_url = format!(
        "https://github.com/delta-incubator/dat/releases/download/v{VERSION}/v{WORKLOADS_VERSION}_benchmark_workloads.tar.gz"
    );
    download_tarball(&tarball_url, WORKLOAD_CHECKSUM)
}

fn download_tarball(url: &str, expected_checksum: &str) -> Vec<u8> {
    let agent = build_agent();
    let mut attempt = 1;
    let mut delay = INITIAL_RETRY_DELAY;

    loop {
        let started = Instant::now();
        let result = download(&agent, url)
            .and_then(|data| verify_checksum(&data, expected_checksum).map(|()| data));
        let elapsed_ms = started.elapsed().as_millis();
        // Cargo hides build-script stderr on success, so report through cargo::warning to leave
        // download timing and retry counts in the CI log.
        match result {
            Ok(data) => {
                let len = data.len();
                println!(
                    "cargo::warning=downloaded {len} bytes in {elapsed_ms} ms (attempt {attempt}/{DOWNLOAD_ATTEMPTS})"
                );
                return data;
            }
            Err(error) if attempt < DOWNLOAD_ATTEMPTS => {
                println!(
                    "cargo::warning=download attempt {attempt}/{DOWNLOAD_ATTEMPTS} failed after {elapsed_ms} ms: {error}; retrying in {}s",
                    delay.as_secs()
                );
                thread::sleep(delay);
                delay *= 2;
                attempt += 1;
            }
            Err(error) => panic!(
                "Failed to download {url} after {DOWNLOAD_ATTEMPTS} attempts (last took {elapsed_ms} ms): {error}"
            ),
        }
    }
}

fn download(agent: &Agent, url: &str) -> Result<Vec<u8>, Box<dyn Error>> {
    let response = agent.get(url).call()?;
    // ureq only rejects 4xx/5xx; GitHub's 618 jwt:expired must also enter the download retry loop.
    if !response.status().is_success() {
        return Err(StatusCode(response.status().as_u16()).into());
    }
    let mut data: Vec<u8> = Vec::new();
    response.into_body().as_reader().read_to_end(&mut data)?;

    Ok(data)
}

/// Fail unless the SHA-256 of `data` equals `expected` (lowercase hex). Called before any
/// extraction, so a download whose digest doesn't match the pinned value is retried or fails the
/// build instead of being unpacked to disk.
fn verify_checksum(data: &[u8], expected: &str) -> Result<(), Box<dyn Error>> {
    let actual: String = Sha256::digest(data)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    if actual != expected {
        let len = data.len();
        let preview = body_preview(data);
        return Err(format!(
            "tarball checksum mismatch: expected {expected}, got {actual} ({len} bytes){preview}"
        )
        .into());
    }
    Ok(())
}

fn body_preview(data: &[u8]) -> String {
    if data.len() > BODY_PREVIEW_MAX_LEN {
        return String::new();
    }
    let text = String::from_utf8_lossy(&data[..data.len().min(512)]);
    let words: Vec<&str> = text.split_whitespace().collect();
    format!("; body starts with: {}", words.join(" "))
}

fn build_agent() -> Agent {
    let tls_config = TlsConfig::builder()
        .provider(TlsProvider::NativeTls)
        .root_certs(RootCerts::PlatformVerifier)
        .build();
    let config = Agent::config_builder()
        .tls_config(tls_config)
        .proxy(Proxy::try_from_env())
        .timeout_global(Some(DOWNLOAD_TIMEOUT));
    Agent::new_with_config(config.build())
}

fn extract_tarball(tarball_data: Vec<u8>, output_dir: &Path) {
    let decoder = GzDecoder::new(BufReader::new(&tarball_data[..]));
    let mut archive = Archive::new(decoder);
    fs::create_dir_all(output_dir).expect("Failed to create output directory");
    archive
        .unpack(output_dir)
        .expect("Failed to unpack tarball");
}

fn write_done_file(done_marker: &Path) {
    let mut done_file =
        BufWriter::new(File::create(done_marker).expect("Failed to create .done file"));
    write!(done_file, "{WORKLOAD_CHECKSUM}").expect("Failed to write .done file");
}
