// Thin HiCache L3 client delegating GCS transport & protocol to `object-store-gcs`.

use std::sync::Arc;
use std::time::Duration;

use object_store_gcs::{DirectPathMode, GcsObjectStore, GcsObjectStoreBuilder};
use tokio::sync::Semaphore;

mod concurrency;
mod delete;
mod exists;
mod list;
mod read;
mod read_target;
mod stats;
#[cfg(test)]
mod tests;
mod write;

use stats::ClientTelemetry;

/// Page reads in flight across all restores sharing this client.
const READ_CONCURRENCY: usize = 64;
/// Deadline for one page read or existence check, including retries.
const READ_TIMEOUT: Duration = Duration::from_secs(10);
/// Whole-prompt read deadline, including time waiting for read permits.
const READ_BATCH_TIMEOUT: Duration = Duration::from_secs(30);
/// Deadline for a write, delete or listing, including retries.
const OPERATION_TIMEOUT: Duration = Duration::from_secs(120);

// Size the Tokio runtime from available CPUs, independently of channel count.
const MIN_WORKER_THREADS: usize = 8;
const MAX_WORKER_THREADS: usize = 32;
const DEFAULT_WORKER_THREADS: usize = 16;

/// Page ids, layer base addresses, bytes per layer page and pool capacity.
pub type PageGroup = (Vec<usize>, Vec<usize>, Vec<usize>, usize);
/// Object name, size in bytes and creation time in Unix microseconds.
pub type ListedObject = (String, u64, i64);

#[derive(Clone, Debug, Default)]
pub struct ListObjectsPage {
    pub objects: Vec<ListedObject>,
    pub next_page_token: Option<String>,
}

struct GcsClientState {
    appendable: bool,
    store: GcsObjectStore,
    read_batch_timeout: Duration,
    /// In-flight read budget shared by every concurrent read call of this client.
    read_budget: Semaphore,
    telemetry: ClientTelemetry,
}

impl GcsClientState {
    fn new(appendable: bool, store: GcsObjectStore) -> Self {
        Self {
            appendable,
            store,
            read_batch_timeout: READ_BATCH_TIMEOUT,
            read_budget: Semaphore::new(READ_CONCURRENCY),
            telemetry: ClientTelemetry::default(),
        }
    }
}

#[derive(Clone)]
pub struct GcsClient {
    state: Arc<GcsClientState>,
    runtime: Arc<tokio::runtime::Runtime>,
}

impl GcsClient {
    pub fn new(bucket: &str, num_channels: usize, appendable: bool) -> Result<Self, String> {
        let clean_bucket = normalize_bucket(bucket);
        if clean_bucket.is_empty() {
            return Err("Bucket name cannot be empty".to_string());
        }
        let runtime = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(
                    std::thread::available_parallelism()
                        .map(|n| n.get().clamp(MIN_WORKER_THREADS, MAX_WORKER_THREADS))
                        .unwrap_or(DEFAULT_WORKER_THREADS),
                )
                .enable_all()
                .thread_name("sglang-gcs-client")
                .build()
                .map_err(|e| format!("Failed to build Tokio runtime: {e}"))?,
        );

        let dp_mode = if appendable {
            DirectPathMode::Rapid
        } else {
            DirectPathMode::Regional
        };
        let store = runtime
            .block_on(
                GcsObjectStoreBuilder::from_env()
                    .with_bucket_name(clean_bucket)
                    // DirectPath manages its own channel pool; keep the SDK fallback pool minimal.
                    .with_subchannels_per_client(1)
                    .with_directpath(dp_mode)
                    .with_directpath_channels(num_channels)
                    .with_directpath_operation_timeout(OPERATION_TIMEOUT)
                    .with_directpath_read_timeout(READ_TIMEOUT)
                    .build(),
            )
            .map_err(|e| e.to_string())?;
        let state = Arc::new(GcsClientState::new(appendable, store));
        Ok(Self { state, runtime })
    }

    #[inline]
    pub fn normalize_key(key: &str) -> &str {
        key.trim().trim_start_matches('/')
    }
}

fn normalize_bucket(bucket: &str) -> &str {
    let bucket = bucket.trim();
    bucket
        .strip_prefix("gs://")
        .unwrap_or(bucket)
        .trim_end_matches('/')
}
