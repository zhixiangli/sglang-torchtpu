//! Object existence checks via `object-store-gcs`.

use std::sync::atomic::Ordering;

use super::{concurrency, GcsClient};

/// Maximum concurrent GetObject metadata requests per batch.
const EXISTS_CONCURRENCY: usize = 1024;

impl GcsClient {
    /// Per key: Some(true) stored, Some(false) not stored, None when the existence check failed.
    pub fn batch_exists(&self, keys: Vec<String>) -> Vec<Option<bool>> {
        if keys.is_empty() {
            return Vec::new();
        }
        let jobs = keys.into_iter().map(|key| {
            let client = self.clone();
            async move {
                match client.state.store.head_raw(&key).await {
                    Ok(meta) => {
                        Ok(meta.is_some_and(|m| !client.state.appendable || m.is_finalized))
                    }
                    Err(e) => {
                        client
                            .state
                            .telemetry
                            .exists_failures
                            .fetch_add(1, Ordering::Relaxed);
                        Err(e.to_string())
                    }
                }
            }
        });
        let result = self
            .runtime
            .block_on(concurrency::run_concurrently(EXISTS_CONCURRENCY, jobs));
        if let Some(error) = result.first_error {
            eprintln!(
                "GCS existence check failed, reporting it unknown (first error of this batch): {error}"
            );
        }
        result.values
    }
}
