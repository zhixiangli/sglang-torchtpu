//! Delete live GCS objects by exact name via `object-store-gcs`.

use super::{concurrency, GcsClient};

/// Limit concurrent deletes per batch to reduce GC interference with reads.
const DELETE_CONCURRENCY: usize = 64;

impl GcsClient {
    pub fn batch_delete(&self, keys: Vec<String>) -> (usize, Option<String>) {
        self.runtime.block_on(self.batch_delete_async(keys))
    }

    /// Count deleted and already absent objects, and return the first failure.
    pub async fn batch_delete_async(&self, keys: Vec<String>) -> (usize, Option<String>) {
        let jobs = keys.into_iter().map(|key| {
            let client = self.clone();
            async move {
                client
                    .state
                    .store
                    .delete_exact(&key)
                    .await
                    .map_err(|e| e.to_string())
            }
        });
        let result = concurrency::run_concurrently(DELETE_CONCURRENCY, jobs).await;
        let deleted = result.values.len() - result.failures;
        (deleted, result.first_error)
    }
}
