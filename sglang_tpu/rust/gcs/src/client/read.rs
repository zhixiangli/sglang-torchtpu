//! Read whole KV pages directly into caller-owned host buffers via `object-store-gcs`.

use super::read_target::ReadTarget;
use super::{concurrency, GcsClient, READ_CONCURRENCY};

impl GcsClient {
    pub(super) async fn read_with_timeout(
        &self,
        key: &str,
        dst: &ReadTarget,
        size: usize,
    ) -> Result<usize, String> {
        dst.validate(size)?;
        if size == 0 {
            return Ok(0);
        }
        self.state
            .store
            .read_exact_into_sink(key, size, |offset, chunk| {
                // SAFETY: `dst.validate(size)` succeeded above and `read_exact_into_sink`
                // guarantees `offset + chunk.len() <= size`. The caller owns the destination
                // memory exclusively until the batch call returns.
                unsafe { dst.write(offset, chunk) };
                Ok(())
            })
            .await
            .map_err(|e| e.to_string())
    }

    /// Reads one object per key into caller-owned host buffers, one flag per key. A false key
    /// may leave its buffer partly written.
    ///
    /// # Safety
    /// Every `dst_ptrs[i]` must point to `sizes[i]` writable bytes that stay allocated until
    /// this call returns, and nothing else may read or write them meanwhile. Overlapping
    /// buffers, null and wrapping ranges are rejected, but a dangling address cannot be detected.
    pub unsafe fn batch_read_into_ptrs(
        &self,
        keys: Vec<String>,
        dst_ptrs: Vec<usize>,
        sizes: Vec<usize>,
    ) -> Vec<bool> {
        let Some(reads) = ReadTarget::pointers(dst_ptrs, sizes, keys.len()) else {
            return vec![false; keys.len()];
        };
        self.read_batch(keys, reads)
    }

    /// Reads one object per key straight into page `page_ids[i]` of a page-major host pool.
    ///
    /// # Safety
    /// Caller must keep `bases` allocations live and own listed pages exclusively until return.
    pub unsafe fn batch_read_into_pages(
        &self,
        keys: Vec<String>,
        page_ids: Vec<usize>,
        bases: Vec<usize>,
        sizes: Vec<usize>,
        num_blocks: usize,
    ) -> Vec<bool> {
        unsafe {
            self.batch_read_into_page_groups(keys, vec![(page_ids, bases, sizes, num_blocks)])
        }
    }

    /// Read all pools under one deadline and return flags in flattened key order.
    ///
    /// # Safety
    /// Each group must satisfy the allocation and exclusive ownership contract until return.
    pub unsafe fn batch_read_into_page_groups(
        &self,
        keys: Vec<String>,
        groups: Vec<super::PageGroup>,
    ) -> Vec<bool> {
        let Some(reads) = ReadTarget::pages(groups, keys.len()) else {
            return vec![false; keys.len()];
        };
        self.read_batch(keys, reads)
    }

    /// Reads whole objects concurrently under the client's shared in-flight budget.
    fn read_batch(&self, keys: Vec<String>, reads: Vec<(ReadTarget, usize)>) -> Vec<bool> {
        if keys.is_empty() {
            return Vec::new();
        }
        let deadline = tokio::time::Instant::now() + self.state.read_batch_timeout;
        let jobs = keys.into_iter().zip(reads).map(|(key, (dst, size))| {
            let client = self.clone();
            async move {
                tokio::time::timeout_at(deadline, async {
                    let _permit = client.state.read_budget.acquire().await.unwrap();
                    client.read_with_timeout(&key, &dst, size).await
                })
                .await
                .map_err(|_| "GCS batch read deadline exceeded".to_string())
                .and_then(|result| result)
                .map(|_| ())
                .map_err(|error| format!("{key}: {error}"))
            }
        });
        let result = self
            .runtime
            .block_on(concurrency::run_concurrently(READ_CONCURRENCY, jobs));
        result.success_mask("read", &self.state.telemetry.read_failures)
    }
}
