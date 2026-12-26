//! Write KV pages and create empty claim objects via `object-store-gcs`.

use super::read_target::validate_ptr_range;
use super::{concurrency, GcsClient};

/// Concurrent writes per batch. Each holds an encoded copy of its object.
const WRITE_CONCURRENCY: usize = 128;

impl GcsClient {
    pub fn create_if_absent(&self, key: &str) -> Result<bool, String> {
        self.runtime.block_on(self.create_if_absent_async(key))
    }

    pub async fn create_if_absent_async(&self, key: &str) -> Result<bool, String> {
        self.state
            .store
            .create_empty_if_absent(key)
            .await
            .map_err(|e| e.to_string())
    }

    pub(super) async fn write_from_ptr_with_timeout(
        &self,
        key: &str,
        src_ptr: usize,
        size: usize,
    ) -> Result<(), String> {
        validate_ptr_range(src_ptr, size)?;
        if size == 0 {
            return Err("Empty object writes are not supported".to_string());
        }
        // SAFETY: `validate_ptr_range` rejected null and wrapping ranges above; the caller
        // of the batch API keeps `size` readable bytes at `src_ptr` alive and unmodified
        // until the call returns, and every write future is joined before it does.
        let full_slice: &[u8] = unsafe { std::slice::from_raw_parts(src_ptr as *const u8, size) };
        let appendable = self.state.appendable;
        let if_generation_match = (!appendable).then_some(0);

        match self
            .state
            .store
            .write_slice_direct(key, full_slice, if_generation_match)
            .await
        {
            Ok(_) => Ok(()),
            Err(
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. },
            ) if !appendable => {
                // Create-only write: an existing object of the exact page size counts as written.
                match self
                    .state
                    .store
                    .head_raw(key)
                    .await
                    .map_err(|e| e.to_string())?
                {
                    Some(meta) if meta.size == size as u64 => Ok(()),
                    _ => Err(format!(
                        "BidiWriteObject refused and no object of {size} bytes exists for {key}"
                    )),
                }
            }
            Err(e) => Err(e.to_string()),
        }
    }

    /// Writes one object per key from caller-owned host buffers, one flag per key.
    ///
    /// # Safety
    /// Every `src_ptrs[i]` must point to `sizes[i]` readable bytes that stay allocated and
    /// unmodified until this call returns.
    pub unsafe fn batch_write_from_ptrs(
        &self,
        keys: Vec<String>,
        src_ptrs: Vec<usize>,
        sizes: Vec<usize>,
    ) -> Vec<bool> {
        let n = keys.len();
        if src_ptrs.len() != n || sizes.len() != n {
            return vec![false; n];
        }
        if n == 0 {
            return Vec::new();
        }
        let jobs =
            keys.into_iter()
                .zip(src_ptrs.into_iter().zip(sizes))
                .map(|(key, (ptr, size))| {
                    let client = self.clone();
                    async move {
                        client
                            .write_from_ptr_with_timeout(&key, ptr, size)
                            .await
                            .map_err(|error| format!("{key}: {error}"))
                    }
                });
        let result = self
            .runtime
            .block_on(concurrency::run_concurrently(WRITE_CONCURRENCY, jobs));
        result.success_mask("write", &self.state.telemetry.write_failures)
    }
}
