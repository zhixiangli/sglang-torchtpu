//! All clones of a GCS client share the same counters and transport snapshots.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};

use super::GcsClient;

#[derive(Default)]
pub(super) struct ClientTelemetry {
    /// Operations that failed after retries and routing redirects.
    pub(super) read_failures: AtomicU64,
    pub(super) write_failures: AtomicU64,
    pub(super) exists_failures: AtomicU64,
}

impl GcsClient {
    pub fn stats(&self) -> BTreeMap<String, u64> {
        let state = &self.state;
        let telemetry = &state.telemetry;
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let mut out = state.store.transport_stats();
        out.insert("read_failures".to_owned(), load(&telemetry.read_failures));
        out.insert("write_failures".to_owned(), load(&telemetry.write_failures));
        out.insert(
            "exists_failures".to_owned(),
            load(&telemetry.exists_failures),
        );
        out.entry("quota_retries".to_owned()).or_insert(0);
        out
    }
}
