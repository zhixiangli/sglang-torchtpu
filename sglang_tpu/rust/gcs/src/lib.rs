// `sglang_gcs_client` exposes a thin HiCache KV pointer-I/O client backed by `object-store-gcs`.

mod client;

pub use client::{GcsClient, ListObjectsPage, ListedObject, PageGroup};

// pyo3 0.22's macro expansion converts a PyErr into itself for `&str` arguments.
#[cfg(feature = "python")]
#[allow(clippy::useless_conversion)]
mod py_bindings;
