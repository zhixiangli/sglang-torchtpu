use super::read_target::ReadTarget;
use super::*;
use bytes::Bytes;
use futures::StreamExt;
use object_store_gcs::directpath::messages::{
    encode_bidi_write_request, FirstWriteSpec, ObjectMeta, BIDI_WRITE_OBJECT_PATH, GET_OBJECT_PATH,
    MAX_WRITE_CHUNK_BYTES, READ_OBJECT_PATH,
};
use object_store_gcs::directpath::wire::{
    put_bytes_field, put_fixed32_field, put_varint_field, read_length_delimited, read_tag,
    read_varint, skip_field, RawBytesCodec,
};
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, RwLock};
use std::task::{Context, Poll};
use tonic::server::NamedService;
use tonic::transport::{Channel, Endpoint};

use fake_server::{Pacing, ReadMode, ReadServer, DENIED_CALLS};
use fake_storage::{
    fake_object_meta, fake_storage_read, optional_proto_int, proto_bytes, proto_fixed32,
    FakeStorage, FakeStorageUnary,
};

// SAFETY (every `unsafe` batch call below): the pointers are live local buffers or layer
// pools that the test keeps alive and does not touch while the call runs.
type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
type ResponseStream = Pin<Box<dyn futures::Stream<Item = Result<Bytes, tonic::Status>> + Send>>;

async fn spawn_server_channel(mode: ReadMode) -> Channel {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = futures::stream::unfold(listener, |listener| async {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(ReadServer(mode))
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap()
}

fn test_client_full(
    mode: ReadMode,
    channels: usize,
    appendable: bool,
    dp_mode: Option<ReadMode>,
    use_self_dp: bool,
    op_timeout: Duration,
    read_timeout: Duration,
) -> GcsClient {
    let runtime = Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap(),
    );
    let store = runtime.block_on(async {
        let tls_ch = spawn_server_channel(mode).await;
        let dp_channels = if let Some(dp_m) = dp_mode {
            let dp_ch = spawn_server_channel(dp_m).await;
            Some(vec![dp_ch; channels])
        } else if use_self_dp {
            Some(vec![tls_ch.clone(); channels])
        } else {
            None
        };
        GcsObjectStoreBuilder::new()
            .with_bucket_name("test")
            .with_skip_signature(true)
            .with_subchannels_per_client(1)
            .with_directpath(if appendable {
                DirectPathMode::Rapid
            } else {
                DirectPathMode::Regional
            })
            .with_directpath_fixed_channels(vec![tls_ch; channels], dp_channels)
            .with_directpath_operation_timeout(op_timeout)
            .with_directpath_read_timeout(read_timeout)
            .build()
            .await
            .unwrap()
    });
    let state = GcsClientState::new(appendable, store);
    GcsClient {
        state: Arc::new(state),
        runtime,
    }
}

fn test_client(mode: ReadMode) -> GcsClient {
    test_client_with_options(mode, 1, true)
}

fn test_client_with_channels(mode: ReadMode, channels: usize) -> GcsClient {
    test_client_with_options(mode, channels, true)
}

fn test_client_with_options(mode: ReadMode, channels: usize, appendable: bool) -> GcsClient {
    test_client_full(
        mode,
        channels,
        appendable,
        None,
        false,
        Duration::from_millis(500),
        Duration::from_millis(500),
    )
}

fn fake_storage_client(state: &Arc<FakeStorage>) -> GcsClient {
    test_client(ReadMode::Storage(state.clone()))
}

// Two layers of 2 bytes, three pages: page p of layer l sits at layers[l][2p..2p+2].
fn layer_pool(fill: u8) -> [[u8; 6]; 2] {
    [[fill; 6]; 2]
}

fn layer_bases(layers: &mut [[u8; 6]; 2]) -> Vec<usize> {
    layers.iter_mut().map(|l| l.as_mut_ptr() as usize).collect()
}

fn write_one(client: &GcsClient) -> bool {
    let data = *b"abcd";
    let flags = unsafe {
        client.batch_write_from_ptrs(vec!["page".into()], vec![data.as_ptr() as usize], vec![4])
    };
    flags[0]
}

fn read_one(client: &GcsClient) -> bool {
    let mut dst = [0u8; 4];
    let flags = unsafe {
        client.batch_read_into_ptrs(
            vec!["page".into()],
            vec![dst.as_mut_ptr() as usize],
            vec![4],
        )
    };
    flags[0]
}

fn regional(fail_times: usize, appendable: bool) -> (GcsClient, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let server = ReadMode::Regional {
        code: tonic::Code::ResourceExhausted,
        fail_times,
        calls: calls.clone(),
    };
    (test_client_with_options(server, 1, appendable), calls)
}

fn read_pages(client: &GcsClient, bufs: &mut [[u8; 4]]) -> Vec<bool> {
    let keys = (0..bufs.len()).map(|i| format!("k{i}")).collect();
    let ptrs = bufs.iter_mut().map(|b| b.as_mut_ptr() as usize).collect();
    unsafe { client.batch_read_into_ptrs(keys, ptrs, vec![4; bufs.len()]) }
}

mod concurrency;
mod delete;
mod exists;
mod fake_server;
mod fake_storage;
mod list;
mod read;
mod read_target;
mod retry;
mod write;
