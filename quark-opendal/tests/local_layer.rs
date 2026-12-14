use std::sync::{Arc, Mutex};
use std::time::Duration;

use opendal_core::{
    Buffer, BytesRange, Capability, ErrorKind, OperationContext, Operator, Result,
    raw::{
        Layer, OpCompose, OpCopy, OpCreateDir, OpList, OpPresign, OpRead, OpRename, OpRestore,
        OpStat, OpWrite, RpCreateDir, RpPresign, RpRead, RpRename, RpRestore, RpStat, Service,
        ServiceInfo, Servicer, oio,
    },
    services::Memory,
};
use quark_client::{ClientIdentity, CoordinatorClient};
use quark_core::proto::{
    self, BlockStatusUpdate, HeartbeatRequest, block_status_update,
    coordinator_service_client::CoordinatorServiceClient,
};
use quark_opendal::{BlockMapCache, LocalBlockLayer, QuarkBuilder};
use quark_test_support::{
    init_tracing, spawn_coordinator, spawn_worker, spawn_worker_with_heartbeat,
    test_coordinator_config,
};
use tempfile::TempDir;
use tonic::metadata::MetadataValue;

#[derive(Debug, Clone, Default)]
struct SpyReadLayer {
    recorded: Arc<Mutex<Vec<BytesRange>>>,
}

impl SpyReadLayer {
    fn take_reads(&self) -> Vec<BytesRange> {
        std::mem::take(&mut *self.recorded.lock().unwrap())
    }
}

impl Layer for SpyReadLayer {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        Arc::new(SpyReadService {
            inner,
            recorded: self.recorded.clone(),
        })
    }
}

#[derive(Debug)]
struct SpyReadService {
    inner: Servicer,
    recorded: Arc<Mutex<Vec<BytesRange>>>,
}

impl Service for SpyReadService {
    type Reader = SpyReader;
    type Writer = oio::Writer;
    type Lister = oio::Lister;
    type Deleter = oio::Deleter;
    type Copier = oio::Copier;
    type Composer = oio::Composer;

    fn info(&self) -> ServiceInfo {
        self.inner.info()
    }

    fn capability(&self) -> Capability {
        self.inner.capability()
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        self.inner.create_dir(ctx, path, args).await
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        self.inner.stat(ctx, path, args).await
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        let inner = self.inner.read(ctx, path, args)?;
        Ok(SpyReader {
            inner,
            recorded: self.recorded.clone(),
        })
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        self.inner.write(ctx, path, args)
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        self.inner.delete(ctx)
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        self.inner.list(ctx, path, args)
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        self.inner.copy(ctx, from, to, args)
    }

    fn compose(&self, ctx: &OperationContext, to: &str, args: OpCompose) -> Result<Self::Composer> {
        self.inner.compose(ctx, to, args)
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        self.inner.rename(ctx, from, to, args).await
    }

    async fn restore(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRestore,
    ) -> Result<RpRestore> {
        self.inner.restore(ctx, path, args).await
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        self.inner.presign(ctx, path, args).await
    }
}

struct SpyReader {
    inner: oio::Reader,
    recorded: Arc<Mutex<Vec<BytesRange>>>,
}

impl oio::Read for SpyReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        self.recorded.lock().unwrap().push(range);
        self.inner.open(range).await
    }

    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        self.recorded.lock().unwrap().push(range);
        self.inner.read(range).await
    }
}

async fn wait_for_finalized_blocks(
    client: &CoordinatorClient,
    abs_path: &str,
    expected_total_size: u64,
) -> proto::GetFileBlocksResponse {
    for _ in 0..120 {
        if let Ok(resp) = client.clone().get_file_blocks(abs_path).await {
            let total: u64 = resp.blocks.iter().map(|b| b.size).sum();
            let all_nonzero = resp.blocks.iter().all(|b| b.size > 0);
            if total == expected_total_size && all_nonzero {
                return resp;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for finalized blocks on {abs_path} (size {expected_total_size})");
}

#[tokio::test]
async fn reads_local_blocks_without_hitting_remote_service() {
    init_tracing();

    let temp_dir = TempDir::new().unwrap();
    let coordinator = spawn_coordinator(test_coordinator_config(temp_dir.path(), 1))
        .await
        .unwrap();
    let worker = spawn_worker_with_heartbeat(
        &coordinator,
        &temp_dir.path().join("worker-0"),
        Duration::from_millis(25),
    )
    .await
    .unwrap();

    let client = CoordinatorClient::connect(coordinator.uri.clone(), ClientIdentity::new_client(1))
        .await
        .unwrap();

    let spy = SpyReadLayer::default();
    let cache = BlockMapCache::default();
    let op = Operator::new(
        QuarkBuilder::default()
            .coordinator_url(&coordinator.uri)
            .root("/data")
            .block_size(8)
            .coordinator_client(client.clone())
            .block_cache(cache.clone()),
    )
    .unwrap()
    .layer(spy.clone())
    .layer(
        LocalBlockLayer::new(worker.operator.clone(), client.clone(), worker.id)
            .with_block_cache(cache),
    );

    let content = b"abcdefghijklmnopqrstuvwxyz";
    op.write("alphabet.txt", content.to_vec()).await.unwrap();
    wait_for_finalized_blocks(&client, "/data/alphabet.txt", content.len() as u64).await;
    spy.take_reads();

    // Full streaming read.
    assert_eq!(op.read("alphabet.txt").await.unwrap().to_vec(), content);

    // Bounded, open-ended, suffix, and zero-length range reads via Reader.
    let reader = op.reader("alphabet.txt").await.unwrap();
    assert_eq!(reader.read(5..19).await.unwrap().to_vec(), &content[5..19]);
    assert_eq!(reader.read(20..).await.unwrap().to_vec(), &content[20..]);
    assert_eq!(
        reader.read(BytesRange::suffix(4)).await.unwrap().to_vec(),
        &content[content.len() - 4..]
    );
    assert!(reader.read(5..5).await.unwrap().is_empty());

    // Multi-range fetch exercises oio::Read::read directly.
    let fetched = reader.fetch(vec![0..5, 6..18, 20..26]).await.unwrap();
    assert_eq!(fetched[0].to_vec(), &content[0..5]);
    assert_eq!(fetched[1].to_vec(), &content[6..18]);
    assert_eq!(fetched[2].to_vec(), &content[20..26]);

    // Out-of-bounds range is rejected without remote I/O.
    let err = reader.read(20..30).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);

    assert!(
        spy.take_reads().is_empty(),
        "expected 0 remote read calls for all-local file"
    );

    // Also verify without_worker_id mode serves locally with 0 remote reads.
    let probe_spy = SpyReadLayer::default();
    let probe_op = Operator::new(
        QuarkBuilder::default()
            .coordinator_url(&coordinator.uri)
            .root("/data")
            .coordinator_client(client.clone()),
    )
    .unwrap()
    .layer(probe_spy.clone())
    .layer(LocalBlockLayer::without_worker_id(
        worker.operator.clone(),
        client,
    ));

    assert_eq!(
        probe_op.read("alphabet.txt").await.unwrap().to_vec(),
        content
    );
    assert!(
        probe_spy.take_reads().is_empty(),
        "expected 0 remote read calls in without_worker_id mode"
    );
}

#[tokio::test]
async fn splits_straddling_ranges_between_local_and_remote_workers() {
    init_tracing();

    let temp_dir = TempDir::new().unwrap();
    let coordinator = spawn_coordinator(test_coordinator_config(temp_dir.path(), 1))
        .await
        .unwrap();
    let worker0 = spawn_worker_with_heartbeat(
        &coordinator,
        &temp_dir.path().join("worker-0"),
        Duration::from_millis(25),
    )
    .await
    .unwrap();
    let worker1 = spawn_worker_with_heartbeat(
        &coordinator,
        &temp_dir.path().join("worker-1"),
        Duration::from_millis(25),
    )
    .await
    .unwrap();

    let client = CoordinatorClient::connect(coordinator.uri.clone(), ClientIdentity::new_client(2))
        .await
        .unwrap();

    let block_size = 8usize;
    let block_count = 32usize;
    let content: Vec<u8> = (0..(block_size * block_count))
        .map(|i| (i % 251) as u8)
        .collect();

    let writer_op = Operator::new(
        QuarkBuilder::default()
            .coordinator_url(&coordinator.uri)
            .root("/split")
            .block_size(block_size)
            .coordinator_client(client.clone()),
    )
    .unwrap();

    // Upload until one of the two workers has a contiguous [L, R, R, L] 4-block window.
    let mut chosen = None;
    for attempt in 0..10 {
        let name = format!("mixed-{attempt}.bin");
        writer_op.write(&name, content.clone()).await.unwrap();
        let blocks =
            wait_for_finalized_blocks(&client, &format!("/split/{name}"), content.len() as u64)
                .await;

        for local_worker in [&worker0, &worker1] {
            let locality: Vec<bool> = blocks
                .blocks
                .iter()
                .map(|b| b.workers.iter().any(|w| w.id == local_worker.id))
                .collect();
            if let Some(start_idx) = locality
                .windows(4)
                .position(|w| w == [true, false, false, true])
            {
                chosen = Some((name, local_worker, start_idx, locality));
                break;
            }
        }
        if chosen.is_some() {
            break;
        }
    }

    let (file_name, local_worker, start_idx, locality) =
        chosen.expect("failed to observe an [L, R, R, L] block placement across 2 workers");

    let spy = SpyReadLayer::default();
    let op = Operator::new(
        QuarkBuilder::default()
            .coordinator_url(&coordinator.uri)
            .root("/split")
            .coordinator_client(client.clone()),
    )
    .unwrap()
    .layer(spy.clone())
    .layer(LocalBlockLayer::new(
        local_worker.operator.clone(),
        client.clone(),
        local_worker.id,
    ));

    let base = (start_idx * block_size) as u64;
    let reader = op.reader(&file_name).await.unwrap();

    // 1. [local -> remote]: 5 bytes from L (start_idx) + 5 bytes from R (start_idx + 1).
    let lr_range = (base + 3)..(base + 13);
    assert_eq!(
        reader.read(lr_range.clone()).await.unwrap().to_vec(),
        &content[lr_range.start as usize..lr_range.end as usize]
    );
    assert_eq!(spy.take_reads(), vec![BytesRange::new(base + 8, Some(5))]);

    // 2. [remote -> local]: 4 bytes from R (start_idx + 2) + 5 bytes from L (start_idx + 3).
    let rl_range = (base + 20)..(base + 29);
    assert_eq!(
        reader.read(rl_range.clone()).await.unwrap().to_vec(),
        &content[rl_range.start as usize..rl_range.end as usize]
    );
    assert_eq!(spy.take_reads(), vec![BytesRange::new(base + 20, Some(4))]);

    // 3. [local -> remote -> remote -> local] via streaming read:
    //    the two consecutive remote blocks MUST coalesce into one remote call of length 16.
    let lrrl_range = (base + 2)..(base + 30);
    assert_eq!(
        reader.read(lrrl_range.clone()).await.unwrap().to_vec(),
        &content[lrrl_range.start as usize..lrrl_range.end as usize]
    );
    assert_eq!(spy.take_reads(), vec![BytesRange::new(base + 8, Some(16))]);

    // 4. Same [local -> remote -> remote -> local] range via bounded fetch (oio::Read::read).
    let fetched = reader.fetch(vec![lrrl_range.clone()]).await.unwrap();
    assert_eq!(
        fetched[0].to_vec(),
        &content[lrrl_range.start as usize..lrrl_range.end as usize]
    );
    assert_eq!(spy.take_reads(), vec![BytesRange::new(base + 8, Some(16))]);

    // 5. Full streaming read returns exact bytes and remote reads only cover remote blocks.
    assert_eq!(op.read(&file_name).await.unwrap().to_vec(), content);
    let full_remote_reads = spy.take_reads();
    let expected_remote_bytes: u64 =
        locality.iter().filter(|&&is_local| !is_local).count() as u64 * block_size as u64;
    let actual_remote_bytes: u64 = full_remote_reads
        .iter()
        .map(|r| r.size().expect("remote segment must be bounded"))
        .sum();
    assert_eq!(actual_remote_bytes, expected_remote_bytes);

    // 6. Also verify without_worker_id mode handles mixed local + remote blocks seamlessly.
    let probe_op = Operator::new(
        QuarkBuilder::default()
            .coordinator_url(&coordinator.uri)
            .root("/split")
            .coordinator_client(client.clone()),
    )
    .unwrap()
    .layer(LocalBlockLayer::without_worker_id(
        local_worker.operator.clone(),
        client,
    ));
    let probe_reader = probe_op.reader(&file_name).await.unwrap();
    assert_eq!(
        probe_reader
            .read(lrrl_range.clone())
            .await
            .unwrap()
            .to_vec(),
        &content[lrrl_range.start as usize..lrrl_range.end as usize]
    );
}

#[tokio::test]
async fn falls_back_to_remote_when_local_block_missing_or_truncated() {
    init_tracing();

    let temp_dir = TempDir::new().unwrap();
    // RF = 2 so both workers hold a full replica of every block.
    let coordinator = spawn_coordinator(test_coordinator_config(temp_dir.path(), 2))
        .await
        .unwrap();
    let worker0 = spawn_worker_with_heartbeat(
        &coordinator,
        &temp_dir.path().join("worker-0"),
        Duration::from_millis(25),
    )
    .await
    .unwrap();
    let _worker1 = spawn_worker_with_heartbeat(
        &coordinator,
        &temp_dir.path().join("worker-1"),
        Duration::from_millis(25),
    )
    .await
    .unwrap();

    let client = CoordinatorClient::connect(coordinator.uri.clone(), ClientIdentity::new_client(3))
        .await
        .unwrap();

    let spy = SpyReadLayer::default();
    let op = Operator::new(
        QuarkBuilder::default()
            .coordinator_url(&coordinator.uri)
            .root("/fallback")
            .block_size(8)
            .replication_factor(2)
            .coordinator_client(client.clone()),
    )
    .unwrap()
    .layer(spy.clone())
    .layer(LocalBlockLayer::new(
        worker0.operator.clone(),
        client.clone(),
        worker0.id,
    ));

    let content = b"01234567abcdefghIJKLMNOP";
    op.write("replicated.bin", content.to_vec()).await.unwrap();
    let blocks =
        wait_for_finalized_blocks(&client, "/fallback/replicated.bin", content.len() as u64).await;
    assert_eq!(blocks.blocks.len(), 3);

    let b0 = blocks.blocks[0].block_id.unwrap().to_uuid().to_string();
    let b1 = blocks.blocks[1].block_id.unwrap().to_uuid().to_string();

    // Corrupt worker0's local copies: delete block 0 and truncate block 1 to 3 bytes.
    // Block 2 remains intact on worker0.
    std::fs::remove_file(worker0.storage_dir.join(&b0)).unwrap();
    let b1_path = worker0.storage_dir.join(&b1);
    let b1_file = std::fs::OpenOptions::new()
        .write(true)
        .open(&b1_path)
        .unwrap();
    b1_file.set_len(3).unwrap();
    drop(b1_file);

    spy.take_reads();

    // Streaming read falls back for block 0 and the truncated tail of block 1,
    // while still serving block 2 directly from worker0's local disk.
    let (result, stats) = quark_opendal::metrics::measure_reads(op.read("replicated.bin")).await;
    assert_eq!(result.unwrap().to_vec(), content);
    assert_eq!(stats.remote_bytes, 13);
    assert_eq!(stats.local_bytes, content.len() as u64 - 13);
    let stream_fallbacks = spy.take_reads();
    assert_eq!(
        stream_fallbacks,
        vec![BytesRange::new(0, Some(8)), BytesRange::new(11, Some(5)),]
    );

    // Bounded fetch (oio::Read::read) discards the short local read for block 1
    // and falls back for the whole block 0 and block 1, never hitting remote for block 2.
    let reader = op.reader("replicated.bin").await.unwrap();
    let full_range = 0..content.len() as u64;
    let (result, stats) =
        quark_opendal::metrics::measure_reads(reader.fetch(vec![full_range])).await;
    let fetched = result.unwrap();
    assert_eq!(stats.remote_bytes, 16);
    assert_eq!(stats.local_bytes, content.len() as u64 - 16);
    assert_eq!(fetched[0].to_vec(), content);
    let fetch_fallbacks = spy.take_reads();
    assert_eq!(
        fetch_fallbacks,
        vec![BytesRange::new(0, Some(8)), BytesRange::new(8, Some(8)),]
    );
}

#[tokio::test]
async fn handles_provisional_zero_size_blocks_and_empty_files() {
    init_tracing();

    let temp_dir = TempDir::new().unwrap();
    let coordinator = spawn_coordinator(test_coordinator_config(temp_dir.path(), 1))
        .await
        .unwrap();
    // Spawn worker WITHOUT a heartbeater so uploaded blocks stay at provisional size == 0
    // until we explicitly send a Heartbeat finalization update.
    let worker = spawn_worker(&coordinator, &temp_dir.path().join("worker-0"))
        .await
        .unwrap();

    let client = CoordinatorClient::connect(coordinator.uri.clone(), ClientIdentity::new_client(4))
        .await
        .unwrap();

    let spy = SpyReadLayer::default();
    let op = Operator::new(
        QuarkBuilder::default()
            .coordinator_url(&coordinator.uri)
            .root("/edge")
            .block_size(8)
            .coordinator_client(client.clone()),
    )
    .unwrap()
    .layer(spy.clone())
    .layer(LocalBlockLayer::new(
        worker.operator.clone(),
        client.clone(),
        worker.id,
    ));

    // Part A: Empty file semantics.
    op.write("empty.txt", Vec::<u8>::new()).await.unwrap();
    spy.take_reads();

    assert!(op.read("empty.txt").await.unwrap().is_empty());
    let empty_reader = op.reader("empty.txt").await.unwrap();
    assert!(empty_reader.read(0..).await.unwrap().is_empty());
    assert!(
        empty_reader
            .read(BytesRange::suffix(4))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(empty_reader.read(0..0).await.unwrap().is_empty());
    assert_eq!(
        empty_reader.read(0..1).await.unwrap_err().kind(),
        ErrorKind::RangeNotSatisfied
    );
    assert!(
        spy.take_reads().is_empty(),
        "empty file should be served from cached empty block map with 0 remote reads"
    );

    // Part B: Provisional zero-size blocks before worker heartbeat.
    let content = b"provisional-block-data!!";
    op.write("fresh.bin", content.to_vec()).await.unwrap();
    let provisional = client
        .clone()
        .get_file_blocks("/edge/fresh.bin")
        .await
        .unwrap();
    assert!(!provisional.blocks.is_empty());
    assert!(
        provisional.blocks.iter().all(|b| b.size == 0),
        "blocks should still have provisional size 0 before heartbeat"
    );

    spy.take_reads();

    // Reading while provisional must succeed by delegating to inner (and MUST NOT cache size 0).
    assert_eq!(op.read("fresh.bin").await.unwrap().to_vec(), content);
    assert!(
        !spy.take_reads().is_empty(),
        "provisional file read should delegate to inner service"
    );

    // Now report finalized block sizes via a single worker heartbeat.
    let updates: Vec<BlockStatusUpdate> = provisional
        .blocks
        .iter()
        .map(|b| {
            let block_id = b.block_id.unwrap();
            let path = worker.storage_dir.join(block_id.to_uuid().to_string());
            let size = std::fs::metadata(&path).unwrap().len();
            BlockStatusUpdate {
                block_id: Some(block_id),
                status: block_status_update::Status::Finalized as i32,
                size,
            }
        })
        .collect();

    let mut hb_client = CoordinatorServiceClient::connect(coordinator.uri.clone())
        .await
        .unwrap();
    let mut req = tonic::Request::new(HeartbeatRequest {
        incremental_updates: updates,
    });
    req.metadata_mut()
        .insert("x-worker-id", MetadataValue::from(worker.id));
    req.metadata_mut().insert(
        "x-worker-name",
        MetadataValue::try_from(&worker.name).unwrap(),
    );
    hb_client.heartbeat(req).await.unwrap();

    // Because provisional metadata was NOT cached, the next read fetches finalized sizes
    // and serves entirely from local_fs with 0 remote reads.
    assert_eq!(op.read("fresh.bin").await.unwrap().to_vec(), content);
    assert!(
        spy.take_reads().is_empty(),
        "once finalized, reads should hit local_fs without remote calls"
    );
}

#[tokio::test]
async fn invalidates_cache_on_overwrite_delete_and_rename() {
    init_tracing();

    let temp_dir = TempDir::new().unwrap();
    let coordinator = spawn_coordinator(test_coordinator_config(temp_dir.path(), 1))
        .await
        .unwrap();
    let worker = spawn_worker_with_heartbeat(
        &coordinator,
        &temp_dir.path().join("worker-0"),
        Duration::from_millis(25),
    )
    .await
    .unwrap();

    let client = CoordinatorClient::connect(coordinator.uri.clone(), ClientIdentity::new_client(5))
        .await
        .unwrap();

    let spy = SpyReadLayer::default();
    // Deliberately keep LocalBlockLayer's own standalone BlockMapCache (not shared with QuarkBuilder)
    // to prove LocalBlockService itself invalidates its cache on write/rename/delete.
    let op = Operator::new(
        QuarkBuilder::default()
            .coordinator_url(&coordinator.uri)
            .root("/mut")
            .block_size(8)
            .coordinator_client(client.clone()),
    )
    .unwrap()
    .layer(spy.clone())
    .layer(LocalBlockLayer::new(
        worker.operator.clone(),
        client.clone(),
        worker.id,
    ));

    // Initial write + cached local read.
    let v1 = b"aaaaaaaaBBBBBBBB";
    op.write("file.txt", v1.to_vec()).await.unwrap();
    wait_for_finalized_blocks(&client, "/mut/file.txt", v1.len() as u64).await;
    spy.take_reads();
    assert_eq!(op.read("file.txt").await.unwrap().to_vec(), v1);
    assert!(spy.take_reads().is_empty());

    // Overwrite invalidates cache immediately.
    let v2 = b"XXXXXXXXXXXXXXXXYYYYYYYY";
    op.write("file.txt", v2.to_vec()).await.unwrap();
    assert_eq!(op.read("file.txt").await.unwrap().to_vec(), v2);
    wait_for_finalized_blocks(&client, "/mut/file.txt", v2.len() as u64).await;
    spy.take_reads();
    assert_eq!(op.read("file.txt").await.unwrap().to_vec(), v2);
    assert!(spy.take_reads().is_empty());

    // Rename invalidates source and destination caches (including overwriting a cached destination).
    let dst_old = b"old-dest-content";
    op.write("dst.txt", dst_old.to_vec()).await.unwrap();
    wait_for_finalized_blocks(&client, "/mut/dst.txt", dst_old.len() as u64).await;
    assert_eq!(op.read("dst.txt").await.unwrap().to_vec(), dst_old);

    op.rename("file.txt", "dst.txt").await.unwrap();
    assert_eq!(
        op.read("file.txt").await.unwrap_err().kind(),
        ErrorKind::NotFound
    );
    spy.take_reads();
    assert_eq!(op.read("dst.txt").await.unwrap().to_vec(), v2);
    assert!(spy.take_reads().is_empty());

    // Single delete invalidates cache.
    op.delete("dst.txt").await.unwrap();
    assert_eq!(
        op.read("dst.txt").await.unwrap_err().kind(),
        ErrorKind::NotFound
    );

    // Recursive delete invalidates cached descendants under directory prefix.
    let leaf = b"nested-leaf-data";
    op.write("tree/sub/leaf.txt", leaf.to_vec()).await.unwrap();
    wait_for_finalized_blocks(&client, "/mut/tree/sub/leaf.txt", leaf.len() as u64).await;
    spy.take_reads();
    assert_eq!(op.read("tree/sub/leaf.txt").await.unwrap().to_vec(), leaf);
    assert!(spy.take_reads().is_empty());

    op.delete_with("tree/").recursive(true).await.unwrap();
    assert_eq!(
        op.read("tree/sub/leaf.txt").await.unwrap_err().kind(),
        ErrorKind::NotFound
    );
}

#[tokio::test]
async fn noop_when_layered_on_non_quark_service() {
    init_tracing();

    let local_mem = Operator::new(Memory::default()).unwrap();
    let endpoint = tonic::transport::Endpoint::from_static("http://[::1]:1");
    let lazy_client =
        CoordinatorClient::from_channel(endpoint.connect_lazy(), ClientIdentity::new_client(6));

    let op = Operator::new(Memory::default())
        .unwrap()
        .layer(LocalBlockLayer::new(local_mem, lazy_client, 42));

    let payload = b"in-memory passthrough data";
    op.write("hello.txt", payload.to_vec()).await.unwrap();
    assert_eq!(op.read("hello.txt").await.unwrap().to_vec(), payload);

    let reader = op.reader("hello.txt").await.unwrap();
    assert_eq!(reader.read(3..9).await.unwrap().to_vec(), &payload[3..9]);
    let fetched = reader.fetch(vec![0..2, 10..15]).await.unwrap();
    assert_eq!(fetched[0].to_vec(), &payload[0..2]);
    assert_eq!(fetched[1].to_vec(), &payload[10..15]);
}
