## Plan: Implement File Upload Flow

Implement the HDFS-style file upload flow: Client → Coordinator (CreateFile, AllocateBlocks) → Workers (pipeline write) → Coordinator (CompleteFile). This requires adding lease management, block allocation logic, pipeline replication, and CLI integration.

### Steps

1. **Add lease management in coordinator** — Create a new `storage/leases.rs` module with `LeaseManager` that tracks write leases per file (using `INodeId` → lease info map with expiry). Integrate into `CoordinatorState`.

2. **Extend `AllocateBlocks` RPC** — Update `coordinator.proto` to include `file_id`, `count`, and return `block_id` + `worker_addresses[]` (primary + replicas). Implement allocation logic in `blocks::Manager` using worker registry to select targets based on `WorkerStatus::Live`.

3. **Add `CompleteFile` / `AbandonFile` RPCs** — Add to `coordinator.proto` for releasing leases and persisting block→file mapping. Update `FsManager` and WAL to persist `AppendBlocks` operation.

4. **Implement pipeline replication in worker** — Extend `worker.proto` `UploadBlock` metadata to include `downstream_workers[]`. Modify `WorkerService::upload_block` to forward chunks to next worker in chain while writing locally.

5. **Implement CLI `put` command** — In `upload.rs`: call `CreateFile`, loop reading local file chunks → `AllocateBlocks` → stream to primary worker with checksum, then call `CompleteFile`.

6. **Add block reports to heartbeat** — Extend `HeartbeatRequest` with `full_block_report` / `incremental_block_report` fields. Update `Registry::handle_heartbeat` to populate `WorkerInfo.blocks` and update `blocks::Manager` locations.

### Further Considerations

1. **Block size configuration?** Fixed 64MB default, or configurable via `CreateFileRequest`? Recommend configurable with default.
2. **Replication factor** — Currently `default_replication_factor` exists in config but `AllocateBlocks` needs to use it. Should it be per-file or system-wide?
3. **Lease timeout handling** — Background task to expire leases and clean up incomplete files, or rely on client retry?

# Plan: Integrating LeaseManager into File Upload Flow
The `LeaseManager` provides `RwLock`-style concurrency control for files (by `INodeId`). 
Here's how it integrates with the upload flow to ensure exclusive write access and allow concurrent reads.

## Integration Points
1. **Add `LeaseManager` to `CoordinatorState`** — Add a `leases: Arc<LeaseManager>` field to `CoordinatorState` so it's available throughout the coordinator service.
2. **Acquire a write lease in `CreateFile` RPC** — In `coordinator.rs::create_file`, after creating the file, call `leases.acquire_write(inode_id, client_id)` to grant exclusive write access. This prevents concurrent writes to the same file.
3. **Validate lease in `AllocateBlocks` RPC** — Before allocating blocks, verify the caller holds the write lease for the file via `leases.get_lease(&inode_id)`. Reject allocation if the lease is missing or owned by another client. 
4. **Release lease in `CompleteFile`/`AbandonFile` RPCs (to be added)** — When file upload completes or is abandoned, call `leases.release_write(&inode_id, client_id)` to free the file for reads or subsequent writes.
5. **Acquire read lease for file downloads** — In future `OpenFile`/`GetBlockLocations` RPCs, call `leases.acquire_read(inode_id, client_id)` to allow concurrent readers while blocking new writers.
6. **Background lease expiry** — Spawn a task (similar to `Registry::start_background_thread`) that periodically calls `leases.purge_expired()` to clean up stale leases from crashed clients.


## Proto Changes Required
- Extend `AllocateBlocksRequest` with `file_id` to validate lease ownership
- Add `CompleteFileRequest`/`AbandonFileRequest` messages to release leases
- Optionally add `client_id` field to requests (or use WorkerId from request metadata)

## Further Considerations
1. **Client vs Worker identity?** Currently, `LeaseManager` uses `WorkerId` — should leases be per-client instead? Recommend using a `ClientId` type for upload leases since clients (CLI) initiate uploads, not workers.
2. **Lease renewal** — Should `AllocateBlocks` calls automatically extend the lease? Recommend yes, to prevent expiry during long uploads.
3. **Error propagation** — Map `LeaseError` variants to gRPC `Status` codes (e.g., `ReadLocked`/`WriteLocked` → `FAILED_PRECONDITION`).