# AGENTS.md

Quark: distributed data storage + analysis system (Rust workspace, edition 2024). gRPC (tonic + prost) between coordinator, workers, and clients.

## Build prerequisites

- `protoc` (protobuf-compiler) MUST be on PATH. `quark-core/build.rs` compiles `src/proto/coordinator.proto` and `worker.proto` at build time (worker.proto imports coordinator.proto). Builds fail without it. Generated code is `quark_core::proto::{coordinator, worker}` via `tonic::include_proto!`; a flat `pub use coordinator::*; pub use worker::*;` re-export lives in `quark-core/src/lib.rs`.

## Verify (mirrors `.forgejo/workflows/check.yml` — the active CI; `.gitlab-ci.yml` is a stale migration artifact)

```sh
cargo fmt --check
cargo clippy --all-features --all-targets -- -D warnings
cargo nextest run --locked --all-targets
cargo test --locked --doc
```

Due to some weirdness between rustc and btrfs, use `cargo nextest r --build-jobs 8` (or 6) when running tests. (same for `cargo test`). 

Tests run under `cargo nextest run`; nextest does not support doctests, so the doc-test pass stays on `cargo test`. `Cargo.lock` is committed and CI builds `--locked`.

## Crate map

- `quark-core` — proto (build.rs codegen), network helpers, tracing/opentelemetry init.
- `quark-plan` — logical/physical plans, exprs, schema, validation, rkyv codec (shuffle artifacts).
- `quark-compute` — stream-based expression/analysis execution over rows.
- `quark-coordinator` — metadata server: `storage/` (WAL, inodes, write leases, block registry), `cluster/` (health + replication monitors), `analysis/` (planner → scheduler → validation/summary dispatches tasks to workers).
- `quark-worker` — block storage (opendal fs) + heartbeater + `AnalysisDaemon` executing scan/shuffle tasks.
- `quark-client` — high-level client (`BlockWriter`/`BlockReader`, `QuarkContext`); used by the CLI *and* by workers during shuffle.
- `quark-cli` — user CLI (`fs`, `get`, `put`).
- `quark-test-support` — `publish = false`, only ever a `dev-dependency` (or used by `quark-examples`). In-process cluster harness (`Cluster::boot`, `spawn_coordinator`, `spawn_worker*`) + analysis polling helpers; hosts the workspace's e2e tests under `quark-test-support/tests/`.
- `quark-examples` — runnable examples over the in-process harness (`examples/analysis_pipeline.rs`).

Config is figment-layered: defaults `< coordinator.toml|worker.toml` `< env`QUARK_COORD_*`/`QUARK_WORKER_*` `<` CLI flags. Coordinator default is `[::1]:50000` — IPv6 loopback; clients and workers address it as `http://[::1]:50000`.

## Dev loop

- Launch a local cluster: `cargo run -p quark-cli --bin cluster -- --workers 4 [--release]`. Prebuilds `quark-coordinator` + `quark-worker`, wipes `/tmp/quark`, multiplexes colored logs (sets `RUST_LOG` itself).
- e2e tests (`quark-test-support/tests/*_e2e.rs`, `quark-worker/tests/upload_file.rs`) run real in-process tonic servers on free ports plus temp dirs/WAL — no external services, IPv6 `[::1]` bindings. Single test: `cargo nextest run -p quark-test-support --test upload_e2e`. They use `quark_test_support::init_tracing` (never `.init()` in tests).
- Cowboy conventions worth keeping: `rustfmt` default config (no rustfmt.toml), clippy pedantic is NOT enforced, but CI clippy is `-D warnings`.

## Gotchas

- `plans/` is gitignored but holds approved design docs (e.g. multi-block deferred-head scan plan referencing exact files/line numbers in `quark-coordinator/src/analysis/`). Read the current plan before touching the analysis pipeline.
- Analysis shuffle/tail artifacts live under `/_quark/analysis/{job}/...`; codec is rkyv (`quark-plan/src/codec.rs`).
- Server binaries log via `quark_core::tracing::init_tracing_subscriber`; the `quark_worker` default log name is rewritten to `quark-worker-{hostname}` in `quark-worker/src/main.rs`.

## Current project state

- The project is in a before-alpha state. There are no users. Do not worry about backwards compatibility.
