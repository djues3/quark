# Pipeline benchmark

Run the Criterion benchmark (Cargo uses the optimized bench profile):

```sh
cargo bench --locked -p quark-compute-v2 --bench pipeline
```

Run just one case:

```sh
cargo bench --locked -p quark-compute-v2 --bench pipeline -- '1000000_rows/2048_batch'
```

Smoke-test all cases without collecting timing samples:

```sh
cargo bench --locked -p quark-compute-v2 --bench pipeline -- --test
```

## Workload and timing

The benchmark executes this in-memory pipeline:

```text
Text source
  → Project: preserve the text and cast it to Int64
  → Filter: value >= 500
  → Project: value * 10 and the original text
  → Limit: nonbinding, so the complete input is processed
```

Inputs contain 100,000 or 1,000,000 LF-delimited rows, repeating the values
0 through 999. Exactly half survive the filter. Each input runs with source
batch sizes of 256, 2,048, and 8,192 rows. The output row count is checked once
per case before measurement.

Each timed iteration opens a fresh execution iterator and drains it completely.
Timing includes text decoding, Arrow allocations, expression evaluation,
filtering, iteration, and output-batch destruction. Batches pass through
`std::hint::black_box` and are dropped as they arrive, keeping output memory
bounded by batch size.

Input generation, framing, and plan construction happen outside the timed loop.
This measures warm, in-memory compute execution; disk/network I/O and output
serialization are not part of the measurement.

Criterion reports elapsed time **per complete pipeline execution** and throughput
in **input rows per second** (`elem/s`). With the default Cargo target directory,
HTML reports are under `target/criterion/report/index.html`.

## Comparing CPU targets

The bench profile enables optimization but does not enable native CPU targeting.
Without additional configuration, Rust uses the target's default CPU baseline.
The Rust equivalent of `-march=native` is `-C target-cpu=native`.

Set `RUSTFLAGS` so the choice applies to Rust dependencies, including Arrow,
as well as the benchmark itself. Cargo rebuilds affected artifacts when these
flags change; compilation is outside Criterion's measurements.

Compare the million-row, 2,048-row-batch case by saving a v3 baseline, then
measuring v4 and native against it:

```sh
RUSTFLAGS='-C target-cpu=x86-64-v3' \
  cargo bench --locked -p quark-compute-v2 --bench pipeline -- \
  '1000000_rows/2048_batch' --save-baseline x86-64-v3

RUSTFLAGS='-C target-cpu=x86-64-v4' \
  cargo bench --locked -p quark-compute-v2 --bench pipeline -- \
  '1000000_rows/2048_batch' --baseline x86-64-v3

RUSTFLAGS='-C target-cpu=native' \
  cargo bench --locked -p quark-compute-v2 --bench pipeline -- \
  '1000000_rows/2048_batch' --baseline x86-64-v3
```

Remove the case filter from all three commands to compare the complete matrix.
Keep the same Cargo target directory across runs so Criterion can find the
saved baseline. `--baseline` preserves the named v3 baseline; each comparison
updates the current results/report. Run the commands sequentially on the same
machine, without concurrent builds or benchmarks, and repeat close results.

- **x86-64-v3:** enables AVX2, FMA, BMI, and the other v3 baseline features.
- **x86-64-v4:** adds AVX-512F/BW/CD/DQ/VL to the v3 baseline.
- **native:** enables the CPU features exposed by the current machine and uses
  its CPU-specific tuning, rather than a generic x86-64 feature level.

The machine running a binary must support its selected feature level. Inspect
the server's exposed features with `lscpu`; inspect Rust's compile-time feature
set with, for example, `rustc --print cfg -C target-cpu=x86-64-v4`.

These are **compiler-target comparisons**, not a guarantee that each kernel
uses 256-bit versus 512-bit vectors. LLVM chooses which instructions to emit,
and libraries with runtime dispatch may select SIMD implementations independently
of the baseline. The text decoding and allocation work also contributes to the
end-to-end time. Confirming actual AVX-512 use requires inspecting generated
code or profiling individual kernels.
