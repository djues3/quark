
# Quark

Quark is a distributed data storage and analysis system.

## Examples

See [quark-examples](quark-examples/README.md) for the NYC taxi CSV example,
which uploads a local dataset, runs analysis on separate server processes, and
removes the temporary cluster storage at shutdown.

## Analysis diagnostics

Coordinator and worker analysis logs include job/task IDs, stage IDs, worker
assignments, task outcomes, and phase timings. `info` reports phase summaries;
`debug` adds per-task placement, per-artifact transfers, compute-permit wait,
and blocking compute time. To focus on analysis when starting server binaries:

```sh
export RUST_LOG='warn,quark_coordinator::analysis=debug,quark_worker::worker::analysis=debug'
```

Launchers may override `RUST_LOG` or redirect child output to log files.
Timings are in milliseconds. Worker task time includes input, compute waits,
and uploads; coordinator dispatch time additionally includes command delivery
and result reporting. Job time starts at submission. A coordinator `analysis job`
span stays open through terminal completion, independently of the short
submission RPC. Each task command carries W3C trace context, so worker
task/input/compute/upload spans join the job trace even though the execution
stream is shared across jobs. Finished job history retains IDs and context
strings, not live span handles.

## License

Licensed under either of

* Apache License, Version 2.0
   ([LICENSE-APACHE](LICENSE-APACHE) or <http://www.apache.org/licenses/LICENSE-2.0>)
* MIT license
   ([LICENSE-MIT](LICENSE-MIT) or <http://opensource.org/licenses/MIT>)

at your option.
