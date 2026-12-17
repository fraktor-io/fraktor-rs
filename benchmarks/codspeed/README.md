# CodSpeed Hot-Path Benchmarks

English | [日本語](README.ja.md)

Benchmarks of the `fraktor-rs` hot paths, written against [`codspeed-criterion-compat`](https://crates.io/crates/codspeed-criterion-compat) so that [CodSpeed](https://codspeed.io/) can track them. `benchmarks/codspeed` is its own Cargo workspace with its own `Cargo.lock`. The library crates under `crates/` and the root workspace take no dependency from it.

## Running

Ensure `heavy-queue` is on `PATH` and run from the repository root:

```sh
heavy-queue run -- cargo bench --manifest-path benchmarks/codspeed/Cargo.toml --locked -- --test
heavy-queue run --exclusive -- cargo bench --manifest-path benchmarks/codspeed/Cargo.toml --locked
```

`--test` runs each case once and checks its result. Without `--test`, the compatibility layer measures wall time like Criterion does. Under the CodSpeed runner (`cargo codspeed build` and `cargo codspeed run`), the same benchmarks are measured in CodSpeed's CPU simulation instead.

## Continuous Integration

[`.github/workflows/codspeed.yml`](../../.github/workflows/codspeed.yml) runs these benchmarks in CodSpeed's CPU simulation on every push to `main`, on same-repo pull requests to `main` that change `crates/**`, `benchmarks/codspeed/**`, `Cargo.toml`, `rust-toolchain.toml`, or the workflow itself, and on `workflow_dispatch`. CodSpeed compares each pull request with the `main` baseline and posts a report on it. Results are at [app.codspeed.io/fraktor-io/fraktor-rs](https://app.codspeed.io/fraktor-io/fraktor-rs).

The workflow runs the same commands as this local run, from `benchmarks/codspeed`:

```sh
cargo install cargo-codspeed --version 6.1.0 --locked
cargo codspeed build --measurement-mode simulation --locked
codspeed run --mode simulation -- cargo codspeed run
```

Keep the `cargo-codspeed` version equal to the `codspeed-criterion-compat` version in `Cargo.lock`. The [`codspeed` CLI](https://codspeed.io/docs/cli) uploads the results; without it, `cargo codspeed run` only runs the benchmarks.

Multithreaded cross-runtime wall-clock comparisons live separately in [`benchmarks/actor-compare`](../actor-compare/README.md). A scheduled `ubuntu-latest` workflow ([`.github/workflows/bench-actor-compare.yml`](../../.github/workflows/bench-actor-compare.yml)) checks that suite with `--test` and `cargo deny` without running external runtimes in CodSpeed simulation mode, and wall-clock numbers are measured periodically on dedicated hardware.

## Measured Cases

| Case | One Iteration |
| --- | --- |
| `classic_actor/tell_100` | 100 `tell`s to one classic actor, then the calling thread drives the system until idle; checks the sum the actor received. |
| `classic_actor/ask_round_trip` | One classic `ask` to an echo actor, driven until idle; checks the reply. |
| `typed_actor/tell_100` | 100 `tell`s to a typed guardian, driven until idle; checks the sum the guardian received. |
| `typed_actor/ask_10` | 10 sequential `ActorContext::ask` round trips between two typed actors, driven until idle; checks that all 10 answers arrived. |
| `stream_pipeline/map_map_fold_1000` | Materializes a fused `GraphDsl` graph (range source, two `MapStage`s, fold sink) and runs its `GraphInterpreter` over 1,000 elements to completion; checks the folded sum. |
| `remote_codec/tcp_framing_decode_32` | Cuts 32 frames of 64 bytes from one connection's bytes with `TcpFramingDecoder`; checks the frame count and payload size. |
| `remote_codec/envelope_encode_decode` | Encodes an `EnvelopeHeader` and a 64-byte payload into a reused buffer and decodes it with `EnvelopeDecoder`; checks the header and payload. |

The actor benchmarks use the default actor system, which delivers messages only when the calling thread drives it with `run_until_idle`. Every case therefore runs on one thread with no thread pool in the measured path, which keeps the results repeatable. One case is an exception. Each `typed_actor/ask_10` round trip schedules an ask timeout on the system scheduler and cancels it when the answer arrives, and the scheduler wheel advances by the wall clock, so that case can do slightly more work on a slower run. System startup and graph construction sit outside the timed region. Graph materialization is inside it.

Every case asserts its result inside the timed loop, so a broken delivery path fails the run instead of reporting a faster time.

## Dependencies

`codspeed-criterion-compat` is licensed `MIT OR Apache-2.0`. Check `benchmarks/codspeed/Cargo.lock` against the repository license policy with:

```sh
heavy-queue run -- cargo deny --config deny.toml --workspace --locked --manifest-path benchmarks/codspeed/Cargo.toml check licenses bans sources
```
