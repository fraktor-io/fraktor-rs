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

Multithreaded cross-runtime wall-clock comparisons live separately in [`benchmarks/actor-compare`](../actor-compare/README.md). A scheduled `ubuntu-latest` workflow ([`.github/workflows/bench-actor-compare.yml`](../../.github/workflows/bench-actor-compare.yml)) checks that suite with `--test` and `cargo deny` and measures it for reference, without running external runtimes in CodSpeed simulation mode. The baseline wall-clock numbers are measured on dedicated hardware.

## Measured Cases

| Case | One Iteration |
| --- | --- |
| `classic_actor/tell_100` | 100 `tell`s to one classic actor, then the calling thread drives the system until idle; checks the sum the actor received. |
| `classic_actor/ask_round_trip` | One classic `ask` to an echo actor, driven until idle; checks the reply. |
| `classic_actor/spawn_stop` | Spawns and stops 32 classic actors in one batch, driven until idle; checks both `pre_start` and `post_stop` counts. |
| `classic_actor/ping_pong` | Runs 50 ping-pong round trips between two classic actors, driven until idle; checks completion of all rounds. |
| `classic_actor/ping_pong_on_executor` | Runs the same 50 round trips between two actors whose dispatcher has an executor. The calling thread runs the executor's tasks; checks completion of all rounds. |
| `classic_actor/router_round_robin_100` | Routes 100 messages across 4 routees with `Router` and `RoundRobinRoutingLogic`, driven until idle; checks per-routee delivery and total sum. |
| `typed_actor/tell_100` | 100 `tell`s to a typed guardian, driven until idle; checks the sum the guardian received. |
| `typed_actor/ask_10` | 10 sequential `ActorContext::ask` round trips between two typed actors, driven until idle; checks that all 10 answers arrived. |
| `typed_actor/spawn_stop` | Spawns and stops 32 typed child actors from a guardian in one batch, driven until idle; checks both startup and `Signal::PostStop` counts. |
| `typed_actor/ping_pong` | Runs 50 ping-pong round trips between two typed actors, driven until idle; checks completion of all rounds. |
| `serialization_addressing/actor_path_parse_format` | Parses a remote `ActorPath` string with a UID and formats it back with `to_serialization_format`; checks the leaf name and formatted string. |
| `serialization_addressing/byte_string_chunks` | Concatenates 4 shared 64-byte `ByteString` chunks, splits across a chunk boundary, slices, concatenates, and compacts; checks the final length and boundary bytes. |
| `serialization_addressing/serialization_encode_decode` | Resolves the built-in `ByteString` serializer through `SerializationExtension`, computes its manifest with `Serializers::manifest_for`, encodes 128 bytes, and decodes them back; checks payload equality. |
| `stream_pipeline/map_map_fold_1000` | Materializes a fused `GraphDsl` graph (range source, two `MapStage`s, fold sink) and runs its `GraphInterpreter` over 1,000 elements to completion; checks the folded sum. |
| `stream_pipeline/broadcast_merge_1000` | Materializes a fused `Broadcast` and `Merge` diamond graph over 1,000 elements with two `MapStage` branches and runs its `GraphInterpreter` to completion; checks the merged sum. |
| `stream_pipeline/balance_merge_1000` | Materializes a fused `Balance` and `Merge` diamond graph over 1,000 elements with two `MapStage` branches and runs its `GraphInterpreter` to completion; checks the merged sum. |
| `stream_pipeline/length_field_framing_256` | Materializes a fused `SimpleFramingProtocolEncoderStage` and `LengthFieldFramingStage` pipeline over 256 64-byte `ByteString` messages and runs its `GraphInterpreter` to completion; checks the frame count and total byte length. |
| `remote_codec/tcp_framing_decode_32` | Cuts 32 frames of 64 bytes from one connection's bytes with `TcpFramingDecoder`; checks the frame count and payload size. |
| `remote_codec/envelope_encode_decode` | Encodes an `EnvelopeHeader` and a 64-byte payload into a reused buffer and decodes it with `EnvelopeDecoder`; checks the header and payload. |
| `config/parse_resolve` | Parses a fixed `reference.conf` and `application.conf` text, layers the second over the first, and resolves the result with its substitutions, concatenations, merge stacks, self-references, and `+=` appends; checks the resolved strings, numbers, and list. |

The actor benchmarks use the default actor system, which delivers messages only when the calling thread drives it with `run_until_idle`. Every case therefore runs on one thread with no thread pool in the measured path, which keeps the results repeatable. `classic_actor/ping_pong_on_executor` puts its two actors on a dispatcher with an executor and runs the executor's tasks on the calling thread too, so its messages take the path they take on a thread pool, without a second thread. One case is an exception. Each `typed_actor/ask_10` round trip schedules an ask timeout on the system scheduler and cancels it when the answer arrives, and the scheduler wheel advances by the wall clock, so that case can do slightly more work on a slower run. System startup and graph construction sit outside the timed region. Graph materialization is inside it.

Every case asserts its result inside the timed loop, so a broken delivery path fails the run instead of reporting a faster time.

## Benchmark Addition Policy

Add a representative deterministic single-threaded benchmark under `benchmarks/codspeed` whenever you introduce or optimize a per-message, per-element, per-frame, or per-config-load hot path. This rule also applies to upcoming M10 Persistence and M11 Config modules. Keep each new case isolated inside `benchmarks/codspeed`, avoid thread pools inside the timed loop, and assert exact output or counts on every iteration.

## Dependencies

`codspeed-criterion-compat` is licensed `MIT OR Apache-2.0`. Check `benchmarks/codspeed/Cargo.lock` against the repository license policy with:

```sh
heavy-queue run -- cargo deny --config deny.toml --workspace --locked --manifest-path benchmarks/codspeed/Cargo.toml check licenses bans sources
```
