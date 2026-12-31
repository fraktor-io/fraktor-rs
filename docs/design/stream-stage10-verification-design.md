# Stream stage 10 verification design: I/O forward spec chain, clean-room Quint, port/adaptor/bundle boundaries, and Lean 4 handoff contract (#79)

English | [日本語](stream-stage10-verification-design.ja.md)

> **Issue numbers.** References written `legacy-N` are issue or pull request numbers from the tracker used before this repository was re-created on 2026-12-14. They do not resolve here and are kept only as labels.

- **Target issue**: #79 (parent: legacy-1842, `docs/design/stream-port-plan.md` stage 10)
- **Pinned upstream baseline**: Apache Pekko `v2.0.0` (commit `9fbd2283b1cf701c90a1223bf621942c191db61f`)
- **Scope**: Handoff contract from stage 10A (6-domain forward spec chain, 6 clean-room Quint specs, `quint-verify/io_*.json`, `mbt-replays/stream-io-*.json`) to stage 10B and beyond (creating `fraktor-stream-port`, `fraktor-stream-adaptor-std`, `fraktor-stream-adaptor-tokio`, and bundle `fraktor-stream`, plus implementation, Lean 4 proofs, MBT, and Pekko spec ports).
- **Out of Lean scope (strict Category 3)**: Stage 10A adds only specifications, design docs, Quint definitions, and registrations. It contains no production Rust code and no Lean 4 proofs. The decisions in §4 are extracted into `fraktor-stream-domain` and proved in Lean 4 starting in stage 10B.

---

## 1. 6-domain split and 27 specs (100% assigned)

| # | Domain (`specs/requirements/`) | `domain_code` | `.qnt` (`crates/stream/kernel/specs/`) | Replay registrations (`mbt-replays/`) | Specs | Static cases |
|---:|---|---|---|---|---:|---:|
| 1 | `stream_stage10_framing` | `SFR` | `io_framing.qnt` | `stream-io-framing.json`, `-negative.json` | 3 | 58 |
| 2 | `stream_stage10_compression` | `SCO` | `io_compression.qnt`, `io_inflate.qnt`, `io_zstd_decompression.qnt` | `stream-io-compression*.json`, `stream-io-inflate*.json`, `stream-io-zstd-decompression*.json` | 10 | 56 |
| 3 | `stream_stage10_file_io` | `SFI` | `io_file.qnt` | `stream-io-file.json`, `-negative.json` | 2 | 22 |
| 4 | `stream_stage10_stream_converters` | `SSC` | `input_stream_sink_contract.qnt`, `input_stream_source_contract.qnt`, `output_stream_sink_contract.qnt`, `output_stream_source_contract.qnt` | `stream-input-stream.json`, `stream-input-stream-sink.json`, `stream-input-stream-source.json`, `stream-output-stream-sink.json`, `stream-output-stream-source.json`, and their `-mutants.json` | 4 | 47 |
| 5 | `stream_stage10_tcp` | `STC` | `io_tcp.qnt` | `stream-io-tcp.json`, `-negative.json` | 1 | 26 |
| 6 | `stream_stage10_tls` | `STL` | `io_tls.qnt` | `stream-io-tls.json`, `-negative.json` | 7 | 80 |
| - | **Total** | - | **8** | **16** | **27** | **289** |

- Static case counts follow `requirements_trace.py snapshot`. All 289 cases are linked in `links.yaml` `source_cases` to scenarios and `GAP-*-001` (#79, unported), with zero gaps reported by `requirements_trace.py check --all`.
- The 2-case difference from the 291 cases in the issue body comes from `TcpSpec.scala:696` (`bind and unbind correctly`) and `TcpSpec.scala:892` (`show host and port in bind exception message`). Both use `" in EventFilter[...].intercept {`, which the snapshot regex does not capture. They will enter the ledger under legacy-1846 recounting and be ported in stage 10E.
- `DeflateAutoFlushSpec`, `GzipAutoFlushSpec`, and `ZstdAutoFlushSpec` have 0 direct cases in their own files because they inherit cases from the abstract class `CoderSpec` in another file; `stream_stage10_compression` owns those nodes.
- Domain names carry the `stream_stage10_` prefix to distinguish stage 10 scope (stages 4A to 6A have no prefix).
- External GAP dependencies outside stage 10: `GAP-STC-002` (all `TcpSpec` cases, actor-side `IO(Tcp)` #61) and `GAP-SFI-002` (dispatcher default and override, blocking-io dispatcher #17).
- Of the 80 static cases across the 7 TLS specs, 78 (all except 2 in `TlsEngineSelectionSpec`) are not excluded (per the 2026-12-09 owner approval handoff "remaining 83 TLS cases"; 83 and 85 follow `stream-port-plan.md` counting). `GAP-STL-002` links them to the pre-stage-10B implementation spike and primary measurements. The 2 cases in `TlsEngineSelectionSpec` have conditional exclusion approval, but because the ledger row lacks the approval record, they remain un-excluded and are linked to `GAP-STL-003` and the pure def `configuredEngineSource`.

---

## 2. Incorporating the 3 Rust-specific abnormal transition aspects (owner-approved 2026-12-10)

Each `.qnt` spec models all 3 aspects with transitions, invariants, and negative-control runs (`bug*Test`). Under reentrancy (3), `EARS-SFR-007` (`ByteStringParser` loop advances by tail recursion within one handler invocation, `ByteStringParser.scala:108-122`) and `EARS-SCO-002` (pull while awaiting emission only pulls upstream, `CompressionUtils.scala:50-56`) follow upstream's single-threaded non-nested handler guarantee (`GraphInterpreter`), made explicit as requirements because Rust callback reentrancy can break them. Neither requirement changes upstream behavior.

| `.qnt` | (1) `in-flight` / `deferred` between `pop` and completion | (2) Unexecuted `Drop` after enqueue (close / half-close / cancel) | (3) Callback reentrancy |
|---|---|---|---|
| `io_framing` | `beginEmit` -> `finishEmit`: never completes before `emitMultiple` finishes (`noCompletionWhileEmitting`) | `downstreamCancel`: discards queued frames without emitting (`cancelDropsQueuedFrames`) | `reentrantPull`: never nests pull during the parse loop (`noNestedParse`); bounds `parseNoProgress` (`parseLoopBounded`) |
| `io_compression` | `encUpstreamFinish` -> `encEmitFinal`: emits `finish` output before completing (`finalBlockBeforeCompletion`) | `encStop`, `encSetupFails`: closes native context and dictionary exactly once (`stopReleasesNativeContext`, `nativeContextClosedAtMostOnce`) | `encReentrantPull`: never calls compressor while awaiting emission of the final block (`noCompressAfterFinish`) |
| `io_file` | `srcBeginEmit` -> `srcFinishEmit`: sends all prefetched chunks before completing (`sourceCompletesAfterAllChunks`) | `sinkAbruptStop`: closes channel once and fails even when stopped with an unwritten element (`stoppedSinkClosedOnce`, `sinkSuccessOnlyWithoutPendingWrite`) | `srcReentrantPull`: never prefetches on a pull during `emitMultiple` (`readAheadBounded`) |
| `input_stream_sink_contract` | `readerReads`: tells the stage only of a chunk that is fully read (`tellsOnlyOfFinishedChunks`) | `streamStops`: wakes blocked readers with failure (`timesOutOnlyWithoutNews`). A blocked writer of `asOutputStream` is not woken, as in Pekko; see `output_stream_source_contract` | `stageHearsTheReader`: never asks for a chunk that has no slot, and never twice (`asksOnlyWithRoom`) |
| `io_tcp` | `pushBytes` -> `writeAck`: sends neither the next `Write` nor `close` before `WriteAck` (`singleWriteInFlight`, `closeOnlyAfterWritesDrained`) | `upstreamFinish` before connection sends nothing and closes only after connecting (`noCommandBeforeConnection`) | Sends buffered bytes as the next single `Write` inside `writeAck` (`singleWriteInFlight`) |
| `io_tls` | `userPush` -> `wrapAccepted`: encrypts accepted plaintext before closing outbound (`acceptedPlaintextDrainedBeforeClose`) | `completeStage`, `failTls`: returns transport buffers to the pool exactly once (`buffersReleasedOnce`) | `unwrapNeedsWrap`: bounds `unwrap` -> `wrap` reentrancy (`reentriesBounded`) |

---

## 3. Crate boundaries (`fraktor-stream-port`, adaptors, bundle): finalized as Option A

In the dependency table of `docs/design/stream-port-plan.md` §1.5, `fraktor-stream-adaptor-std` and `fraktor-stream-adaptor-tokio` can depend only on `fraktor-stream-port`, never on the kernel or stream DSL. Therefore I/O stage state machines (`GraphStage` logic) cannot live in an adaptor and must live in either the kernel or the `fraktor-stream` bundle. Section §1.4 of the same plan states that file, TCP, TLS, `InputStream` bridging, compression, and blocking conversions cannot be `no_std` (adaptor-std / adaptor-tokio). On 2026-12-10, the owner approved **Option A**, finalizing the boundary. Both compared options are recorded below.

| Option | Stage state machines | OS I/O | MBT replay | Alignment with plan §1 and tradeoffs |
|---|---|---|---|---|
| **Option A (adopted by owner approval 2026-12-10)**: kernel + sans-IO port | `fraktor-stream-kernel` (`no_std`, `alloc`), invoking I/O through port trait objects | `fraktor-stream-adaptor-std` and `-tokio` implement traits from `fraktor-stream-port` | Tests in `fraktor-stream-kernel` use fake ports to replay `.qnt` runs without OS I/O | Matches the §1.5 dependency table. Reinterprets §1.4 ("I/O cannot be `no_std`") as applying to the I/O implementation (adaptor) itself. Increases kernel size because I/O state machines live in kernel |
| Option B (rejected): bundle | Stages live in `fraktor-stream` (`std`) and call adaptor ports directly | Same as Option A | Replayed in `fraktor-stream` tests with fake ports | Literal reading of §1.4. `no_std` users cannot use I/O stages, and the bundle holds logic beyond user-facing assembly |

Under either option, **the blocking half never lives in the kernel**. Reader waiting in `asInputStream` (`poll` waits at `InputStreamSinkStage.scala:171,232`) and writer waiting in `asOutputStream` (`Semaphore.tryAcquire` at `OutputStreamSourceStage.scala:85`) block threads and therefore belong in `adaptor-std` using `std::sync` (never `parking_lot`). The kernel (Option A) or bundle (Option B) holds only stage-side decisions: queue insertion, pull eligibility (`hasRoom`), and permit counting.

The 12 stage 10A replay registrations use `package: fraktor-stream-kernel` to match Option A.

| Crate | Included under Option A | Excluded |
|---|---|---|
| `fraktor-stream-domain` | Pure decisions from §4 (`no_std`, zero dependencies) | State, I/O |
| `fraktor-stream-port` (new, `no_std`, zero dependencies) | `FileChannelPort` (open, positioned read/write, close), `BlockingByteSourcePort` / `BlockingByteSinkPort` (OS side of `InputStream`/`OutputStream` bridge), `TcpConnectionPort` (connect, acked write, `Close`/`ConfirmedClose`/`Abort`, receive events), `TlsEnginePort` (`SSLEngine`-shaped wrap/unwrap/handshake status/close_inbound/close_outbound), `CompressionCodecPort` (compress, flush, finish, close, inflate) | Implementations, `std` |
| `fraktor-stream-kernel` | Framing, JSON scanner, `ByteStringParser`, compression/decompression stages, `FileSource`/`FileSink` stages, stage side of `StreamConverters`, TCP connection stage, TLS phase machine; zero `#[cfg(feature = "std")]` | OS types, blocking waits |
| `fraktor-stream-adaptor-std` (new) | `std::fs` file port, `std::io::{Read, Write}` bridge and blocking waits, `std::net` TCP port (subject to spike), TLS engine port (subject to spike), compression codec port | Stage state machines |
| `fraktor-stream-adaptor-tokio` (new, feature `tokio`) | Tokio TCP port (subject to spike) | Same as above |
| `fraktor-stream` (bundle, new) | User-facing `FileIO`, `StreamConverters`, `Tcp`, `TLS`, `Compression` wiring adaptor ports into kernel stages, plus default blocking-io dispatcher | Re-exports (user-facing consolidation is a separate pre-release task) |

Items to spike and decide before stage 10B (Issue #79 acceptance criteria, not decided in stage 10A):

1. **Whether to implement TCP with `std` or `tokio`.** `TcpConnectionPort` carries only acked writes and close kinds, so either implementation fits behind the same port. The spike runs the 4 half-close cases in `TcpSpec` (lines 175, 209, 241, 277) on both backends to record primary behavioral differences.
2. **Which TLS implementation matches upstream observations.** `TlsEnginePort` uses the `SSLEngine` wrap/unwrap shape. `rustls::Connection` is sans-IO and expected to fit, but unmeasured. The spike checks whether truncation reporting (`TlsTransportOutputCancelSpec`, `TlsGraphStageIsolatedSpec`) and TLS 1.2 renegotiation (`NegotiateNewSession`) match upstream observations for owner review (`GAP-STL-002`).
3. **Compression implementation and external dependencies.** On 2026-12-11, the owner approved Option 3A: isolate codecs in dedicated crates rather than `fraktor-stream-adaptor-std`. Deflate and gzip use `fraktor-stream-adaptor-deflate` (`miniz_oxide`, pure Rust, `no_std`) plus custom gzip headers and CRC-32 in the kernel; zstd uses `fraktor-stream-adaptor-zstd` (`zstd` crate, `libzstd`, MIT/Apache-2.0). External dependencies of `fraktor-stream-kernel` and `fraktor-stream-adaptor-std` do not increase, and `parking_lot` is forbidden (enforced by `EXTERNAL_ALLOWED` in `scripts/check_crate_dependencies.py`).
4. **Blocking-io dispatcher (#17).** Default dispatchers for `FileIO` and `StreamConverters` are wired in the bundle after actor-side #17 lands (`GAP-SFI-002`).

---

## 4. Handoff targets for `fraktor-stream-domain` + Lean 4 (`sorry 0`, 7 modules, 24 theorems)

Every source is a `pure def` in a `.qnt` spec whose values are checked in Quint. Starting in stage 10B, each decision is extracted into `fraktor-stream-domain` and proved in Lean 4 in the same PR.

| Module | Source (`pure def` in `.qnt`) | Stage | Theorems | Main theorems |
|---|---|---|---:|---|
| `framing` | `io_framing`: `lengthFieldDecision`, `delimiterOverflow`, `outerByteClass` | 10B | 6 | Max-length overflow takes precedence over negative length; negative length ignored when `computeFrameSize` is set; rejection below minimum chunk length; necessary and sufficient acceptance condition; monotonicity of missing-delimiter overflow; 3-way closure of outer byte classification |
| `byte_string_parser` | `io_framing`: parse loop limit (`RECURSION_LIMIT`) | 10B | 1 | Consecutive no-progress steps reaching the limit always fail |
| `compression` | `io_compression`: `zstdSettingsValid`, `zstdDecompressionSettingsValid`, `dictionarySliceValid`, `dictionaryShape`, `compressedOutputPushes` | 10B-2 | See §6 | `level` and `windowLog` bounds, default `windowLog` 0, dictionary slice bounds and `(offset, length)` pairs, condition for pushing compressed output |
| `compression` | `io_inflate`: `gzipHeaderDecision`, `gzipFlagSet`, `gzipTrailerDecision`, `crc32Update` | 10B-2 | See §6 | Magic check before method, `FLG` bits, trailer CRC-32 and `ISIZE` (mod 2^32), chunk-split invariance of CRC-32 updates |
| `compression` | `io_zstd_decompression`: `zstdFinishDecision`, `zstdOutputPending` | 10B-2 | See §6 | Decision on upstream completion and pending output presence |
| `file_io` | `io_file`: `isEndOfFile`, `selectDispatcher` | 10B-1 | 2 | Short read or read <= 0 signals EOF; attribute override beats default |
| `converters` | `input_stream_sink_contract`: `hasRoom`, `readerMisreads` | 10B-1 | 3 | No pull when free slots <= 1; no pull while a pull is active; read argument bounds |
| `tcp` | `io_tcp`: `upstreamFinishCommand`, `downstreamCancelCommand` | 10E | 3 | `ConfirmedClose` only when half-close and read side is open; full-close cancel deferred while writing; half-close cancel sends `Close` only when upstream completed and no write is in flight |
| `tls` | `io_tls`: `shouldReportInboundTruncation`, `transportOutputCancellationReady`, `hasCompleteTlsRecord`, `configuredEngineSource` | 10F | 5 | Truncation reported only when established and not closed; cancellation readiness; header < 5 bytes incomplete; non-TLS lead byte treated as complete; non-blank property wins |

**Out of Lean scope (strict 4-category policy)** (covered by Quint, MBT, and tests):

- Category 1 (interior mutability, threads, concurrency): `LinkedBlockingDeque` in `InputStreamSinkStage`, `Semaphore` in `OutputStreamSourceStage`, and `AsyncCallback` delivery (covered by the contracts of the four converters and MBT). Lock-free decisions (`may_pull`, `is_valid`) stay in Lean scope under §4 `converters`.
- Category 2 (I/O, FFI, external environment): file channels, OS sockets, TLS engine crypto, and zstd native contexts behind ports (covered by `io_file`, `io_tcp`, `io_tls`, and `io_compression` state machines and MBT).
- Category 3: Stage 10A itself (specs, design docs, Quint definitions, and registrations only).

---

## 5. MBT replay structure

- Each `.qnt` has two replay registrations: positive (`stream-io-<x>.json`, `role: positive`) and negative control (`stream-io-<x>-negative.json`, `role: negative`). They use `layer: runtime`, `mode: quint-connect`, `job: check`, `step: cargo test` (because the CI `quint-connect MBT` step does not run `fraktor-stream-kernel` tests, these run under `cargo test` like stage 2B `stream-graph-interpreter.json`; stage 10B-1 aligned the 4 `io_framing` and `io_file` registrations to this form), `package` and `target_crate` set to `fraktor-stream-kernel` (Option A in §3), and test functions `io_<x>_runs_replay_on_interpreter` and `io_<x>_rejects_negative_controls` in `crates/stream/kernel/tests/io_<x>_mbt_test.rs`.
- Per Option A in §3, stage state machines live in the kernel and tests replay `.qnt` runs with fake ports. Real adaptor I/O is verified by adaptor integration tests and ported upstream specs.
- Every registration carries `selection_tracking_issue: 1900`. Each implementation PR removes `selection_tracking_issue` from its corresponding registrations in the same PR where its MBT replay becomes selected by CI (`docs/design/stream-port-plan.md` §4.6).
- `scripts/check_mbt_gate.py` (structural check not yet in CI) initially reported 12 `DEAD_REGISTRATION` findings for the 12 stage 10A registrations (test files not yet created). Stage 10B-1 reduced this to 8 by adding `io_framing` and `io_file` tests, and stage 10B-2 reduced it to 6 by adding `io_compression` tests. The remaining 6 are the stream converters, `io_tcp`, and `io_tls`, whose test files land in later implementation PRs. All other checks (`INVALID_SCHEMA`, `LAYER_CRATE_MISMATCH`, `MISSING_NEGATIVE_CONTROL`, and similar) report 0 findings.

---

## 6. Phased PR handoff order (stage 10A -> stages 10B to 10F)

1. **Stage 10A (covered by this design)**: 6-domain spec chain, 6 `.qnt` specs, 6 `quint-verify/io_*.json`, and 12 `mbt-replays/stream-io-*.json`. No production code.
2. **Stage 10B-1 (Option A, owner-approved 2026-12-10)**: primary spike measurements and decision evidence (TCP `std`/`tokio`, TLS implementation, compression dependencies); creation of `fraktor-stream-port`, `fraktor-stream-adaptor-std`, and bundle `fraktor-stream`; framing and `ByteStringParser` (`SFR` 3 specs, 56 of 58 cases), `FileIO` (`SFI` 2 specs, 18 of 22 cases), `StreamConverters` `fromInputStream`/`fromOutputStream` (`SSC` 2 specs, 16 of 17 cases); `domain::framing`, `domain::byte_string_parser`, `domain::file_io`, and `domain::converters` (12 theorems); `io_framing` and `io_file` MBT replays and negative controls; removing `selection_tracking_issue` from `stream-io-framing*.json` and `stream-io-file*.json`. Remaining GAPs: `GAP-SFR-002` (`BidiFlow`, #74), `GAP-SFR-003` (`throttle`, #75), `GAP-SFI-002` (blocking-io dispatcher, #17), `GAP-SSC-002` (#17), and `GAP-SSC-003` (`asInputStream`/`asOutputStream` require `getAsyncCallback`, #75).
3. **Stage 10B-2 compression (Option 3A, owner-approved)**: compression (`SCO` 10 specs: 55 of 56 cases pass, and the 1 case pending in upstream v2.0.0 at `CoderSpec.scala:93-96` is not ported; instead `emits_decoded_prefix_then_fails_on_corrupt_subsequent_block` asserts the upstream decoders' behavior for that input, `GAP-SCO-003`, #1228); codec ports in `fraktor-stream-port` (`DeflaterPort`, `InflaterPort`, `DeflateCodecFactoryPort`, `ZstdCompressContextPort`, `ZstdDecompressContextPort`, `ZstdDictCompressPort`, `ZstdCodecFactoryPort`); `kernel::compression` (`CompressorStage`, `DeflateCompressor`, `GzipCompressor`, `ZstdCompressor`, `InflateDecoderStep`, `ZstdDecompressorStage`, settings and dictionaries); `fraktor-stream-adaptor-deflate` and `fraktor-stream-adaptor-zstd`; bundle `dsl::Compression`; `domain::compression` (proved in Lean 4); MBT for `io_compression`, `io_inflate`, and `io_zstd_decompression` (replaying Quint runs against real stages with scripted codec ports and rejecting mutated traces); removing registrations' tracking issues. `ByteStringParser`'s `ParseStep::on_truncation` returns `Truncation` allowing completion, and `on_stop` releases resources on stage stop (`DeflateDecompressor`'s `onTruncation = completeStage()` and `postStop = inflater.end()`).
4. **Stage 10D (depends on #17, #75)**: remaining `FileIO` and `StreamConverters` cases (4 dispatcher cases, `emit as soon as read`, and 30 `asInputStream`/`asOutputStream` cases), the MBT of the stream converters, and removing its tracking issue. `domain::file_io` and `domain::converters` (5 theorems) already landed in stage 10B-1.
5. **Stage 10E (depends on #61)**: TCP (`STC`), `domain::tcp` (3 theorems), `io_tcp` MBT, removing its tracking issue, and porting the 2 cases at `TcpSpec.scala:696,892`.
6. **Stage 10F (after TLS spike decision)**: TLS (`STL` 7 specs), `domain::tls` (5 theorems), `io_tls` MBT, removing its tracking issue, and verifying #79 completion (0 remaining `selection_tracking_issue` entries).

---

## 7. Stage 10A verification measurements (Apalache 48s budget and negative-control mutants)

All 6 specs were measured on Mac with `heavy-queue run --kind apalache -- timeout 300 quint verify --max-steps=6 --invariant=invariant` and `--step=mutantStep`. Wall time spans `quint verify` startup to exit.

| `.qnt` spec | `quint test` | Apalache `[ok]` (`max_steps=6`) | Apalache mutant (`--step=mutantStep`) | Mutant, violated invariant, and counterexample state |
|---|---:|---|---|---|
| `io_framing.qnt` | 16 passing | `[ok]` 5.95s (wall 6.75s) | `[violation]` 3.93s (wall 4.91s) | `bugCompleteWithTruncatedFrame` -> `completionLeavesNoTruncatedFrame` violated at State 3 |
| `io_compression.qnt` | 15 passing | `[ok]` 5.31s (wall 6.08s) | `[violation]` 3.44s (wall 4.16s) | `bugCompleteTruncatedMember` -> `decoderCompletesOnMemberBoundary` violated at State 2 |
| `io_file.qnt` | 17 passing | `[ok]` 4.84s (wall 5.64s) | `[violation]` 4.35s (wall 5.19s) | `bugCompleteBeforeChunksDelivered` -> `sourceCompletesAfterAllChunks` violated at State 5 |
| `io_stream_converters.qnt` (replaced by the contracts of the four converters in #3843) | 21 passing | `[ok]` 7.35s (wall 8.25s) | `[violation]` 5.62s (wall 6.54s) | `bugAckPartialChunk` -> `ackOnlyAfterChunkConsumed` violated at State 5 |
| `io_tcp.qnt` | 15 passing | `[ok]` 3.91s (wall 4.67s) | `[violation]` 3.65s (wall 4.53s) | `bugCloseWithWriteInFlight` -> `closeOnlyAfterWritesDrained` violated at State 3 |
| `io_tls.qnt` | 21 passing | `[ok]` 7.99s (wall 8.81s) | `[violation]` 5.64s (wall 6.49s) | `bugCloseOutboundDroppingAccepted` -> `acceptedPlaintextDrainedBeforeClose` violated at State 3 |

- Even the slowest spec (`io_tls.qnt`) finishes in 8.81s, well under 80% of the 60s CI target (48s). `timeout_sec` in `quint-verify/io_*.json` is set to 48, matching stage 6A.
- In addition to the mutants above, each `.qnt` has per-EARS negative-control runs (`bug*Test`) confirmed to violate the invariant under `quint test` (`negative_control_runs` in `links.yaml`).
