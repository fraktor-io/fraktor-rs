# Stream stage 12 verification design: stream-typed forward spec chain, clean-room Quint, MBT, and Lean 4 handoff contract (#1903)

English | [日本語](stream-stage12-verification-design.ja.md)

- **Target issue**: `#1903` (parent: `#1842`, `docs/design/stream-port-plan.md` stage 12)
- **Pinned upstream baseline**: Apache Pekko `v2.0.0` (commit `9fbd2283b1cf701c90a1223bf621942c191db61f`)
- **Scope**: Handoff contract from stage 12A (3-domain forward spec chain, 3 clean-room Quint specs, `quint-verify/*.json`, `fraktor-stream-typed` crate layout, and Lean 4 verification design) to stage 12B (implementation, Lean 4 proofs, MBT, and Pekko spec ports).
- **Lean status for stage 12A**: Out of Lean scope (strict Category 3: specs, design docs, and registration JSON only; Lean 4 proofs for pure domain decisions are added in stage 12B alongside production Rust code).

---

## 1. 3-domain split and 5 specs (100% assigned)

| # | Domain (`specs/requirements/`) | `domain_code` | `.qnt` (`crates/fraktor-stream-kernel/specs/`) | `mbt-replays/` | Primary specs | Static cases |
|---:|---|---|---|---|---|---:|
| 1 | `stream_stage12_actor_flow` | `TAF` | `stream_typed_actor_flow.qnt` | Registered with MBT tests in stage 12B | `ActorFlowSpec` (9), `MapAsyncPartitionedSpec` (22) | 31 |
| 2 | `stream_stage12_actor_source_sink` | `TAS` | `stream_typed_actor_source_sink.qnt` | Registered with MBT tests in stage 12B | `ActorSourceSinkSpec` (6) | 6 |
| 3 | `stream_stage12_typed_materializer_pubsub` | `TMP` | `stream_typed_materializer_pubsub.qnt` | Registered with MBT tests in stage 12B | `MaterializerForTypedSpec` (4), `PubSubSpec` (2) | 6 |
| - | **Total** | - | **3 `.qnt` files** | **6 entries (3 positive, 3 negative, `selection_tracking_issue: 1903`)** | **5 specs** | **43** |

- All 5 specs have status `unported` in `ledger/nodes.yaml`. Because `MapAsyncPartitionedSpec.scala` (`stream-typed-tests`) uses ScalaTest `AnyFlatSpec` (`it should "..." in {`), `trace_snapshot.spec_cases` and the current `ledger/nodes.yaml` count it as 0 (scheduled for recount under `#1846`, recorded in `GAP-TAF-001`).
- The 3 Java DSL files under `stream-typed` (`ActorFlowCompileTest.java`, `ActorSourceSinkCompileTest.java`, `CustomGuardianAndMaterializerTest.java`) are conditionally excluded under the 2026-12-09 owner approval (`bundle-1-javadsl`) and are closed in stage 12B with Rust single-DSL compile integration tests and 2 substitute cases.
- Prerequisite GAPs:
  - Stage 9 `#1898`: `Flow.watch`, `Source.actorRef`/`actorRefWithAck`, `Sink.actorRef`/`actorRefWithAck`
  - Actor-side `#1881` (`ClassicActorSystemProvider`), `#1882` (typed/classic public adaptors `to_classic`/`to_typed`), `#1776` (`ExplicitAsk` matching `pattern.extended.ask`)

---

## 2. `fraktor-stream-typed` crate layout and module design (stage 12B implementation contract)

Following `docs/design/stream-port-plan.md` §1.1 and §1.5, stage 12B creates `crates/fraktor-stream-typed` (`no_std + alloc`, depending only on `fraktor-stream-kernel` and `fraktor-actor-typed`; zero `parking_lot`, zero re-exports, zero `syn-check: allow`).

| Module (`crates/fraktor-stream-typed/src/`) | Primary public types and APIs (one type per file) | Upstream Pekko v2.0.0 |
|---|---|---|
| `actor_flow` | `ActorFlow` (`ask`, `ask_with_context`, `ask_with_status`, `ask_with_status_and_context`, default `parallelism = 2`) | `stream-typed/.../scaladsl/ActorFlow.scala:31-214` |
| `actor_source` | `ActorSource` (`actor_ref`, `actor_ref_with_backpressure`) | `stream-typed/.../scaladsl/ActorSource.scala:24-108` |
| `actor_sink` | `ActorSink` (`actor_ref`, `actor_ref_with_backpressure` [fixed ack / custom ack]) | `stream-typed/.../scaladsl/ActorSink.scala:24-114` |
| `pub_sub` | `PubSub` (`source`, `sink`, bridging `Topic::Subscribe` / `Topic::Publish`) | `stream-typed/.../scaladsl/PubSub.scala:29-74` |
| `materializer` | `TypedMaterializer` (default, custom, and actor-bound creation via `ClassicActorSystemProvider` and `ClassicActorContextProvider`) | `stream/.../Materializer.scala:204-290` |

- Restrict `Arc` to thread boundaries only, and prohibit callback invocation or dropping external values while holding a lock (`syn-check` `lock-callback` compliance).
- `mbt-replays/stream-typed-*.json` are not registered in stage 12A. Because the MBT trace gate (`scripts/check_mbt_gate_traces.py`, `#2421`) rejects registrations lacking MBT tests that read Quint traces, the 3 positive and 3 negative registrations (6 total) are added alongside `*_mbt_test.rs` in stage 12B, and `mbt_replays` in `specs/requirements/stream_stage12_*/links.yaml` is populated then.
- The core `MapAsyncPartitioned` stage lives in `fraktor-stream-kernel` (stage 6 foundation), while the 22 cases of `stream-typed-tests/MapAsyncPartitionedSpec` are ported as integration tests on typed `ActorSystem` in `fraktor-stream-typed/tests/`.

---

## 3. Incorporating the 3 Rust-specific abnormal transition aspects (owner-approved 2026-12-10)

| `.qnt` spec | (1) `in-flight` / `deferred` between `pop` and completion | (2) Unexecuted `Drop` after enqueue | (3) Callback reentrancy |
|---|---|---|---|
| `stream_typed_actor_flow.qnt` | Tracks out-of-order replies (`replyAsk2BeforeAsk1`), insertion-order emission, and context pairing directly across 2 slots (`slot1State`/`slot2State`); `upstreamComplete` waits until all slots finish; ignores late replies after termination (`lateReplyIgnoredAfterTerminal`) | `downstreamCancel`, `targetActorTerminates`, and `ask1TimeoutFailure` (under `Stop`) discard all incomplete slots and prohibit emission after termination | Verifies reachable reentrancy serialization (`enterReplyCallbackAsk1` with `callbackDepth: 0 -> 1` -> `deferReentrantReplyAsk2` -> `exitReplyCallbackEmitAsk1`) and per-slot completion count `<= 1` |
| `stream_typed_actor_source_sink.qnt` | Verifies backpressure protocol via `sourceEnqueueBuffered` (reaching cap 2), `sourceEnqueueBackpressure`, `sourceSendBeforeAckFails` (failure on send before ack), and `sinkState == "awaiting_init_ack" \| "awaiting_elem_ack"` | `sourceCancelDrop`, `sourceMatchFailure`, and `sourceMatchCompleteImmediately` discard undelivered buffers and stop the materialized actor; `sinkTargetTerminates` cancels the stream | `sinkReentrantAckSerialized` serializes synchronous reentrant acks and prevents `reentrantDoubleSend` |
| `stream_typed_materializer_pubsub.qnt` | Publications while `pubSubSourceState == "subscribing"` go to `deadLetters` under **a single-source model applying only to this source's own subscription state (assuming no other subscribers on the same `Topic`)** (multi-subscriber delivery rules are outside this model and defined separately in stage 12B) | `boundActorStops` abruptly terminates bound streams; `pubSubSourceCancel` discards undelivered buffers and unsubscribes; publications when full increment `pubSubDroppedOnOverflow`; after `topicActorStops`, publications go to `deadLetters` regardless of buffer state | `reentrantStopIdempotent` makes reentrant stop notifications idempotent and prevents `reentrantDoubleAbrupt` |

---

## 4. Lean 4 domain verification design (stage 12B handoff targets)

Although most of `stream-typed` is a thin typed adapter layer over classic stream stages and typed `ActorRef` / `ActorSystem` / `Topic`, state transitions and boundary decisions are extracted into `fraktor-stream-kernel-domain` (or pure decision modules in stage 12B) and proved in Lean 4 (`sorry 0`).

| Target module (stage 12B) | Source `.qnt` | Theorems | Main theorem targets |
|---|---|---:|---|
| `typed_ask_policy` | `stream_typed_actor_flow.qnt` (reflects `timeoutMappedToTimeoutException`, `ask1TimeoutFailure`, `completeAsk1StatusError`, `enableResumeSupervision`) | 3 | `parallelism >= 1` validation; `AskTimeoutException -> TimeoutException` / `StatusReply` mapping and `Stop`/`Resume` supervision determinism; discarding late replies in terminal state |
| `typed_ack_protocol` | `stream_typed_actor_source_sink.qnt` (reflects `sourceRejectBackpressureOverflow`, `sourceBackpressureOverflowRejected`, `sourceSendBeforeAckFails`, `sourceMatchCompleteImmediately`) | 3 | `OverflowStrategy::Backpressure` rejection; transition legality for `ActorSink` `Init -> Ack -> Elem` and `ActorSource` failure on pre-ack backpressure receive; at-most-once terminal notification |
| `typed_pubsub_accounting` | `stream_typed_materializer_pubsub.qnt` (reflects `pubSubConservation`, including overflow drops) | 2 | `PubSub` conservation law `delivered + buffered + dropped_cancel + dropped_overflow + dead_letters == published`; idempotence of bound `Materializer` stop |

- **Out of Lean scope (strict 4-category policy, stage 12B implementation)**:
  - Category 1 (concurrency and async delivery): `ActorRef.tell`, `ExplicitAsk` cross-actor delivery, `Watch` monitoring, and concurrent publishing to `Topic`.
  - Category 4 (thin type delegation): `ActorFlow.ask` -> `Flow.watch.mapAsync.mapError`, type-conversion closures from `ActorSource`/`ActorSink` to classic `Source.actorRef`/`Sink.actorRefWithAck`, and `PubSub.source`/`sink` delegation to `Topic.Subscribe`/`Topic.Publish`.

---

## 5. Stage 12A verification measurements (Apalache 48s budget and negative-control mutants)

All 3 specs were measured with `heavy-queue run --kind apalache -- timeout 300 quint verify --max-steps=6 --invariant=invariant` and `--step=mutantStep`.

Exploring `stream_typed_actor_flow.qnt` to depth 10 with all transitions (including failure transitions) exceeds the 90s Quint Verify cutoff (94s on Spark). The main spec therefore runs with `full_max_steps=8` over all transitions. Because emitting a third element requires at least 9 transitions, `stream_typed_actor_flow_ordering.qnt` is registered separately to check the same `invariant` to depth 10 across non-failure transitions (enqueue, partition wait, reentrant reply, delayed reply, emit, upstream complete, drain complete). Checking `--invariant="flow::emittedCount < 3"` on the ordering spec produces a counterexample at State 9, confirming that the third emission is reached. To prevent the ordering spec from importing the main `run`s, shared state, transitions, and invariants live in `stream_typed_actor_flow_model`, while `run`s live in `stream_typed_actor_flow`.

| `.qnt` spec | `quint test` | Apalache `[ok]` (`max_steps=6`) | Apalache mutant (`--step=mutantStep`) | Violated invariant and counterexample step |
|---|---:|---:|---:|---|
| `stream_typed_actor_flow.qnt` | 17 passing | `[ok]` 10.57s (`full_max_steps=8`: 32.04s on Spark) | `[violation]` 5.91s (5912ms) | `bugExceedParallelism` -> `inFlightWithinParallelism` violated at State 2 |
| `stream_typed_actor_flow_ordering.qnt` | 1 passing | `full_max_steps=10`: `[ok]` 25.13s on Spark | `[violation]` 6.12s (Spark, `max_steps=10`) | `bugExceedParallelism` -> `inFlightWithinParallelism` violated at State 2 |
| `stream_typed_actor_source_sink.qnt` | 14 passing | `[ok]` 4.19s (4187ms) | `[violation]` 3.87s (3867ms) | `bugSinkSendBeforeInitOrAck` -> `sinkInitPrecedesElements` / `sinkBackpressureAckObeyed` violated at State 1 |
| `stream_typed_materializer_pubsub.qnt` | 10 passing | `[ok]` 3.89s (3887ms) | `[violation]` 3.61s (3614ms) | `bugKeepBoundStreamsAliveAfterActorStop` -> `deadBoundActorStopsMaterializerAndStreams` violated at State 2 |
