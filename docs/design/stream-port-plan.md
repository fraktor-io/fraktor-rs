# Stream Porting Plan: Crate Structure, Core Design, Verification, and Phasing (#1842)

English | [日本語](stream-port-plan.ja.md)

- Status: Plan. No production code has been written. When to start implementation will be confirmed with the owner once preparations are complete. Per the owner's direction (2026-12-07), this is preparation only until MBT, Quint, Lean, SRS, EARS, and Gherkin are in place; neither this issue nor Phase 1 starts production code implementation prematurely.
- Pinned versions: Upstream Apache Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`), `fraktor-rs` `main` `185e492f4`. Upstream sources were read with `git -C ~/Sources/github.com/j5ik2o/pekko show v2.0.0:<path>`. Upstream `file:line` references below are relative to `stream/src/main/scala/org/apache/pekko/stream/` (other modules use full paths).
- Inputs:
  - Inventory: [stream-inventory-v2.0.0.md](stream-inventory-v2.0.0.md) (script `ledger/tools/stream_inventory.py`; ledger sync merged to `main` in #1915). Referred to below as "Inventory".
  - Actor crate layout: `docs/design/issue-931-crate-split.md`, `docs/design/issue-930-actor-dependency-directions.md`, #1760 (`fraktor-actor-domain`).
  - Verification chain pilot: #1826 (`docs/design/srs-ears-gherkin-pilot.md` and `specs/requirements/death_watch/` on branch `j5ik2o/gulper-2`; not yet on `main`).
  - Prototype: §6. Written and run locally in the working tree only; not committed.

## Summary

1. **Match the actor crate layout and add a domain crate.** The crates are `fraktor-stream-domain` (pure decision logic and values; `no_std`, zero dependencies), `fraktor-stream-port`, `fraktor-stream-kernel`, `fraktor-stream-adaptor-std`, `fraktor-stream-adaptor-tokio`, bundle `fraktor-stream`, `fraktor-stream-testkit`, and `fraktor-stream-typed-kernel`. Dependencies are strictly unidirectional and the kernel does not know about adaptors (§1). Each crate is created in the phase where its contents arrive, while the dependency-direction table is added in Phase 1 including reserved names for crates not yet created (Owner Decision 3).
2. **Preserve the core model: one island driven single-threaded by one actor.** Inside an island, `GraphInterpreter` stores connections and stages by index with neither `Arc` nor locks. `Arc` is needed only at island entry points (async callbacks, the virtual publisher for `Sink.asPublisher`, `KillSwitch`, `Hub`, queues) and for failure values crossing islands, and even there callbacks are never invoked while holding a lock (§2).
3. **Keep the island-boundary demand protocol (`Publisher`, `Subscriber`, `Subscription`) internal from Phase 1, separate from public interop.** Upstream island boundaries (`impl/PhasedFusingActorMaterializer.scala:795-829`) and `TestSource`/`TestSink` (`stream-testkit/.../StreamTestKit.scala:1133-1150`) sit on this protocol. Public interop with external Reactive Streams crates is left open as options only (§3.2).
4. **User-function failures inside stages default to upstream's `map(f)` shape, catching panics in `std` and routing them to the decider.** `Result`-returning variants such as `try_map` are added as non-breaking extensions that do not alter default behavior (Owner Decision 2, §2.3).
5. **Even with forward specification from SRS, Pekko compatibility and porting upstream specs remain mandatory (Owner 2026-12-07).** Each phase ports its upstream specs RED-first and passes them with the implementation. Phase completion is defined by those cases being ported and passing (or excluded with owner approval). SRS, EARS, Gherkin, and Quint link to upstream cases and do not replace spec porting (§4.1, §5).
6. **The first end-to-end case to pass is `"Single Source must produce element"` in `SourceSpec` (`stream-tests/.../scaladsl/SourceSpec.scala:56-64`).** It verifies that one element and completion arrive after `request(1)` (while non-delivery before demand is verified via Quint and MBT, §5.1). Before writing production code, SRS, EARS, Gherkin, Quint, MBT replay, Lean decision targets, and their checks are put in place for that scope (§5).
7. **Scope.** Upstream has 300 Spec/Test files and 3,044 statically extracted cases ([Inventory §1.1](stream-inventory-v2.0.0.md#11-module-summary)). Phases 1–12 cover 2,673 cases, while 371 cases (Java DSL, JVM-specific, Reactive Streams interop, and TCK) are presented as options without deciding exclusion (§5.2). The 148 files (1,754 cases) unreadable by `ledger_scala_cases.py` are tracked per phase as unverified counts (fixed in #1846). Four unported actor features are required before stream startup ([Inventory §3.1](stream-inventory-v2.0.0.md#31-dependencies-fraktor-rs-status-and-unported-actor-feature-counts-by-feature-group)).

---

## 0. Decisions Made

| Decision | Summary | Source |
|:---|:---|:---|
| Crate shape | Match the actor layout (`port`, `kernel`, `adaptor-std`, `adaptor-tokio`, bundle) and propose a zero-dependency domain crate for Lean-proved decisions and values | Owner 2026-12-07 |
| Decision 1 | Option A: introduce `fraktor-stream-domain`. Inclusion/exclusion boundaries are defined in §1.2 | Owner |
| Decision 2 | Option E2: keep default `map` identical to upstream and add `Result`-based `try_map` etc. as extensions. The `no_std` gap differs from prior precedents (#730, #737) and requires owner approval; submit it together with the implementation-start approval request. Until then, list options in §2.3 as unapproved and do not edit `docs/pekko-differences.md` | Owner |
| Decision 3 | Option T1: create each crate in the phase where it receives code. Add the dependency-direction table in `scripts/check_crate_dependencies.py` in Phase 1, including not-yet-created crates | Owner |
| Decision 4 | Investigate L3 (moving `LockCell` to `fraktor-actor-port`) first; fall back to L1 if it does not fit. Findings are in §2.15; L1 was selected (approved by owner) | Owner |
| Implementation gate | For each phase, complete SRS, EARS, Gherkin, Quint, MBT replay, Lean decision targets, and their automated checks before writing implementation code | Owner 2026-12-07 (Operations) |
| Ledger-to-Quint links | Manual links live solely in per-domain `specs/requirements/<domain>/links.yaml`, anchored to node IDs and case names in `ledger/nodes.yaml`. Do not add Quint columns or summaries to `nodes.yaml`; the validator computes summaries (which `.qnt`, linked case count, gap count) on demand for daily issues and reports. Ledger row PRs are submitted by operations from the draft; this doc PR does not touch the ledger | Owner (Operations), Operations |
| Phase 0 | Fixing case counting is #1846 (separate assignee), referenced as a Phase 0 entry condition | Operations |
| Compatibility and spec porting | Even when working forward from SRS, Pekko compatibility and upstream spec porting are mandatory. Derive SRS, EARS, and Gherkin strictly from behavior promised by upstream v2.0.0 tests and docs, with no invented requirements. Attach upstream `file:line` to every EARS item. Extensions on top of compatibility (`try_map`, etc.) must document why default behavior is unchanged and be clearly marked as extensions. Gherkin and Quint do not replace porting upstream specs. Phase completion is defined by upstream cases ported and passing (or approved exclusions), and estimates use upstream case counts | Owner 2026-12-07 (Operations) |

---

## 1. Crate Structure

### 1.1 Crates and Dependency Directions

```text
fraktor-stream (bundle) ──┬──> fraktor-stream-kernel ──┬──> fraktor-stream-domain
                          │                            ├──> fraktor-stream-port
                          │                            ├──> fraktor-actor-kernel ──> (actor port & domain)
                          │                            └──> fraktor-actor-port
                          ├──> fraktor-stream-adaptor-std ──> fraktor-stream-port
                          ├──> fraktor-stream-adaptor-tokio ──> fraktor-stream-port   (feature "tokio")
                          └──> fraktor-actor (bundle)
fraktor-stream-testkit ──> fraktor-stream-kernel, fraktor-testkit
fraktor-stream-typed-kernel ──> fraktor-stream-kernel, fraktor-actor-typed-kernel
```

| Crate | Production Dependencies (within `fraktor`) | Environment | Phase Created |
|:---|:---|:---|:---|
| `fraktor-stream-domain` | None (zero external crates as well) | `no_std` | Phase 1 |
| `fraktor-stream-port` | None | `no_std` | Phase 10 (I/O; no external output ports exist earlier) |
| `fraktor-stream-kernel` | `stream-domain`, `stream-port` (from Phase 10), `actor-kernel`, `actor-port` | `no_std` (`alloc`) | Phase 1 |
| `fraktor-stream-adaptor-std` | `stream-port` | `std` | Phase 10 |
| `fraktor-stream-adaptor-tokio` | `stream-port` | `std` / `tokio` | Phase requiring Tokio (depends on Phase 10 TCP option) |
| `fraktor-stream` (bundle) | `stream-kernel`, `stream-adaptor-std`, `stream-adaptor-tokio` (feature), `stream-port`, `fraktor-actor` | Default `std` | First phase needing assembly (Phase 10) |
| `fraktor-stream-testkit` | `stream-kernel`, `fraktor-testkit` | `std` | Phase 1 |
| `fraktor-stream-typed-kernel` | `stream-kernel`, `fraktor-actor-typed-kernel` | `no_std` | Phase 12 |

- **Apply the actor boundary rules directly.** The kernel never knows about adaptors; adaptors know only ports. The kernel drives execution, and adaptors enter through input ports (core principles in `issue-931-crate-split.md`). The stream kernel builds on the actor kernel, never on actor adaptors.
- **Why `stream-kernel` may depend on `actor-kernel`.** Upstream streams sit above actors: the materializer is an `ActorSystem` extension (`SystemMaterializer.scala:41-65`) and each island is an actor (`impl/fusing/ActorGraphInterpreter.scala:944`). Just like the typed plan (`actor-typed-plan.md` §3 Option B), an upper-layer kernel depends on the lower-layer kernel and port.
- **Why `testkit` depends on `fraktor-testkit`.** Upstream `TestPublisher` and `TestSubscriber` are built on actor `TestProbe` (`stream-testkit/.../StreamTestKit.scala:91`, `:404`).
- **Do not create the bundle crate in Phase 1.** In Phase 1, callers assemble only `fraktor-actor`'s `std` system and `fraktor-stream-kernel`, leaving nothing to wire. Do not create empty placeholder crates (Decision 3).

**Where upstream specs live.** The kernel cannot take dev-dependencies on the bundle or testkit (`ALLOWED` and `DEV_ONLY` in `scripts/check_crate_dependencies.py`, matching actor kernel rules). Specs are therefore placed in two locations:

| Location | Specs Placed Here | Rationale |
|:---|:---|:---|
| `crates/stream/kernel` tests | System-free specs (Phase 2 interpreter specs; upstream uses `GraphInterpreterSpecKit` without actors or materializers) | Runs solely against the `no_std` kernel public surface |
| `crates/stream-testkit/bundle/tests/` | Specs requiring an `ActorSystem` and materializer (Phase 1 single `SourceSpec` case, testkit specs, and most of Phase 3+) | `testkit` provides the `std` system (bundle `fraktor-actor`) via `fraktor-testkit`; matches the precedent of placing typed specs under `fraktor-testkit-typed/tests/` (`actor-typed-plan.md` §3.3, #1830) |

Placement is decided per spec in each phase issue and recorded in `rust.test_file` in the ledger.

### 1.2 Domain Crate (Decision 1: Option A)

`fraktor-stream-domain` follows `fraktor-actor-domain` (#1760): `no_std`, `publish = false`, zero dependencies, and not exposed to end users. The kernel is a shell invoking domain decisions, keeping locks, time-dependent state, concurrency, and I/O inside the kernel.

| Decisions and Values Placed in `domain` | Upstream Reference | Prototype |
|:---|:---|:---|
| Port state bits, `pull`/`push`/`complete`/`fail`/`cancel` transitions, and enqueue decisions | `impl/fusing/GraphInterpreter.scala:46-60` (bits), `:884-932` (complete/fail/cancel), `stage/GraphStage.scala:735-752` (pull), `:872-893` (push) | Modeled and exhaustively checked in §6 Q1 |
| Event classification for dequeued connections (push/pull/cancel/complete/fail) | `impl/fusing/GraphInterpreter.scala:646-700` | Q1 |
| Island-boundary demand math: batch size `max(1, size/2)`, remaining batch counter, `requestMore` saturation at `Long.MaxValue`, rejection of demand `< 1` | `impl/fusing/ActorGraphInterpreter.scala:174`, `:209-222`, `:584-594` | Not yet prototyped |
| Input buffer size validation (power of two, `initial <= max`, `> 0`) | `ActorMaterializer.scala:259-265`, `impl/fusing/ActorGraphInterpreter.scala:161-162` | Not yet prototyped |
| Cancellation strategy resolution (`CompleteStage`, `FailStage`, `PropagateFailure`, `AfterDelay` -> complete vs. fail) | `stage/GraphStage.scala:932-955` | Not yet prototyped |
| Stage shutdown check (all ports closed and not `keepGoing`) | `impl/fusing/GraphInterpreter.scala:253` (`shutdownCounter`), `:836-858` | Not yet prototyped |
| Supervision directive enum (`Stop`, `Resume`, `Restart`); the decider closure itself is user code and stays out | `Supervision.scala:20-90` | — |

| Excluded from `domain` | Reason |
|:---|:---|
| Event queue, chasing, handler invocation | Handlers are user code with mutable state |
| Async callbacks, `KillSwitch`, `Hub`, queues | Concurrency (thread boundaries and atomic operations) |
| Actors, timers, materializer | I/O and time |
| `Attributes` lookup | User-supplied attributes are stored behind `dyn`, not pure value decisions (evaluate in Phase 3 whether pure lookup logic can be extracted) |

Lean verification targets only the included rows above, translating the entire domain crate with Charon and Aeneas (same as #1760).

### 1.3 Internal Kernel Modules

Organize by responsibility rather than a flat directory. Enforce one type per file, `snake_case` module names, and zero `syn-check` suppressions. Follow the actor kernel layout under `src/kernel.rs` and `src/kernel/**`. Because `syn-check`'s `cfg-std-forbid` selects targets by the `kernel` module path (`tools/syn-check/src/rules/cfg_std_forbid.rs:33`) and exempts only `kernel/sync.rs`, the stream kernel defines its `Arc`/`Weak` aliases in `kernel/sync.rs` and forbids direct `alloc::sync::Arc` elsewhere. The kernel rules in `scripts/check_src_hygiene.py` apply under the same path.

| Module | Contents | Upstream Reference |
|:---|:---|:---|
| `shape` | `Inlet`, `Outlet`, `Shape`, `SourceShape`, `FlowShape`, `SinkShape`, `BidiShape`, `FanInShape`, `FanOutShape`, `ClosedShape` | `Shape.scala`, `FanInShape.scala`, `FanOutShape.scala` |
| `graph` | `Graph`, traversal assembly (`TraversalBuilder`, `Traversal`), materialized-value ops, `Keep` | `Graph.scala`, `impl/TraversalBuilder.scala`, `scaladsl/Materialization.scala` |
| `stage` | `GraphStage`, `GraphStageLogic`, `InHandler`, `OutHandler`, `AsyncCallback`, timers, `StageActor` | `stage/GraphStage.scala` |
| `interpreter` | `GraphInterpreter`, connections, event queue, chasing, `GraphInterpreterShell` | `impl/fusing/GraphInterpreter.scala`, `impl/fusing/ActorGraphInterpreter.scala:681-940` |
| `boundary` | Internal island-boundary protocol (`Publisher`, `Subscriber`, `Subscription`), input/output boundary stages, external virtual publisher (`VirtualPublisher`), subscription timeout | `impl/fusing/ActorGraphInterpreter.scala:89-620`, `impl/ReactiveStreamsCompliance.scala`, `impl/StreamLayout.scala:131-536`, `impl/StreamSubscriptionTimeout.scala` |
| `materializer` | `Materializer`, `SystemMaterializer`, island tracking and phases (graph stage islands, `SinkModulePhase`, `SourceModulePhase`), `ActorGraphInterpreter` (island actor), `MaterializerGuardian` | `Materializer.scala`, `SystemMaterializer.scala`, `impl/PhasedFusingActorMaterializer.scala`, `impl/MaterializerGuardian.scala` |
| `attributes` | `Attributes`, `ActorAttributes`, mandatory attributes | `Attributes.scala` |
| `supervision` | Decider and default decider | `Supervision.scala` |
| `dsl` | `Source`, `Flow`, `Sink`, `RunnableGraph`, `BidiFlow`, `GraphDSL`, `SubFlow` | `scaladsl/` |
| `operators` | Stage implementations split into `linear`, `fan_in`, `fan_out`, `async_ops`, `timed`, `substream`, `buffer` | `impl/fusing/Ops.scala`, `impl/fusing/GraphStages.scala`, `scaladsl/Graph.scala`, etc. |
| `control` | `KillSwitch`, `Hub`, `BoundedSourceQueue`, `QueueOfferResult`, `FlowMonitor` | `KillSwitch.scala`, `scaladsl/Hub.scala`, `impl/BoundedSourceQueue.scala`, `impl/QueueSource.scala` |
| `error` | Types corresponding to upstream exceptions | `StreamDetachedException.scala`, etc. |
| `sync` | Stream closed-interval lock (§2.15) | — |

### 1.4 `no_std` Coverage

| Scope | `no_std` | Reason |
|:---|:---|:---|
| Entire domain crate | Yes | Zero dependencies |
| `shape`, `graph`, `stage`, `interpreter`, `boundary`, `materializer`, `attributes`, `supervision`, `dsl`, `operators`, `control` | Yes (`alloc`) | Built on the `no_std` actor kernel |
| Catching panics in user functions and routing to decider | `std` only | Port `execution_host().catch` does not catch panics under default `no_std` (`crates/actor/port/src/host.rs:51`, `actor-typed-plan.md` §5.2 Decision 3); see §2.3 |
| File, TCP, TLS, `InputStream` bridging, compression | No (`adaptor-std` / `adaptor-tokio`) | OS I/O (compression has `no_std` implementations, but starts in `adaptor-std`) |
| Blocking conversions (synchronous pull in `StreamConverters`) | No | Requires blocking thread waits |

### 1.5 Dependency Enforcement

Add stream entries to `scripts/check_crate_dependencies.py` in Phase 1 (Decision 3), including names of crates not yet created so enforcement triggers the moment they appear. Because the current checker treats any `ALLOWED` crate absent from Cargo metadata as a violation (`is missing from Cargo metadata`), Phase 1 also adds a reserved-crate list permitting those crates to be absent until created, while failing if a created crate remains listed as reserved. Add negative controls to `scripts/check_crate_dependencies_test.py` verifying that a missing non-reserved crate fails and a reserved crate with a forbidden dependency fails.

| Crate | Allowed Dependencies (within `fraktor`) |
|:---|:---|
| `fraktor-stream-domain` | None (no external, dev, or build dependencies) |
| `fraktor-stream-port` | None |
| `fraktor-stream-kernel` | `stream-domain`, `stream-port`, `actor-kernel`, `actor-port` |
| `fraktor-stream-adaptor-std` / `-tokio` | `stream-port` |
| `fraktor-stream` | All of the above plus `fraktor-actor` |
| `fraktor-stream-testkit` | `stream-kernel`, `fraktor-testkit` |
| `fraktor-stream-typed-kernel` | `stream-kernel`, `fraktor-actor-typed-kernel` |

For intra-kernel file dependency directions (ArchUnitRust rules from #930), add rules in Phase 1 treating `shape`, `attributes`, `error`, and `sync` as foundation modules that may not reference execution modules (`interpreter`, `materializer`, `dsl`, `operators`).

### 1.6 Re-exports

None. Internal crate code and tests import types from their defining crate path. Any user-facing facade is a separate pre-release decision owned by the project owner.

---

## 2. Core Design

### 2.1 `GraphStage` and `GraphStageLogic`

Upstream: `GraphStageWithMaterializedValue` (`stage/GraphStage.scala:56-70`) defines a `shape` and `createLogicAndMaterializedValue`. `GraphStageLogic` (`:550`) holds per-port handlers (`setHandler`, `:686-730`) and swaps them dynamically (`emit`, `read`, `passAlong`, `:1021-1410`). Port operations are `pull` (`:735`), `push` (`:872`), `grab` (`:799`), `complete` (`:910`), `fail` (`:919`), `cancel` (`:768-795`), `completeStage` (`:925`), `failStage` (`:957`), `cancelStage` (`:932`), and `setKeepGoing` (`:904`); lifecycle hooks are `preStart` (`:1684`) and `postStop` (`:1690`).

Rust design:

```rust
pub trait GraphStage: Send + 'static {
  type Shape: Shape;
  type Mat: Send + 'static;
  fn shape(&self) -> &Self::Shape;
  fn create_logic(&self, attributes: &Attributes) -> (StageLogic, Self::Mat);
}

pub struct StageLogic {             // Type-erased equivalent of GraphStageLogic
  state: Box<dyn Any + Send>,       // User stage state
  in_handlers: Vec<Option<Box<dyn InHandler>>>,   // Slot is None while handler runs
  out_handlers: Vec<Option<Box<dyn OutHandler>>>,
}

pub trait InHandler: Send {
  fn on_push(&mut self, state: &mut dyn Any, cx: &mut StageContext<'_>) -> Result<(), StreamError>;
  fn on_upstream_finish(&mut self, state: &mut dyn Any, cx: &mut StageContext<'_>) -> Result<(), StreamError>;
  fn on_upstream_failure(&mut self, state: &mut dyn Any, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError>;
}
```

- **Ownership.** The interpreter owns stages and connections in `Vec`s addressed by index. Before invoking a handler, it takes the handler out of its slot (`Option::take`) and borrows the stage state and `StageContext` (borrowing connections, the event queue, and the stage's handler slots) as disjoint struct fields. Neither `RefCell` nor `Arc` is needed (Prototype Q2).
- **Dynamic handler replacement.** `setHandler` writes directly into the slot. When the running handler returns, if the slot is still `None` the original handler is restored; if populated, the original handler is dropped. Calling `getHandler` within the same invocation sees the new handler, matching upstream `complete` (`:910-914`) checking `getHandler(out)` for `Emitting` (Prototype Q2).
- **Typing.** User-facing `Source<Out, Mat>` etc. carry type parameters, while internal stages are type-erased (§2.7). Elements travel in connection slots as `Box<dyn Any + Send>` and are downcast on `grab`.
- **`Send` bound.** Islands run inside actors, and actors are `Send` (`crates/actor/kernel/src/kernel/actor.rs:188`), so stage state and elements require `Send + 'static`. Elements crossing island boundaries travel in actor messages, which require `Send + Sync` (`crates/actor/kernel/src/kernel/message.rs:138`). Whether to require `Sync` on elements is decided in Phase 3 (§2.16 unverified items). Both are type bounds and do not alter observable upstream behavior.

### 2.2 Port State and `GraphInterpreter`

Upstream: each connection holds an integer `portState` and a `slot` (`impl/fusing/GraphInterpreter.scala:111-123`). `execute(eventLimit)` (`:491-581`) pops connections from the queue, classifies the event, and invokes handlers (`processEvent`, `:646-700`). Immediate push/pull follow-ups bypass the queue via chasing (`:520-570`; `ChaseLimit` is 16, or 0 under fuzzing, `:241`). `NonFatal` handler exceptions are caught and routed through `reportStageError` (`:454-475`) to `failStage`. Completion is `isCompleted` (`:349`) when all stages finish.

Rust design:

- Port state transitions and event classification live in `domain` functions (§1.2); the interpreter simply applies the returned new state and enqueue flag.
- Chasing is faithfully ported. The ordering when `complete` immediately follows `push` and falls back to the queue (`:884-898`) and when `fail` stops chasing and falls back (`:900-918`) is observable and must not be omitted as an optimization; `ChasingEventsSpec` and `GraphInterpreterPortsSpec` (both with and without chasing) verify it.
- `eventLimit` and fuzzing (queue shuffling, `:730-742`) are ported as well, with a seedable RNG for tests.
- `reportStageError` handles both `Err` returned from handlers and panics caught in `std` (§2.3), with log levels governed by the `LogLevels` attribute (`:456-470`).

### 2.3 Exceptions Inside Stages (Decision 2: Option E2)

Upstream: exceptions inside handlers fail the stage via `reportStageError` (`impl/fusing/GraphInterpreter.scala:454-475`). Operators such as `map` pass user-function exceptions to the decider and act on `Stop`, `Resume`, or `Restart` (`impl/fusing/Ops.scala:69-80`).

| Context | Default (Identical to Upstream) | Extension (No Change for Callers Who Do Not Use It) |
|:---|:---|:---|
| DSL functions | `map(f: Fn(T) -> U)` etc., matching upstream. Under `std`, panics in `f` are caught via port `execution_host().catch` and routed to the decider and `failStage` as upstream exceptions | `try_map(f: Fn(T) -> Result<U, E>)` etc.; `Err` follows the exact same decider path as upstream exceptions |
| Handlers | Return `Result<(), StreamError>`; `Err` enters the `reportStageError` path | — |
| `no_std` | Panics in default `map` cannot be caught and unwind out of the island actor | `Result` variants (`try_map`, etc.) still reach the decider identically to upstream under `no_std` |

- **Why default behavior matches upstream.** Under `std`, `catch` uses `catch_unwind` (`crates/actor/port/src/host.rs:51`, implemented by `adaptor-std`). Throwing-function cases in `FlowSupervisionSpec` and `InterpreterSupervisionSpec` pass panicking closures to default `map` and assert identical observable behavior (a Phase 4 acceptance criterion).
- **Why callers not using extensions see zero change.** `try_*` adds new method names without changing the signature or behavior of default `map`.

**Handling the `no_std` gap (pending owner approval).** This differs from prior precedents (#730, #737, which recorded `no_std` dispatch panics as environment differences): those were system-fatal dispatch panics, whereas here user-function failures cannot trigger `Resume`/`Restart` deciders at all if the `no_std` host does not catch panics, while `Result` variants work identically to upstream even in `no_std`. The owner agreed with this assessment; the approval request will be submitted together with the stream implementation-start request. Do not modify `docs/pekko-differences.md` until then. The two unapproved options are:

| Option | Details | Compatibility Impact | Effect on Non-Extension Callers |
|:---|:---|:---|:---|
| N1 (Divergence-table entry) | Place default `map` etc. in the kernel DSL. On hosts that do not catch panics (the default `no_std` host), panics inside `map` bypass the decider and unwind out of the island actor. `try_*` variants and hosts implementing `catch` behave identically to upstream. Classify as an environment difference (`no_std`, not unported), noting (as in #1767) that a `no_std` host implementing `catch` matches upstream | None on `std`. On `no_std`, panics in default `map` do not enter the upstream decider path (`impl/fusing/Ops.scala:69-80`, `impl/fusing/GraphInterpreter.scala:454-475`) | `std` callers: none. `no_std` callers: supervision does not trigger on panics unless `try_*` is used |
| N2 | Place panic-catching default `map` etc. only in an extension trait in the `std` bundle crate (`fraktor-stream`), leaving only `try_*` in the kernel DSL. Because `no_std` has no API where panic supervision silently fails, no observable divergence exists. Separating into the `std` crate is required because `#[cfg(feature = "std")]` is forbidden in the kernel (`syn-check` `cfg-std-forbid`) | Zero behavioral divergence. Upstream `map(f)` cases port to bundle `map` on `std` and `try_map` on `no_std` | `std` callers: `map` is not visible when using the kernel directly and comes from the bundle extension trait. `no_std` callers: `map` does not exist and `try_map` is enforced at compile time |

Because N2 splits the DSL across two crates, it also interacts with how user-facing re-exports are designed before release. Under either option, default behavior on `std` matches upstream.

**Failure value `StreamError`.** Upstream failures are `Throwable` instances delivered by reference to multiple downstreams (fan-out `fail`) and across islands (`OnError`), and tests check object identity (`expectError(ex)`, `StreamTestKit.scala:624`). In Rust, `StreamError` wraps `Arc<dyn core::error::Error + Send + Sync>`:

- Implements `Clone + Send + Sync` to cross fan-out branches and island boundaries (`Arc` fits the cross-thread boundary rule).
- Identity checks use `Arc::ptr_eq`. Specific upstream exception types (`StreamDetachedException`, `AbruptTerminationException`, etc.) are distinct `Error` types wrapped in `StreamError`.
- User failure types from `try_*` `Err` values are wrapped directly.
- Panic payloads caught in `std` (`Box<dyn Any + Send>`) are neither `Sync` nor `Clone`, so their message text is extracted into an `Error` type and wrapped; the raw panic payload instance itself is not forwarded downstream. The exception is a payload that is a `StreamError`: it is `Clone + Send + Sync`, so the same instance is forwarded (#3834). Upstream tests asserting exact thrown exception identity downstream (`expectError(ex)`) are ported using `try_*` `Err` values.

### 2.4 Async Callbacks

Upstream: `getAsyncCallback` (`stage/GraphStage.scala:1433`) buffers events invoked before materialization and drains them in order upon start (two callback states: `Pending` [empty queue is `NoPendingEvents`] and `Initialized`, `ConcurrentAsyncCallbackState` `:520-530` and `ConcurrentAsyncCallback` `:1462-1530`). Stopped state lives on the logic rather than the callback: `afterPostStop` clears `asyncCallbacksInProgress` (`:1544`, `:1661`), failing subsequent `invokeWithFeedback` calls. `invoke` (`:1507`) sends `AsyncInput` to the island actor (`impl/fusing/ActorGraphInterpreter.scala:624`), which invokes the handler via `runAsyncInput` (`impl/fusing/GraphInterpreter.scala:583-608`). `invokeWithFeedback` (`stage/GraphStage.scala:1483`) returns a failed future after the stage stops.

Rust design:

- `AsyncCallback<T>` (`kernel::stage`) holds only a `Weak` reference to shared stage-owned state. It is constructed via `StageLogic::async_callback(handler)` and `StageContext::async_callback(handler)`, started by the interpreter before `preStart` (`beforePreStart`, `:1647-1650`), and stopped after `postStop` (`afterPostStop`, `:1654-1667`). Because the handle is weak, storing it inside the stage's own handler never creates an `Arc` cycle.
- Delivery depends on the host. On an `ActorGraphInterpreter`, every event goes to the island actor's mailbox as an `AsyncInput` of its own (`impl/fusing/ActorGraphInterpreter.scala:624-650,695-703`). Without an actor, events wait in the interpreter's `AsyncInputQueue` until its owner calls `GraphInterpreter::run_async_inputs`. `AsyncCallback`'s public API is the same in both cases.
- Startup ordering matches upstream `onStart` (`stage/GraphStage.scala:1467-1478`): under the lock, swap queued events out and set state to `NoPendingEvents`; outside the lock, dispatch them in order to the island actor; re-acquire the lock and transition to `Initialized` if no new events arrived, otherwise repeat. Because concurrent `invoke` calls keep queueing until `Initialized`, pre-start events always enter the mailbox ahead of later `invoke` calls, and handlers always execute inside the island actor outside any lock (Prototype Q3). This ordering is an invariant in `async_callback.qnt` (§4.2).
- `invoke_with_feedback` returns `AsyncFeedback` (`kernel::stage`), a `no_std` completion type implementing `Future<Output = Result<(), StreamError>>` used uniformly across stream (corresponding to upstream `Future[Done]`). Post-stop failures return `Err` wrapping `StreamDetachedError` (upstream `StreamDetachedException`). Actor kernel's `AskFuture` is not reused because it is coupled to untyped `Message` and `AskError`, which would leak unrelated error variants into the public API (Owner ruling, 2026-12-12).

### 2.5 Timers

Upstream: `TimerGraphStageLogic` (`stage/GraphStage.scala:1952-2102`) stores a generation number (`timerIdGen`, `:1956`) and `Cancellable` per timer key, schedules via the materializer's scheduler, delivers notifications through an async callback (`:1958-1963`), and drops stale generations (`:1966-1980`).

Rust design: schedule via actor kernel `Scheduler::schedule_once` (`crates/actor/kernel/src/kernel/scheduler/scheduler_trait.rs:37`) and deliver notifications to the island actor through a §2.4 callback. The `key -> (generation, Cancellable)` map lives in stage state and is never shared outside the island. If #1226 (scheduling `ReceiveTimeout` and FSM timers via the scheduler port) lands first, reuse that path.

### 2.6 `ActorGraphInterpreter` and Island Boundaries

Upstream: each island runs on one actor (`ActorGraphInterpreter`, `impl/fusing/ActorGraphInterpreter.scala:944`) holding a `GraphInterpreterShell` (`:681`). It handles boundary events (`OnNext`, `OnComplete`, `OnError`, `OnSubscribe`, `RequestMore`, `Cancel`, `AsyncInput`, `Abort`, `:89-677`), runs `execute` via `runBatch` (`:838-886`), and sends `Resume` (`:52`) to itself to yield once `SyncProcessingLimit` (default 1000, `:970`) is exhausted. Island inputs (`BatchingActorInputBoundary`, `:153-260`) and outputs (`ActorOutputBoundary`, `:426-620`) connect adjacent islands through Reactive Streams `Subscriber` and `Publisher` interfaces.

Rust design:

- The island actor implements actor kernel `Actor` (`actor.rs:188-232`), calling `shell.run_batch` on boundary events and sending `Resume` via `tell` to itself.
- The boundary protocol (`Publisher::subscribe`, `Subscriber::on_subscribe`/`on_next`/`on_error`/`on_complete`, `Subscription::request`/`cancel`) lives as internal traits in kernel `boundary`. Upstream compliance checks (`impl/ReactiveStreamsCompliance.scala`: non-null elements, demand `>= 1`) are ported here, letting Rust types eliminate checks made impossible by `Option`/non-null types.
- Implementations of these internal traits simply `tell` the island actor without locks.
- Phase 1 keeps this protocol internal with no external Reactive Streams crate interop (§3.2).
- **External publishers and subscribers.** `Sink.asPublisher(false)` is a `SinkModule` (`PublisherSink`, `impl/Sinks.scala:88-109`), not a graph stage: materialization creates a `VirtualPublisher` (`impl/StreamLayout.scala:473`) and returns it to the caller, while `SinkModulePhase.takePublisher` (`impl/PhasedFusingActorMaterializer.scala:931-962`) registers the island's output publisher once the island is ready. Whether caller `subscribe` or island registration happens first yields the same outcome (an `AtomicReference` state machine upstream), with `StreamSubscriptionTimeout` (`impl/Sinks.scala:99-103`) aborting unsubscribed publishers after the deadline. `TestSink.probe` is also a `SinkModule` (`stream-testkit/.../StreamTestKit.scala:1143-1150`) using the same phase. Phase 1 therefore ports both graph stage islands and module phases (`SinkModulePhase`, `SourceModulePhase`, `:899-962`) plus the cross-thread `VirtualPublisher` state machine, holding state in `Arc` + stream's closed-interval lock and dispatching registration/subscription notifications outside the lock.

### 2.7 Materializer and Materialized Values

Upstream: `PhasedFusingActorMaterializer.materialize` (`impl/PhasedFusingActorMaterializer.scala:475-686`) walks a `Traversal` (`:51-203`) built by `TraversalBuilder` (`impl/TraversalBuilder.scala:458`) / `LinearTraversalBuilder` (`:824`), switches phases on `EnterIsland` (`:198`, `IslandTracking.enterIsland` `:241-258`), instantiates stages and assigns ports (`GraphStageIsland`, `:722-895`), and hands finished shells to actors (`onIslandReady`, `:829`). Materialized values are computed on a stack via `Traversal` ops (`Pop`, `PushNotUsed`, `Transform`, `Compose`, `impl/TraversalBuilder.scala:153-185`), with `Keep.left`/`right`/`both`/`none` (`scaladsl/Materialization.scala:23-32`) as combinators.

Rust design:

- User-facing `Source<Out, Mat>`, `Flow<In, Out, Mat>`, and `Sink<In, Mat>` are generic and accept typed combinators such as `via_mat(flow, combine: fn(L, R) -> M)`.
- Internal `Traversal` is type-erased, carrying materialized values on a `Box<dyn Any + Send>` stack. At typed DSL boundaries (`via_mat`, etc.), `Transform` and `Compose` wrap typed functions in closures that downcast erased stack values, invoke the function, and re-box the result. Downcasting occurs solely inside those wrapper closures and at `run` when returning `Mat`. Just like upstream's `Any` stack, outer type parameters guarantee type consistency (a failed downcast is an internal bug and panics).
- `SystemMaterializer` is an actor extension (`register_extension`, `crates/actor/kernel/src/kernel/actor_system/actor_system_value.rs:595`) spawning `MaterializerGuardian` via `system_actor_of` (`actor_system_guardians.rs:103`). Upstream runs this guardian on the internal dispatcher (`SystemMaterializer.scala:65-71`), which `fraktor` does not yet have (#256).

### 2.8 Fusing and Async Boundaries

Upstream: `async` simply attaches an `AsyncBoundary` attribute (`Attributes.scala:449`); traversal assembly checks `attributes.isAsync` (`:86`) to split islands (`impl/TraversalBuilder.scala:479`, `:857`). Stages within an island fuse into one interpreter, and islands connect via §2.6 boundaries.

Rust design: identical. `async` is an attribute that splits islands during assembly; each island runs single-threaded inside one actor, confining `Send` boundaries to island boundaries and callbacks.

### 2.9 Backpressure (Demand Accounting)

| Boundary | Upstream Reference | Accounting Rule | Rust Design |
|:---|:---|:---|:---|
| Intra-island connection | `stage/GraphStage.scala:735-752`, `:872-893` | Demand is at most 1; `push` requires a prior `pull`; double `pull` or unpulled `push` fails (`IllegalArgumentException`) | Pure `domain` transition; violation panics (matching upstream unrecoverable exception); exhaustively verified in Prototype Q1 |
| Island input | `impl/fusing/ActorGraphInterpreter.scala:153-300` | Buffer size is a power of two; requests full `size` on subscribe (`:298`), then replenishes `max(1, size/2)` each time that many elements are drained (`:174`, `:209-222`); overflow raises `Input buffer overrun` | `domain` accounting + kernel ring buffer |
| Island output | `:584-594` | Accumulates downstream demand, saturating at `Long.MaxValue` (Rule 3.17); demand `< 1` cancels and fails | `domain` with saturating `i64` |
| Default sizes | `reference.conf:16-18` (`initial-input-buffer-size = 4`, `max-input-buffer-size = 16`) | `InputBuffer` attribute (`Attributes.scala:445`) | Identical defaults |

### 2.10 `Attributes`

Upstream: `Attributes` is a list of attributes queried via `get` (`Attributes.scala:126-153`, innermost value), `getFirst` (`:331-344`), and `mandatoryAttribute` (`:153`). Mandatory attributes (`InputBuffer`, `CancellationStrategy`, `SupervisionStrategy`, `Dispatcher`, `SyncProcessingLimit`, etc., `:445-978`) always come from materializer defaults; users may add custom attributes.

Rust design: `Attributes` is a `Clone` value type wrapping `Vec<AttributeEntry>`, using an enum for built-in attributes and `Box<dyn Attribute>` (downcast via `Any`) for custom attributes. Because deciders are shared across islands (threads), they are stored as `Arc<dyn Fn(&StreamError) -> Directive + Send + Sync>`, matching the cross-thread `Arc` rule.

### 2.11 Supervision

Upstream: `Supervision.Directive` is `Stop`, `Resume`, or `Restart` (`Supervision.scala:20-90`); `Decider` maps an exception to a directive (default `stoppingDecider`). Stages override it via `SupervisionStrategy` (`Attributes.scala:831`) and consult the decider individually (`impl/fusing/Ops.scala:69-80`, etc.).

Rust design: `Directive` lives in `domain`, and deciders use the `Arc` closure from §2.10. Recreating stage state on `Restart` is implemented per stage, matching upstream.

### 2.12 `KillSwitch`

Upstream: `UniqueKillSwitch` (`KillSwitch.scala:216-233`) wraps a single promise; `SharedKillSwitch` (`:257-321`) maintains a listener list via `TerminationSignal` (`:167-210`) notifying stages on `shutdown`/`abort`. Stages inherit `KillableGraphStageLogic` (`:65-81`) and receive notifications via async callbacks.

Rust design: shared state lives in `Arc` (cross-thread boundary). `shutdown`/`abort` marks completion and takes the listener list under the lock, then invokes each listener's callback outside the lock (the `lock-callback` rule). Listeners register/unregister in `pre_start`/`post_stop`.

### 2.13 `Hub`

Upstream: `MergeHub` (`scaladsl/Hub.scala:189`), `BroadcastHub` (`:540`), and `PartitionHub` (`:1003`) coordinate state via atomic references and per-producer/consumer async callbacks.

Rust design: `BroadcastHub` is built from two stages that exchange async callbacks as in Pekko, so its wheel and its head belong to the hub stage alone. Only the registrations, the end of the hub, and the ring that the consumers read are shared (`crates/stream/kernel/specs/impl/broadcast_hub_internals_impl.qnt`). `MergeHub` is built from two stages in the same way: registrations and elements share one queue, and only that queue with the end of the hub is shared (`crates/stream/kernel/specs/impl/merge_hub_internals_impl.qnt`). `PartitionHub` is built like `BroadcastHub`, except that its consumers read from one queue each. The registrations, the end of the hub, and those queues are shared (`crates/stream/kernel/specs/impl/partition_hub_impl.qnt`).

### 2.14 `SubFlow`

Upstream: `groupBy` (`impl/fusing/StreamOfStreams.scala:385`), `splitWhen`, and `splitAfter` (`:579-775`) connect substreams with `SubSource` (`:895`) and `SubSink` (`:806`), materializing child shells inside the same actor (`subFusingMaterializer`, `stage/GraphStage.scala:639`, `registerShell` in `impl/fusing/ActorGraphInterpreter.scala:980-1001`). `SubSink` state (`:777-805`) buffers commands arriving before materialization.

Rust design: the island actor holds a `Vec` of shells and appends child shells in-actor (no `Arc`). Pre-materialization commands in `SubSink` buffer using the same pattern as §2.4 callbacks.

### 2.15 Locking (Decision 4: Evaluated L3, Selected L1)

**L3 (moving `LockCell` into `fraktor-actor-port` for shared use by actor and stream) is rejected** for two reasons:

1. #1286 (structurally preventing lock reentrancy) is in flight with open PRs (#1741, #1838) adding `LockCell` call sites; 49 files reference `LockCell` on `main` `185e492f4`, so moving the definition would conflict with those PRs.
2. `port` holds execution-environment capability traits and contract types (`issue-931-crate-split.md` §1.3). `LockCell` is a kernel implementation enforcing invariant I16; `syn-check`'s `lock-callback` exempts `RawLock::lock`/`try_lock` bodies specifically based on I16 and `kernel/sync/lock_cell.rs` (`tools/syn-check/notes/lock-callback.md`).

**L1 is selected.** Stream's kernel defines its own closed-interval lock in its `sync` module on top of actor port's `LockFactory` and `RawLock` (`crates/actor/port/src/sync.rs`), without modifying actor kernel.

Coverage of stream's lock by `lock-callback` is verified in three ways:

- **Identical type name and shape.** Name stream's lock `LockCell` with a closure-scoped `with` method. The rule treats the closure body passed to `with` as the locked interval (`notes/lock-callback.md`) and counts `LockCell` as a value-holding container in `Clone` checks (`tools/syn-check/src/rules/lock_callback/fn_context.rs:123-140`), so matching name and shape applies the exact same check.
- **Confirmed inclusion in checker runs.** CI `syn checker` iterates over all `crates/*/` (`.github/workflows/ci.yml`), and `scripts/check_pr.sh` checks modified crates. In the Phase 1 PR, include checker output lines proving the new crate is scanned by both.
- **Negative control.** In the Phase 1 PR, verify locally that calling a closure argument inside stream's `LockCell::with` causes `syn checker` to fail, show the output, and remove the negative-control snippet before push (do not open a throwaway PR).

### 2.16 Verified vs. Unverified Prototype Points

| Point | Result | Evidence |
|:---|:---|:---|
| Port state transitions map to pure functions rejecting unpulled push, double pull, and closed-port ops | Verified | §6 Q1 (`domain_rejects_protocol_errors`, `domain_push_needs_pull_exhaustive`) |
| Interpreter stores stages/connections by index and lends state and context disjointly without `RefCell` or `Arc` | Verified | §6 Q2 |
| A handler can replace itself and see the new handler within the same invocation (`emit` pattern) | Verified | §6 Q2 |
| Nothing flows before demand and completion arrives after the last element | Verified (in prototype without chasing) | §6 Q2 |
| Async callbacks cross threads and execute handlers outside the lock | Verified | §6 Q3 |
| Ordering with chasing enabled matches upstream | Unverified | Port `ChasingEventsSpec` and `GraphInterpreterPortsSpec` RED-first in Phase 2 |
| Crossing island boundaries without requiring `Sync` on elements (actor `Message` requires `Send + Sync`) | Unverified | Phase 3: if avoiding `Sync`, test wrapping elements in a `Send`-only container inside boundary messages |
| Type-erased materialized-value stack preserves upstream `Keep` and `mapMaterializedValue` order | Unverified | Phase 3 (`GraphMatValueSpec`, `TraversalBuilderSpec`) |
| `std` `catch` routes user-function panics to the decider and `Resume` advances to the next element | Unverified | Phase 4 (`FlowSupervisionSpec`) |
| Shared queues of `PartitionHub` preserve upstream CAS observable ordering | Every order of the messages is modelled, and the runs are replayed on the real stages | `crates/stream/kernel/specs/impl/partition_hub_impl.qnt` |

---

## 3. Decision Points

### 3.1 Resolved Decisions

See Decisions 1–4 in §0. None alter observable Pekko v2.0.0 behavior (the `no_std` gap in Decision 2 is deferred to the owner per §2.3).

### 3.2 Open Options (Exclusions Require Owner Approval)

Per-case purposes, Rust evidence, and substitute tests are detailed in [Inventory §4](stream-inventory-v2.0.0.md#4-jvmscala-specific-candidates-decision-input-exclusion-not-decided-here). This table summarizes bundle-level options only; exclusion decisions go through owner approval and are not excluded by this document or phase issues.

| Bundle (Files / Cases) | Purpose Protected | Options | Rust Evidence & Substitute Coverage |
|:---|:---|:---|:---|
| Java DSL tests (34 / 314: `stream-tests/src/test/java`, `stream-typed/src/test/java`) | `scaladsl` semantics reachable from the Java API | Option J1: fold by design (precedent: `actor-testkit-typed` Java tests approved by owner 2026-12-06, `excluded` entries such as `ActorTestKitApiTest` in `ledger/nodes.yaml`), folding onto the matching `scaladsl` cases. Option J2: port only cases testing Java-specific type mappings (`CompletionStage`, `Optional`, `japi.function`) as Rust type tests | Single DSL means `scaladsl` cases cover behavior; the 5 compile-only files (`0 @Test`) can be covered with `trybuild` compile-pass tests for trait-bound combinations |
| Public Reactive Streams interop (5 / 8: `PublisherSinkSpec`, `SubscriberSinkSpec`, `SubscriberSourceSpec`, `SourceFromPublisherSpec`, `FlowPublisherSinkSpec`) | Connecting streams to external `Publisher`/`Subscriber` | Option R1: expose the §2.6 internal protocol as public traits and port `Sink::as_publisher` etc. (default matches upstream; zero change for non-users). Option R2: add `futures::Stream`/`Sink` conversion as an extension and port the 5 upstream files within R1 | Phase 1 `Sink.asPublisher` needs only the internal protocol; external crate interop is an extension leaving defaults unchanged |
| Reactive Streams TCK (24 / 0 static; inherited TestNG cases) | Conformance to Rules 1.x–4.x (demand accumulation, no emission after cancel, single termination, sync recursion limit) | Option T1: translate each TCK rule into Quint invariants and Rust tests (`boundary_demand.qnt` in §4.2). Option T2: exclude with evidence that Quint + boundary tests satisfy the goal | JVM `reactive-streams-tck` cannot run in Rust; substitute per-rule tests. Exact case count will be obtained by reading `reactive-streams-tck` 1.0.4 ([Inventory §5.2 item 1](stream-inventory-v2.0.0.md#52-unverified-items)) |
| JVM-specific (8 / 49: `DslConsistencySpec`, `DslFactoriesConsistencySpec` [reflection], `SinkAsJavaStreamSpec`, `StreamConvertersSpec` [`java.util.stream`], `SourceLocationAttributeSpec`, `StreamAttributeDocSpec`, `TLSUtilsSpec`, `ForComprehensionsCompileSpec`) | Reflection-based DSL parity, Java Stream bridging, lambda source locations, doc examples | Option X1: port each purpose using Rust idioms (`Iterator` bridging, explicit DSL list tests). Option X2: exclude with per-item evidence that Rust achieves the purpose | Use row-by-row evidence from [Inventory §4](stream-inventory-v2.0.0.md#4-jvmscala-specific-candidates-decision-input-exclusion-not-decided-here) |
| I/O (Phase 10's 27 / 291: TLS 85, TCP 31, File 22, `InputStream`/`OutputStream` 47, Compression 56) | OS I/O bridging | Default: do not exclude; port to `std`/`tokio` adaptors in Phase 10. Because upstream TLS depends heavily on JDK `SSLEngine`, prototype `rustls` etc. before Phase 10 to verify observable equivalence | Only the 2 `TlsEngineSelectionSpec` cases (JVM system properties) follow X1/X2 |
| `InstrumentationPointsSpec` (1; counted in Phase 2) | Ensuring OpenTelemetry Java Agent can locate `processPush` | Option: replace with a test checking `tracing` spans at push boundaries | JVM bytecode instrumentation does not exist in Rust |

---

## 4. Verification Strategy

### 4.1 Chain and Sequence

Per owner direction (2026-12-07), each phase prepares the following before implementation. Unlike actor (which worked backward from code to requirements), stream works forward from behavior promised by upstream v2.0.0 tests and docs. Even in forward mode, Pekko compatibility and upstream spec porting remain mandatory (Owner 2026-12-07).

- Derive requirements strictly from behavior promised by upstream tests and docs; never invent non-upstream requirements. Attach upstream `file:line` to every EARS statement.
- Document compatibility extensions (`try_map`, etc.) separately with evidence that default behavior is unchanged and an explicit extension marker (such as the EARS `optional` pattern matching the pilot convention).
- Anchor everything to upstream case rows in `ledger/nodes.yaml`; EARS, Gherkin, and Quint link to those rows and never replace porting upstream specs.

1. **SRS, EARS, and Gherkin.** Follow the pilot (#1826) layout: `specs/requirements/<domain>/` containing `srs.yaml`, `ears.yaml`, `scenarios.feature`, `links.yaml`, and `pekko-snapshot.json`, with domain name matching the `.qnt` filename. One EARS sentence per requirement. Forward-authored items remain unapproved until a human verifies them against upstream; status names and human-only transitions to `reviewed` follow pilot rules.
2. **Quint.** Author `.qnt` strictly from upstream code and tests. Link invariants and transitions to upstream ledger cases via `links.yaml`.
3. **MBT replay.** Maintain a 1:1 mapping between `.qnt` and Rust replays, including negative controls (broken variants rejected by replay) in the same PR.
4. **Lean.** Translate `domain` crate decision functions (included rows in §1.2) via Charon and Aeneas and prove theorems.
5. **Readiness checks.** See §4.6.

### 4.2 `.qnt` Assignment and Candidate Invariants

Location: `crates/stream/kernel/specs/`.

| `.qnt` | Scope | Candidate Invariants | Upstream Reference | Phase |
|:---|:---|:---|:---|:---|
| `port_protocol.qnt` | Single connection `pull`/`push`/`complete`/`fail`/`cancel` and event delivery order | No `push` before `pull`; demand at most 1; no `push` after `cancel`; `push` before `complete` arrives before `complete`; `push` before `fail` arrives before `fail` (`impl/fusing/GraphInterpreter.scala:683-692`); terminal signal delivered once | `impl/fusing/GraphInterpreter.scala:46-60`, `:646-700`, `:884-932`, `stage/GraphStage.scala:735-893` | Phase 1 |
| `stage_lifecycle.qnt` | `preStart`, `postStop`, `completeStage`, `failStage`, `cancelStage`, `keepGoing` | `preStart` runs once first; `postStop` runs once last; stage stops when all ports close and not `keepGoing`; `completeStage` cancels inputs and completes outputs | `stage/GraphStage.scala:904-1000`, `impl/fusing/GraphInterpreter.scala:752-866` | Phase 1 (first-case scope), expanded in Phase 2 |
| `virtual_publisher.qnt` | `Sink.asPublisher` virtual publisher: caller `subscribe` vs. island registration order, subscription timeout | Subscriber receives `on_subscribe` exactly once regardless of order; second subscriber is rejected; late subscribe after timeout fails | `impl/StreamLayout.scala:473-536`, `impl/Sinks.scala:88-109`, `impl/StreamSubscriptionTimeout.scala` | Phase 1 |
| `boundary_demand.qnt` | Island-boundary demand accounting, input buffer, `Long.MaxValue` saturation | Buffer never overflows; total demand never exceeds received elements plus free buffer slots; demand never decreases after saturation; no `on_next` after cancel | `impl/fusing/ActorGraphInterpreter.scala:153-260`, `:426-620`, `impl/ReactiveStreamsCompliance.scala` | Phase 1 |
| `async_callback.qnt` | Pre-materialization buffered events, startup, and post-stop handling | Delivery order: buffered events enter the island actor mailbox once in FIFO order after start, ahead of concurrent cross-thread `invoke` calls. Handler execution: events processed after stage stop never reach the handler (`impl/fusing/GraphInterpreter.scala:584`), and their `invoke_with_feedback` completes with `Err` matching `StreamDetachedException` (`stage/GraphStage.scala:1483-1506`) | `stage/GraphStage.scala:1433-1530` | Phase 6 |
| `stage_timers.qnt` | Generation-tagged timers | Cancelled timers and stale-generation firings never reach `onTimer` | `stage/GraphStage.scala:1952-2102` | Phase 6 |
| `supervision.qnt` | Per-directive stage behavior | `Resume` drops the failed element and pulls next; `Restart` resets stage state; `Stop` fails the stage | `impl/fusing/Ops.scala:69-260`, `Supervision.scala` | Phase 4 |
| `materialization.qnt` | Traversal, island splitting, materialized-value combination | Island count is determined by `async` boundaries; `Keep` combination order matches assembly order | `impl/TraversalBuilder.scala`, `impl/PhasedFusingActorMaterializer.scala:175-430` | Phase 3 |
| `kill_switch.qnt`, `hub.qnt`, `substream.qnt`, `bounded_queue.qnt` | State machines for each respective phase | Authored per phase | §2.12–2.14 | Phases 7–8 |

Even stateless or non-ordering behaviors (such as operator value transformations) must be specified in their owning `.qnt` (Owner 2026-12-07: all specifications must be captured in Quint). Author operator-bundle models such as `linear_operators.qnt` in Phase 4.

### 4.3 MBT Replay Structure

- Replays live in `crates/stream/kernel/tests/<qnt-name>_mbt_test.rs`, adding `itf` and `quint-connect` as dev-dependencies just like actor kernel.
- Intra-island replays run without an `ActorSystem`, stepping the interpreter via `execute` through a test harness equivalent to `GraphInterpreterSpecKit` (`stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:253-460`), matching upstream interpreter tests (`NoMaterializer`, `:43-84`). This defines the `no_std` kernel's public surface: stage assembly, wiring, `execute(event_limit)`, and upstream/downstream test boundary stages.
- Registrations follow one file per entry (`ledger/mbt-targets/<ID>.json`, `mbt-replays/<replay-id>.json`, `quint-verify/<qnt-name>.json`).

### 4.4 Ledger Integration

- Upstream cases are parented by node ID (upstream file path) and case name in `ledger/nodes.yaml`. Stream nodes are populated up front (via the operations PR from the draft, synchronizing the 290 rows from v1.7.1 with the 15 rows added in v2.0.0 and updated case counts).
- Manual Quint links live solely in per-domain `specs/requirements/<domain>/links.yaml` (owner decision). `source_cases` in `links.yaml` reference `(node id, case name)` and connect through scenarios to EARS and `.qnt` invariants, transitions, and runs without renaming upstream cases (Pilot §3).
- Do not add Quint columns or summaries to `ledger/nodes.yaml`; the validator computes summaries dynamically from `links.yaml` and `nodes.yaml` for daily issues and reports.
- When one spec spans multiple `.qnt` models (e.g., `GraphInterpreterSpec` spans `port_protocol.qnt` and `stage_lifecycle.qnt`), each domain's `links.yaml` binds its owned cases and marks cases owned elsewhere with `other_domain`.
- Counting follows the owner's 2026-12-06 rule: cases observing upstream divergences and cases still marked `#[ignore]` are not counted as ported, and nodes containing them are never marked `green`.

### 4.5 Lean Scope

| Proved in Lean | Excluded from Lean (Reason) |
|:---|:---|
| Port state transitions and event classification (theorems: no `push` before `pull`; no `push` event after `cancel`) | Interpreter queue and chasing (mutable state; covered by Quint + MBT) |
| Demand batching and saturation math (theorems: demand never decreases after saturation; initial demand equals buffer size; replenishment batch is `>= 1` and `<= max(1, size/2)`) | Async callbacks, `KillSwitch`, `Hub` (concurrency; covered by Quint) |
| Buffer size validation, cancellation strategy resolution, stage shutdown check | Actors, timers, I/O (time and external world) |

### 4.6 Readiness Checks

| Check | Validator / CI | What It Verifies |
|:---|:---|:---|
| Requirements chain | `tools/requirements-trace/requirements_trace.py` (#1826): `Requirements trace (changed)` and daily schedule | EARS format, scenario/EARS/Quint symbol links, upstream case coverage, per-EARS negative controls |
| Quint | Required `Fraktor CI Gate` `quint (specs)` (`scripts/quint-check-specs.sh`) and `Quint Verify Gate` (`quint-verify/<qnt-name>.json`) | Typechecking, runs, invariants |
| MBT | `check` `cargo test`, `scripts/quint_run_fixtures.py --check` | Replay and negative controls |
| Lean | `.github/workflows/lean-verify.yml` job `Lean proofs` (non-required; translates via Charon/Aeneas, builds `tools/lean/` with `lake build`, fails on errors or remaining `sorry`); add stream domain crate in Phase 1 | Domain crate theorems (mapping table between Quint invariants and Lean theorems does not yet exist; see `docs/design/verification-chain.md`) |
| Ledger | `ledger/tools/ledger_node_check.py`, `report_ledger_1to1.py` | Case counts and porting status |
| Dependency directions | `scripts/check_crate_dependencies.py`, ArchUnitRust (#930) | §1.5 |

Entry and exit checks are separated because target production code does not exist until the phase runs:

- **Entry**: SRS/EARS/Gherkin for the phase's domains, `.qnt` (green `quint (specs)` and `Quint Verify Gate`), `links.yaml` bindings (any `requirements_trace.py` gaps backed by tracking issues), MBT replay definitions (registrations + table mapping runs to Rust tests), list of Lean decision functions and theorem statements, and the list of upstream specs to port.
  - Because Rust replay tests do not exist at entry, register `mbt-replays/<replay-id>.json` with `selection_tracking_issue` pointing to the phase issue; `scripts/mbt_test_selection.py` reports it as a known pending item without failing CI.
  - Once tests are implemented and selected by CI, remove `selection_tracking_issue` in the same PR (`mbt_test_selection.py` flags when it can be removed). Never close a phase with `selection_tracking_issue` remaining.
- **Exit**: All upstream spec cases in scope are ported and passing (or excluded with owner approval), no replay registrations retain `selection_tracking_issue`, Rust MBT replays and negative controls pass, domain crate decisions are proved in Lean Verify, and ledger plus dependency checks are green.

### 4.7 Including `stream-testkit` in Phase 1

`TestSource.probe` and `TestSink.probe` (`stream-testkit/.../scaladsl/TestSource.scala:33-35`, `TestSink.scala:34-36`) wrap `TestPublisher`/`TestSubscriber` probes as source/sink modules (`StreamTestKit.scala:1133-1150`) built on the §2.6 internal protocol. Phase 1 ports the testkit specs (`StreamTestKitSpec`: 22, `TestPublisherSubscriberSpec`: 3) including `TestSubscriber.manualProbe` used by the first end-to-end case.

---

## 5. Phasing

### 5.1 First End-to-End Case

`"Single Source must produce element"` in `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SourceSpec.scala:56-64`:

```scala
val p = Source.single(1).runWith(Sink.asPublisher(false))
val c = TestSubscriber.manualProbe[Int]()
p.subscribe(c)
val sub = c.expectSubscription()
sub.request(1)
c.expectNext(1)
c.expectComplete()
```

Required components: `Source.single`, `Sink.asPublisher` (internal protocol output), `SystemMaterializer` (`runWith` resolves the materializer from the system), island actor, and `TestSubscriber.manualProbe`. Upstream's case asserts that 1 element and completion arrive after `request(1)`. It does not itself assert that `on_next` is not delivered before `request(1)` (because `manualProbe` buffers unrequested `on_next` events, so `expectNext(1)` would still pass). Port the upstream case verbatim without adding extra steps; verify non-delivery before demand via `boundary_demand.qnt` invariants and its MBT replay + negative control (rejecting a broken variant that emits before demand), and verify completion after the last element via `port_protocol.qnt`.

### 5.2 Phase Table

Sizing is based on upstream spec case counts (Owner 2026-12-07), assigning per-spec static counts from `stream_inventory.py specs` (Pekko v2.0.0 `9fbd2283b1`) to phases (§6.4). "Unverified Counts" are the 148 files unreadable (`accounted=False`) by `ledger_scala_cases.py`, remaining unverified until confirmed by #1846. Loop/helper-generated cases and inherited parent-spec cases are excluded from static counts ([Inventory §5.2 item 1](stream-inventory-v2.0.0.md#52-unverified-items)).

| Phase | Scope | Spec Files / Cases | Unverified Counts (Files / Cases) | Unported Dependent Actor Features | Prerequisite Phases | Issue |
|:---|:---|---:|---:|:---|:---|:---|
| 0 | Fix case counting (`ledger_scala_cases.py` cannot parse 148 of 266 Scala files, [Inventory §1.2](stream-inventory-v2.0.0.md#12-gaps-in-existing-script-ledger_scala_casespy-and-unverified-counts-1846-1924)) and sync stream nodes to ledger (merged in #1915) | — | — | 0 | — | #1846 (separate assignee) |
| 1 | First case: domain + kernel core (`shape`, `stage`, `interpreter`, boundary protocol, single-island materializer, module phases, virtual publisher), `Source.single`, `Sink.asPublisher`, `stream-testkit` | 4 / 25 (`testkit`) + 1 (1 case of `SourceSpec`, counted in Phase 4) | 1 / 3 | 1 (`internal-dispatcher`, #256) | 0 | #1884 |
| 2 | Interpreter (`impl/fusing` specs + `GraphStageLogicSpec`) | 11 / 130 | 9 / 95 | 0 | 1 | #1886 |
| 3 | Materializer, `Attributes`, materialized values, fusing and async boundaries | 19 / 285 | 10 / 202 | 2 (`ClassicActorSystemProvider`, #256) | 2 | #1888 |
| 4 | Linear operators, supervision & cancellation strategies, core `Source`/`Sink` | 57 / 543 | 37 / 358 | 0 | 3 | #1889 |
| 5 | `GraphDSL`, fan-in/fan-out (`Graph*`, `Zip`, `Merge`, `Broadcast`, `BidiFlow`) | 42 / 382 | 32 / 303 | 0 | 4 | #1891 |
| 6 | Async and timed (`mapAsync`, `Future`, `lazy`, `unfold`, timers, `throttle`, `delay`, `Restart`, `RetryFlow`, `WithContext`) | 34 / 543 | 17 / 290 | 1 (`BackoffSupervisor` / `RetrySupport`, #1748) | 4 | #1893 |
| 7 | Substreams (`groupBy`, `splitWhen`, `flatMapConcat`, `flatMapMerge`, `prefixAndTail`) | 12 / 163 | 12 / 163 | 0 | 5, 6 | #1895 |
| 8 | Flow control (`KillSwitch`, `Hub`, queues, `FlowMonitor`, `watchTermination`) | 8 / 160 | 2 / 42 | 0 | 6 | #1896 |
| 9 | Actor interop (`Source.actorRef`, `Sink.actorRef`, `ask`, `watch`, `StageActor`, logging) | 9 / 81 | 5 / 45 | 0 | 6 | #1898 |
| 10 | I/O (framing, compression, file, `InputStream`, TCP, TLS); create `stream-port`, adaptors, bundle | 27 / 291 | 13 / 181 | 2 (`IO(Tcp)` #1390, blocking-io dispatcher #256) | 4, 6 | #1900 |
| 11 | `StreamRefs` | 1 / 27 | 1 / 27 | 1 (`SerializationExtension` #1185, plus `remote`) | 9 | #1901 |
| 12 | `stream-typed` (`ActorFlow`, `ActorSource`, `ActorSink`, `PubSub`) | 5 / 43 | 5 / 43 | 3 (`ClassicActorSystemProvider`, public typed/classic adapter, `extended.ask` #1776) | 9 | #1903 |
| — | Open options (§3.2): Java DSL 34/314, JVM-specific 8/49, Reactive Streams interop 5/8, TCK 24/0 | 71 / 371 | 4 / 5 (Java is outside the Scala script's scope) | — | — | Owner approval |
| Total | | 300 / 3,044 | 148 / 1,754 | | | |

- The 8 unported actor features from [Inventory §3.1](stream-inventory-v2.0.0.md#31-dependencies-fraktor-rs-status-and-unported-actor-feature-counts-by-feature-group) are assigned across phases. Phase 1 depends on #256 because upstream runs `SystemMaterializer`'s guardian on the internal dispatcher (`SystemMaterializer.scala:65-71`).
- Entry conditions for Phases 1–12 are: (a) prerequisite phases complete, (b) dependent actor features in place, and (c) the §4.1 verification chain (SRS/EARS/Gherkin, Quint, MBT plan, Lean targets, §4.6 checks) ready for the phase's scope.
- Each phase ports its upstream specs (stream rows in the ledger) RED-first and passes them with the implementation; Gherkin and Quint do not replace spec porting.
- Phase completion requires all upstream spec cases in scope to be ported and passing (or excluded with owner approval). Cases observing divergences or marked `#[ignore]` do not count as ported.
- Whether Phase 10 TCP uses `std` or `tokio`, and which TLS implementation to use, will be decided by prototyping before Phase 10.

### 5.3 Actor-Side Issues

Of the 8 unported actor items in [Inventory §3.1](stream-inventory-v2.0.0.md#31-dependencies-fraktor-rs-status-and-unported-actor-feature-counts-by-feature-group), 2 lacked issues and were filed. `pattern.extended.ask`, listed without an issue in the inventory, is already covered by #1776 (classic `ExplicitAsk`, upstream `ExplicitAskSupport` in `actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:170`), so no duplicate issue was filed.

| Feature | Used in Phase | Issue | Milestone |
|:---|:---|:---|:---|
| `ClassicActorSystemProvider` (common abstraction over classic and typed systems; `SystemMaterializer.scala:43`, `Materializer.scala:22`) | 3, 12 | #1881 | Classic Actor: Pekko Parity |
| Public typed <-> classic adapter (`to_classic`, `to_typed`; `stream-typed/.../scaladsl/ActorFlow.scala:38-39`, etc.) | 12 | #1882 | Typed Actor: Pekko Parity |
| `pattern.extended.ask` (`ask` passing reply-to into a closure; `stream-typed/.../scaladsl/ActorFlow.scala:44`) | 12 | #1776 (existing) | Classic Actor: Pekko Parity |

The remaining 5 already have issues: #256 (dispatchers), #1748 (`BackoffSupervisor` / `RetrySupport`), #1390 (`IO(Tcp)`), #1185 (serialization), and #1226 (scheduling timers through the scheduler port, used in Phase 6).

---

## 6. Prototype Record

Built in an isolated `[workspace]` under `proto-stream-core/` (~230 lines) in the working tree, run with `heavy-queue run -- cargo test`, never committed, and deleted before opening the PR.

### 6.1 What Was Verified

- **Q1 (domain).** Modeled port bits (`impl/fusing/GraphInterpreter.scala:46-60`), `pull` (`stage/GraphStage.scala:735-752`), `push` (`:872-893`), `complete`/`fail`/`cancel` (`impl/fusing/GraphInterpreter.scala:884-932`), and event classification (`:646-700`) as pure functions returning `(new_state, enqueue)` without chasing.
- **Q2 (ownership).** Built an interpreter owning `Vec<Logic>`, `Vec<Conn>`, and a queue, taking the running handler out of its slot to lend stage state and context (connections, queue, and that stage's handler slots) disjointly. Connected `Source.single(1)` -> a duplicate-element stage (swapping its output handler like `emit`) -> a collecting sink.
- **Q3 (callback).** Invoked from 4 threads, drained queued items and ran handlers outside the lock, and verified reentrant callback invocation from within a handler did not deadlock.

### 6.2 Command and Output

```text
$ heavy-queue run -- cargo test --manifest-path proto-stream-core/Cargo.toml
running 5 tests
test domain_fail_after_pending_push_delivers_the_element_first ... ok
test domain_push_needs_pull_exhaustive ... ok
test domain_rejects_protocol_errors ... ok
test nothing_flows_before_demand_and_completion_follows_the_last_element ... ok
test async_callback_crosses_threads_and_runs_outside_the_lock ... ok

test result: ok. 5 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out
```

| Test | What It Verified |
|:---|:---|
| `domain_rejects_protocol_errors` | Double `pull`, `push` before `pull`, `push` to closed outlet, and `pull` from cancelled inlet each return their respective error |
| `domain_push_needs_pull_exhaustive` | Across all operation sequences up to 6 steps, `push` never succeeds without `pull` and no `push` event occurs after `cancel` |
| `domain_fail_after_pending_push_delivers_the_element_first` | Layering `fail` onto a connection with a pending `push` does not re-enqueue; the delivered event sequence is `push` first, then `fail` (matching `impl/fusing/GraphInterpreter.scala:683-692`) |
| `nothing_flows_before_demand_and_completion_follows_the_last_element` | Nothing runs before demand. First pull executes `twice.onPull`, `source.onPull`, `twice.onPush 1`, `sink.onPush 1`, `twice.onUpstreamFinish`; the second copy waits for the next demand. Second pull executes the swapped handler (`emitting.onPull 1`, `sink.onPush 1`, `sink.onUpstreamFinish`). Before replacement the running slot is empty; immediately after replacement the new handler is visible within the same call |
| `async_callback_crosses_threads_and_runs_outside_the_lock` | Enqueued 400 items across 4 threads, processed them outside the lock after draining, and re-invoked the same callback inside the handler without deadlocking |

### 6.3 Findings

- Disjoint struct-field borrows suffice to pass `&mut` stage state and `&mut` context simultaneously to handlers without `RefCell`, `Rc`, or `Arc`.
- Taking the active handler out of its slot lets a handler replace itself without borrow conflicts; restoring the original handler reduces to checking whether the slot is still `None`.
- Integer bitfield port state translates directly into small pure domain functions amenable to exhaustive testing and Lean proofs.
- Not yet prototyped: chasing, `eventLimit`, error path (`reportStageError`), running on an actor, and element `Sync` bounds (tracked as unverified in §2.16).

### 6.4 Phase Assignment Breakdown

Phase totals were computed by assigning per-spec static case counts from the inventory script (`uv run --with pyyaml python3 ledger/tools/stream_inventory.py specs --json <out>`, merged in #1915) to phases by spec name, matching the script total (300 files, 3,044 cases). Each phase issue uses this list as its scope. `SourceSpec` is counted in Phase 4, with Phase 1 porting only its single initial case.

| Phase | Specs (Statically Extracted Case Count) |
|:---|:---|
| 1 | ScriptedTest (0), StreamSpec (0), StreamTestKitSpec (22), TestPublisherSubscriberSpec (3) |
| 2 | ChasingEventsSpec (3), GraphInterpreterFailureModesSpec (9), GraphInterpreterPortsSpec (31), GraphInterpreterSpec (14), GraphStageLogicSpec (17), InstrumentationPointsSpec (1), InterpreterSpec (24), InterpreterStressSpec (5), InterpreterSupervisionSpec (9), KeepGoingStageSpec (4), LifecycleInterpreterSpec (13) |
| 3 | ActorGraphInterpreterSpec (13), ActorMaterializerSpec (8), AttributesSpec (33), FanoutPublisherBehaviorSpec (14), FixedBufferSpec (15), FlowDetacherSpec (3), FlowDispatcherSpec (2), FlowSectionSpec (5), FromMaterializationSpec (27), FusingSpec (24), GraphMatValueSpec (17), LinearTraversalBuilderSpec (58), MaterializerStateSpec (5), MaterializerWithAttributesSpec (3), ResizableMultiReaderRingBufferSpec (8), RunnableGraphSpec (3), StreamDispatcherSpec (2), SystemMaterializerSpec (2), TraversalBuilderSpec (43) |
| 4 | CancellationStrategySpec (11), CollectionSinkSpec (5), FailedSourceSpec (1), FlowBatchSpec (16), FlowBatchWeightedSpec (1), FlowBufferSpec (9), FlowCollectFirstSpec (5), FlowCollectSpec (2), FlowCollectTypeSpec (2), FlowCollectWhileSpec (5), FlowCompileSpec (16), FlowConflateSpec (11), FlowDoOnCancelSpec (5), FlowDoOnFirstSpec (7), FlowDropRepeatedSpec (4), FlowDropSpec (2), FlowDropWhileSpec (4), FlowExpandSpec (16), FlowExtrapolateSpec (11), FlowFilterSpec (6), FlowFoldSpec (10), FlowFoldWhileSpec (3), FlowForeachSpec (4), FlowGroupedAdjacentByWeightedSpec (14), FlowGroupedSpec (2), FlowGroupedWeightedSpec (9), FlowIntersperseSpec (8), FlowIteratorSpec (10), FlowLimitSpec (5), FlowLimitWeightedSpec (5), FlowMapConcatSpec (5), FlowMapErrorSpec (5), FlowMapSpec (2), FlowOnCompleteSpec (5), FlowOnErrorCompleteSpec (5), FlowOnErrorContinueSpec (5), FlowRecoverSpec (5), FlowRecoverWithSpec (42), FlowReduceSpec (12), FlowScanSpec (8), FlowSlidingSpec (4), FlowSpec (37), FlowStatefulMapConcatSpec (4), FlowStatefulMapSpec (24), FlowSupervisionSpec (5), FlowTakeSpec (3), FlowTakeWhileSpec (5), FlowWireTapSpec (4), HeadSinkSpec (9), LastSinkSpec (6), MaybeSourceSpec (7), NeverSourceSpec (1), SeqSinkSpec (3), SinkFoldSpec (1), SinkSpec (46), SourceSpec (75), TakeLastSinkSpec (6) |
| 5 | BidiFlowSpec (10), CoupledTerminationFlowSpec (5), FlowAlsoToAllSpec (2), FlowAlsoToSpec (11), FlowAppendSpec (4), FlowConcatSpec (39), FlowInterleaveAllSpec (7), FlowInterleaveSpec (14), FlowJoinSpec (6), FlowMergeSpec (12), FlowOrElseSpec (12), FlowPrependSpec (2), FlowZipAllSpec (3), FlowZipSpec (6), FlowZipWithIndexSpec (3), FlowZipWithSpec (11), GraphBackedFlowSpec (15), GraphBalanceSpec (13), GraphBroadcastSpec (13), GraphConcatSpec (7), GraphDSLCompileSpec (19), GraphMergeLatestSpec (4), GraphMergePreferredSpec (4), GraphMergePrioritizedNSpec (5), GraphMergePrioritizedSpec (4), GraphMergeSequenceSpec (6), GraphMergeSortedSpec (1), GraphMergeSpec (8), GraphOpsIntegrationSpec (8), GraphPartialSpec (4), GraphPartitionSpec (15), GraphUnzipSpec (7), GraphUnzipWithSpec (9), GraphWireTapSpec (4), GraphZipLatestSpec (14), GraphZipLatestWithSpec (10), GraphZipNSpec (10), GraphZipSpec (10), GraphZipWithNSpec (12), GraphZipWithSpec (8), ReverseArrowSpec (19), SourceSinkSpec (6) |
| 6 | AggregateWithBoundarySpec (12), AsyncCallbackSpec (9), EagerFutureSinkSpec (15), FlowDelaySpec (26), FlowDropWithinSpec (2), FlowFoldAsyncSpec (21), FlowFromFutureSpec (7), FlowFutureFlowSpec (24), FlowGroupedWithinSpec (20), FlowIdleInjectSpec (11), FlowInitialDelaySpec (3), FlowMapAsyncPartitionedSpec (24), FlowMapAsyncSpec (30), FlowMapAsyncUnorderedSpec (22), FlowMapWithResourceSpec (23), FlowScanAsyncSpec (19), FlowTakeWithinSpec (2), FlowThrottleSpec (28), FlowWithContextLogSpec (6), FlowWithContextSpec (11), FlowWithContextThrottleSpec (10), GraphStageTimersSpec (6), LazyFlowSpec (15), LazySinkSpec (1), LazySourceSpec (33), RestartSpec (36), RetryFlowSpec (27), SinkForeachAsyncSpec (7), SourceWithContextSpec (18), TickSourceSpec (8), TimeoutsSpec (30), UnfoldResourceAsyncSourceSpec (21), UnfoldResourceSourceSpec (11), WithContextUsageSpec (5) |
| 7 | FlowConcatAllLazySpec (6), FlowConcatAllSpec (9), FlowFlatMapConcatParallelismSpec (9), FlowFlatMapPrefixSpec (35), FlowFlattenMergeSpec (26), FlowGroupBySpec (23), FlowMergeAllSpec (4), FlowPrefixAndTailSpec (16), FlowSplitAfterSpec (11), FlowSplitWhenSpec (13), SubInletOutletSpec (8), SubstreamSubscriptionTimeoutSpec (3) |
| 8 | BoundedSourceQueueSpec (12), FlowKillSwitchSpec (18), FlowMonitorSpec (7), FlowSwitchSpec (16), FlowWatchTerminationSpec (6), HubSpec (55), QueueSinkSpec (16), QueueSourceSpec (30) |
| 9 | ActorRefBackpressureSinkSpec (10), ActorRefBackpressureSourceSpec (5), ActorRefSinkSpec (3), ActorRefSourceSpec (18), FlowAskSpec (11), FlowLogSpec (10), FlowLogWithMarkerSpec (10), FlowWatchSpec (3), StageActorRefSpec (11) |
| 10 | ByteStringParserSpec (5), CoderSpec (18), CompressionSpec (3), CompressionWithoutZstdSpec (1), DeflateAutoFlushSpec (0), DeflateSpec (1), FileSinkSpec (10), FileSourceSpec (12), FramingSpec (16), GzipAutoFlushSpec (0), GzipSpec (5), GzipWithCustomCompressionLevelSpec (4), InputStreamSinkSpec (20), InputStreamSourceSpec (9), JsonFramingSpec (37), OutputStreamSinkSpec (8), OutputStreamSourceSpec (10), TcpSpec (28), TlsEngineSelectionSpec (2), TlsGraphStageCancellationSpec (3), TlsGraphStageEdgeCasesSpec (14), TlsGraphStageIsolatedSpec (36), TlsSpec (8), TlsTransportBackpressureSpec (1), TlsTransportOutputCancelSpec (16), ZstdAutoFlushSpec (0), ZstdSpec (24) |
| 11 | StreamRefsSpec (27) |
| 12 | ActorFlowSpec (9), ActorSourceSinkSpec (6), MapAsyncPartitionedSpec (22), MaterializerForTypedSpec (4), PubSubSpec (2) |
| Java DSL | ActorFlowCompileTest (0), ActorSourceSinkCompileTest (0), AttributesTest (6), CustomGuardianAndMaterializerTest (3), FlowLogWithMarkerTest (0), FlowTest (98), FlowThrottleTest (1), FlowUnfoldAsyncTest (1), FlowWithContextTest (4), FlowWithContextThrottleTest (1), FramingTest (1), GraphDslTest (11), InputStreamSinkTest (1), JavaFlowSupportCompileTest (1), JsonFramingTest (1), KillSwitchTest (3), LazyAndFutureFlowTest (3), LazyAndFutureSourcesTest (6), OutputStreamSinkTest (1), OutputStreamSourceTest (1), RetryFlowTest (4), RunnableGraphTest (2), SetupTest (3), SinkAsJavaSourceTest (1), SinkTest (25), SourceRunWithTest (0), SourceTest (127), SourceUnfoldTest (0), SourceWithContextTest (3), SourceWithContextThrottleTest (1), StageTest (1), StreamAttributeDocTest (1), StreamTest (0), TcpTest (3) |
| JVM-specific | DslConsistencySpec (2), DslFactoriesConsistencySpec (1), ForComprehensionsCompileSpec (7), SinkAsJavaStreamSpec (7), SourceLocationAttributeSpec (1), StreamAttributeDocSpec (1), StreamConvertersSpec (25), TLSUtilsSpec (5) |
| Reactive Streams interop | FlowPublisherSinkSpec (2), PublisherSinkSpec (3), SourceFromPublisherSpec (1), SubscriberSinkSpec (1), SubscriberSourceSpec (1) |
| TCK | CancelledSinkSubscriberTest (0), ConcatTest (0), EmptyPublisherTest (0), FanoutPublisherTest (0), FilePublisherTest (0), FlatMapConcatDoubleSubscriberTest (0), FlatMapPrefixTest (0), FlattenTest (0), FoldSinkSubscriberTest (0), ForeachSinkSubscriberTest (0), FusableProcessorTest (0), FuturePublisherTest (0), GroupByTest (0), InputStreamSourceTest (0), IterablePublisherTest (0), IterablePublisherViaJavaFlowPublisherTest (0), MapTest (0), MaybeSourceTest (0), PrefixAndTailTest (0), SingleElementSourceTest (0), SinkholeSubscriberTest (0), SplitWhenTest (0), TransformProcessorTest (0), VirtualPublisherTest (0) |
