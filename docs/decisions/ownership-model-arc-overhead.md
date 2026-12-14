# Design Decision: Ownership Model (Eliminating Excessive `Arc` / `Shared` Overhead)

English | [日本語](ownership-model-arc-overhead.ja.md)

Status: **accepted (2026-11-11, direction approved by user)**.
**Revision (2026-11-26, owner approved)**: Permitted per-actor mailbox containers (including manually driven dispatchers, required for multi-threaded execution) as an explicit hot-path `Arc` exception. Scope and conditions are documented in the [Revision (2026-11-26)](#revision-2026-11-26-cell-actor-mailboxes) section below.
Basis: spike benchmarks (single ownership + handle types are roughly an order of magnitude faster), baseline measurements of legacy code, and edge-by-edge cycle resolution analysis. Remaining reservations (shard-boundary cost, mailbox capacity policy, scheduler semantics) are listed at the end; revisit this decision only if those disprove the premises.

## Problem Statement (User)

Legacy `fraktor-rs` has heavy `Arc` / `Rc` overhead and needs a cleaner ownership design.

## Legacy Measurements (`fea328f`, under `modules/`, grep-based)

| Pattern | Files | Occurrences |
|---|---|---|
| `ArcShared` | 454 | 3,301 |
| `Shared<...>` | 411 | 1,528 |
| `SpinSyncMutex` | 202 | 1,685 |
| `SpinSyncRwLock` | 14 | 74 |
| `Arc<...>` (direct) | 41 | 133 |
| `Rc<...>` (direct) | 1 | 1 |

Interpretation: shared ownership + interior mutability became the **default structure** rather than an exception. Clippy's `disallowed-types` rule forbidding direct `Arc` / `Rc` / `std::sync::Mutex` pushed everything into `ArcShared` / `SpinSyncMutex` wrappers, putting atomic reference counting and lock acquisition on every hot path (spawn, `tell`, supervision, DeathWatch).

## Root Causes

- On the JVM, Pekko shares references cheaply via GC. Translating its cyclic object graph (`System <-> Cell <-> Mailbox <-> Ref`) directly into Rust turns every cycle and shared edge into `Arc + Mutex`.
- Legacy conventions (`Shared` wrappers for interior mutability, CQS, `with_write` atomicity for TOCTOU) reinforced lock-based sharing.
- Therefore, translating the JVM object graph verbatim is the root cause; micro-optimizing individual clones cannot solve it.

## Candidate Directions

### A. Cut Ownership at Execution Boundaries (Primary Candidate)

- The dispatcher/executor **exclusively owns** `ActorCell` and actor instances; mailboxes own messages, and the execution loop drives them via `&mut` without locks or refcounts.
- Make `ActorRef` a lightweight handle (sender clone or `Copy` `(system, actor_id)` resolved via a registry) so cloning a ref performs no atomic ops.
- Store parent-child and supervision ownership in the tree/registry; children hold only parent IDs/handles, not `Arc`s.
- Represent DeathWatch and EventStream subscriptions as registry tables rather than retained references.

### B. Confine `Arc` to Boundaries

- Budget `Arc` strictly to low-frequency control-plane sharing (system boundaries, extension registry, config) and forbid it on hot paths (`cell`, `mailbox`, `ref`, message delivery), enforceable by `syn-check`.

### C. Leverage Single-Threaded Execution

- When a dispatcher pins actors to a thread, intra-shard structures need only `Rc` or plain ownership, reserving `Arc` for `Send` boundaries.

## Resolving Reference Cycles (2026-11-11 Analysis)

Conclusion: most cycles are resolvable because **references** form cycles, not **ownership**. Reclassify every cyclic edge into ownership, handle, weak reference, or channel.

Confirmed direction: prefer single ownership + handle types wherever possible, reserving `Arc`/`Rc` for truly unavoidable sharing.

### Edge-by-Edge Resolution

| Pekko / Akka Cycle | Reclassified Edge |
|---|---|
| `ActorRef -> Cell`, `Cell` constructs its own `Ref` | `Ref` is a handle (`id` + generation); `Cell` stores only its own `id` by value. |
| Parent `Cell ->` child `Cell`s, child `->` parent (`context.parent`) | Executor ownership table owns all cells; children hold a `Copy` parent handle resolved via the executor. |
| `Actor <-> ActorContext` | Actors do not store `Context`; the executor lends `&mut Context` during invocation. |
| `ActorSystem <-> Guardian / Scheduler / Extensions` | Low-frequency control plane (`Arc` within budget), or eliminate back-edges by giving Scheduler a send handle to the executor. |
| DeathWatch (watcher `<->` watched) | Stored in the ownership table (`watched id -> watcher ids`); notified on termination. |
| EventStream / EventBus subscriptions | Subscription table held by the owner; subscribers stored as handles. |
| `Dispatcher <-> Cell` | Cell holds only a dispatcher ID/handle; executor schedules through its ownership table. |

### Where `Arc` / `Rc` Still Belongs

- Control-plane sharing: config, extension registry, connection pools (remote / persistence journals).
- Cross-thread senders: inter-shard channel `Sender`s confined to boundaries.
- Back-edges requiring live checks: `Weak` references without strong cycles.
- `Rc` strictly within single-threaded shards; `Arc` across shards.
- Per-actor mailbox containers for cell actors (including manually driven dispatchers, required for multi-threaded execution), added in the 2026-11-26 revision below.

### Principles

- Ownership forms a tree or ownership table; only references may form cycles.
- Represent references as value handles by default; replace pointer back-edges with `Weak` or channels.
- Govern `Arc`/`Rc` by an explicit allowlist and keep them off hot paths (`cell`, `mailbox`, `ref`, delivery), with the sole hot-path exception of mailbox containers added in the 2026-11-26 revision.

## Relationship to Pekko Tests

Ownership is an internal design choice; Pekko tests specify observable semantics only. Keeping tests as the oracle lets Rust choose its own ownership model freely.

## Spike 1 Results (2026-11-11)

Executed outside the repository (disposable spike code on a shared-CPU VM, `rustc` stable 1.99.1, `std` only, single-threaded). Scenario: spawn `N` counter actors, send `+1` `M` times each, assert sum equals `N * M`.

- **Impl 1 (Full `Arc`)**: `Arc<Mutex<Cell>>`, `ActorRef` clones `Arc`, atomic refcount + lock per `tell`.
- **Impl 2 (Single Ownership + Handle)**: executor owns `Vec<Cell>`, `ActorRef` is a `Copy` `usize` index, `tell` enqueues and the loop drains via `&mut`.

Measurements (`N=100`, `M=10,000`, 1M messages total, median of 5 runs across 3 process launches):

| Launch | Full `Arc` | Single Ownership + Handle |
|---|---|---|
| Run 1 | 80.58 ms (12.4M msg/s) | 5.48 ms (182.5M msg/s) |
| Run 2 | 44.50 ms (22.5M msg/s) | 5.68 ms (176.2M msg/s) |
| Run 3 | 50.30 ms (19.9M msg/s) | 7.26 ms (137.7M msg/s) |

`N=1,000 / M=1,000` showed the same gap (48.98 ms vs. 5.60 ms): **single ownership is ~7–15x (~1 order of magnitude) faster**.

Allocations: Full `Arc` performed `N+1` `Arc` allocations (one per spawned cell). Single ownership performed 3 allocations regardless of `N`, though that included a single ~16 MB `with_capacity(N * M)` mailbox pre-reservation (`O(1)` allocation count vs. large reserved memory—a capacity-policy tradeoff). Per-message allocations were zero in both implementations; the speed gap came from atomic refcounts + locks vs. queue operations.

### Conclusions and Reservations

- Adopt **single ownership + handle types** as the baseline; confine `Arc` to boundaries and low-frequency control plane.
- Reservations: (1) single-threaded only (multi-threaded contention and shard-boundary cost unmeasured); (2) trivial increment workload exaggerates ratio; (3) pre-reserved mailbox capacity favored Impl 2; (4) sync `tell` vs. queued drain differ in latency profile.

## Spike 2 Results (2026-11-11, Testing Reservations 1 & 3)

### Experiment A: Mailbox Capacity Policy (`N=100`, `M=10,000`, 1M total)

| Strategy | Time | Peak Retained Memory (approx.) |
|---|---|---|
| A1 Global queue + pre-reserve | 4.9–10.2 ms | ~16.0 MB |
| A2 Global queue + no pre-reserve | ~4.8 ms | ~16.8 MB |
| A3 Per-cell + no pre-reserve | ~4.4 ms | ~13.1 MB |
| A4 Per-cell + cap 1024 (sender backpressure) | ~4.1 ms | ~0.82 MB (bounded) |

- Pre-reservation gave no speed advantage (all strategies ran in 4–5 ms); the difference is bounded memory.
- **Default direction**: per-cell bounded mailbox (configurable cap) with backpressure, matching Pekko semantics and bounding retained memory; do not use bulk pre-reservation by default. Exact defaults and overflow semantics follow Pekko mailbox tests. A4's fastest runtime is attributed to batch-drain locality rather than the cap itself; do not conclude that bounded mailboxes are inherently faster.

### Experiment B: Shard-Boundary Cost (1M total, `std::sync::mpsc` across shards)

Throughput degraded monotonically from 0% to 100% cross-shard traffic (~9–14x at `S=2`, ~28–30x at `S=4`), yielding ~40–80 ns per cross-shard send (same order as `Arc + Mutex`). Even at 50% cross-shard traffic, throughput (37–52M msg/s) stayed above full `Arc` (12–22M msg/s).

- **Conclusion 1**: Placement matters more than shard count—as a principle, co-locate children on the same shard as their parent and place frequently communicating actors together.
- **Conclusion 2**: Supports a custom sharded executor with local queues and swappable boundary channels over spawning one Tokio task per actor, though the execution-platform decision itself remains open here.
- **Caveats**: Measurements ran on a shared ~1.5-core VM (read trends rather than absolute numbers) with separated send and receive phases unlike real runtime interleaving. Boundary batching is expected to reduce the ~40–80 ns/msg cost, but remains unverified.

### Remaining Reservations

- Whether scheduler semantics can be reproduced with the send-handle model (to be checked in the first vertical slice).
- Default mailbox capacity and overflow semantics (to be determined via Pekko mailbox tests).
- Batching gains across shard boundaries (unverified; measure if needed).

## Revision (2026-11-26): Cell Actor Mailboxes

Decided by: Owner (2026-11-26, approved). Background in `docs/design/issue-234-multithread-executor.md` ([Issue #234](https://github.com/fraktor-io/fraktor-rs/issues/234), [PR #236](https://github.com/fraktor-io/fraktor-rs/pull/236)) §3.4 and §9.2 (D2).

### Rationale

Running one `ActorSystem` across multiple threads requires any thread to enqueue into any actor's mailbox and any thread to run that actor (matching Pekko's thread model). Pure handle lookup would require locking and querying a concurrent `id -> mailbox` table plus generation checks on every `tell`. Granting an `Arc` exception solely for mailbox containers avoids per-delivery table lookups.

### Scope of Exception

- Permitted solely for **per-actor mailbox containers** (`Arc<Mailbox>`, budget: 1 `Arc` per actor, including `kernel::sync::Arc` and `portable_atomic_util::Arc` on no-CAS targets such as `thumbv6m` / RP2040; build support tracked in [Issue #243](https://github.com/fraktor-io/fraktor-rs/issues/243)).
- `ActorRef` for cell actors may hold `Arc<Mailbox>` as its delivery target while preserving equality/hashing by `id` and generation only.
- `ActorCell` internals (behavior, state, child table) remain exclusively owned inside one slot of the mailbox and are dropped on stop.
- Applies uniformly to all cell actor mailboxes, including single-threaded manually driven dispatchers (`ActorSystem::new`).
- Does not authorize additional `Arc`s in `cell`, `ref`, or delivery paths; parent-child, DeathWatch, and subscriptions remain in ownership/registry tables.

### Conditions

| # | Condition | Verification Point |
|:---|:---|:---|
| 1 | 1. Never clone mailbox `Arc` per processed message; clone once per scheduling reservation (`idle -> scheduled`), keeping sender-handle clones in `Envelope` at current `ActorRef` clone counts. 2. Per-message atomic ops must not exceed the baseline (4 `Arc` clones across target and sender handles), verified by a Stage 3 clone-counting test. | Stage 3 (clone-counting test) |
| 2 | Back-edges from mailbox to dispatcher, system, and dead letters must use `Weak` or IDs (no strong cycles). | Stage 3 type design |
| 3 | Closing a mailbox must drain its private queue to dead letters to break `Envelope` sender (`ActorRef -> Arc<Mailbox>`) cycles. | Stage 3 |
| 4 | Tests must verify mailbox deallocation after termination (`Arc::strong_count` or `Weak::upgrade().is_none()`). | Stage 3 exit criterion |
| 5 | Measure and report single-threaded throughput (never blocking progress on speed per `docs/decisions/pekko-semantics-first.md`), comparing against the ~80–100 ns/msg baseline including high actor counts per §7.5. | Stages 1, 3, 4, 5 |

Conditions 2–4 are correctness gates (halt and escalate to the owner if violated). Condition 1 is verified in Stage 3 tests; if not met, report both the measured counts and the reason to the owner through the reviewer. Condition 5 is measurement and reporting only.

### Out of Scope (Unchanged by This Revision)

- Stage 1 control-plane `Rc -> Arc` conversions (`ActorSystem`, `WeakActorSystem`, `EventStream` config, `ActorEventBus` subscription table) stay outside the per-message hot path, with two noted points:
  - `WeakActorSystem::upgrade` runs per message only in testkit driving and `attach_wait_driver` ask waits (currently testkit-only); production loops (`run_until_idle`, `run_one`, `ManualExecutor`, thread pool) hold strong references (§2.4, §7.2, measured in §7.5 S3).
  - `ActorEventBus` removes locks from the steady-state `publish` path in Stage 1: the bus owns the subscription table directly (`&mut self`), sharing only the watched-subscriber set, a pending-removal list, and an `AtomicBool` flag via `Arc<spin::Mutex<...>>`. In the termination callback, if the weak `shared` handle cannot be upgraded (or the subscriber is not in the watched set), it returns early without emitting a debug event or queueing a removal. Only when the subscriber is removed from the watched set does it emit the debug event (if the weak `event_stream` handle upgrades and `debug` logging is enabled, at the same timing as before), enqueue the removal into the pending-removal list, and set the flag. `publish`, `subscribe`, and `unsubscribe` first read the flag with `Acquire` ordering and acquire the lock to drain the pending-removal list only when the flag is set; steady-state `publish` performs a single `Acquire` load with zero locks and zero `Arc` ops (§2.4).
