# Design: preventing lock re-entry deadlocks structurally (#1286, #1293, #1294)

English | [日本語](./issue-1286-1293-1294-lock-reentry.ja.md)

This document covers [#1286](https://github.com/fraktor-io/fraktor-rs/issues/1286) (consolidating direct `spin::Mutex` uses onto the port), [#1293](https://github.com/fraktor-io/fraktor-rs/issues/1293) (compile-time errors via key types), and [#1294](https://github.com/fraktor-io/fraktor-rs/issues/1294) (runtime detection with diagnostic panics). It collects the evidence needed to choose their order and staging without rolling out production changes. Prototypes live in `tools/lock-discipline-trial/`, and production code is untouched. Counts were taken on `main` `4abe8061a` and measurements on `main` `26e8f7b94`.

## 1. Conclusion

- **Every prior re-entry bug except #1191 was the same execution context re-acquiring the same lock (§2).** #1191 was contention with another context, not re-entry. There have been no cross-thread lock-order inversions (A holds L1 waiting for L2 while B holds L2 waiting for L1).
- **#1294 (runtime detection) catches that entire class.** Instead of hanging, it panics with the lock name, the re-entry call site, and the holding call site. Overhead is 2.6 to 3.7 ns per uncontended acquisition and +6 to 11 ns under 4-thread `std` lock contention (§6). Public APIs stay unchanged. Placing detection inside `LockCell` covers every lock routed through the port at once. Three things remain outside its reach: locks that bypass the port (testkit's `std::sync::Mutex` in #1284 and user mutexes in #1229), hosts that return no context ID (the `no_std` default, §4.3), and contention with another context (#1191).
- **#1293 (key types) turns kernel re-entry and order violations into compile errors (§5).** Making it effective requires threading keys through public APIs, diverging from Pekko's API shape. Roughly 400 functions acquire locks directly. Among past bugs, #1282, #1283, and #1285 are caught at compile time only if public APIs accept keys; without public keys, keys catch nothing that runtime detection does not already catch. Broad rollout is not recommended.
- **#1286 (port consolidation) determines the reach of #1294.** Locks that do not pass through the port cannot be checked.
- The recommended sequence is **#1286 Stage 1 -> #1294 -> #1286 Stages 2 to 4 (each migrated lock gains detection immediately)**. Keep #1293 as a prototype and revisit it for a specific subsystem only if lock-order inversion actually occurs.

| Proposal | Cost | Effect | Recommendation |
|:---|:---|:---|:---|
| #1286 Stage 1 (`RawLock::try_lock`, #1191 and #1229 sites) | Adds one required method to the port trait (2 production impls, 3 kernel test impls, 1 loom test impl); migrates 3 sites | Brings loom and adaptor locks to those 3 sites | Do first |
| #1294 detection (owner record inside `LockCell`) | About 100 lines in kernel `sync` (estimated from prototype); adds one name argument to `LockCell::new` (14 sites today); +2.6 to 3.7 ns uncontended, +6 to 11 ns contended on `std` | Same-context re-entry on any port-backed lock becomes a named panic instead of a hang; enabled in release builds too | Second |
| #1286 Stages 2 to 4 (migrate remaining direct `spin::Mutex` sites) | Converts 35 constructions and 183 acquisitions to closed-interval form, staged by obstacle type (§3.3) | Each migrated site gains detection and adaptor locks | Third, stage by stage |
| #1293 keys | Adds a key parameter to roughly 400 locking functions and their callers; changes 41 public function signatures | Turns kernel re-entry and order violations into compile errors; user closures remain invisible unless APIs accept keys | Do not expand; revisit per subsystem only if order inversion occurs |

## 2. Past bugs and how each mechanism performs

| Bug | Pattern | Lock owner | #1266 syntax rule | #1294 detection | #1293 keys |
|:---|:---|:---|:---|:---|:---|
| #1282 `Switch` | User action mutates the same `Switch` | Kernel (direct `spin::Mutex`) | Caught | Catches it (`the_switch_shape_of_1282_panics_with_the_name`), though upstream allows re-entry so the actual fix is #1282's re-entrant monitor | Catches it if public API accepts a key (`Key` compile_fail) |
| #1283 `Index` | Comparator or `Clone` reads the same `Index` | Kernel (direct `spin::Mutex`) | Caught | Catches it once `Index` moves to `LockCell` | Only if public API accepts a key |
| #1285 `FsmHandle`, `ActorHandle` | State `Clone` or similar touches the same handle | Kernel `test_support` (direct `spin::Mutex`) | Caught | Catches it after migration | Only if public API accepts a key |
| #1284 testkit | Filter and `with_inner` closures called under lock | testkit (`std::sync::Mutex`) | Caught | Does not reach (bypasses port) | Does not reach |
| #1229 `CoordinatedShutdown` | Notifier calls `wake` while holding a mutex read by the future, and `wake` polls inline | User mutex | Invisible to syntax | Cannot reach user mutexes; catches only the case where `poll` inside `wake` re-acquires the same kernel lock held by the notifier. Holding kernel lock A and user mutex B across `wake` where `poll` re-acquires B still hangs on B | `wake` cannot take a key; re-acquiring the root key panics at runtime (`a_waker_that_locks_on_the_waking_context_panics`); does not reach user mutexes |
| #1191 permit | Send from another thread tries to take the permit and panics with `already borrowed` | Kernel permit | Out of scope | Out of scope; contention with another context (design D5), not re-entry | Out of scope |

Keeping user closures out of locks is the job of the #1266 syntax rule and structural fixes that move closures outside locks. Detection and keys are safety nets for anything that slips through. The real fix for #1229 is making `wake` only enqueue work. In the key prototype, `wake` has no key and cannot acquire a keyed lock directly, pushing designs toward mark-only wakers (`a_waker_that_only_marks_returns`).

## 3. #1286: consolidating onto the port

### 3.1 Current inventory

Counting method: `cargo run --manifest-path tools/lock-discipline-trial/Cargo.toml --example lock_inventory`. Scans non-test files under `crates/actor/kernel/src` (excluding `*_test.rs` and `kernel/tests/`) after stripping `//` comments. `test_support/` ships when the `test-support` feature is enabled, so it is counted in a separate row. The full per-file table is in Appendix A.

| Category | Files | `spin::Mutex` mentions | `spin::Mutex` constructions | `spin::Once` constructions | `LockCell` (factory passed) | `LockCell` (direct `SpinLockFactory`) | `spin` acquisitions | `LockCell` acquisitions |
|:---|---:|---:|---:|---:|---:|---:|---:|---:|
| Product | 27 | 70 | 36 | 4 | 10 | 4 | 186 | 315 |
| `test_support` | 3 | 3 | 4 | 0 | 0 | 0 | 39 | 0 |

Excluding the port's own spin lock implementation (1 construction and 2 acquisitions in `spin_lock_factory.rs`, plus 1 acquisition in `sync.rs`), the migration target is 35 constructions and 183 acquisitions.

The "30 files, 73 occurrences" count from #1264 matches the comment-stripped `spin::Mutex` mention count (70 in product across 27 files plus 3 in `test_support` across 3 files). Because mentions include type annotations and parameters, migration effort is better measured by constructions (35 and 4) and acquisitions (183 and 39); 12 files import `use spin::Mutex;` and call `Mutex::new`, which counts as only one mention.

Four `LockCell` instances (`ExecutorState` in `executor_value.rs`, `error_cause.rs`, `scatter_gather_reply.rs`, and `scatter_gather_request.rs`) use the port type but call `SpinLockFactory.new_lock()` directly, so adaptor locks never reach them.

### 3.2 `RawLock::try_lock`

`RawLock` uses closed-interval locking (`lock(&self, section: &mut dyn FnMut())`) and does not return a guard because `dyn` dispatch cannot expose a guard type. Non-blocking acquisition uses the same shape.

```rust
pub unsafe trait RawLock: Send + Sync {
  fn lock(&self, section: &mut dyn FnMut());
  /// Runs `section` and returns true if the lock is free now; returns false
  /// at once, without running it, if any context holds it.
  fn try_lock(&self, section: &mut dyn FnMut()) -> bool;
}
```

No default implementation is possible (falling back to `lock` would block). Adding a required method updates every implementor: `SpinRawLock` (kernel), `StdRawLock` (adaptor-std), `StdLockFactory`, `HookedRawLock`, and `CheckedLock` (kernel tests), plus `LoomRawLock` in `tools/kernel-loom-tests` (#1289). Public API changes are checked with `scripts/pub_api_diff.py`.

`kernel/sync.rs`'s `lock` panics with `already borrowed: re-entrant or concurrent use` when `try_lock` fails. Its callers are the `GatedExecutor` permit and 5 sites in `actor_event_bus.rs`, panicking on cross-context contention as well (D5). After migration, panicking with the same message when `RawLock::try_lock` returns `false` preserves semantics. Because this panic covers contention as well as re-entry, it stays separate from #1294 detection. #2454 removed the 5 sites of `actor_event_bus.rs`: a subscriber may stop on a pool thread while the bus is in use, so the bus must not refuse either of them. It now waits for a `LockCell` that guards only the pointer to its subscriptions.

The `GatedExecutor` permit currently passes its guard across functions (`take_permit` returns `spin::MutexGuard` to `with_permit` in `executor_value.rs`). In closed-interval form, `with_permit` runs inside `take_permit`'s closure. The #688/#689 re-entry vs. cross-context distinction and `already borrowed` panic (D5) remain identical when `try_lock` returns `false`. Termination callback placement is also preserved: today `with_permit` clears the owner record and drops the permit before running `run_callbacks` (`executor_value.rs` after `drop(permit)`). In closed-interval form, callbacks are only extracted inside the section and executed after leaving it; running them inside would panic with `already borrowed` if a callback entered `Executor::lend` (for example via `register_on_termination`) while the permit is still held.

### 3.3 Staging

Stages are grouped by obstacle type, and each stage closes with unit tests and loom scenarios for its migrated sites.

| Stage | Scope | Obstacle | Approach |
|:---|:---|:---|:---|
| 1 | `GatedExecutor` permit (#1191); `driver` and `reason` in `CoordinatedShutdown` (#1229) | Permit passes its guard across functions; `GatedExecutor::new` is `const fn` | Convert to closed-interval form (§3.2); pass factory when constructing `Executor` |
| 2 | Types constructed inside the system where a factory is in scope (`dead_letters_shared`, `shared_trampoline`, `dispatcher_task_executor`, `routed_endpoint`, `task_holder`, `ask_protocol`, remainder of `coordinated_shutdown`, `termination_future`, and 5 sites in `executor_value`) | None | Pass `&dyn LockFactory` from the constructor |
| 3 | The 4 `LockCell` sites calling `SpinLockFactory` directly | Factory not yet plumbed to construction sites | Same as Stage 2 |
| 4 | Public types constructed by users without a factory (`Switch`, `Index`, `EventStream`, `EventStreamBus`, `ActorEventBus`, `AtomicCancellable`, `Fsm`, `LightArrayRevolverScheduler`) and 3 `test_support` sites | `pub fn new` has no factory parameter | Wrap in `LockCell` defaulting to `SpinLockFactory`; detection lives in `LockCell` (§4.2) so it still applies. `Switch` becomes a re-entrant monitor in #1282 and drops out of scope |
| Not migrated | 4 `spin::Once` sites; `const fn` constructors in `wait_drivers`, `reservation_tracker`, `GatedExecutor` | One-time init; `const fn` | `Once` cannot re-enter unless its init reads itself; either drop `const fn` in Stage 1 or document why it stays |

The split between Stages 2 and 4 depends on whether the system or the user constructs the type, estimated from Appendix A's `pub fn ctor` column and visibility and verified at each stage's start.

As Stage 0, Appendix A's count can be turned into a gate that fails if direct `spin::Mutex` usage grows. Because that blocks other PRs, it required owner approval. The owner approved adding it (2026-12-08); the check is #1979 (PR #1982), not yet merged as of 2026-12-08 pending CI retrospective.

### 3.4 Migration results and non-migrated list (2026-12-08)

In practice, Stage §3.3 work was grouped by responsibility starting from files not touched by open PRs (decided 2026-12-07), so PRs do not map 1:1 to §3.3 stages. Merged PRs are listed below.

| Group | PR |
|:---|:---|
| `CoordinatedShutdown`, `TerminationFuture`, shutdown watcher (#1229 sites, with loom negative control rejecting the #1229 pattern) | #1652 |
| `DeadLettersShared`, `SharedTrampoline`, `TaskHolder`, `Index`, `AtomicCancellable`, `LightArrayRevolverScheduler`, FSM timer table, `test_support` shared state, `ActorEventBus` | #1637 |
| `EventStreamBus`, `ReentrantGuard` | #1667 |
| `EventStream` `setup`, shared actor MDC | #1809 |
| `RoutedEndpoint`, `DispatcherTaskExecutor` `event_stream`, synchronous `set_state` `data` | #1736 |
| System type tables (`control_messages`, `not_influence_receive_timeout`) | #1741 |
| Remaining unsubscriber debug recipients | #1745 |
| Actor termination callback container | #1755 |
| Synchronous `set_state` reply | #1838 |
| System `event_sink` | #1928 |
| `UnstartedQueue`, `ExecutionContextExecutor` | #1946 |
| ScatterGather reply sink | #1961 |
| `WaitDrivers`, `ReservationTracker` | #1970 |
| `static` `REPORTING` (`dispatch_failure_reporting.rs`) and `WAITING_HOLDS` (`gated_executor.rs`) | #1962 |

`wait_drivers` and `reservation_tracker`, listed as "Not migrated" in §3.3 for `const fn`, had no callers in `static` or `const` contexts, so `const fn` was dropped and both were migrated (#1970).

`REPORTING` and `WAITING_HOLDS` remain `static` because both share per-execution-context state across systems or `EventStream` instances (`REPORTING` routes nested reports across streams to stdout when `report_from` obtains the same context ID, and publishes the first nested report when no context ID exists or boundaries assign distinct IDs; `WAITING_HOLDS` enforces W1 to prevent cyclic waits across two systems). Adding `StaticLockCell<T> = LockCell<T, SpinRawLock>` and `const fn new_static` to `LockCell<T, L = Box<dyn RawLock>>` brought `LockCell::with` (re-entry panics with lock name and both `OwnerRecord`/`held_at` sites) to both statics without changing the public port API (#1962). Because `SpinRawLock` reuses the existing `RawLock` impl, `no_std`/`thumbv7em` compatibility and `syn-check` `lock-callback` (zero allows) stay intact with zero runtime branches or size growth on `LockCell<T>`.

Two files remain unmigrated: `ask_protocol.rs` (modified by open PR #1721) and `dispatcher_pool.rs` (modified by open PR #1843). Both will migrate after those PRs merge.

The following four items are excluded from migration. When Stage 0 (#1979, PR #1982) lands, it will exempt only these four. As of 2026-12-08, Stage 0 is not yet on `main` or in `scripts/check_fast_gates.sh` (awaiting owner-approved rollout), so no gate yet blocks other direct `spin::Mutex` uses. Adding entries to this exclusion list requires owner approval.

| Location | Category | Reason | Tracking issue |
|:---|:---|:---|:---|
| `kernel::sync::lock` | Definition | The helper itself that takes a direct `spin::Mutex` and panics with `already borrowed` on failure; used only by permit | (with permit) |
| `SpinRawLock` (`kernel/sync/spin_lock_factory.rs`) | Definition | The spin-based implementation of port `RawLock` used by default in `LockCell` | — |
| `GatedExecutor` permit | Not yet migratable | Passes the guard across functions while running user work; making it a `LockCell` closed interval runs user work inside `LockCell` and triggers #1266 `lock-callback` | #1737 |
| `FsmControl::SetState` `data` (public `test-support` enum) | Not yet migratable | Public enum field cannot expose crate-private `LockCell` | #1963 |

`spin::Once` is not a mutex and stays unmigrated per §3.3. `critical_section::Mutex` in `id_allocator.rs` is a critical section for targets without 64-bit atomics, not a spin mutex, and is out of scope.

## 4. #1294: runtime detection

### 4.1 Recording the owner

`OwnerRecord` (`tools/lock-discipline-trial/src/owner_record.rs`) stores the owning context ID in a single atomic. Only the owning context writes its own ID and clears it before releasing. Therefore, if a context reads its own ID, it already holds the lock further up the call stack; another context may read a stale ID or "none", but never its own ID. This is the same argument as `GatedExecutor::is_held_by` (#688).

`OwnerCheckedLock` (`owner_checked_lock.rs`) compares the record against the caller's ID before locking. On a match, it panics immediately with the lock name without touching the inner lock. `RawLock`'s contract already permits nested `lock` to panic or hang and forbids entry, so the contract stays unchanged. If the section unwinds, the record is cleared (`an_unwound_section_frees_the_owner_record`).

Context IDs come from `ExecutionHost::context_id` (`context.rs`), matching production. Prototype tests and benchmarks link `tools/kernel-test-host`, exercising the same thread-local path as the `std` adaptor.

### 4.2 Placement

The prototype explores two placements. `OwnerCheckedLockFactory` wraps `RawLock`, showing an adaptor can wrap a factory to cover all locks without changing call sites. `CheckedCell` (`checked_cell.rs`) embeds detection inside `LockCell`, which is recommended for production.

- `LockCell::with` is a generic function without `dyn` dispatch, so `#[track_caller]` captures the call site. `CheckedCell` stores `&'static Location` on each acquisition and reports both the re-entry site and the holding site in the panic (`a_reentry_names_both_call_sites`).
- Works regardless of which factory the adaptor passes, including Stage 4 sites defaulting to `SpinLockFactory`.
- Lock names pass through `LockCell::new(lock, name)` without altering `LockFactory::new_lock` or the port trait.

### 4.3 Hosts without context IDs

On hosts where `context_id` returns `None` (the `no_std` default), there is no ID to compare, so the inner lock's behavior is preserved (spinning hangs as before, `a_host_without_context_names_keeps_the_inner_behaviour`). `GatedExecutor` can fall back to `ShardBoundary::reentry_context_id`, but locks have no visibility into boundaries.

On single-context hosts (such as interrupt-disabling critical-section locks), any held lock implies re-entry. The `RawLock` documentation already directs critical-section implementations to check a per-lock flag and panic; such an adaptor handles this in its own lock, independent of kernel detection.

### 4.4 Alignment with #1282

#1282 is moving `Switch` to `ReentrantMonitor` in kernel `sync` (storing owner ID and nesting depth atomically; uncommitted in worktree `arowana` as of 2026-12-06). Both detection (panic on match) and re-entry (increment depth on match) need the same owner record. Because #1282 is expected to merge first, #1294 will extract `ReentrantMonitor`'s owner tracking into `OwnerRecord` shared by both, keeping the same fallback behavior on ID-less hosts.

### 4.5 Case study: typed `StashBuffer` lending (#1312, PR #1313, unmerged as of 2026-12-06)

`StashBuffer` needs `Send + Sync` with only `T: Send` while avoiding `Clone`, `PartialEq`, and user closures under locks. Sharing via `Arc<T>` would require `T: Sync`, whereas per-message `spin::Mutex` hangs if `Clone` calls `contains` on the same buffer.

- The buffer stores each message as a keyed `Option<T>`. Reading takes the entry out under the buffer lock and lends it out, running `Clone`, `PartialEq`, and user closures unlocked. `Drop` returns the entry (including during panic unwinding) and drops it outside the lock if the slot was cleared.
- Reading a lent-out entry again panics with `StashBuffer: the message at position N is lent out ...` instead of hanging, for both same-thread re-entry and cross-thread access.
- Because upstream reads shared values single-threaded, this is listed as an environment difference in `docs/pekko-differences.md`, with regression tests in `crates/actor-testkit-typed/bundle/tests/stash_buffer_lock_test.rs`.

This combines the #1266 structural rule (run user code outside locks) with #1294's diagnostic-panic policy at value granularity, explaining re-entry even after releasing the lock. Because lending requires per-value design, it cannot be applied uniformly to all kernel locks; #1294 detection acts as the net catching anything missed by individual fixes.

### 4.6 Enable in release builds?

Yes. Cost is a few to ~10 ns per acquisition (§6), turning opaque hangs into immediate named panics. Enabling it only under `#[cfg(test)]` would violate the rule against test-only logic in production code.

### 4.7 Production implementation (#1294)

As recommended in §4.2, detection was placed inside `LockCell` (`crates/actor/kernel/src/kernel/sync/lock_cell.rs`).

- Owner tracking is `OwnerRecord` (`kernel/sync/owner_record.rs`), extracted from #1282's `ReentrantMonitor` (§4.4). `LockCell` keeps one next to its lock. `ReentrantCell`, which took the place of `ReentrantMonitor` in #2535, names its holder inside its own closed section. IDs come from `ExecutionHost::context_id`, recording nothing when `None`.
- `LockCell::new(lock, name, value)` accepts a name; the existing 14 sites use `Type::field` (such as `Mailbox::gate` and `SharedTables::inner`).
- `LockCell::with` captures the caller via `#[track_caller]`, records owner and location inside the section, and clears them before release on normal return or unwind.
- Acquisition takes a free lock with `RawLock::try_acquire` first (#2379; before that it tried `RawLock::try_lock`, #1286 Stage 1). The section then runs in the caller's frame, and a guard clears the record and calls `RawLock::release` on normal return or unwind. A lock that only runs closed sections says so in `try_acquire`, and is asked with `try_lock`, as every lock was before. When the lock is held, the cell compares the record against the caller's ID: a match panics with `re-entrant lock` naming the lock and both sites, while a mismatch waits in `lock`. As predicted in §6, waiters no longer read the owner record on every contended lock.
- Enabled in release builds (§4.6).

Regression tests live in `lock_cell_test.rs` (same-context re-entry panics with name and both sites, another thread waits, unwind clears the record, and a negative control showing an unchecked `std` lock hangs on the same re-entry) and MBT replay `lock_owner_mbt_test.rs` for `crates/actor/kernel/specs/impl/lock_owner_impl.qnt`. Replay exercises two contexts across cell acquire, re-entry, return, unwind, and nested monitor acquire/release against real `LockCell` and `ReentrantCell` (`ReentrantMonitor` before #2535). Three negative-control mutants cover skipping record cleanup on unwind, waiter overwriting the record, and monitor not counting depth.

The steps of one acquisition (take, record, clear, release) have a model of their own, `crates/actor/kernel/specs/impl/lock_take_release_impl.qnt` (#2379). `lock_take_release_mbt_test.rs` replays it against the real `LockCell` on a lock that writes the two calls and on one that keeps the defaults. Its negative controls include cells that keep the lock when a section unwinds, clear the record after the release, or run without a record. The measurements below predate #2379.

Re-measurement on production `LockCell` (Apple M4 Pro, 14 cores, 1-minute load average 5.6 to 7.7, 5 runs, median of 15 batches of 2M acquisitions each; baseline is the same `RawLock` closed interval without detection):

| Scenario | Unchecked | `LockCell` (checked) |
|:---|---:|---:|
| Single-threaded, spin | 2.63 to 2.71 ns | 5.44 to 5.58 ns |
| Single-threaded, std | 4.85 to 4.97 ns | 6.54 to 6.62 ns |
| 4-thread contention, spin | 113 to 177 ns | 47 to 75 ns |
| 4-thread contention, std | 21 to 48 ns | 22 to 25 ns |

Uncontended cost is +2.8 ns on `spin` and +1.6 ns on `std`. Under contention, no run was slower with detection. Spin appearing faster with detection is likely due to reduced writes to the contended cache line between `try_lock` failure and `lock` (unverified); contended runs have high variance, so the delta is not measurable.

## 5. #1293: key types

### 5.1 Design

- `Level` represents a lock rank, and `LockAfter<A>` marks ranks acquirable while holding rank `A`. `lock_order!(Driver, Task, Switch)` generates the chain and transitive impls. Because a rank never follows itself, re-acquiring the same lock or two locks at the same rank fails type checking. The prototype makes `LockAfter` public for external crates, which would let callers add reflexive or reverse impls and bypass checking; in the kernel, `LockAfter` must be crate-private with one central `lock_order!`.
- `Key<L>` is proof that no lock after rank `L` is held. It cannot be constructed externally and is neither `Send` nor `Sync`.
- `KeyedCell::with(&self, key: &mut Key<A>, f: impl FnOnce(&mut T, &mut Key<L>) -> R)` extends `LockCell::with` with a key, borrowing the outer key mutably and passing only a rank-`L` key into the section.
- Keys originate from `with_root_key`. Because root acquisition cannot be enforced by types, a context taking the root key twice panics at runtime (`root_key.rs`). Fixed-signature callbacks such as `Waker::wake` and `Drop` cannot receive keys and enter here. Active root-key contexts live in a `spin::Mutex<BTreeSet<usize>>` locked only to insert or remove an ID, with no size cap and no cross-context blocking.

Keys are zero-sized types and build on `no_std` (`thumbv7em-none-eabihf`). Root checking relies on `context_id` and is skipped on ID-less hosts.

### 5.2 `compile_fail` results

Demonstrated by prototype doctests (`cargo test --doc`), each paired with a passing counterpart that removes the violation. Because stable rustdoc does not verify error codes, codes were checked manually.

| Pattern | Result | Passing counterpart |
|:---|:---|:---|
| Acquire same cell with inner key | Error (`E0308`; with one prior rank, rustc reports rank mismatch as type mismatch) | Higher-ranked cell compiles |
| Acquire same cell with outer key | Error (`E0500`, `E0501`: double mutable borrow of key) | Acquiring after section ends compiles |
| Acquire out of order | Error (`E0308`) | Acquiring in order compiles |
| Two distinct cells at same rank (two mailboxes) | Error; ranks cannot distinguish instances (a limitation that rejects non-deadlocking code) | Acquiring one at a time compiles |
| #1282 `Switch` (action mutates same `Switch`) | Error | Action acquiring a later rank compiles |
| Construct key without receiving one (`Waker`) | Error (`E0624`: `Key::new` is private) | Take root key (checked at runtime) |

### 5.3 Cost

- Appendix A counts 400 product functions that acquire locks directly (186 `spin` and 315 `LockCell` acquisitions). This is a text-match approximation: `LockCell` acquisitions match `.with(|` (236 of 238 in `executor_value.rs` were `inner.with(|`), undercounting function pointers passed to `.with(` and overcounting thread-local `.with(|`. Every such function and its transitive callers (uncounted) would gain a key parameter.
- 41 of those functions are public (`Switch`, `Index`, `EventStream`, etc.). Exposing keys diverges from Pekko APIs and adds rows to `docs/pekko-differences.md`.
- User closures called under locks (#1282 to #1285) remain opaque unless public APIs take keys; minting keys internally leaves holes.
- Two locks at the same rank cannot be held together, so operations such as moving between two mailboxes need distinct ranks or unkeyed escapes.
- `'static` closures (registered callbacks) cannot carry keys and must re-acquire the root key, falling back to runtime checks.

### 5.4 Relationship to `LockCell::with`

`KeyedCell` only adds a key parameter to `LockCell`. Offering both unkeyed `with` and keyed `with_key` on the same cell allows calling `with` inside `with_key`, compiling cleanly and hanging at runtime. Migration therefore replaces `LockCell` with `KeyedCell` per cell so every caller of that cell threads a key in one change. A subsystem migration is complete only when every lock it acquires is keyed, including direct `spin::Mutex` sites: for example, the executor holds both `inner` (`LockCell`) and `permit` (direct `spin::Mutex`), calling `inner.with` while holding `permit`, so `permit` must also be keyed to check their order. Consolidating direct `spin::Mutex` onto the port (#1286) is thus a prerequisite for keys. Because keys are zero-sized, passing them should have zero runtime cost. Taking a root key reads the context ID and updates the shared `BTreeSet` under a lock; §6 takes the root key once before the 2M-iteration loop, so root-key cost is not measured and would need benchmarking if taken at every public entry point. `KeyedCell` being ~1 ns slower than `dyn RawLock` in §6 is likely the `Option` closure/result wrapping shared with `LockCell::with` (unverified).

## 6. Benchmarks

Command: `cargo run --release --manifest-path tools/lock-discipline-trial/Cargo.toml --example lock_bench`. Measured on an Apple M4 Pro (14 cores) shared with other work (1-minute load average 24 to 45). Because background load could not be stopped, 5 spaced runs are shown to display variance. Each case increments a counter inside the section and checks the total at the end (added in the last two runs). Values are median nanoseconds per acquisition.

Single-threaded (15 batches of 2M acquisitions):

| Case | 1 | 2 | 3 | 4 | 5 |
|:---|---:|---:|---:|---:|---:|
| Direct `spin::Mutex` | 1.85 | 1.85 | 1.92 | 1.79 | 1.84 |
| `dyn RawLock` (spin) | 2.31 | 2.28 | 2.32 | 2.32 | 2.21 |
| `OwnerCheckedLock` (spin) | 5.62 | 5.54 | 5.56 | 5.58 | 5.74 |
| `dyn RawLock` (std) | 5.85 | 5.76 | 5.86 | 5.88 | 6.02 |
| `OwnerCheckedLock` (std) | 9.10 | 9.06 | 9.17 | 9.11 | 8.66 |
| `KeyedCell` (spin) | 3.38 | 3.41 | 3.41 | 3.39 | 3.38 |
| `CheckedCell` (spin, with location) | 6.94 | 6.61 | 6.94 | 7.10 | 6.92 |
| `host_context()` alone | 2.66 | 2.73 | 2.73 | 2.81 | 2.60 |

Uncontended detection adds +3.2 to 3.5 ns on `spin` and +2.6 to 3.3 ns on `std`. Comparing `LockCell`-shaped types (`KeyedCell` vs. `CheckedCell`) gives +3.2 to 3.7 ns, well above run-to-run variance. Roughly 2.7 ns is reading the context ID (`execution_host()` dynamic dispatch plus thread-local), and the remainder is storing and loading the record.

4 threads contending on one lock (7 batches of 2M acquisitions per thread; wall-clock time divided by total acquisitions):

| Case | 1 | 2 | 3 | 4 | 5 |
|:---|---:|---:|---:|---:|---:|
| `dyn RawLock` (spin) | 60.43 | 93.42 | 43.09 | 41.80 | 48.15 |
| `OwnerCheckedLock` (spin) | 42.51 | 61.04 | 51.08 | 48.28 | 52.75 |
| `dyn RawLock` (spin), reading ID outside section | 44.59 | 81.51 | 61.01 | 25.90 | 47.01 |
| `dyn RawLock` (std) | 16.73 | 9.22 | 10.05 | 12.12 | 11.81 |
| `OwnerCheckedLock` (std) | 17.82 | 20.06 | 20.08 | 18.36 | 18.44 |

- Spin contention medians swing between 26 and 93 ns, swallowing any detection delta ("not measurable"). The control reading the ID outside the section shows the same variance, indicating earlier short runs showing checked spin faster were noise.
- Under `std` contention, detection added +6 to 11 ns in 4 of 5 runs (median 9 to 12 ns rising to 18 to 20 ns). The likely cause (unverified) is cache-line contention from waiters reading the owner record the holder writes. With #1286 `try_lock`, the fast path tries `try_lock` first and checks the record only on failure, leaving only the ID read on uncontended locks.
- Lock acquisitions per message were not measured, so per-message overhead percentage is not reported here and will be measured via mailbox round-trip benchmarks when integrating into production.

## 7. Prototype contents and reproduction

- `tools/lock-discipline-trial/` is a standalone workspace crate unused by production crates.
- `cargo test --locked --manifest-path tools/lock-discipline-trial/Cargo.toml` runs detection tests (8 `RawLock` wrapper tests, 2 `LockCell` tests), root-key tests (4), and doctests (6 `compile_fail`, 3 passing). Panic tests wait up to 10 seconds; hang checks observe for 300 ms.
- Negative controls verify that the same re-entry hangs on an unchecked `std` lock on a separate thread within a timeout (`the_same_reentry_without_the_detector_hangs`, `the_switch_shape_of_1282_hangs_without_the_detector`). Using `std` locks avoids burning CPU indefinitely in a hung spin lock.
- `cargo check --locked --manifest-path tools/lock-discipline-trial/Cargo.toml --lib --target thumbv7em-none-eabihf` verifies `no_std` compilation of both keys and detection.
- `scripts/check_pr.sh` and the CI `check` job run these checks.

## Appendix A: kernel lock inventory (`main` `4abe8061a`)

Output of `cargo run --manifest-path tools/lock-discipline-trial/Cargo.toml --example lock_inventory`. `fns that lock` counts functions containing a lock acquisition, with `pub fn` count in parentheses. `const fn ctor` and `pub fn ctor` mark whether a function constructing a `spin::Mutex` has those qualifiers. `guard returned` marks whether a guard type crosses a function boundary. Counts are text-match approximations.

| file | `spin::Mutex` in code | spin Mutex made | spin Once made | LockCell (factory passed) | LockCell (SpinLockFactory) | spin acquisitions | LockCell acquisitions | fns that lock (pub) | const fn ctor | pub fn ctor | guard returned |
|---|---|---|---|---|---|---|---|---|---|---|---|
| kernel/actor/dead_letters_shared.rs | 1 | 3 | 1 | 0 | 0 | 7 | 0 | 6 (0) |  |  |  |
| kernel/actor/fsm.rs | 2 | 1 | 0 | 0 | 0 | 14 | 0 | 4 (1) |  | yes |  |
| kernel/actor/fsm_view.rs | 5 | 0 | 0 | 0 | 0 | 6 | 0 | 6 (5) |  |  |  |
| kernel/actor/shared_trampoline.rs | 1 | 1 | 0 | 0 | 0 | 3 | 0 | 2 (0) |  |  |  |
| kernel/actor/test_support/actor_handle.rs | 1 | 1 | 0 | 0 | 0 | 16 | 0 | 16 (8) |  | yes |  |
| kernel/actor/test_support/fsm_control.rs | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 (0) |  |  |  |
| kernel/actor/test_support/fsm_handle.rs | 1 | 3 | 0 | 0 | 0 | 23 | 0 | 23 (23) |  | yes |  |
| kernel/actor_system/coordinated_shutdown/coordinated_shutdown_future.rs | 2 | 1 | 0 | 0 | 0 | 4 | 0 | 4 (2) |  |  |  |
| kernel/actor_system/coordinated_shutdown/coordinated_shutdown_value.rs | 5 | 2 | 0 | 0 | 0 | 18 | 0 | 10 (2) |  |  |  |
| kernel/actor_system/coordinated_shutdown/shutdown_task.rs | 2 | 1 | 0 | 0 | 0 | 3 | 0 | 3 (0) |  |  |  |
| kernel/actor_system/coordinated_shutdown/task_registry.rs | 4 | 2 | 0 | 0 | 0 | 7 | 0 | 5 (0) |  |  |  |
| kernel/actor_system/termination_future.rs | 2 | 1 | 0 | 0 | 0 | 4 | 0 | 4 (2) |  |  |  |
| kernel/actor_system/wait_drivers.rs | 2 | 1 | 1 | 0 | 0 | 2 | 0 | 2 (0) | yes |  |  |
| kernel/actor_system/weak_actor_system.rs | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 (0) |  |  |  |
| kernel/dispatch/blocking_bounded_queue.rs | 0 | 0 | 0 | 1 | 0 | 0 | 9 | 9 (0) |  |  |  |
| kernel/dispatch/message_queue/bounded_control_aware.rs | 0 | 0 | 0 | 1 | 0 | 0 | 4 | 4 (0) |  |  |  |
| kernel/dispatch/message_queue/bounded.rs | 0 | 0 | 0 | 1 | 0 | 0 | 4 | 4 (0) |  |  |  |
| kernel/dispatch/control_aware_queue.rs | 0 | 0 | 0 | 1 | 0 | 0 | 5 | 5 (0) |  |  |  |
| kernel/dispatch/logger_queue.rs | 0 | 0 | 0 | 1 | 0 | 0 | 3 | 3 (0) |  |  |  |
| kernel/dispatch/mailbox.rs | 0 | 0 | 0 | 1 | 0 | 0 | 17 | 17 (0) |  |  |  |
| kernel/dispatch/manual_executor.rs | 0 | 0 | 0 | 1 | 0 | 0 | 8 | 8 (0) |  |  |  |
| kernel/dispatch/priority_queue.rs | 0 | 0 | 0 | 1 | 0 | 0 | 5 | 5 (0) |  |  |  |
| kernel/dispatch/reservation_tracker.rs | 2 | 1 | 0 | 0 | 0 | 2 | 0 | 2 (0) | yes |  |  |
| kernel/dispatch/unbounded_queue.rs | 0 | 0 | 0 | 1 | 0 | 0 | 4 | 4 (0) |  |  |  |
| kernel/event/actor_event_bus.rs | 2 | 1 | 0 | 0 | 0 | 5 | 0 | 4 (3) |  | yes |  |
| kernel/event/event_stream.rs | 2 | 1 | 0 | 0 | 0 | 12 | 0 | 9 (4) |  | yes |  |
| kernel/event/event_stream_bus.rs | 1 | 1 | 0 | 0 | 0 | 10 | 0 | 10 (1) |  | yes |  |
| kernel/executor/dispatcher_task_executor.rs | 4 | 1 | 0 | 0 | 0 | 3 | 0 | 2 (0) |  |  |  |
| kernel/executor/executor_value.rs | 15 | 5 | 2 | 0 | 1 | 21 | 238 | 193 (0) |  |  | yes |
| kernel/executor/gated_executor.rs | 4 | 1 | 0 | 0 | 0 | 2 | 0 | 2 (0) | yes |  | yes |
| kernel/executor/live_actors.rs | 0 | 0 | 0 | 1 | 0 | 0 | 13 | 13 (0) |  |  |  |
| kernel/index/index_value.rs | 1 | 1 | 0 | 0 | 0 | 10 | 0 | 10 (10) |  | yes |  |
| kernel/pattern/ask_protocol.rs | 2 | 1 | 0 | 0 | 0 | 8 | 0 | 6 (0) |  |  |  |
| kernel/routing/routed_endpoint.rs | 1 | 1 | 0 | 0 | 0 | 6 | 0 | 6 (0) |  |  |  |
| kernel/routing/scatter_gather/reply.rs | 0 | 0 | 0 | 0 | 1 | 0 | 2 | 2 (0) |  |  |  |
| kernel/routing/scatter_gather/request.rs | 0 | 0 | 0 | 0 | 1 | 0 | 2 | 2 (0) |  |  |  |
| kernel/scheduler/atomic_cancellable.rs | 1 | 1 | 0 | 0 | 0 | 3 | 0 | 3 (1) |  | yes |  |
| kernel/scheduler/light_array_revolver_scheduler.rs | 1 | 5 | 0 | 0 | 0 | 19 | 0 | 14 (0) |  |  |  |
| kernel/scheduler/task_holder.rs | 1 | 1 | 0 | 0 | 0 | 4 | 0 | 4 (0) |  |  |  |
| kernel/supervision/error_cause.rs | 0 | 0 | 0 | 0 | 1 | 0 | 1 | 1 (0) |  |  |  |
| kernel/switch/switch_value.rs | 1 | 1 | 0 | 0 | 0 | 10 | 0 | 10 (10) |  | yes |  |
| kernel/sync/spin_lock_factory.rs | 2 | 1 | 0 | 0 | 0 | 2 | 0 | 1 (0) |  |  |  |
| kernel/sync.rs | 2 | 0 | 0 | 0 | 0 | 1 | 0 | 1 (0) |  |  | yes |

product: 27 files with a spin Mutex, `spin::Mutex` in code 70, spin Mutex made 36, spin Once made 4, LockCell factory passed 10, LockCell SpinLockFactory 4, spin acquisitions 186, LockCell acquisitions 315, fns that lock 400 (pub 41)

test_support: 3 files with a spin Mutex, `spin::Mutex` in code 3, spin Mutex made 4, spin Once made 0, LockCell factory passed 0, LockCell SpinLockFactory 0, spin acquisitions 39, LockCell acquisitions 0, fns that lock 39 (pub 31)
