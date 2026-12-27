# Host-Driven Single-Threaded Browser Wasm `ActorSystem` (#765)

English | [日本語](./issue-765-browser-wasm-actor-system.ja.md)

Primary investigation, capability-gap inventory, `#751` dependency boundary, and non-destructive prototype design for [Issue #765](https://github.com/fraktor-io/fraktor-rs/issues/765) (M8 WebAssembly support: run a host-driven single-threaded classic `ActorSystem` in browser WebAssembly).

Baseline commit audited: `b4b548003ed977da08d7299281d9463d0850ecdb` (`origin/main`).

Status: implemented in [`tools/wasm-browser-prototype`](../../tools/wasm-browser-prototype/README.md). Section 7 records the decisions taken and where the code differs from sections 5 and 6.

## 1. Goal and Scope

Run a real classic `ActorSystem` compiled to `wasm32-unknown-unknown` inside a single-threaded browser host without worker threads, blocking waits, or a test-only clock, using the approved Wasm registration path from `#751`.

This document completes the required first step before proposing kernel or public API changes:
- Verify the host boundary, elapsed-time source, bounded pump, and cleanup paths in `b4b54800`.
- Report missing capabilities with exact `file:line` references.
- Define a non-destructive prototype architecture that stays disjoint from `#751` and adds zero external Cargo dependencies.

Out of scope for `#765`: threaded dispatchers, network transports, production packaging, automatic PR Ready transitions, and CI policy changes.

## 2. Primary Code Investigation (`b4b54800`)

### 2.1 Host Boundary

- **Process-wide `ExecutionHost` link contract**: `fraktor-actor-port` defines `ExecutionHost` (`crates/actor/port/src/host.rs:49-133`) and `define_execution_host!` (`crates/actor/port/src/host.rs:335-364`). A final binary links exactly one host.
  - `define_execution_host!(Host)` is valid when `fraktor-actor-kernel` is built without `blocking-api` (`crates/actor/port/src/host.rs:200-202`).
  - `define_execution_host!(Host, deadlines)` is required when `blocking-api` is enabled because `ActorSystem::try_start` unconditionally calls `deadline_timer()` under `#[cfg(feature = "blocking-api")]` (`crates/actor/kernel/src/kernel/actor/actor_system/startup.rs:181-182`).
  - Every `ActorSystem` startup draws a random UID via `execution_host::random_u64()` (`crates/actor/kernel/src/kernel/actor/actor_system/system_uid.rs:38`, `crates/actor/kernel/src/kernel/execution_host.rs:75-77`).
  - Reentrancy from inside `receive` resolves the caller context via `execution_host::context_id().or_else(|| self.boundary_reentry_context_id())` (`crates/actor/kernel/src/kernel/executor/executor_value.rs:6130`, `crates/actor/kernel/src/kernel/event/event_stream.rs:861`).
- **Existing `fraktor-actor` `no_std` host is unusable for Wasm**: `fraktor-actor` without `std` links `NoopExecutionHost` (`crates/actor/bundle/src/lib.rs:43-84`), which:
  - Panics unconditionally in `random_u64()` (`crates/actor/bundle/src/lib.rs:75-80`).
  - Returns `None` in `context_id()` (`crates/actor/bundle/src/lib.rs:68-70`), refusing reentrant calls unless `ShardBoundary::reentry_context_id()` returns `Some(...)`.
  - Declares `links = "fraktor_actor_execution_host"` (`crates/actor/bundle/Cargo.toml:22`), so a Wasm binary assembling its own host must depend on `fraktor-actor-kernel` (with `default-features = false`) and `fraktor-actor-port`, not the `fraktor-actor` bundle.
- **Per-system `ShardBoundary`**: `ShardBoundary` (`crates/actor/kernel/src/kernel/executor/shard_boundary.rs:36-228`) already defaults all threaded/OS hooks to `None`:
  - `thread_spawner` (`shard_boundary.rs:89-91`) -> `None` leaves the system without threads, so that `LightArrayRevolverScheduler::start_background` is not called (`crates/actor/kernel/src/kernel/actor/actor_system/startup.rs:335-337`).
  - `default_dispatcher_executor_factory`, `internal_dispatcher_executor_factory`, `blocking_io_dispatcher_executor_factory` (`shard_boundary.rs:98-112`) -> `None` keeps all mailbox execution on the manual single-threaded dispatcher (`ManualExecutor`).
  - `reentry_context_id` (`shard_boundary.rs:188-190`) -> returning `Some(1)` on a single-threaded host permits actor `receive` callbacks to re-enter the same `ActorSystem`.
  - `wake_signal` (`shard_boundary.rs:208-210`) -> notified whenever `ManualExecutor` transitions from non-drivable to drivable (`crates/actor/kernel/src/kernel/dispatch/manual_executor.rs:270-272, 482-487`) and whenever a timer is scheduled (`crates/actor/kernel/src/kernel/actor/scheduler/light_array_revolver_scheduler.rs:124-130, 305`).

### 2.2 Elapsed-Time Source

- **Production monotonic clock path already exists without `test-support`**:
  - `ShardBoundary::monotonic_time(&self) -> Option<Duration>` (`crates/actor/kernel/src/kernel/executor/shard_boundary.rs:49-51`) is the production platform monotonic clock port.
  - `LightArrayRevolverScheduler::new_with_catcher` constructs `SchedulerClock::new(ClockBase::System(boundary))` (`crates/actor/kernel/src/kernel/actor/scheduler/light_array_revolver_scheduler.rs:656`), which reads `boundary.monotonic_time().unwrap_or(Duration::ZERO)` (`light_array_revolver_scheduler.rs:112`).
  - `Executor::clock_now` reads the installed clock or falls back to `self.boundary.monotonic_time()` (`crates/actor/kernel/src/kernel/executor/executor_value.rs:2549-2551`).
  - `ActorSystem::uptime()` reads `boundary.monotonic_time()` directly (`crates/actor/kernel/src/kernel/actor/actor_system/platform.rs:37-40`).
- **Scheduler advancement without `test-support`**:
  - `ActorSystem::advance_scheduler_tick(&self) -> TickOutcome` is gated behind `#[cfg(feature = "test-support")]` (`crates/actor/kernel/src/kernel/actor/actor_system/actor_system_value.rs:406-410`).
  - However, production `ActorSystem::run_one()` (`actor_system_value.rs:524-528`) and `ActorSystem::run_until_idle()` (`actor_system_value.rs:513-516`) already call `self.scheduler.fire_due_tasks()` (`light_array_revolver_scheduler.rs:783-789`) unconditionally without `test-support`.
  - When a task is scheduled with a positive delay, its delay begins when `ingest_queue` places it on the wheel (`light_array_revolver_scheduler.rs:617-621`, `crates/actor/kernel/src/kernel/actor/scheduler/wheel_state.rs:89-114`), which happens during `fire_due_tasks()` / `next_tick()`.
- **Next-timer query is currently crate-private**:
  - `ActorSystem::next_async_wait(&self) -> Option<Duration>` (`crates/actor/kernel/src/kernel/actor/actor_system/actor_system_value.rs:547-552`) combines `Executor::time_until_next_timer()` (`executor_value.rs:2562-2565`) and `LightArrayRevolverScheduler::time_until_next_tick()` (`light_array_revolver_scheduler.rs:791-805`).
  - It is `pub(super)` (only callable by `ActorSystem::drive_async` in `async_drive.rs:84, 113`), so an external Wasm host driver cannot ask the system when to arm `setTimeout` without either polling at fixed intervals or exposing a public query.
  - Note also that `time_until_next_tick()` reports the sleep until the *next wheel tick* (at most one `tick_duration`), not the exact deadline of the earliest scheduled task in a future wheel bucket (`light_array_revolver_scheduler.rs:798-803`, `wheel_state.rs:82-85`).

### 2.3 Bounded Pump

- **Per-message stepping**:
  - `ActorSystem::run_one(&mut self) -> bool` (`actor_system_value.rs:524-528`) and `WeakActorSystem::run_one(&self) -> bool` (`weak_actor_system.rs:840-848`) run at most one normal message or one boundary envelope (`Throughput::new(1)`, `executor_value.rs:6896-6917`).
  - A host driver can bound each browser turn to `N` calls to `run_one()` and yield control back to the browser event loop via `setTimeout(0)` / `MessageChannel` / `queueMicrotask` when `has_more` remains true.
- **Unbounded scheduler catch-up hazard in `fire_due_tasks()`**:
  - `LightArrayRevolverScheduler::fire_due_tasks()` runs `while self.inner.has_scheduled() && self.next_tick() == TickOutcome::Advanced {}` (`light_array_revolver_scheduler.rs:788`).
  - When the wheel is empty, `skip_idle_ticks()` jumps directly to `now` in O(1) (`light_array_revolver_scheduler.rs:318-333, 787`).
  - When at least one task is already on the wheel and the browser tab is background-throttled for many seconds, `fire_due_tasks()` will step through every elapsed wheel tick synchronously inside a single `run_one()` call before returning control to the browser.
- **Work-pending probe**:
  - `ManualExecutor::has_runnable(&self) -> bool` (`crates/actor/kernel/src/kernel/dispatch/manual_executor.rs:447-449`) is `pub(crate)`. Outside the kernel, the host can infer remaining work from whether the bounded loop exhausted its step budget (`steps == max_steps`) or from a `WakeSignal::notify()` edge recorded by the host boundary.

### 2.4 Cleanup and Generation Isolation

- **Graceful non-blocking termination**:
  - `ActorSystem::terminate(&self) -> TerminationFuture` (`actor_system_value.rs:587-605`) requests shutdown without blocking.
  - On a single-threaded manual dispatcher, termination progresses as the host drives `run_one()` until `when_terminated().is_completed()` becomes `true` (`termination_future.rs:118-120`).
  - **Hazard in `ActorSystem::terminate_and_run()`**: `crates/actor/kernel/src/kernel/actor/actor_system/termination/terminate_and_run.rs:31-39` calls `drain_end_until_idle()` (unbounded) and spins with `while ... { hint::spin_loop(); }` (`terminate_and_run.rs:35-37`). Since [#2480](https://github.com/fraktor-io/fraktor-rs/issues/2480) it sleeps on a wait signal while a run of another thread is still going, and spins only where the host has no such signal, as in a browser. Its drain stays unbounded. Browser hosts must use `terminate()` + bounded `run_one()` steps rather than `terminate_and_run()`.
- **What kernel termination closes**:
  - At final close (`executor_value.rs:7930-7961`), the executor closes the one scheduler of the system (`SystemScheduler::close()`; `LightArrayRevolverScheduler::close()` discards non-`runs_on_close` tasks, `light_array_revolver_scheduler.rs:418-444`), closes function-ref boundaries, closes all actor mailboxes, closes `ManualExecutor` (`manual.close()` refuses subsequent submissions, `manual_executor.rs:616-618`), and clears internal tables.
  - Note: `Executor::close` closes function-ref boundaries (`executor_value.rs:7934-7938`), while the system's own `ShardBoundary` is owned by the host/caller and should also be explicitly closed and detached when the generation ends so no stale external post can accumulate.
- **Dropping `ActorSystem`**:
  - `Drop for ActorSystem` (`actor_system_value.rs:657-681`) calls `terminate()`, `final_terminate()`, clears pending internal tasks, and runs `run_end_until_idle()`. Dropping an already-terminated `ActorSystem` is fast and non-blocking.
- **No built-in host callback or Wasm-instance generation registry**:
  - The kernel owns actor-system state, not browser timer IDs (`setTimeout` handles) or JS pump callbacks.
  - Recreating a new `ActorSystem` in the same Wasm instance requires a host-side generation token (`GenerationId(u64)`) checked at every Wasm entry point so stale timer/wakeup callbacks from generation `G` are rejected after generation `G` terminates and generation `G+1` starts.

## 3. Missing Capabilities Inventory

| # | Area | Missing Capability / Hazard | Code Reference (`b4b54800`) | Category |
|---|---|---|---|---|
| G1 | Registration | Named Wasm extension registration (`wasm_library_extensions!`, `fraktor.extensions.v1`, approved loader path) was missing at `b4b54800`. Resolved on `main` by `#751` (PR #815, `339beefb`). | `crates/actor/kernel/src/kernel/actor/extension/library_extension.rs`, `crates/actor/kernel/src/kernel/actor/extension/wasm_manifest.rs` | Resolved by `#751` |
| G2 | Host Boundary | No `wasm32-unknown-unknown` `ExecutionHost` implementation; `fraktor-actor` `NoopExecutionHost::random_u64()` panics and `context_id()` returns `None`. | `crates/actor/bundle/src/lib.rs:43-84`, `crates/actor/port/src/host.rs:49-133` | Host / Prototype |
| G3 | Host Boundary | No non-blocking single-threaded `ShardBoundary` implementation wired to browser monotonic time and host wakeup notification. | `crates/actor/kernel/src/kernel/executor/shard_boundary.rs:36-228` | Host / Prototype |
| G4 | Elapsed Time | `ActorSystem::next_async_wait(&self) -> Option<Duration>` is `pub(super)`; external host drivers cannot query whether a timer/scheduler tick is pending or when to schedule the next browser timer without polling. | `crates/actor/kernel/src/kernel/actor/actor_system/actor_system_value.rs:547-552`, `crates/actor/kernel/src/kernel/actor/scheduler/light_array_revolver_scheduler.rs:791-805` | Kernel Public API (review needed) |
| G5 | Bounded Pump | `LightArrayRevolverScheduler::fire_due_tasks()` loops unboundedly over all elapsed ticks inside `run_one()`; after long tab throttling, one `run_one()` can monopolize the browser main thread. | `crates/actor/kernel/src/kernel/actor/scheduler/light_array_revolver_scheduler.rs:783-789` | Kernel Behavior (review needed) |
| G6 | Bounded Pump | `ActorSystem::advance_scheduler_tick()` is `#[cfg(feature = "test-support")]`; production code must advance timers via `ShardBoundary::monotonic_time()` + `run_one()` (which works, but must be documented so prototype code never enables `test-support`). | `crates/actor/kernel/src/kernel/actor/actor_system/actor_system_value.rs:406-410, 524-528` | Design / Documentation |
| G7 | Cleanup | `ActorSystem::terminate_and_run()` uses an unbounded drain and, on a host without a wait signal, `hint::spin_loop()`; single-threaded browser hosts must drive `terminate()` incrementally with `run_one()` and `when_terminated().is_completed()`. | `crates/actor/kernel/src/kernel/actor/actor_system/termination/terminate_and_run.rs:31-39` | Host / Prototype |
| G8 | Generation Isolation | No Wasm-instance generation slot or stale-callback gate exists to release host callbacks on termination and prove stale callbacks/references/timers from generation `G` cannot affect generation `G+1`. | N/A (new prototype/host layer) | Host / Prototype |
| G9 | Verification | No separate browser + Node execution report harness for the same Wasm artifact, and no Rust `xtask` / `xtask-domain` report verifier. | N/A (new prototype + `xtask` layer) | Verification / Glue |

## 4. `#751` Dependency Boundary (Zero Conflict Verification)

`#751` is closed. Its fix merged to `main` as `339beefb` (PR #815) and touches only:
- `crates/actor/kernel/src/kernel/actor/extension.rs`
- `crates/actor/kernel/src/kernel/actor/extension/{library_extension.rs,wasm_manifest.rs}`
- `crates/actor/kernel/tests/{extension_registry_mbt_test.rs,extension_registry*_traces.json}` and `crates/actor/kernel/tests/support/wasm_registration/*`
- `crates/actor/kernel/specs/interface/extension_registry_contract.qnt`, `mbt-replays/extension-registry*.json`, `scripts/quint_fixtures/extension_registry.py`
- `crates/actor/testkit/tests/library_extension_from_another_crate_test.rs`
- `tools/wasm-registration/{README.md,loader.cjs,replay.sh}`
- `docs/design/original-apache.tsv`, `docs/verification/public-api-coverage.tsv`, `docs/verification/public-api-evidence.json`

`#765` depends on `#751` in exactly three ways:
1. **Extension registration macro**: the final `#765` Wasm prototype crate will invoke `fraktor_actor_kernel::wasm_library_extensions!(0;);` (or named entries if any external extension is linked) and expose `initialize()` if manual `__wasm_call_ctors` initialization is used.
2. **Approved artifact contract**: the `#765` Wasm artifact must preserve the `fraktor.extensions.v1` custom section and must not import anything from the reserved `fraktor_loader_v1` module namespace.
3. **Zero overlap with `#751` files**: `#765` consumes the merged registration path as-is and does not modify `extension.rs`, `library_extension.rs`, `wasm_manifest.rs`, or `tools/wasm-registration/*`.

## 5. Non-Destructive Prototype Architecture

### 5.1 Dependency and Feature Discipline

- Zero new external Cargo dependencies.
- Build `fraktor-actor-kernel` with `default-features = false` (neither `blocking-api` nor `test-support`).
- Link a dedicated Wasm host via `fraktor_actor_port::define_execution_host!(WasmExecutionHost)` (single-argument form; no `DeadlineTimer` required when `blocking-api` is off).

### 5.2 Core Data Shapes and State Machine

1. **`WasmExecutionHost`** (implements `fraktor_actor_port::ExecutionHost`):
   - `catch(&self, body)`: invokes `body()` directly (on `wasm32-unknown-unknown` with `panic = "abort"`, panics trap cleanly at the Wasm boundary).
   - `resume(&self, _payload)`: panics with a static message.
   - `context_id(&self) -> Option<usize>`: returns `Some(1)` (single-threaded Wasm main thread).
   - `random_u64(&self) -> u64`: calls a host import `env::host_random_u64() -> u64` (backed by `crypto.getRandomValues` in both Browser and Node) — never a hardcoded constant and never `std::collections::hash_map::RandomState` if `no_std`.
   - `wait_time(&self) -> Option<Duration>`: `None` (no blocking waits).
   - `new_wait_signal(&self) -> Option<Box<dyn WakeSignal>>`: `None`.
   - `new_completion_signal(&self) -> Option<Box<dyn CompletionSignal>>`: `None`.

2. **`HostMonotonicClock`** (implements `fraktor_actor_port::Clock` and feeds `ShardBoundary::monotonic_time`):
   - Reads host import `env::host_monotonic_nanos() -> u64` (backed by `performance.now()` in Browser and `performance.now()` / `process.hrtime.bigint()` in Node).
   - Stores `last_nanos: AtomicU64` and applies `max(last, sample)` via `fetch_max` so floating-point rounding or host jitter can never move time backwards.
   - Never uses a test-only manual clock in production paths.

3. **`HostWakeSignal`** (implements `fraktor_actor_port::WakeSignal`):
   - `notify(&self)`: sets an atomic `pending_wakeup` flag and invokes `env::host_request_pump(generation_id)` once per idle-to-active edge (coalescing repeated notifies within the same turn).
   - `wait(&self, _max: Duration) -> bool`: returns `false` immediately (never blocks).

4. **`SingleThreadBoundary`** (implements `ShardBoundary`):
   - Non-blocking `LockCell<(bool, VecDeque<Envelope>)>` queue.
   - `monotonic_time()` -> `Some(self.clock.monotonic())`.
   - `reentry_context_id()` -> `Some(1)`.
   - `wake_signal()` -> `Some(Arc::clone(&self.wake))`.
   - `thread_spawner()` and all dispatcher executor factories -> `None`.

5. **`InstanceSlot` Generation State Machine**:
   ```text
   Empty
     --[create(gen)]--> Running { gen, system, boundary, actors, metrics }
     --[request_stop(gen)]--> Stopping { gen, system, boundary, when_terminated, metrics }
     --[pump_turn(gen) observes when_terminated.is_completed()]-->
         boundary.close(); drop(system); host_cancel_timers(gen); -> Empty
   ```
   - Every exported entry point (`pump_turn`, `send_ping`, `schedule_delayed`, `request_stop`, `on_timer_fired`) takes `gen: u64`.
   - If `gen != active_gen`, the call does **not** touch the active `ActorSystem`, increments `stale_callback_rejections`, and returns `StaleGeneration`.
   - This directly implements Acceptance Criterion 4's stale-callback negative control across generation `G` -> `G+1` recreation in the same Wasm instance.

### 5.3 Bounded Turn Pump Protocol

On each host turn (scheduled via `MessageChannel` / `setTimeout`), the host calls:
- `pump_turn(gen: u64, max_steps: u32) -> PumpResult`
  - Executes up to `max_steps` calls to `system.run_one()`.
  - Checks `when_terminated.is_completed()` after each step.
  - Returns one of:
    - `Progress { steps_run, has_more: true }` -> host yields to browser event loop and schedules next turn immediately.
    - `Idle { next_timer_ms: Option<u32> }` -> host arms at most one browser `setTimeout(gen, delay)` if `next_timer_ms` is `Some` (or waits for `host_request_pump`).
    - `Terminated` -> host cancels any pending browser timer for `gen`, releases callbacks, and records completion.
    - `StaleGeneration` -> no-op; negative control counter incremented.

### 5.4 Browser Glue and Verification Separation

- **Browser glue**: minimal standalone ES/HTML glue isolated outside `crates/` and outside CI decision logic ("Keep browser glue separate").
- **Same artifact, separate reports**: the exact same `.wasm` binary (verified via `#751`'s inventory/approval path) runs in both Node and headless Browser, emitting two distinct structured report records (`runtime: "node"` vs `runtime: "browser"`) (AC5) covering AC1–AC4 metrics (actor identities, payload round-trip, delivery counts, bounded turn count, no early timer delivery, exact single delayed delivery, termination observation, generation `G+1` isolation, and stale callback rejection count).
- **CI logic**: any automated report validation or orchestration logic is written in Rust (`xtask` + pure `xtask-domain` decision logic), with zero new Python or JS CI scripts.

## 6. Open Decisions Requiring Review Before Code Changes

| Decision | Options | Recommendation |
|---|---|---|
| **D1: Querying next timer delay (Gap G4)** | (A) Add `pub fn next_timer_delay(&self) -> Option<Duration>` on `ActorSystem` delegating to existing `next_async_wait()` (`actor_system_value.rs:547-552`). (B) Keep kernel API unchanged and have browser glue poll at a fixed `tick_duration` interval while a timer is known to be armed. | **(A)** exposes a single read-only method already implemented internally, avoiding wasted browser timer wakeups. Requires public API review before editing `fraktor-actor-kernel`. |
| **D2: Bounded scheduler catch-up (Gap G5)** | (A) Add a bounded tick budget option or `fire_due_tasks_bounded(max_ticks)` in `LightArrayRevolverScheduler` so tab-throttled catch-up can yield across browser turns. (B) Keep `fire_due_tasks()` unchanged for the `#765` prototype and track bounded catch-up as a follow-up issue. | **(B)** for `#765` minimal scope (5pt) to keep kernel diff near zero; open a tracked follow-up issue if tab-throttle catch-up is required beyond the prototype. |
| **D3: Prototype crate location** | (A) Standalone fixture/crate under `tools/wasm-browser-prototype/` (not a workspace member by default, mirroring `tools/wasm-registration/`). (B) Workspace crate under `crates/actor/adaptor-wasm/`. | **(A)** for `#765` (Out of Scope lists production packaging); promote to a workspace adaptor crate only after browser semantics stabilize. |

## 7. Decisions Taken and Implementation

### 7.1 Decisions

- **D1: neither option.** No kernel API was added. `ActorSystem::drive_async` already passes the next deadline (`next_async_wait()`) to `AsyncWakeSignal::wait_async(limit)`, so a host that implements the existing ports learns when to arm a timer without a query.
  - A spike measured that every limit was at most one scheduler tick (10 ms by default), because `next_async_wait()` includes `time_until_next_tick()`. A public `next_timer_delay` would have returned the same value, so it would not reduce wakeups either.
  - The port's `Send` bound on the wait future is met without `unsafe`: the wait holds only a numeric token, and the JavaScript host keeps the `setTimeout` handle under that token.
- **D2 = B.** `fire_due_tasks()` is unchanged.
- **D3 = A.** The crate is `tools/wasm-browser-prototype`, outside the root workspace. It has no runtime dependency beyond the actor crates (the typed crate since #3109).

### 7.2 Mapping From Section 5

| Section 5 shape | Implementation |
|---|---|
| `WasmExecutionHost` | `src/execution_host.rs`. It draws randomness from the host import `host_random_u64` (`crypto.getRandomValues`). |
| `HostMonotonicClock` | `Host::now`, fed by `host_now_ms` (`performance.now()`) and kept from moving backwards. `HostBoundary::monotonic_time` reads it. |
| `HostWakeSignal` | `HostWakeSignal` implements `WakeSignal` and `AsyncWakeSignal`. A wait arms at most one host timer, and a wait that ends clears it. `wait` never blocks. |
| `SingleThreadBoundary` | `HostBoundary`. |
| Bounded turn pump (5.3) | `HostTaskSpawner` runs each `drive_async` turn in place and yields to the host once, so every `pump` export runs at most one turn. `Driver` asks the host for a pump through `host_request_pump`. There is no `max_steps` argument. |
| `InstanceSlot` | `InstanceSlot` in `src/instance_slot.rs`. Every export and every scheduling import carries the generation, a call for any other generation is counted and changes nothing, and generations only grow. |
| Threading | A build with the `atomics` target feature stops at a `compile_error!`, because the adapter assumes the single thread of a Wasm instance without shared memory. |

### 7.3 Verification

- Quint models of the wait and timer protocol (`specs/wasm_host_signal.qnt`) and the generation slot (`specs/wasm_instance_slot.qnt`), each with an Apalache registration under `quint-verify/` and a 1:1 MBT replay against the real code with negative controls.
- End-to-end tests that drive real `ActorSystem`s on a fake host, including a restart with stale callbacks and a negative control that bypasses the generation check.
- The same `.wasm` runs in Node, loaded through `tools/wasm-registration/loader.cjs`, and in headless Chrome, which repeats the loader's checks on the same approval record. Each runtime writes its own report with a per-generation event log.

The crate README describes the commands and the reports.

