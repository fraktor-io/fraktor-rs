# Unified `ActorSystem` startup and lifecycle API

English | [日本語](unified-actor-system-api.ja.md)

The owner approved D1 through D5 on 2026-12-29 (#3601). The sections that follow propose how to implement and verify them. The API is not yet implemented.

An application starts an actor system the same way on every execution adaptor. It calls `ActorSystem::create` or `ActorSystem::create_with_setup`, passes the runtime as a setup, and receives `Ok(system)` on success. This holds for the classic API (`fraktor-actor`) and the typed API (`fraktor-actor-typed`), and for the `std`, `tokio`, `embassy`, `wasm`, and manual runtimes as well as custom `ShardBoundary` ports.

Today the adaptors differ. `TypedActorBundle::create` takes a guardian behavior on `std` but leaves the caller to drive the default dispatcher. On Tokio, `spawn_system` moves the system into a driver task and returns a `SpawnedActorSystem` instead of an `ActorSystem`, and `TypedActorBundle::spawn_on_tokio` starts a child actor, not a guardian.

Line numbers refer to fraktor-rs `1b70627152` and to Apache Pekko v2.0.0. `ActorSystem.scala` exists twice in Pekko, so each citation says "typed" (`actor-typed/src/main/scala/org/apache/pekko/actor/typed/`) or "classic" (`actor/src/main/scala/org/apache/pekko/actor/`). `reference.conf` is `actor/src/main/resources/reference.conf`. The design comes from reading the source. Section 9 lists what the implementation has to confirm by running code.

## 1. Decisions

The owner made these decisions on 2026-12-29 (#3601). They are final.

| ID | Decision |
|---|---|
| D1 | `tools/syn-check` does not change. Code imports each type from its defining crate: `fraktor_actor_typed_kernel::...`, `fraktor_actor_kernel::...`, or `fraktor_actor::adaptor::...`. Re-exports for users are out of scope, so the sequence has no PR-7. |
| D2 | PR-1 to PR-6a, PR-8, and PR-9 go ahead now, in parallel with #2446. Only PR-6b waits for #2446, as #2321 requires. PR-6b makes background execution the default on `std` and deletes `TypedActorBundle`. |
| D3 | A Tokio runtime with one worker runs the default dispatcher on dedicated threads that have entered the runtime (`DefaultDispatcherDecision::RunOnEnteredThreads`). `RunQueue::leave` starts a rescue thread when the runtime ends before the system. The approved difference #2298 and its `CAUTION` go away. |
| D4 | `fraktor-actor-domain` holds `SystemDropDecision` and `SystemRunner::classify`, with Lean 4 proofs over every input. Dropping an `ActorSystem` inside an async runtime hands the termination off and does not block a worker thread. `docs/pekko-differences/2778-drop-of-a-system.yaml` records this and cites `(2026-12-29, #3601)`. |
| D5 | The constructors that take a boundary (`ActorSystem::new` and `with_setup`) and `ChannelBoundary::new()` stay as they are. They reject a setup that also selects a runtime with a `ConfigurationError`. Calling `run_until_idle()` or `run_one()` on a background-driven system panics, and the message points to `ManualRuntimeSetup`. |

**Premise gate.** The design assumes that a system whose dispatchers all run on pools finishes without anyone driving it. PR-4a tests this first with `unattended_progress_mbt_test`. PR-6a extends that test to `StdRuntimeSetup`. If either runtime needs a driver, its pull request implements Plan B (section 8) with the same public API.

## 2. What Pekko does

**One creation path.** Every typed `apply` and `create` ends in `createInternal` (typed `ActorSystem.scala:228-229, 247-253, 259-266, 284-292, 299-325`). It validates the guardian, reads the `BootstrapSetup`, starts the classic system, and sends `Start` to the guardian. The classic `create` variants follow the same pattern (classic `ActorSystem.scala:201, 207, 213-214, 271, 277-281, 290-291`).

**Setups are keyed by type.** `ActorSystemSetup` is a map from class to setup, and a later setup of the same class replaces the earlier one (`actor/src/main/scala/org/apache/pekko/actor/setup/ActorSystemSetup.scala:64, 76, 85, 94`).

**The executor drives the mailboxes.** No task drives a Pekko system. `Dispatcher.dispatch` registers the mailbox with the executor, and a pool thread runs it (`actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:83, 146`). The default dispatcher uses the `ExecutionContext` given to the system, or a fork-join pool if there is none (`reference.conf:388-400`, `actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:597-603`). The pool has `ceil(processors * 1.0)` threads, with a minimum of 8 and a maximum of 64 (`reference.conf:476-486`).

fraktor-rs follows the same model. `TokioRuntimeSetup` plays the part of the given `ExecutionContext`, and the `std` runtime plays the part of the fork-join fallback. The kernel already supports a system whose guardians and default dispatcher all run on pools (`is_fully_pooled`, `crates/actor/kernel/src/kernel/executor/executor_value.rs:2096-2106`). When the default dispatcher has an executor, work that belongs to no mailbox also goes to that executor (`crates/actor/kernel/src/kernel/executor/executor_value.rs:1479-1492`). What is missing is a runtime that chooses the pool for the default dispatcher.

## 3. Public API

### 3.1 The same guardian on `std` and Tokio

The guardian does not name a runtime:

```rust
use fraktor_actor_typed_kernel::{
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
};

fn hello_world() -> Behavior<String> {
  Behaviors::receive_message(|whom: String| {
    println!("Hello, {whom}!");
    Behaviors::stopped()
  })
}
```

On `std`:

```rust
use std::time::Duration;

use fraktor_actor::adaptor::StdRuntimeSetup;

fn main() -> Result<(), Box<dyn std::error::Error>> {
  let system = ActorSystem::create_with_setup(hello_world(), "main", StdRuntimeSetup)?;
  system.tell("World".into());
  system.when_terminated().await_result(Duration::from_secs(10));
  Ok(())
}
```

On Tokio:

```rust
use fraktor_actor::adaptor::TokioRuntimeSetup;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
  let system = ActorSystem::create_with_setup(hello_world(), "main", TokioRuntimeSetup::try_current()?)?;
  system.tell("World".into());
  system.when_terminated().await?;
  Ok(())
}
```

The two programs differ in the setup and in how they wait. `ActorSystem::create(hello_world(), "main")?` selects the same default when the binary links the `std` bundle (section 4.1).

Examples and guides always wait for `when_terminated`. If a program calls `tell` and drops the system at once, the message may stay unprocessed, because termination uses system messages and these overtake user messages. Calling `terminate()` right after `tell` has the same effect in Pekko.

### 3.2 Constructors

Typed, in `crates/actor-typed/kernel/src/actor_system.rs`:

```rust
impl<T: Send + 'static> ActorSystem<T> {
  /// Typed ActorSystem.scala:265-266
  pub fn create(guardian_behavior: Behavior<T>, name: &str) -> Result<Self, ExtensionError>;

  /// Typed ActorSystem.scala:284-285
  pub fn create_with_setup(
    guardian_behavior: Behavior<T>, name: &str, setup: impl Into<ActorSystemSetup>,
  ) -> Result<Self, ExtensionError>;

  /// Typed ActorSystem.scala:247-253
  pub fn create_with_setup_and_props(
    guardian_behavior: Behavior<T>, name: &str,
    setup: impl Into<ActorSystemSetup>, guardian_props: impl Into<Props>,
  ) -> Result<Self, ExtensionError>;

  pub fn try_create_with_setup(
    guardian_behavior: Behavior<T>, name: &str, setup: impl Into<ActorSystemSetup>,
  ) -> Result<Self, ExtensionError>;
}
```

Classic, in `crates/actor/kernel/src/kernel/actor/actor_system/startup.rs`:

```rust
impl ActorSystem {
  /// Classic ActorSystem.scala:201
  pub fn create(name: &str) -> Result<Self, ConfigurationError>;

  /// Classic ActorSystem.scala:207
  pub fn create_with_setup(name: &str, setup: impl Into<ActorSystemSetup>) -> Result<Self, ConfigurationError>;

  pub fn try_create_with_setup(
    name: &str, setup: impl Into<ActorSystemSetup>,
  ) -> Result<Self, ConfigurationError>;
}
```

Every new constructor, including `try_create_with_setup`, uses the same fallible startup path. Classic returns `ConfigurationError`. Typed returns `ExtensionError` and reports configuration failures through the same mapping as `try_with_guardian_init` (`crates/actor/kernel/src/kernel/actor/actor_system/guardians.rs:79-90`). Validate the name and initial guardian before starting the system. Return `Err` for invalid input, runtime selection or preparation errors, and failures during initialization. Start cleanup of a partially initialized system before returning the error (section 5.4).

The kernel adds `impl<S: Setup> From<S> for ActorSystemSetup`, so a caller can pass one setup alone or several joined with `.and(...)`. Pekko's overload that takes a `BootstrapSetup` (typed `ActorSystem.scala:291-292`, classic `ActorSystem.scala:213-214`) needs no separate function, because `BootstrapSetup` is a `Setup`.

The typed setups keep standing for Pekko's `Config` (`crates/actor-typed/kernel/src/actor_system.rs:103-106`). Loading HOCON is not part of this design.

### 3.3 Runtime setups

| Type | Crate | Feature | Constructors |
|---|---|---|---|
| `StdRuntimeSetup` | `fraktor-actor`, module `adaptor` | `std` | Unit struct |
| `ManualRuntimeSetup` | `fraktor-actor`, module `adaptor` | `std` | `new()`, `with_clock(Arc<dyn Clock>)` |
| `TokioRuntimeSetup` | `fraktor-actor`, module `adaptor` | `tokio` | `current()`, `try_current()`, `new(handle)` |
| `EmbassyRuntimeSetup` | `fraktor-actor-adaptor-embassy` | `embassy` | `new(host: Arc<dyn EmbassyHost>)` |
| `WasmRuntimeSetup` | `fraktor-actor-adaptor-wasm` | `wasm` | `new(host: Arc<dyn Host>)` |
| `BoundaryRuntimeSetup` | `fraktor-actor-kernel` | None (`no_std`) | `new(boundary: Arc<dyn ShardBoundary>)` |

The dependency rules decide where each type lives. `Setup` is a kernel trait, and `scripts/check_crate_dependencies.py` lets the `std` and `tokio` adaptors depend only on the port and the domain. The `embassy` and `wasm` adaptors may depend on the kernel.

`BoundaryRuntimeSetup` is for applications that bring their own port. One boundary serves one system, so using the same value for a second system returns a `ConfigurationError`.

### 3.4 What goes away and what stays

The pull request that migrates the last caller deletes the old API. There is no compatibility layer.

| Removed | Replacement |
|---|---|
| `spawn_system`, `SpawnedActorSystem` | `ActorSystem::create_with_setup(name, TokioRuntimeSetup::new(handle))?` |
| `TypedActorBundle::create`, `TypedActorBundle::create_with_setup` | `ActorSystem::create`, `ActorSystem::create_with_setup` |
| `TypedActorBundle::spawn_on_tokio` | `ctx.spawn` inside the guardian |
| `ActorSystem::drive_async(self, ..)`, `DrivenSystem` | `SystemDriver` (section 4.3) |
| `TaskSpawner::detached_dropper` | None needed |

`spawn_on_tokio` started a child of `/user`, so the system outlived that actor. With the new API the actor is the guardian, and the system ends when it stops, as in Pekko.

The constructors that take a boundary stay, because many tests use them. `create*` does not call them. Both share the internal start functions (`crates/actor/kernel/src/kernel/actor/actor_system/startup.rs:238`, `crates/actor-typed/kernel/src/actor_system.rs:196`), and only the public constructors that take a boundary refuse a setup that selects a runtime.

Before returning, `try_start` currently calls the public `run_until_idle()` to process the dead letter listener and event stream unsubscriber (`startup.rs:375-385`). PR-1 moves this work to a private startup step. Manual and explicit-boundary systems still drain pending startup work before publication. The `std` and Tokio runtimes leave it to the dispatcher pools. Neither classic nor typed startup calls a public drive method. Typed startup sends `GuardianStart` once, after classic startup succeeds (typed `ActorSystem.scala:321-324`).

`ChannelBoundary::new()` keeps its meaning: the caller drives the system. The tests that use it need no edit. At the pinned commit, `git grep -l 'ChannelBoundary::new' | wc -l` prints 710 files, including documents and examples.

## 4. Runtime selection and execution

### 4.1 Selecting the runtime

The kernel gets one new trait, and `Setup` gets one new method with a default. The method follows the pattern of `Setup::default_dispatchers` (`crates/actor/kernel/src/kernel/actor/setup.rs:70`).

```rust
/// Prepares the runtime of one system.
pub trait SystemRuntime: Send + Sync {
  /// Creates the boundary and adds the setups this runtime needs.
  /// The setups of the application take precedence.
  fn prepare(&self, setup: ActorSystemSetup) -> Result<PreparedRuntime, ConfigurationError>;
}

pub struct PreparedRuntime { boundary: Arc<dyn ShardBoundary>, setup: ActorSystemSetup }

impl PreparedRuntime {
  pub fn new(boundary: Arc<dyn ShardBoundary>, setup: ActorSystemSetup) -> Self {
    Self { boundary, setup }
  }
}

pub trait Setup: Any + Send + Sync + fmt::Debug {
  /// The runtime that this setup selects, if any.
  fn system_runtime(&self) -> Option<&dyn SystemRuntime> { None }
}
```

`SystemRuntime` implementations outside the kernel, including Embassy and Wasm, return `Ok(PreparedRuntime::new(boundary, setup))` after adding their defaults. The fields stay private.

**An `ActorSystemSetup` holds at most one runtime.** The map is keyed by concrete type (`crates/actor/kernel/src/kernel/actor/setup/actor_system_setup.rs:39-41`), so `StdRuntimeSetup` and `TokioRuntimeSetup` could otherwise sit side by side. When `with_setup` receives a setup that selects a runtime, it first removes the one that is there. `from_setups` applies the same rule. The later runtime wins, which extends Pekko's rule for setups of the same class to all runtimes. A test can therefore take the production setup and add `.and(ManualRuntimeSetup::new())`.

**The default runtime is registered at link time.** The kernel is `no_std` and cannot name the `std` runtime. It declares a `linkme::distributed_slice` named `DEFAULT_RUNTIMES`, built like `LIBRARY_EXTENSIONS` (`crates/actor/kernel/src/kernel/actor/extension/library_extension.rs:43-49`). The `std` feature of `fraktor-actor` adds the only entry. Enabling the `tokio` feature does not change the default, because a feature that some dependency turns on must not change how an existing program runs. `LIBRARY_EXTENSIONS` does not exist on `wasm32-unknown-unknown`, and `DEFAULT_RUNTIMES` follows it. That target has no default runtime.

When a program names only kernel types, link the bundle explicitly. Enable `std` on the corresponding dependency and keep importing `ActorSystem` from its defining crate (D1).

| API | Import | Bundle link |
|---|---|---|
| Classic | `use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;` | `use fraktor_actor as _;` |
| Typed | `use fraktor_actor_typed_kernel::actor_system::ActorSystem;` | `use fraktor_actor_typed as _;` |

The typed bundle links `fraktor-actor` (`crates/actor-typed/bundle/src/lib.rs`). That link brings the default runtime into the binary.

The pure function `RuntimeChoice` in `fraktor-actor-domain` makes the choice:

| Explicit boundary | Setup selects a runtime | Registered defaults | Result |
|---|---|---|---|
| Yes | Yes | Any | Refuse: both were given |
| Yes | No | Any | Use the boundary |
| No | Yes | Any | Use the runtime of the setup |
| No | No | 0 | Refuse: no runtime |
| No | No | 1 | Use the default |
| No | No | 2 or more | Refuse: the default is ambiguous |

Every refusal is a `ConfigurationError`. The "no runtime" message names the runtime setups to choose from. Embassy and Wasm need a host from the application, so they cannot have a default. A silent fallback to manual mode would leave a system that never runs.

### 4.2 Who runs the actors

| Runtime | Default dispatcher | Internal dispatcher | Who drives the system |
|---|---|---|---|
| `std` | Fork-join pool | Its own threads | Nobody |
| Tokio, 2 or more workers | Workers of the runtime | Its own threads | Nobody |
| Tokio, 1 worker | Dedicated threads that entered the runtime | Its own threads | Nobody |
| `embassy`, `wasm` | No executor | No executor | A pump that holds a weak reference |
| Manual | No executor | No executor | The caller |

**`std`.** `StdRuntimeSetup` creates a `ChannelBoundary` whose `runs_default_dispatcher()` returns `true`, and adds `std_dispatcher_prerequisites()` unless the setup already has prerequisites. `ChannelBoundary` already offers the fork-join factory (`crates/actor/bundle/src/adaptor/channel_boundary.rs:89-91`). The kernel ignores it today because the flag is `false` (`crates/actor/kernel/src/kernel/executor/dispatcher_mailbox.rs:426-428`).

**Tokio with one worker.** Today `DefaultDispatcherDecision` chooses `DriveOnBlockingThreads`, and the actors run one at a time (`crates/actor/domain/src/executor/default_dispatcher_decision.rs:23-44`). The new variant `RunOnEnteredThreads` replaces it. `TokioDispatcherExecutor::on_thread` already runs a worker on its own thread after `handle.enter()` (`crates/actor/adaptor-tokio/src/dispatcher/tokio_dispatcher_executor.rs:59-69`). A new `on_threads` starts as many of these threads as the formula in section 2 gives. The change has these effects:

- An actor that blocks does not stop the only worker of the runtime.
- Several actors run at the same time, so the difference recorded for #2298 no longer exists. PR-3 deletes the YAML file and the `CAUTION` in `crates/actor/kernel/specs/interface/dispatcher_fallback_executor_contract.qnt:32-37`.
- `tokio::spawn` still works inside an actor.

`DefaultDispatcherDecision` itself stays. With two or more workers, the actors still run on the workers of the runtime.

**When Tokio shuts down first.** Today the last worker to call `RunQueue::leave` closes the queue and discards pending tasks (`crates/actor/adaptor-tokio/src/dispatcher/run_queue.rs:163-176`). PR-3 distinguishes two ways workers leave.

- With `RunOnWorkers`, [Tokio shutdown](https://docs.rs/tokio/1.54.1/tokio/runtime/struct.Runtime.html#shutdown) drops the worker futures. Each `Worker::drop` calls `leave` (`crates/actor/adaptor-tokio/src/dispatcher/worker.rs:118-120`).
- With `RunOnEnteredThreads`, [`Handle::enter`](https://docs.rs/tokio/1.54.1/tokio/runtime/struct.Handle.html#method.enter) gives each dedicated thread a runtime context. The executor owns those threads. To signal shutdown, `on_threads` spawns a pending Tokio task that holds a guard with a weak queue reference. Capture the guard before spawning so cancellation works even before the first poll. Dropping the guard marks the entered workers for retirement. While a task runs, the other workers can still take tasks that unblock it. Once no task runs, the workers wake their idle peers and leave the queue open for rescue.

In either case, the last worker to leave an open queue reserves one rescue thread under the queue lock and starts it after releasing the lock. It runs queued and later work independently of Tokio. If executor `shutdown()` wins the race, it closes the queue before cancelling the guard task. The guard ignores closed queues. The workers drain accepted tasks and exit without rescue. If the rescue thread cannot start, `leave` closes the queue and releases the remaining tasks as it does today.

### 4.3 Drivers hold a weak reference

`embassy` and `wasm` have no threads, so the host has to drive the system. The application still owns it:

```text
application --owns--> ActorSystem --Arc--> Executor <--Weak-- SystemDriver <--owns-- EmbassyPump <--owns-- host task
```

```rust
let system = ActorSystem::create_with_setup(guardian(), "main", EmbassyRuntimeSetup::new(host))?;
let mut pump = EmbassyPump::attach(&system)?;
// In the host task
while pump.pump().is_pending() {
  PUMP_REQUEST.wait().await;
}
```

`SystemDriver` holds a `WeakActorSystem` and the `TerminationFuture`. For each turn it upgrades the reference, takes one step, and releases the reference. Between turns it holds nothing that keeps the system alive, so there is no reference cycle. A system accepts one driver, and a second `attach` returns an error. `WasmPump` works in the same way.

`EmbassyRuntimeSetup::prepare` puts the wake signal and the host of the system into its setup. `EmbassyPump::attach` reads them from `ActorSystem::setup()`, so the setup and the pump share no mutable state. `attach` returns an error for a system that does not run on Embassy.

The driver ends in one of two ways. `DriveEnd::Terminated` means that `when_terminated` completed. `DriveEnd::Released` means that the root guardian `/` failed and the owner then dropped the system. For the second case, a forced release has to raise the wake signal, or the driver would sleep forever.

## 5. Termination and drop

### 5.1 What each operation means

| Operation or event | Meaning | Pekko |
|---|---|---|
| `terminate()` | Starts the termination and returns. A second call returns the same future. | Classic `ActorSystem.scala:1120-1135` |
| `when_terminated()` | Completes after the root guardian has stopped and the termination callbacks have run. | Classic `ActorSystem.scala:1033, 1335-1363` |
| `close()` | Calls `terminate()` and waits up to `close-actor-system-timeout` (60 seconds). | Classic `ActorSystem.scala:1137-1141`, `reference.conf:1309` |
| `Drop` | Follows the decision in section 5.2. | Difference recorded in `2778-drop-of-a-system.yaml` |
| The user guardian stops | Terminates the system through coordinated shutdown. | `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/GuardianStartupBehavior.scala:64-91` |
| The root guardian `/` fails | Every actor stops, but `when_terminated` never completes. | `actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:455-491` |

### 5.2 `SystemDropDecision`

`SystemRunner::classify` identifies who can finish termination. An attached driver gives `Host`. Without a driver, a fully pooled system that can terminate off the calling thread gives `Pool`. Otherwise the system is caller-driven. If that caller cannot wait or is inside its own work, request a one-shot shutdown job from the execution host. Only a confirmed reservation counts as `Host`. With no runner the result is `Caller`. For example, a system cannot hand work to an Embassy pump that has yet to attach.

| `runner` | `caller_may_block` | `inside_own_work` | Decision |
|---|---|---|---|
| `Caller` | `true` | `false` | `DriveHere` up to the shutdown limit |
| `Caller` | `false` | Any | `DriveHere` for nonblocking cleanup only |
| `Caller` | `true` | `true` | `DriveHere` for nonblocking cleanup only |
| `Pool` | `true` | `false` | `WaitForPool`: wait up to the limit of `close()` |
| `Pool` | `true` | `true` | `HandOver` |
| `Pool` | `false` | Any | `HandOver` |
| `Host` | Any | Any | `HandOver` |

`HandOver` requests termination, keeps the executor alive through `self_keep_alive` (`crates/actor/kernel/src/kernel/executor/executor_value.rs:454, 6670`), and returns. Publish the reference before waking the runner. The runner clears it on completion or forced release. If the host refuses the job, release the remaining work without waiting, running user callbacks inline, or retaining a reference that no runner can clear (section 5.4).

- Determine `caller_may_block` on the dropping thread, even if another thread created the system. The domain sets it to `true` exactly when the host confirms the caller can block and `ShardBoundary::may_block_caller()` permits it. The boundary flag defaults to `true`. An async or unknown context always gives `false`. The boundary alone cannot grant permission.
- `inside_own_work` is `true` when an actor drops its own system. The kernel already computes this for `pool_drain_decision` (`crates/actor/kernel/src/kernel/executor/executor_value.rs:2049-2063`).

The bundle checks the current context for both `ChannelBoundary` and `TokioBoundary`. With the `tokio` feature, a successful [`Handle::try_current()`](https://docs.rs/tokio/1.54.1/tokio/runtime/struct.Handle.html#method.try_current) identifies a Tokio context, including `block_on` and spawned tasks. Only a host that controls the calling thread can positively identify a blocking context. Otherwise a missing probe or a failed lookup gives `Unknown`, including in a `std`-only build. Embassy and Wasm always disallow waiting. The kernel sees only the host verdict and the boundary flag.

For example, a Tokio task that drops a pooled `StdRuntimeSetup` system gets `Pool` and `caller_may_block == false`. `Drop` chooses `HandOver` even if the application uses Tokio without enabling the bundle's `tokio` feature. A synchronous caller that needs to wait explicitly can use `close()`.

After `HandOver`, the process can exit before `post_stop` runs. In Pekko, non-daemon threads (`daemonic = off`, `reference.conf:86`) keep the JVM alive. Asynchronous programs wait for `system.when_terminated().await` before exiting. PR-2 records this in `2778-drop-of-a-system.yaml`, and PR-9 explains it in the guides.

### 5.3 The owner and the driver can leave at the same time

The owner checks for a driver and transfers the reference in one critical section of `Executor::inner`. If the driver has already left, the owner applies section 5.2 without it. `SystemDriver::drop` detaches and takes any stored reference under the same lock. After unlocking, it applies the same rules to the remaining termination work. Neither side waits for the other or calls the host under the lock.

### 5.4 Sibling paths

PR-2 checks and covers every path that ends a system, not only the normal drop:

- the drop during a panic unwind
- a system whose startup fails after creation, in extension preparation, in the loggers, or in the provider (`crates/actor/kernel/src/kernel/actor/actor_system/startup.rs:348-371`)
- a system whose root guardian failed
- a system that passed the limit and went to the background
- a host that rejects the termination job after the last driver leaves

## 6. Manual mode

`ManualRuntimeSetup` keeps deterministic execution. The caller drives the system with `run_until_idle()` and `run_one()`.

- `ManualRuntimeSetup::new()` behaves as `ChannelBoundary::new()` does today. The scheduler has its own thread.
- `ManualRuntimeSetup::with_clock(clock)` starts no scheduler thread. Timers also advance only in the calls of the caller, so a manual clock makes time deterministic.

D5 reserves `run_until_idle()` and `run_one()` for caller-driven systems. On a system created with `StdRuntimeSetup` or `TokioRuntimeSetup`, or one with an attached driver, these public methods panic with guidance to use `ManualRuntimeSetup`. A silent return could let a test pass before the work runs. An explicit-boundary system keeps its existing behavior even if the setup supplies a default dispatcher executor.

Callers that choose a runtime from configuration can use `run_until_idle_checked() -> Result<(), ManualRuntimeRequired>` or `run_one_checked() -> Result<bool, ManualRuntimeRequired>`. On a background system these return `Err(ManualRuntimeRequired)` before doing any work. The error names `ManualRuntimeSetup`. Both forms share one check that excludes concurrent driver attachment during a manual turn.

The same exclusion covers every other turn that a caller takes: a step of a blocking wait (`AskFuture::await_result`, `TerminationFuture::await_result`, `close()`), `terminate_and_run()`, and `try_run_one()` of the test kit. During such a turn `attach` returns `DriverAttachError::ManualDriveInProgress`. While a driver is attached, a blocking wait only waits, `terminate_and_run()` starts the end and leaves the rest to the driver, and `try_run_one()` returns `None`.

Startup (section 3.4), `SystemDriver`, `close()`, attached waits, and `Drop` never call the public drive methods. They use private steps only for work they own. Replace the `self.run_one()` call in `crates/actor/kernel/src/kernel/actor/actor_system/blocking/waits.rs:67-68` so that `close()` on a pooled system only waits for termination.

`ActorTestKit` uses the runtime of the setup it receives and falls back to `ManualRuntimeSetup`, so existing tests stay deterministic.

## 7. Structural rules

- **`no_std`.** The new kernel types need only `core` and `alloc`, plus `linkme`, which the kernel already uses. No `std` or `tokio` dependency enters a `*-kernel`, `*-domain`, or `*-port` crate. The build for `thumbv7em-none-eabihf` keeps passing.
- **Locks.** The design adds no `spin::Mutex` and no `parking_lot`. New shared state lives in `Executor::inner`, in atomics, or behind the port's `WakeSignal`. No external object is dropped while a lock is held.
- **`syn-check`.** No rule changes (D1). `module-wiring` rejects re-exports from other crates, and `tools/syn-check/notes/module-wiring.md` attributes that rule to #1045. The new driver types go into a `system_driver/` submodule so that `actor_system/` stays within `package-cohesion`.

## 8. Plan B

Plan B applies only if the premise gate fails, that is, if some work of a fully pooled system still needs a driver. The runtime then starts a `SystemDrive` in the background. Like `SystemDriver`, it holds only a weak reference, so the application still owns the `ActorSystem`.

The public API and decisions D3, D4, and D5 stay the same. In particular, `Drop` inside an async runtime still does not wait. The pull request that adopts Plan B records the work that needed the driver and names the test that showed it.

## 9. Verification

### 9.1 Quint

New specs, and existing ones that change, use `// spec-version: 0.2.0`.

| Spec | Kind | Contents |
|---|---|---|
| `crates/actor/kernel/specs/interface/actor_system_creation_contract.qnt` (new) | `interface` | Written from Pekko alone: typed `ActorSystem.scala:228-325`, `ActorSystemSetup.scala:64-94`, `actor-tests/src/test/scala/org/apache/pekko/actor/setup/ActorSystemSetupSpec.scala:31-73`, and `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/internal/ActorSystemSpec.scala:74-135`. The later setup wins, the guardian starts once, and an invalid guardian creates no system. |
| `crates/actor/kernel/specs/interface/dispatcher_fallback_executor_contract.qnt` (rewritten) | `interface` | The default dispatcher always has an executor. The `CAUTION` for #2298 goes away. |
| `crates/actor/kernel/specs/boundary/system_driver_lifetime_boundary.qnt` (new) | `boundary` | The invariants below. |
| `crates/actor/adaptor-tokio/specs/boundary/tokio_dispatcher_boundary.qnt` (changed) | `boundary` | Accepted work runs even if the runtime ends first. |

`system_driver_lifetime_boundary.qnt` has these invariants:

- `noStrandedSystem`: a retained system has a pool, an attached driver, or an accepted host job to finish termination.
- `ownerNeverWaitsOnSelf`: a drop inside a runtime or inside an actor never waits.
- `driverHoldsNoSystem`: a driver alone does not keep a system alive.
- `rootFailureStaysOpen`: after a failure of `/`, `when_terminated` does not complete.
- `releaseWakesDriver`: a forced release wakes an attached driver.
- `turnsHaveOneOwner`: no driver attaches during the turn of a blocking wait, and a blocking wait runs nothing while a driver is attached.

### 9.2 Model-based tests

All replays use `"mode": "quint-connect"` and the real code path. Each negative control names the divergence that it catches.

| Replay | Runs | Negative control |
|---|---|---|
| `unattended_progress_mbt_test` | Tokio with 1 and 4 workers, and `std`. The test never drives the system. PR-4a starts with this replay on pooled systems, and PR-6a adds the `StdRuntimeSetup` case. | `runs_default_dispatcher()` returns `false`: no message is handled |
| `actor_system_creation_mbt_test` | Classic and typed startup, invalid inputs, and every runtime choice. Check that manual startup drains pending work. Exercise pooled startup and `close()` without public drive calls. Test the D5 panic and the checked error separately at the Rust boundary. | The first runtime wins, the guardian starts twice, a startup failure panics, or a public drive guard fires during startup or `close()` |
| `system_driver_lifetime_mbt_test` | `EmbassyPump` and `WasmPump` with a test host, and a blocking ask on another thread | A leaving driver discards the stored reference, a forced release does not wake the driver, a driver attaches during the turn of a blocking wait, or a blocking wait steps beside a driver |
| `system_drop_mbt_test` | Drop outside a runtime, in `receive`, and in both `block_on` and spawned tasks on single- and multi-worker Tokio. Include `StdRuntimeSetup` with and without the bundle's `tokio` feature in PR-6a, plus section 5.4. | A worker waits for `post_stop` that only the same runtime can unblock, or a rejected handoff retains the system |
| The existing replay of `tokio_dispatcher_boundary.qnt` | Shut down Tokio first with `RunOnWorkers` and `RunOnEnteredThreads`. Check that queued and later stop messages run exactly once. Also shut down the executor first. | The guard fails to wake the entered workers, the last worker loses a stop message, or normal shutdown starts a rescue thread |

### 9.3 Lean 4

The proofs cover every input and add no hypothesis that excludes an edge case. The theorems restate the tables of sections 4.1 and 5.2, not the extracted code.

- `RuntimeChoice`: the six rows of section 4.1, for every number of registered defaults. Every result that is not a refusal names exactly one runtime.
- `SystemDropDecision` proves `waits_iff`, `never_waits_in_runtime`, `hand_over_has_runner`, and `caller_drives_here` over all 12 decision inputs, plus an `iff` for each `classify` result over all 8 inputs. Prove separately for every host context and boundary flag that only a known blocking context with permission can yield `caller_may_block`. Together these proofs exclude `WaitForPool` and a blocking `DriveHere` for async and unknown callers. The replay checks that real hosts supply the right context.
- `DefaultDispatcherChoice` (updated): `RunOnWorkers` if and only if there are 2 or more workers, including 0 and the maximum.

The rule that a setup holds at most one runtime depends on a map of trait objects, so Quint and property-based tests check it instead of Lean.

### 9.4 Checks that come first in a pull request

| Check | Pull request |
|---|---|
| A fully pooled system finishes `tell`, `ask` timeouts, receive timeouts, `terminate()`, and the termination callbacks unattended (the premise gate) | PR-4a |
| `impl<S: Setup> From<S> for ActorSystemSetup` compiles next to the blanket `From` implementations | PR-1 |
| On `current_thread` and one-worker multi-thread Tokio, cancelling the guard even before its first poll requests retirement. A later task can still unblock a running task, including during executor shutdown. With two or more workers, cancellation drops the worker futures. In both cases the last `RunQueue::leave` starts exactly one rescue thread if the executor is still open. | PR-3 |
| `uses_async_pool_for_drop` is `true` with `RunOnEnteredThreads` | PR-3 |
| The cost of creating many actors on one-worker Tokio, before and after. #2321 reports that moving actors to threads slows down creation until #2446 is done. | PR-3 |
| Run separate classic and typed binaries with the imports in section 4.1 and no explicit setup. Each `create` must find exactly one `std` default. Include both link lines in the guides. | PR-6b |

## 10. Pull request sequence

Each pull request keeps `main` green on its own. The target size is 600 to 1,400 changed lines.

| PR | Contents | After |
|---|---|---|
| PR-0 | This document | |
| PR-1 | Domain: `RuntimeChoice`, `SystemDropDecision`, and their proofs. Kernel: `SystemRuntime`, `PreparedRuntime`, `BoundaryRuntimeSetup`, `DEFAULT_RUNTIMES`, `Setup::system_runtime`, `From<S: Setup>`, the constructors, and `actor_system_creation_contract.qnt` with its replay. It can be split into a domain part and a kernel part. | PR-0 |
| PR-2 | Caller context, `ShardBoundary::may_block_caller`, the three-way `Drop`, host handoff and sibling paths, `system_drop_mbt_test`, and `2778-drop-of-a-system.yaml` | PR-1 |
| PR-3 | `RunOnEnteredThreads`, the rescue thread, the updated proofs, measurements, and the removal of the #2298 YAML file and `CAUTION` | PR-0 |
| PR-4a | `unattended_progress_mbt_test` first, then `TokioRuntimeSetup` and the migration of the `actor` tests | PR-1, PR-2, PR-3 |
| PR-4b | Migration of the `edge` and `stream` tests, and removal of `SpawnedActorSystem`, `spawn_system`, and `spawn_on_tokio` | PR-4a |
| PR-5 | `SystemDriver`, the Embassy and Wasm setups and pumps, `system_driver_lifetime_boundary.qnt` with its replay, and removal of `drive_async(self, ..)`, `DrivenSystem`, and `detached_dropper` | PR-4b |
| PR-6a | Explicit `StdRuntimeSetup` and `ManualRuntimeSetup`, and `ActorTestKit` support. Extend the PR-4a replay to `StdRuntimeSetup` and apply Plan B if it cannot finish unattended. | PR-1, PR-2, PR-4a |
| PR-6b | Registration of the `std` default, `ActorSystem::create` with background execution, and removal of `TypedActorBundle` | PR-6a, **#2446** |
| PR-8 | Typed examples for `std` and Tokio with the same guardian (`examples/examples/actor/adaptor/typed_adaptor_{std,tokio}_hello.rs`), and updated classic examples | PR-4a, PR-6a |
| PR-9 | `website/docs/user/{guides,getting-started,api-reference}` and the root `README`, in both languages | PR-8 |

PR-8 and PR-9 do not wait for #2446. They use `create_with_setup` with `StdRuntimeSetup`, and PR-6b changes the `std` samples to `create`.

Between PR-4a and PR-4b, `spawn_system` and the new API both exist. `spawn_system` still has callers then, so it is not a compatibility layer. The pull requests that remove a public API also update `docs/verification/public-api-evidence.json` and `docs/verification/public-api-baseline.sha256`.

## 11. Rejected alternatives

| Alternative | Why it was rejected |
|---|---|
| Make `ActorSystem` cloneable and give one clone to the driver | The driver would keep the system alive after the application drops it. |
| An extension trait for `create` in the bundle crates | Every program would import a trait that Pekko does not have. |
| A second `ActorSystem` type in the bundle crates | `ctx.system()` returns the kernel type, so users would see two types with the same name. |
| `ActorSystem<T, R: Runtime>` | The return type would differ per adaptor, and `R` would spread through every signature. |
| Change `ChannelBoundary::new()` to background execution | Every test that uses it would become non-deterministic at once. |
| Define the default runtime as an `extern "Rust"` symbol | A binary that links no bundle, such as a kernel unit test, would fail to link. A `linkme` slice is empty in that case. |
| Wait in `Drop` with `tokio::task::block_in_place` | It panics on a `current_thread` runtime. |
