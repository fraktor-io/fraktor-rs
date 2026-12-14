# Extension Registry Verification (#1549, #2532)

English | [日本語](./issue-1549-extension-registry.ja.md)

In Apache Pekko v2.0.0, even when concurrent registrations target the same extension ID, only one caller starts creation. Subsequent registrations and lookups receive the published instance or the cached exception. During startup, library extensions are processed first. If creation fails for a resolved ID, startup terminates without processing subsequent IDs and returns the initialization exception. See [ActorSystem.scala:1090–1112](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1090-L1112), [1199–1290](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1199-L1290), and [ExtensionSpec.scala:71–162](https://github.com/apache/pekko/blob/v2.0.0/actor-tests/src/test/scala/org/apache/pekko/actor/ExtensionSpec.scala#L71-L162).

## Mapping Between Quint and Rust

The 16 runs in `extension_registry.qnt` are replayed by `extension_registry_mbt_test` in `fraktor-actor-kernel`. The model scopes lazy registration to 1 ID and 2 callers, and startup to 4 IDs and 2 lists. Creation results carry an attempt number so repeated creation is detected even when values match. Link-time registrations model upstream `reference.conf` declarations.

| Quint Transition | Rust Operation and Observation |
|---|---|
| `init`, `open` | Prepares pre-startup state and launches a lazy-registration system via `ActorSystem::with_setup`. |
| `begin`, `queue` | The creating thread waits for a signal inside the factory. The next caller also enters the real registration entry point and records either the host wait notification or the public API return value. |
| `complete`, `unwind`, `resolve` | Directs the factory to return a value or unwind, then checks the public API return value and waiter notifications. On success, verifies pointer identity with `Arc::ptr_eq`. |
| `expire` | The waiter receives `ExtensionCreationTimedOut`. The factory can still publish a successful value for the same ID afterward. |
| `call` | Invokes `register_extension_with`, `extension`, and `has_extension`, distinguishing success, unregistered, in-progress, and initialization failure. |
| `boot`, `bootLinked` | Passes the two trace lists to `ExtensionStartup`. `bootLinked` invokes `ActorSystem::new` in a binary with two `library_extension!` registrations, recording creation count and order. |
| `observeStartup` | Reads `when_terminated()` obtained by the factory during startup and compares it with the startup return value and termination outcome. |

Registration and startup lists are implemented in dedicated modules: [actor_system_extensions.rs](../../crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_extensions.rs), [extension_startup.rs](../../crates/fraktor-actor-kernel/src/kernel/actor/extension/extension_startup.rs), and [library_extension.rs](../../crates/fraktor-actor-kernel/src/kernel/actor/extension/library_extension.rs).

## Negative Controls

| Mutation | First Difference Detected by Rust MBT |
|---|---|
| Duplicate initialization | `resolve` observes creation count increase from 1 to 2. |
| Retry a cached failure | Re-registration changes creation count and error attempt number from 1 to 2. |
| Create duplicate entries at startup | `boot` with duplicates changes creation history from `[1, 3, 4]` to `[1, 1, 3, 1, 4]`. |
| Skip termination on startup failure | Termination notification disappears on failing `boot` for both library and explicit lists. |
| Reject anonymous concurrent registration | `queue` returns `ExtensionInProgress` for a caller that should wait. |
| Leave entry in-progress after unwind | `unwind` leaves the state as in-progress instead of cached failure. |
| Omit wakeup on unwind | `unwind` leaves a waiter blocked instead of notified. |

`python3 scripts/extension_registry_mutants.py quint` runs Apalache for up to 8 steps on the positive spec (`full_max_steps`) and up to 8 steps on each mutant (`max_steps`).

`scripts/quint_run_fixtures.py extension_registry` regenerates positive and negative ITF traces. A negative trace counts as rejected only when its first diverging transition and observed value match the table above.

Property-based tests run 200 trials each for lazy registration and startup using a fixed seed. The failing factory returns `Err` only on the first attempt, so retries increment the creation count and also catch buggy implementations that succeed on retry. `heavy-queue run -- env FRAKTOR_TEST_TIME_FACTOR=2.0 python3 scripts/extension_registry_mutants.py rust` copies the Git index to a temporary directory, applies cache-invalidation and omitted-termination mutations to production code, and re-runs the same PBT. Mutations compile only inside that copy.

## Upstream vs. Rust Differences

- Classic Pekko waits up to `CreationTimeout` (default 20 seconds); typed Pekko has no timeout and uses a separate table. In Rust, classic weak-reference registration (`register_extension_with`) follows classic timeout semantics, overridable via `ExtensionCreationTimeout` in `ActorSystemSetup`, and returns `ExtensionInProgress` on hosts without wait signals. By contrast, the typed weak-reference path has no deadline when both execution contexts are identified and the host can block (returning an in-progress error when waiting would risk reentrancy, either context is unnamed, or the host cannot wait without a deadline). See [ActorSystem.scala:1208–1248](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1208-L1248), [reference.conf:127](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/resources/reference.conf#L127), and [ExtensionsImpl.scala:37,88–137](https://github.com/apache/pekko/blob/v2.0.0/actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala#L88-L137).
- In Rust, concurrent requests from another execution context wait on both classic and weak creations up to `CreationTimeout` (and typed requests wait until completion when both execution contexts are known and distinct), returning the created instance or kept failure (#152). When the caller is confirmed to share the creator's execution context (or both classic sides are anonymous), the request returns `ExtensionInProgress` (or the id's `fail_on_creation_access` error) immediately without waiting. If both weak execution contexts are anonymous, reentrancy cannot be detected and bounded waiting ends at timeout. If creation panics, the in-progress marker is replaced with the kept failure and waiters are woken (#151, #152). See [actor_system_extensions.rs](../../crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_extensions.rs).
- Calling Pekko's `hasExtension` on a failed ID throws the cached exception. Rust returns `false` and surfaces the same `ExtensionError` via `extension`. For an unregistered ID, upstream API comments state `IllegalStateException` while the implementation throws `IllegalArgumentException`. This model treats the implementation's "unregistered" outcome as canonical, and Rust replay checks `ExtensionNotRegistered`. See [ActorSystem.scala:729–741](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L729-L741), [1208–1222](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1208-L1222), [1254–1259](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1254-L1259), and [actor_system_extensions.rs](../../crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_extensions.rs).
- Pekko skips `pekko.extensions` entries whose names fail to resolve, but returns creation exceptions for resolved IDs to the caller. Rust startup lists take typed IDs directly. Factories after a failing ID are not called, and teardown starts as the startup error returns. Because `ActorSystem::drop` still drives termination even if the explicit `terminate` call is removed, the termination negative control bypasses both to observe the missing termination result. See [ActorSystem.scala:1268–1290](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1268-L1290), [extension_startup.rs:29–52](../../crates/fraktor-actor-kernel/src/kernel/actor/extension/extension_startup.rs#L29-L52), and [actor_system_value.rs:940–955](../../crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_value.rs#L940-L955).
