# actor-typed T0a design (#1200)

English | [日本語](./issue-1200-actor-typed-t0a.ja.md)

Status: design for the two T0a PRs. The parent issue is #1177, and the overall plan is `docs/design/actor-typed-plan.md` (hereafter "the plan").

Pinned revision: Pekko v2.0.0 `9fbd2283b1cf`.

## Purpose

Port T0a, the first group in §4.2 of the plan. The target is 17 cases across `TerminatedSpec` (1), `OrElseSpec` (3), and `scaladsl/StashBufferSpec` (13). All of them use only `BehaviorTestKit`, `TestInbox`, and `StubbedActorContext` and do not create a system. This group establishes the typed crate layout and the `ActorRef<T>` design up front.

The work is split into two PRs (operations decision).

| PR | Contents | Tests |
|:--|:--|:--|
| PR 1 | Two crates, Behavior core, `TestInbox`, `BehaviorTestKit`, minimal stub context, dependency direction checks | `TerminatedSpec` (1), `OrElseSpec` (3) |
| PR 2 | `StashBuffer`, remaining stub context methods (current behavior, unhandled recording, dead letters) | `StashBufferSpec` (13) |

This document covers PR 1's design and summarizes PR 2 in the "PR 2: StashBuffer" section.

## Crates and modules

Following Option B in §3.2 of the plan, we add two crates. Dependencies follow Decision 1 in §5.2 of the plan and are recorded identically in `ALLOWED` (`scripts/check_crate_dependencies.py`) and `allowed_crates` (`tools/actor-architecture`).

| Crate | Kind | Allowed actor crate dependencies | Dependencies used in PR 1 |
|:--|:--|:--|:--|
| `fraktor-actor-typed-kernel` | `no_std` (`alloc`) | `fraktor-actor-kernel`, `fraktor-actor-port` | kernel (`ActorPath` only) |
| `fraktor-testkit-typed` | `std` | `fraktor-actor-kernel`, `fraktor-actor-port`, `fraktor-actor-typed-kernel` | kernel (`ActorPath`, `Address`), typed |

In §3.3 of the plan, `fraktor-testkit-typed` also depends on the bundle and `fraktor-testkit` to assemble a system. Because T0 tests do not create a system, PR 1 omits those dependencies. We will expand the dependencies and both allow tables together when T1 needs them.

Modules are grouped by responsibility rather than laid out flat. Re-exports appear only when a parent wires a direct leaf child via `mod x; pub use x::X;`. Code and tests inside the crates import from the defining module path.

### `fraktor-actor-typed-kernel`

| Module | Public types | Upstream |
|:--|:--|:--|
| `actor_ref` | `ActorRef<T>`, `ActorRefImpl<T>` | `ActorRef.scala`, `internal/ActorRefImpl.scala` |
| `behavior` | `Behavior<T>`, `Behaviors`, `ExtensibleBehavior<T>`, `BehaviorInterceptor<T>`, `PreStartTarget`, `ReceiveTarget`, `SignalTarget`, `Signal`, `Terminated`, `ChildFailed`, `FailureCause` | `Behavior.scala`, `internal/BehaviorImpl.scala`, `internal/InterceptorImpl.scala`, `BehaviorInterceptor.scala`, `MessageAndSignals.scala`, `scaladsl/Behaviors.scala` |
| `context` | `ActorContext<T>` | `scaladsl/ActorContext.scala`, `TypedActorContext.scala` |

Three types are crate-private: `InterceptorBehavior<T>` (upstream `InterceptorImpl`), `ReceiveBehavior<T>` (`ReceiveBehavior` and `ReceiveMessageBehavior`), and `NothingRef<T>` (see "`ActorRef<Nothing>`" below).

### `fraktor-testkit-typed`

| Module | Public types | Upstream |
|:--|:--|:--|
| `behavior_test_kit` | `BehaviorTestKit<T>`, `TestInbox<T>`, `StubbedActorContext<T>` | `scaladsl/BehaviorTestKit.scala`, `internal/BehaviorTestKitImpl.scala`, `scaladsl/TestInbox.scala`, `internal/TestInboxImpl.scala`, `internal/StubbedActorContext.scala` |

One type is crate-private: `InboxRef<T>` (the `FunctionRef` provided by `TestInboxImpl`).

## Shape of `ActorRef<T>`

Upstream `ActorRef[-T]` is a trait whose implementations mix in `internal/ActorRefImpl` (`ActorRefAdapter` wrapping classic, plus `FunctionRef` and `DebugRef` in the test kit). In Rust, tests and messages need a concrete handle that can be passed around, cloned, and compared. We split it into two parts.

- `ActorRef<T>`: user-facing handle holding `Arc<dyn ActorRefImpl<T>>` and delegating `tell` and `path`.
- `ActorRefImpl<T>`: delivery trait providing `tell`, `path`, and `uid`. Corresponds to upstream `ActorRefImpl`.

Implementations fall into two families. The kernel-wrapping implementation will live in `fraktor-actor-typed-kernel` in T1 when systems are added. Test implementations live in `fraktor-testkit-typed` (`InboxRef` in PR 1). Because kernel `ActorRef` constructors are `pub(crate)` (§2, row 3 of the plan), test implementations do not construct kernel `ActorRef` values.

**Equality.** Upstream `ActorRefImpl.equals` compares `path` and `uid` and ignores the message type. `ActorRef<T>` likewise compares `ActorRefImpl::path` and `ActorRefImpl::uid`, implementing `PartialEq<ActorRef<U>>` across message types. Kernel `ActorPath` carries no `uid` (in kernel, `uid` lives on `ActorRef` behind a `pub(crate)` accessor), so `ActorRefImpl` returns `uid` separately. Wrapping kernel `ActorRef` in T1 will need a public `uid` accessor on kernel `ActorRef`; we record that as a candidate kernel addition for T1.

**Assigning `uid`.** Upstream `TestInbox` and `BehaviorTestKit` use random UIDs. The test kit assigns UIDs from a process-wide counter, skipping 0 because 0 represents "no instance" (kernel `UNDEFINED_UID`). Random values can collide, whereas a counter cannot.

**`ActorRef<Nothing>`.** Upstream `ActorRef` is contravariant, so any `ActorRef[T]` fits as `ActorRef[Nothing]` inside `Terminated`. Because a Rust handle has no variance, `ActorRef::to_nothing` performs the conversion explicitly using `core::convert::Infallible` for `Nothing`. The converted reference is `NothingRef`, which accepts no messages and returns the original reference's `path` and `uid`, preserving equality with the original ref.

## Representing `Behavior`

`Behavior<T>` is an immutable value backed by a private enum matching upstream `BehaviorTags`.

| Variant | Upstream |
|:--|:--|
| `Extensible(Arc<dyn ExtensibleBehavior<T>>)` | `ExtensibleBehavior` |
| `Intercepted(Arc<InterceptorBehavior<T>>)` | `InterceptorImpl` (a subtype of `ExtensibleBehavior` upstream) |
| `Deferred(Arc<dyn Fn(&mut dyn ActorContext<T>) -> Behavior<T>>)` | `DeferredBehavior` |
| `Empty`, `Ignore`, `Unhandled`, `Same`, `Stopped` | Companion objects of the same names |

Interpreter functions from upstream's `Behavior` companion object become methods on `Behavior<T>` (`start`, `canonicalize`, `interpret_message`, `interpret_signal`, `is_alive`, `is_unhandled`, `validate_as_initial`). They are public because `OrElseSpec`'s interceptor calls them. Where upstream compares by `eq` (such as `start` returning the same interceptor when the inner behavior is unchanged), we compare with `Arc::ptr_eq` and matching variants.

`Intercepted` is separated from `Extensible` so `start` and `existsInStack` can recognize interceptors. Upstream recognizes `InterceptorImpl` by runtime type.

**Representing failure.** Following Decision 3 in §5.2 of the plan, typed uses panics just like classic kernel. Places where upstream throws `IllegalArgumentException` (such as trying to interpret `same` or `unhandled`) panic with the upstream message. Unhandled `Terminated` also panics with the upstream `DeathPactException` message. How supervision receives typed failures is decided in group T4. Under `no_std`, panics unwind or abort according to the target and supervision does not run, matching classic.

**DSL.** Upstream Scala and Java DSLs are unified into one (§3.3 of the plan). `Behaviors` holds associated functions only: `setup`, `same`, `unhandled`, `stopped`, `empty`, `ignore`, `receive`, `receive_message`, `receive_message_partial`, and `intercept`. Partial functions return `Option`, with `None` treated as unhandled.

## Interceptors

`BehaviorInterceptor<T>` provides `around_start`, `around_receive`, `around_signal`, and `is_same`. Following upstream `InterceptorImpl`, it starts the result and then deduplicates. If an interceptor matching `is_same` is already present in the started behavior, return it as-is; otherwise wrap it again with this interceptor.

A single interceptor instance is reused across re-wrappings (upstream passes the same instance in `new InterceptorImpl(interceptor, started)`). The instance is therefore shared via `Arc`. Methods take `&self`, and stateful interceptors manage interior mutability themselves so the framework never calls user interceptors while holding a lock (`AGENTS.md` rule against invoking callbacks under locks).

`is_same` defaults to instance identity, matching upstream. For interceptors that compare by type, `BehaviorInterceptor` has `Any` as a supertrait. `OrElseSpec`'s interceptor upcasts `&dyn BehaviorInterceptor<T>` to `&dyn Any` to inspect its type.

PR 1 handles only interceptors whose outer and inner message types match. Upstream `BehaviorInterceptor[Outer, Inner]` with differing types (`transformMessages` and combinations with `narrow`) requires context type adaptation and is added in T1 with `InterceptSpec`. Upstream `interceptMessageClass` filters by runtime type; when outer and inner types match, all messages match, so it is not ported.

## Signal

Upstream `Signal` is an open trait, whereas Rust uses a closed enum. PR 1 defines `PreRestart`, `PostStop`, `Terminated`, and `ChildFailed`. `MessageAdaptionFailure` will be added in group T2 (message adapters).

Upstream `ChildFailed` extends `Terminated`, so the `Terminated(ref)` extractor matches `ChildFailed` as well. `Signal::terminated()` responds to both variants to preserve this behavior, which `TerminatedSpec` verifies.

`ChildFailed` holds its cause in `FailureCause`, which wraps `Arc<dyn Any + Send + Sync>` and compares equal only for the same instance (matching Java exception `equals`). Kernel also has a failure cause type (`supervision::ErrorCause`), which is `pub(crate)`. Because parent-side cause delivery is decided in #714, the final shape of `FailureCause` will align with #714.

## Test kit

`BehaviorTestKit` ports the paths of upstream `BehaviorTestKitImpl` exercised by T0a. Construction starts the behavior and checks `validate_as_initial`. `run` interprets a message on the current behavior and runs `canonicalize` against the current behavior. On failure, it sends `PostStop` and rethrows the original panic (upstream `handleException`). `signal`, `run_one`, `self_inbox`, `current_behavior`, `returned_behavior`, and `is_alive` are also ported.

`TestInbox` ports upstream `TestInboxImpl` and drains messages sent to its ref in order. Its path matches upstream `pekko.actor.typed.inbox://anonymous/<name>`. In PR 1, `StubbedActorContext` holds only its own ref (`self_ref`) and inbox.

Items not yet ported are listed below. None of them is exercised by the 17 T0a cases, and each will be added in its planned group.

| Not ported yet | Target group |
|:--|:--|
| `Effect` recording (spawn, watch, timers, etc.) and `expectEffect` | T0b (`BehaviorTestKitSpec`) |
| Message adapter interceptor (`BehaviorTestKitImpl.Interceptor`) and `runAsk` | T0b, T2 |
| `ControlledExecutor` `runAllTasks` | T0b |
| Child spawning, `childInbox`, `childTestKit` | T0b |
| Log recording (`logEntries`) | T0b, T5 |
| Actor thread check (`setCurrentActorThread`) | T1 |

## Test location and host

Per Decision 1 in §5.2 of the plan, typed's lib keeps only pure tests that need no host. PR 1 adds no lib tests. All 17 cases use the test kit and live in `crates/actor-testkit-typed/bundle/tests/`, one file per node (`terminated_spec.rs`, `or_else_spec.rs`, and `stash_buffer_spec.rs` in PR 2). (Migrated directly under Cargo auto-discovered `tests/` in #1830.)

The test binaries use kernel `ActorPath` and `Address`, but they create no system and therefore do not reference execution host symbols. This mirrors how kernel doctests link without a host. We added `fraktor-actor-typed-kernel` to the CI `thumbv7em` `cargo check` to verify `no_std` compilation.

## PR 2: StashBuffer

PR 2 covers `StashBuffer` and the 13 cases of `StashBufferSpec`.

- **Location.** `StashBuffer<T>` and `StashOverflowError` live in the `stash` module of `fraktor-actor-typed-kernel`, along with `Behaviors::with_stash`.
- **Sharing and reentrancy.** Upstream tests call `stash` and `clear` on the same buffer from a behavior running inside `unstash` (3 cases). The buffer is therefore a cloneable handle (`Arc` plus `spin::Mutex`). It locks only while reading or mutating messages and holds neither a lock nor a borrow while interpreting a behavior. When reading a message, the buffer takes it out under the lock, lends it while unlocked to run `Clone`, `PartialEq`, or user closures, and puts it back under a second lock (#1312). No user code runs under any lock, and `T: Send` alone suffices for the buffer to be `Send + Sync`. Sharing via `Arc<T>` would require `T: Sync`, and per-message locking would deadlock on reentrant reads of the same message. Reading an already-lent message panics with a reason naming the slot instead of deadlocking. That divergence is recorded as an environment difference in `docs/pekko-differences.md` (covered by `stash_buffer_lock_test.rs`). Lending state is specified in `crates/actor-typed/kernel/specs/interface/stash_buffer_lending_contract.qnt`, with the invariant that no message is lost except via `clear` or dequeue. The Rust replay `stash_buffer_lending_mbt_test` replays `lend(i)` steps recursively inside `exists` and rejects a broken variant that drops the lent head before rejecting. The dequeue count is fixed at call entry as `min(n, size)`, rechecking emptiness on each item (upstream `take(math.min(numberOfMessages, size))` and `hasNext = nonEmpty`). Where upstream restores the in-progress unstash behavior in `finally`, Rust restores it on drop.
- **Passing context as an argument.** Upstream `StashBuffer` stores the context at creation, which in Rust overlaps with the context borrow passed to a behavior. Instead, `unstash` and `unstash_all` accept the context as a parameter.
- **Methods added to `ActorContext`.** Added `current_behavior` (the behavior resumed when `unstash` starts from `same`), `on_unhandled`, and `send_to_dead_letters` (for leftovers when a behavior stops). The stub context tracks the current behavior, unhandled messages, and a dead-letters inbox. A context created via `StubbedActorContext::new(name)` has no running behavior and panics if `current_behavior` is queried (matching the uninvoked provider passed in upstream tests).
- **Places where upstream throws.** Matching the classic kernel stash precedent, `try_stash` returns `StashOverflowError` and `stash` panics with the upstream message (`Couldn't add [..] because stash with capacity [..] is full`). `head` on an empty buffer returns `None` (upstream throws `NoSuchElementException`). Starting `unstash` with `unhandled` panics with the upstream message.
- **Where `T: Clone` is required.** `unstash` clones a message before interpreting it so that unhandled messages can be passed to `on_unhandled`. `head` clones to return an owned value. `for_each`, `exists`, and `contains` read lent messages and do not require `Clone`.
- **Not ported yet.** Upstream wraps exceptions thrown during unstash in `UnstashException` so supervision knows which behavior failed; this will be added in T4. The branch for stashing a `Signal` is omitted because typed `T` cannot be a `Signal`.

### Quint specification and MBT

`crates/actor-typed/kernel/specs/interface/stash_buffer_contract.qnt` specifies `StashBuffer` strictly from upstream `StashBufferImpl`. Each action represents one `unstash` call, parameterized by how the behavior reacts to the first, second, and subsequent dequeued items (do nothing, stash 1 or 2 items, clear, or clear then stash). This lets broken model variants run the same step sequence so divergences show up in state.

| Invariant | Meaning |
|:--|:--|
| `withinCapacity` | Buffer never exceeds capacity |
| `firstInFirstOut` | Dequeued order and buffer contents preserve stash order |
| `callTakesAtMostItsStartSize` | A single call dequeues no more items than were present when it started |
| `clearedNeverDelivered` | Messages removed by `clear` are never delivered |

Model bounds: capacity 3, requested count 0 to 4, IDs up to 6. CI `quint verify` (quint 0.35.0, Apalache 0.62.4) checks up to 4 steps on PRs (about 13 seconds locally) and up to 5 steps on scheduled full runs (about 85 seconds). Both broken variants violate invariants within 4 steps of `quint verify`.

Verified results (`quint` 0.32.0, 5000 samples each, up to 10 steps):

- No invariant is violated. All three actions (`stash`, `clear`, `unstash`) and all four reactions (`stash`, `stashTwice`, `clear`, `clearThenStash`) occur at least once. Both mid-call overflow and stopping at the requested count with remaining items occur.
- Both broken variants violate invariants: `takes_what_it_stashed` (draining until empty) violates `callTakesAtMostItsStartSize`, and `clear_misses_the_call` (mid-call clear fails to remove remaining items) violates `clearedNeverDelivered`.

The Rust replay (`crates/actor-testkit-typed/bundle/tests/stash_buffer_mbt_test.rs`) replays 6 runs against the real `StashBuffer` and stub context, checking buffer contents, delivery order, and overflow count at every step. As negative controls, it replays traces from both broken models and verifies they diverge at the call step: the first model delivers the newly stashed 3 while the implementation stops at `[1, 2]` and leaves 3 buffered; the second model delivers a cleared message while the implementation does not.

This mechanism differs from classic `crates/actor/kernel/specs/interface/bounded_stash_contract.qnt`. Classic `unstashAll` prepends the stash back onto the mailbox and drops the oldest items to dead letters on overflow. Both share FIFO and capacity invariants, whereas typed interprets synchronously within the call, caps the count at the size on entry, and rejects messages that do not fit.

## Verification

- PR 1: pushed a test-porting commit with a broken Behavior interpreter that dropped the next behavior to branch CI and confirmed all 3 cases of `OrElseSpec` failed. On the implementation commit, all 4 tests passed along with clippy, fmt, syn checker, dependency checks (Cargo and ArchUnitRust), and the `thumbv7em` check.
- PR 2: per owner directive (2026-12-05), no RED probe branch was used. Test sensitivity is demonstrated in the same PR via negative controls (the real `StashBuffer` replay rejects traces from both broken models), with full verification run on PR CI.
