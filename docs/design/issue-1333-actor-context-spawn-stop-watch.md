# Spawning, stopping, and watching children with typed ActorContext and recording effects in BehaviorTestKit (#1333)

English | [日本語](./issue-1333-actor-context-spawn-stop-watch.ja.md)

This note records the design and implementation of the pull request for #1333. It refers to [`docs/design/actor-typed-plan.md`](./actor-typed-plan.md) as "the plan" and to the test cases in [`docs/design/issue-1274-behavior-test-kit-specs.md`](./issue-1274-behavior-test-kit-specs.md) as "the #1274 table".

The port targets Pekko v2.0.0 at `9fbd2283b1cf`. Source line numbers refer to files under `actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/`.

## Purpose

As part of T1, we added methods to the typed `ActorContext<T>` so a behavior could spawn, stop, and watch children. `StubbedActorContext` records each operation as an `Effect`. We also added methods to `BehaviorTestKit` to inspect effects and children (`has_effects`, `retrieve_effect`, `retrieve_all_effects`, `child_inbox`, `child_test_kit`, `run_ask`).

## Design decisions

- **Separate the type-erased and typed methods.** We added only object-safe methods to the `ActorContext<T>` trait (`spawn_child`, `stop_child`, `watch_ref`, `unwatch_ref`, `watch_ref_with`). The typed methods that users call (`spawn`, `spawn_anonymous`, `stop`, `watch`, `unwatch`, `watch_with`) are inherent methods on `impl dyn ActorContext<T> + '_`. A behavior receives `&mut dyn ActorContext<T>`, so it can call these methods without additional imports (§1).
- **Erase the child behavior's message type with `ChildBehavior`.** It stores `Behavior<U>` as `Any` and compares both type and identity. We left `Behavior` itself without a `PartialEq` implementation (§2).
- **Return a type-erased child reference.** The trait returns `ActorRef<Box<dyn Any + Send>>`. The `spawn` method wraps it in an `ActorRef<U>` using a crate-private type (§1).
- **Create the child's `BehaviorTestKit<U>` when the test first accesses the child.** In this PR, the stub also delayed starting the behavior until then. Pekko starts it at spawn time. On 2026-12-06, we decided to record this temporary difference in `docs/pekko-differences.md` and restore Pekko's timing in #1361 (§3). We did so in #1361 ([`docs/design/issue-1361-stubbed-child-start.md`](./issue-1361-stubbed-child-start.md)).
- **Defer Props to T6 (#1337).** In this PR, `Spawned` and `SpawnedAnonymous` carried no props. Equality depended on the behavior and, for named children, the name.

## 1. Type erasure

A behavior receives its context as `&mut dyn ActorContext<T>` (see `interpret_message` in `behavior.rs` and `ExtensibleBehavior::receive`). Adding `fn spawn<U>(..) -> ActorRef<U>` to the trait would break object safety.

The trait methods erase the child's message type.

| Trait method | Typed method (`impl dyn ActorContext<T>`) | Pekko method |
|:--|:--|:--|
| `spawn_child(behavior: ChildBehavior, name: Option<&str>) -> ActorRef<Box<dyn Any + Send>>` | `spawn(behavior, name) -> ActorRef<U>`, `spawn_anonymous(behavior) -> ActorRef<U>` | `spawn`, `spawnAnonymous` |
| `stop_child(child: &ActorRef<Infallible>)` | `stop(child: &ActorRef<U>)` | `stop` |
| `watch_ref(other: &ActorRef<Infallible>)` | `watch(other: &ActorRef<U>)` | `watch` |
| `unwatch_ref(other: &ActorRef<Infallible>)` | `unwatch(other: &ActorRef<U>)` | `unwatch` |
| `watch_ref_with(other: &ActorRef<Infallible>, message: T)` | `watch_with(other: &ActorRef<U>, message: T)` | `watchWith` |

- Stopping or watching an actor does not require its message type. The typed methods use `ActorRef::to_nothing` to pass an `ActorRef<Infallible>`, the same type of reference that `Terminated` holds.
- Giving a trait method and a typed method the same name would cause a conflict on `dyn`. Context providers (the stub and, later, the kernel adapter) implement the trait methods. Behaviors call the typed methods.
- The returned reference accepts messages as `Box<dyn Any + Send>`. To produce an `ActorRef<U>`, `spawn` wraps the reference in the crate-private `AnyActorRef<U>`, which boxes each message in `tell` before forwarding it. The path and UID stay the same, preserving `ActorRef` equality.
- A duplicate name raises `InvalidActorNameException` in Pekko. Calling `stop` on an actor that is not a child raises `IllegalArgumentException`. Both exceptions cause the behavior to fail. In fraktor, both operations cause a panic. `BehaviorTestKit::run` delivers `PostStop` before resuming the panic.

The design called for the kernel adapter (see "Out of scope") to implement the same `spawn_child` method. Like the stub, the adapter cannot call `downcast::<U>` inside `spawn_child` because it does not know `U`. The kernel cannot defer child startup. The proposed solution was to store a function that creates `Props` in `ChildBehavior`, specializing the function for `U` in `ChildBehavior::new::<U>`. The adapter would call that function to create the child, much as `with_guardian` in #734 takes `Props`. Kernel messages require `Send + Sync`, so the function could change the bounds on `U` in `new` and `spawn`. The trait methods would keep their signatures.

## 2. Behavior equality

In Pekko, `Spawned(Child.initial, "child0")` compares behaviors with `==`. Since `Behavior` does not override `equals`, this comparison checks reference identity (see `Spawned.equals` in `Effect.scala`).

In fraktor, `Behavior<T>` already had a crate-private `is_instance` method. It uses `Arc::ptr_eq` for shared instances and compares values for cases such as `same` and `stopped`. Each `ChildBehavior` stores a comparison function for its message type. Two child behaviors are equal if their types match and `is_instance` returns true. We added no public `PartialEq` implementation to `Behavior`.

The test fixture follows Pekko's `val Child.initial` by storing a single value in `OnceLock` and returning clones. Creating a fresh value on each call would give each behavior a different `Arc`, so the comparison would fail.

## 3. Children in the stub

In Pekko, `StubbedActorContext.spawn` (`internal/StubbedActorContext.scala`) creates a `BehaviorTestKitImpl[U]` for each child. Its constructor starts the child's behavior. The fraktor stub cannot create a `BehaviorTestKit<U>` in `spawn_child` because it does not know `U`. Only the behavior that spawns the child and the test that accesses it know `U`.

The stub therefore stores the following data for each child.

- the type-erased behavior (`ChildBehavior`)
- the type-erased inbox (a queue of `Box<dyn Any + Send>`) and the reference that delivers messages to it
- the `BehaviorTestKit<U>`, stored as `Box<dyn Any + Send>` once the stub creates it

On the first call to `child_test_kit::<U>(&ActorRef<U>)` or `child_inbox::<U>(..)`, the stub extracted `Behavior<U>` from `ChildBehavior` and created a `BehaviorTestKit<U>` that shared the child's inbox. At that point the child's behavior started. To share the queue, `TestInbox` began storing messages as `Box<dyn Any + Send>` internally. Its public API stayed the same.

Deferring startup until the test accessed the child delayed observable effects compared with Pekko. These included messages sent to other actors from `setup`, panics, and recorded effects. Starting the child at spawn time required a type-erased context (a second trait whose methods accept `Box<dyn Any>`) and a type that exposes the context as `ActorContext<U>`. This would nearly double the number of public methods. We recorded the difference as temporary and deferred the fix to #1361. The change in #1361 restored startup at spawn time ([`docs/design/issue-1361-stubbed-child-start.md`](./issue-1361-stubbed-child-start.md)).

On 2026-12-06, we decided to defer counting cases with observable startup actions until #1361 because the delay could change the results. In every case we counted, the child did nothing during startup (see the "Child startup" column in §5).

The stub names anonymous children `$a`, `$b`, and so on, following Pekko's `Helpers.base64`. The kernel's `next_spawn_name` uses `$` followed by a decimal number and is private to its crate, so the stub maintains its own counter.

## 4. Effect

We changed `Effect` to `Effect<T>` because `WatchedWith` carries a message of the behavior's message type.

| Variant | Pekko | Equality in this PR |
|:--|:--|:--|
| `NoEffects` | `NoEffects` | |
| `Spawned(Spawned)` | `Spawned(behavior, childName, props)` | behavior and name (`ref` is not compared) |
| `SpawnedAnonymous(SpawnedAnonymous)` | `SpawnedAnonymous(behavior, props)` | behavior (`ref` is not compared) |
| `Stopped(String)` | `Stopped(childName)` | name |
| `Watched(ActorRef<Infallible>)` | `Watched(other)` | reference |
| `Unwatched(ActorRef<Infallible>)` | `Unwatched(other)` | reference |
| `WatchedWith(ActorRef<Infallible>, T)` | `WatchedWith(other, message)` | reference and message |

Both `Spawned` and `SpawnedAnonymous` provide a constructor for test expectations. It omits the child reference, just as Pekko's `apply` sets `ref = null`. Tests can read the recorded child reference with `child_ref`.

The stub follows Pekko's recording order (`internal/EffectfulActorContext.scala`). It records `spawn` after creating the child. It records `stop`, `watch`, `unwatch`, and `watchWith` before performing the operation. Even when the target is not a child, `stop` records `Stopped` before it panics.

## 5. Which BehaviorTestKitSpec cases counted

The table below revises the rows that the #1274 table deferred to T1. It takes precedence over the #1274 table wherever the two disagree. We deferred lines 220, 302, and 318 to T6 (#1337) and line 288 to #1363 (decision of 2026-12-06).

The fixture adapted Pekko's `Parent.init` (`BehaviorTestKitSpec.scala:70-188`) by removing `Behaviors.withTimers` and keeping only the T1 commands (`SpawnChild`, `SpawnChildren`, `SpawnAnonymous`, `StopChild`, `SpawnAndWatchUnwatch`, `SpawnAndWatchWith`, `SpawnSession`, `KillSession`). The commands perform the same actions as in Pekko.

Wrapping a behavior in `withTimers` records no effects on its own. Only calls such as `startTimer` record timer effects (see `EffectfulActorContext.mkTimer`). The T1 commands use no timers, so removing the wrapper did not change the effects observed in tests that check for spawn, stop, and watch operations. We decided to count these cases on 2026-12-06. Tests that expect no effects cannot check whether the wrapper itself records anything once we remove it. We excluded those cases from the count for the same reason as the 3 cases in #1350.

| Pekko line | Case | This PR | Child startup |
|--:|:--|:--|:--|
| 220 | allow assertions on effect type | Deferred (T6, #1337). Checks `props should === Props.empty` | |
| 237 | return if effects have taken place | Implemented (not counted, #1335). The first half verifies the absence of effects | `Child.initial` (`receive`). Does nothing |
| 244 | allow assertions using partial functions - no match | Implemented (counted) | `Child.initial` (`receive`). Does nothing. The test never accesses the child |
| 255 | allow assertions using partial functions - match | Implemented (counted) | Same as above |
| 288 | return default address | Deferred (#1363). Requires typed `ActorContext.system` | |
| 295 | spawn: create children when no props specified | Implemented (counted) | Both children use `Child.initial`. Neither does anything at startup. The test accesses neither child |
| 302 | spawn: create children when props specified and record effects | Deferred (T6, #1337) | |
| 311 | spawnAnonymous: create children when no props specified and record effects | Implemented (counted) | Both children use `Child.initial`. Neither does anything at startup. The test accesses neither child |
| 318 | spawnAnonymous: create children when props specified and record effects | Deferred (T6, #1337) | |
| 388 | watch: record effects for watching and unwatching | Implemented (counted) | `Child.initial`. Started on first access through `childInbox` and did nothing |
| 396 | watch: record effects for watchWith | Implemented (counted) | Same as above |
| 407 | child actor support: allow retrieving and killing | Implemented (counted) | The session used `receiveMessage`. It started on first access through `childTestKit` and did nothing |
| 427 | child actor support: stop and restart a named child | Implemented (counted) | `Child.initial`. Does nothing. The test never accesses the child |

The `receive` and `receiveMessage` behaviors return themselves on startup without sending messages or recording effects. `Behavior::start` only runs startup logic for deferred behaviors and interceptors. The test therefore observes the same results before and after accessing the child.

We counted 8 cases and implemented 1 more without counting it. Including the 3 cases from #1350 brought the ledger totals to 8 for ported and 4 for tests_not_counted.

The negative controls in `tests/behavior_test_kit_effect_test.rs` check that an expectation fails for a different child name, a distinct behavior instance that looks identical, or `NoEffects` after a spawn. They also check that a duplicate name or a call to `stop` on a non-child fails the behavior. In the latter case, `stop` records `Stopped` before failing. Accessing a child with the wrong message type must also fail. The tests check that anonymous children receive the names `$a`, `$b`, …, `$~`, `$ab` in sequence.

In Pekko, `allow assertions using partial functions - no match` checks that the `AssertionError` message starts with `expected matching effect but got: `. In fraktor, the test uses `catch_unwind` to check the same prefix in the panic message.

## 6. Public API additions

Changes in `fraktor-actor-typed-kernel`

- `context::ChildBehavior` (`new`, `downcast`, `Clone`, `PartialEq`, `Debug`)
- 5 trait methods on `ActorContext` (`spawn_child`, `stop_child`, `watch_ref`, `unwatch_ref`, `watch_ref_with`)
- 6 typed methods on `impl dyn ActorContext<T>` (`spawn`, `spawn_anonymous`, `stop`, `watch`, `unwatch`, `watch_with`)

Changes in `fraktor-testkit-typed`

- Changed `Effect` to `Effect<T>` and added 6 variants
- `behavior_test_kit::effect::spawned::Spawned`, `SpawnedAnonymous`
- `behavior_test_kit::ReplyInbox` (`receive_reply`, `expect_reply`, `expect_no_reply`, `has_reply`)
- `BehaviorTestKit` gained `has_effects`, `retrieve_effect`, `retrieve_all_effects`, `child_inbox`, `child_inbox_named`, `child_test_kit`, and `run_ask`
- `StubbedActorContext` implemented the new `ActorContext` methods and added `child_inbox`, `child_inbox_named`, and `child_test_kit`

## Out of scope

- Spawning children in the kernel (tracked in the T1 adapter issue).
- Typed `Props` (T6, #1337), `ActorContext.system` (#1363), message adapters and ask (T2), and timers (T3).
- Starting the child at spawn time (§3). The change in #1361 restored this behavior.
