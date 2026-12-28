# Starting children at spawn time in StubbedActorContext (#1361)

English | [日本語](./issue-1361-stubbed-child-start.ja.md)

In Pekko v2.0.0, `StubbedActorContext.spawn` and `spawnAnonymous` create a `BehaviorTestKitImpl` for each child (`actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:115-129`). Its constructor starts the child's behavior by calling `Behavior.validateAsInitial(Behavior.start(initialBehavior, context))`.

The stub in #1333 did not know the child's message type at spawn time. It deferred startup until the test first accessed the child (see `docs/design/issue-1333-actor-context-spawn-stop-watch.md` §3). The stub now starts the child at spawn time, as Pekko does.

## Design

- `fraktor-actor-typed-kernel` gained the object-safe trait `context::erased::ErasedActorContext`. The trait provides the operations of `ActorContext` and accepts actor messages as `Box<dyn Any + Send>`. It omits `current_behavior` because the child has no running behavior during startup. In Pekko, `currentBehaviorProvider` likewise has no current behavior to return during startup.
- Within the crate, `ErasedContextView<U>` presents `ErasedActorContext` as `ActorContext<U>`. The view boxes messages before passing them on. Its `self_ref` method converts the reference for boxed messages into an `ActorRef<U>`.
- `ChildBehavior::new::<U>` stores a startup function specialized for `U`. `ChildBehavior::start(&mut dyn ErasedActorContext)` uses that function to start the child's behavior, calls `validate_as_initial`, and returns the resulting `Behavior<U>` in a box.
- In `fraktor-testkit-typed`, `StubbedChild::new` creates the child's inbox and immediately starts the child in a `StartingChild` context, which implements `ErasedActorContext`. If the child panics during startup, the parent behavior that called spawn fails. The stub neither registers the child nor records a `Spawned` effect. In Pekko, an exception in the constructor likewise interrupts the spawn before the parent adds the child to `_children` or records the effect.
- `StartingChild` keeps messages boxed while it records what the child does during startup. This includes messages the child sends to itself, children it spawns and the associated effects, unhandled messages, and dead letters. When the test first accesses the child through `child_test_kit::<U>` or `child_inbox::<U>`, the stub transfers this state to a typed `StubbedActorContext<U>`. It creates a `BehaviorTestKit<U>` that runs the child's behavior without starting it a second time.

## Public API

- `fraktor-actor-typed-kernel` added the `context::erased::ErasedActorContext` trait and `ChildBehavior::start`.
- The public API of `fraktor-testkit-typed` stayed the same.

## Tests

- One test in `behavior_test_kit_spec.rs` checks that a message sent from the child's `setup` arrives immediately after spawn. A second test checks that a panic during child startup causes the parent's `run` to panic. The ledger lists both as auxiliary tests under `tests_not_counted` because neither comes from the Pekko suite.
- One additional test in `behavior_test_kit_effect_test.rs` checks that the child's test kit inherits the state the child produced during startup.
- The cases counted in #1333 observe the same results because their children do nothing during startup (see the table in #1333 §5). No cases were waiting on #1361.
