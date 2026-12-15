# `#1659` `FSM.transform(...).using(...)` Design Note

English | [日本語](./issue-1659-fsm-transform.ja.md)

- Target issue: [#1659](https://github.com/fraktor-io/fraktor-rs/issues/1659) (port FSM state function composition `transform(...).using(...)` and pass the 1 case in `FSMActorSpec`)
- Authoring system/model: `antigravity / gemini-4-neon-medium` (design), `claude / claude-opus-5-5` (implementation, implemented exactly as designed in Section 2 and passing with zero `#[ignore]`)
- Upstream reference: Apache Pekko `v2.0.0` (commit `879512455865e4a81433c8c96fd11c2b95c5bd7d`)
  - `actor/src/main/scala/org/apache/pekko/actor/FSM.scala:530-535`
  - `actor-tests/src/test/scala/org/apache/pekko/actor/FSMActorSpec.scala:335-352`
- Related design: `docs/design/issue-1658-logging-fsm.md` (`#1658` `LoggingFSM`)
- Existing target files:
  - `crates/fraktor-actor-kernel/src/kernel/actor/fsm.rs:83-84, 245-250`
  - `crates/fraktor-actor-kernel/src/kernel/actor/fsm_state.rs`

---

## 1. Upstream Pekko `v2.0.0` specification (`file:line`)

`actor/src/main/scala/org/apache/pekko/actor/FSM.scala:530-535`:

```scala
final class TransformHelper(func: StateFunction) {
  def using(andThen: PartialFunction[State, State]): StateFunction =
    func.andThen(andThen.orElse { case x => x })
}

final def transform(func: StateFunction): TransformHelper = new TransformHelper(func)
```

Key behavioral points:
1. If the original state function `func` does not match the event (`!func.isDefinedAt(event)`, `None` in Rust), `andThen` is not called and unhandled (`None`) is returned.
2. `andThen` runs only when `func` returns a `State` (`Some(state)` in Rust).
3. If `andThen` does not match the returned `State`, the original `State` is returned unchanged (`.orElse { case x => x }`).
4. Because the return value is a regular `StateFunction`, it can be passed directly to `when`, `when_with_state_timeout`, or `when_unhandled`, and composes transparently with existing `orElse` chaining.

---

## 2. Rust API shape

### 2.1 Type placement (following the one-type-per-file rule)

- New type: Define `pub struct FsmTransformHelper<F, S, D>` in `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transform_helper.rs` and re-export it from `crates/fraktor-actor-kernel/src/kernel/actor.rs`.
- Entry point: Add static method `pub fn transform<F>(func: F) -> FsmTransformHelper<F, S, D>` to `Fsm<S, D>` (`fsm.rs`).

```rust
pub struct FsmTransformHelper<F, S, D> {
  func: F,
  _marker: core::marker::PhantomData<fn() -> (S, D)>,
}

impl<F, S, D> FsmTransformHelper<F, S, D>
where
  F: FnMut(&mut ActorContext<'_>, &FsmView<S>, &Message, &D) -> Option<FsmState<S, D>> + Send + 'static,
  S: 'static,
  D: 'static,
{
  pub(crate) fn new(func: F) -> Self {
    Self { func, _marker: core::marker::PhantomData }
  }

  /// Composes `self.func` with `and_then`, mirroring `TransformHelper.using`
  /// (`FSM.scala:531-532`).
  ///
  /// When `self.func` returns `None`, `and_then` is not called and `None` is
  /// returned. When `self.func` returns `Some(state)`, `and_then(state)`
  /// produces the resulting `FsmState<S, D>`.
  pub fn using<T>(
    mut self,
    mut and_then: T,
  ) -> impl FnMut(&mut ActorContext<'_>, &FsmView<S>, &Message, &D) -> Option<FsmState<S, D>> + Send + 'static
  where
    T: FnMut(FsmState<S, D>) -> FsmState<S, D> + Send + 'static,
  {
    move |context, view, event, data| {
      let state = (self.func)(context, view, event, data)?;
      Some(and_then(state))
    }
  }
}

impl<S: 'static, D: 'static> Fsm<S, D> {
  /// Begins transforming the `FsmState` returned by a state function.
  ///
  /// Mirrors `FSM.transform` (`FSM.scala:535`).
  pub fn transform<F>(func: F) -> FsmTransformHelper<F, S, D>
  where
    F: FnMut(&mut ActorContext<'_>, &FsmView<S>, &Message, &D) -> Option<FsmState<S, D>> + Send + 'static,
  {
    FsmTransformHelper::new(func)
  }
}
```

### 2.2 Ownership design rationale (why `FnMut(FsmState<S, D>) -> FsmState<S, D>`)

- Because `FsmState<S, D>` does not require `D: Clone`, taking by value and returning `Option<FsmState<S, D>>` would lose the original `FsmState<S, D>` on `None`.
- Taking by reference (`FnMut(&FsmState<S, D>) -> Option<FsmState<S, D>>`) would prevent chaining builder methods on the original state (`state.replying(...)`, `state.for_max(...)`, `state.using(...)`).
- Taking and returning by value (`FnMut(FsmState<S, D>) -> FsmState<S, D>`) requires no `D: Clone` with zero copies, supports both modifying `state` (`state.replying(...)`) and replacing it outright (`FsmState::goto(1)`), and expresses partial-match fallback naturally in Rust with `other => other`.

---

## 3. Integration with `#1658` (`LoggingFSM`) and `no_std` compatibility

- **Orthogonal on the same `Fsm<S, D>`**:
  - `#1658` brackets event delivery on `Fsm<S, D>` with debug logging and rolling log recording.
  - `#1659` is a pure combinator that builds a state function closure passed to `Fsm::when`, `when_with_state_timeout`, or `when_unhandled`, adding zero internal state or fields to `Fsm<S, D>`.
- **Combined execution order (matches upstream `FSM.scala:986-1009`)**:
  1. `#1658` records the incoming event in `rolling_log` and emits `processing Event(...)`.
  2. The state function composed by `#1659` `transform(func).using(and_then)` runs; only when `func` returns `Some(s)` does `and_then(s)` produce the transformed `FsmState` (on `None`, delivery falls through to the next `when` or `when_unhandled`).
  3. `Fsm` executes the transition to the transformed `FsmState`, and `#1658` logs `transition <old> -> <new>` using the transformed `new_state`.
- **`no_std` compatibility**:
  - Uses only `core::marker::PhantomData` with no extra heap allocations and no `std` dependency. Builds directly for `thumbv7em-none-eabihf`.

---

## 4. Ported Rust test body (added to `crates/fraktor-actor/tests/fsm_actor_spec.rs` when implementing `#1659`)

Because this test cannot compile before `Fsm::transform` exists, its body is fixed here in the design note. The implementation PR places it in `crates/fraktor-actor/tests/fsm_actor_spec.rs`, removes `#[ignore]`, and verifies it passes.

```rust
// "allow transforming of state results" (`FSMActorSpec.scala:335-352`)
#[test]
#[ignore = "https://github.com/fraktor-io/fraktor-rs/issues/1659"]
fn allows_transforming_of_state_results() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm = spec.system_mut().actor_of(Props::new(|| {
    let mut fsm: Fsm<i32, i32> = Fsm::new();
    fsm.start_with(0, 0);
    fsm.when(
      0,
      Fsm::transform(|_context: &mut ActorContext<'_>, _view: &FsmView<i32>, event: &Message, _data: &i32| {
        match word(event)? {
          | "go" => Some(FsmState::stay()),
          | _ => None,
        }
      })
      .using(|_state| FsmState::goto(1)),
    );
    fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _data: &i32| {
      Some(FsmState::stay())
    });
    fsm
  }));

  let sender = spec.test_actor();
  fsm.tell(SubscribeTransitionCallBack(sender.clone()), sender.clone());
  fsm.tell("go", sender);

  let current: CurrentState<i32> = spec.expect_msg_type();
  assert_eq!(current.fsm_ref, fsm);
  assert_eq!(current.state, 0);

  let transition: Transition<i32> = spec.expect_msg_type();
  assert_eq!(transition.fsm_ref, fsm);
  assert_eq!(transition.from, 0);
  assert_eq!(transition.to, 1);

  spec.terminate();
}
```
