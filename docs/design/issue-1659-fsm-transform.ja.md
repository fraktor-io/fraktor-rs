# `#1659` `FSM.transform(...).using(...)` 設計メモ

[English](./issue-1659-fsm-transform.md) | 日本語

- 対象 issue：[#1659](https://github.com/fraktor-io/fraktor-rs/issues/1659)（FSM の state 関数合成 `transform(...).using(...)` を移植し `FSMActorSpec` の 1 件を通す）
- 作成系統・モデル：`antigravity / gemini-4-neon-medium`（設計）、`claude / claude-opus-5-5`（実装。2章の形のまま実装し、`#[ignore]` なしで通した）
- 原典参照：Apache Pekko `v2.0.0`（commit `879512455865e4a81433c8c96fd11c2b95c5bd7d`）
  - `actor/src/main/scala/org/apache/pekko/actor/FSM.scala:530-535`
  - `actor-tests/src/test/scala/org/apache/pekko/actor/FSMActorSpec.scala:335-352`
- 関連設計：`docs/design/issue-1658-logging-fsm.md`（`#1658` `LoggingFSM`）
- 対象既存実装：
  - `crates/fraktor-actor-kernel/src/kernel/actor/fsm.rs:83-84, 245-250`
  - `crates/fraktor-actor-kernel/src/kernel/actor/fsm_state.rs`

---

## 1. 原典 Pekko `v2.0.0` の仕様（`file:line`）

`actor/src/main/scala/org/apache/pekko/actor/FSM.scala:530-535`：

```scala
final class TransformHelper(func: StateFunction) {
  def using(andThen: PartialFunction[State, State]): StateFunction =
    func.andThen(andThen.orElse { case x => x })
}

final def transform(func: StateFunction): TransformHelper = new TransformHelper(func)
```

振る舞いの要点：
1. 元の状態関数 `func` がイベントにマッチしなかった場合（`!func.isDefinedAt(event)`、Rust では `None`）、`andThen` は呼ばずそのまま未処理（`None`）を返す。
2. `func` が `State`（Rust では `Some(state)`）を返した場合のみ `andThen` を適用する。
3. `andThen` が変換対象外の場合は元の `State` をそのまま返す（`.orElse { case x => x }`）。
4. 戻り値は通常の `StateFunction` なので、`when`・`when_with_state_timeout`・`when_unhandled` のいずれにもそのまま渡せ、既存の `orElse` 合成とも透過的に組み合わさる。

---

## 2. Rust での API の形

### 2.1 型配置（1 ファイル 1 型規約準拠）

- 新規型：`crates/fraktor-actor-kernel/src/kernel/actor/fsm_transform_helper.rs` に `pub struct FsmTransformHelper<F, S, D>` を置き、`crates/fraktor-actor-kernel/src/kernel/actor.rs` から再エクスポートする。
- 入口：`Fsm<S, D>`（`fsm.rs`）に静的メソッド `pub fn transform<F>(func: F) -> FsmTransformHelper<F, S, D>` を追加する。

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

### 2.2 所有権設計の判断（`FnMut(FsmState<S, D>) -> FsmState<S, D>` を採る理由）

- `FsmState<S, D>` は `D` に `Clone` 制約を要求しないため、値渡しの `Option<FsmState<S, D>>` にすると `None` 時に元の `FsmState<S, D>` を取り戻せない。
- 参照渡し `FnMut(&FsmState<S, D>) -> Option<FsmState<S, D>>` にすると、変換側で元の `state` のビルダーメソッド（`state.replying(...)`・`state.for_max(...)`・`state.using(...)`）を連鎖できない。
- 値渡し `FnMut(FsmState<S, D>) -> FsmState<S, D>` なら、(a) `D: Clone` 不要・ゼロコピー、(b) `state.replying(...)` 等の加工と `FsmState::goto(1)` への丸ごと差し替えの両方が可能、(c) 部分マッチのフォールバックは Rust 標準の `other => other` で自然に書ける。

---

## 3. `#1658`（`LoggingFSM`）との統合関係・`no_std` 互換性

- **同一の `Fsm<S, D>` に直交して載る**：
  - `#1658` は `Fsm<S, D>` のイベント配送前後にデバッグログ出力とローリングログ記録を挟む。
  - `#1659` は `Fsm::when` / `when_with_state_timeout` / `when_unhandled` に渡す状態関数クロージャを組み立てる純粋な合成子であり、`Fsm<S, D>` の内部状態やフィールドを一切増やさない。
- **併用時の実行順（原典 `FSM.scala:986-1009` と一致）**：
  1. `#1658` が受信イベントを `rolling_log` に記録し、`processing Event(...)` を出力する。
  2. `#1659` の `transform(func).using(and_then)` で合成された状態関数が走り、`func` が `Some(s)` を返したときだけ `and_then(s)` が変換後の `FsmState` を返す（`None` なら次の `when` / `when_unhandled` へ落ちる）。
  3. `Fsm` が変換後の `FsmState` へ遷移を実行し、`#1658` が変換後の `new_state` を見て `transition <old> -> <new>` を出力する。
- **`no_std` 互換**：
  - `core::marker::PhantomData` のみを使用（ヒープ確保も増えず `std` 非依存）。`thumbv7em-none-eabihf` でそのままビルド可能。

---

## 4. 移植対象ケースの Rust 試験本文（`#1659` 実装時に `crates/fraktor-actor/tests/fsm_actor_spec.rs` へ追加）

`Fsm::transform` 実装前はコンパイルできないため、設計メモに本文を固定する。実装 PR で `crates/fraktor-actor/tests/fsm_actor_spec.rs` へ配置して `#[ignore]` を外して通す。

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
