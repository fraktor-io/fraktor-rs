# `ActorContext` の message adapter と ask、`BehaviorTestKit` の `Effect` 記録（#1334 / T2）

- 対象 issue: [#1334](https://github.com/fraktor-io/fraktor-rs/issues/1334)（#1274 の束 T2）
- 根拠の原典版: Apache Pekko `v2.0.0` (`9fbd2283b1cf`)
- 解けるケース数: **10 件**（`BehaviorTestKitSpec.scala` の T2 関連 10 件。うち 6 件は T2 単体で green 化でき、残る 4 件の ask 完了・タイムアウト系は T5 `#1336` の `context.log` / `log_entries()` と合わせて原典と同一の検証が閉じる）
- 前提: T1（`#1333`）の `ActorContext<T>` 型消去パターン（`crates/fraktor-actor-typed/src/context/actor_context.rs`）と `BehaviorTestKit` / `StubbedActorContext` / `Effect<T>` の基盤は `main` に投入済み。
- スコープ外（#1334 記載どおり）: kernel 側 `ActorContextAdapter` での実実行（`spawn_message_adapter` / `message_adapter` / `ask` の実行時配線）と T3・T5・T6・T7。

---

## 1. Pekko `v2.0.0` の根拠（`file:line`）

| 項目 | 原典 `file:line` | 既定の振る舞い・不変条件 |
|---|---|---|
| `ActorContext.spawnMessageAdapter` | `actor-typed/.../scaladsl/ActorContext.scala:261-266`, `internal/ActorContextImpl.scala:296-306` | 内部 API。`name` 無しは匿名子名（`$a` 等）、`name` 有りは `${childName.next()}-$name` を使う（同名重複を許す）。 |
| `StubbedActorContext.internalSpawnMessageAdapter` | `actor-testkit-typed/.../internal/StubbedActorContext.scala:175-189` | 子名を生成して `(path / n).withUid(...)` を作り、`BehaviorImpl.ignore` の子 testkit を `_children` に登録したうえで、`FunctionRef` が `f(msg)` の結果を `selfInbox.ref` に送る。 |
| `Effect.SpawnedAdapter` / `SpawnedAnonymousAdapter` | `actor-testkit-typed/.../Effect.scala:157-215`, `internal/EffectfulActorContext.scala:108-117` | `SpawnedAdapter` の等価比較は `name` のみ（`ref` は無視）。`SpawnedAnonymousAdapter` の等価比較は型一致のみで常に `true`（`ref` は無視）。 |
| `ActorContext.messageAdapter` | `actor-typed/.../scaladsl/ActorContext.scala:294`, `internal/ActorContextImpl.scala:308-333` | 型ごとに最大 1 件のみ保持し、同一型を再登録すると古い登録を置換する。検索順は後登録優先（逆順）。内部アダプタ `ActorRef` は初回登録時に `"adapter"` 名で 1 つだけ遅延生成して再利用する（`SpawnedAdapter` Effect は記録しない）。 |
| `BehaviorTestKitImpl.Interceptor` | `actor-testkit-typed/.../internal/BehaviorTestKitImpl.scala:175-179, 212-238` | `messageAdapter` が送る `AdaptWithRegisteredMessageAdapter(msg)` を `run` / `runOne` の受信時に横取りし、登録済みアダプタから変換して behavior に渡す。 |
| `Effect.MessageAdapter` | `actor-testkit-typed/.../Effect.scala:220-226`, `internal/EffectfulActorContext.scala:118-128` | `messageClass` と変換関数 `adapt` を保持し、`messageAdapter` 呼び出しごとに `effectQueue` へ記録する。 |
| `ActorContext.ask`（TestKit 側） | `actor-typed/.../scaladsl/ActorContext.scala:319-320`, `internal/EffectfulActorContext.scala:46-101` | `responseTimeout > 0` を検査（0 以下は `IllegalArgumentException` 相当の panic: `"Timeout length must be positive, question not sent to [$target]"`）。`replyTo` に `ignoreRef` を渡して `createRequest(replyTo)` を生成し、`target ! askMessage` を送ったうえで `AskInitiated` を記録する。 |
| `Effect.AskInitiated` | `actor-testkit-typed/.../Effect.scala:55-92`, `scaladsl/Effects.scala:35-39` | 等価比較は第 1 引数リスト `(target, responseTimeout, responseClass)` のみ（`askMessage`・`forwardResponse`・`mapResponse` は無視）。`respondWith` / `timeout()` は合計 1 回だけ完了でき、2 回目以降は `IllegalStateException("Can only complete the ask once")`（期待値専用インスタンスの完了は `"Can only complete and ask from a BehaviorTestKit-emitted effect"`）。`adaptResponse` / `adaptTimeout` は副作用なしで何度でも呼べる。タイムアウト文言は `"Ask timed out on [$target] after [${responseTimeout.toMillis} ms]. Message of type [${askMessage.getClass.getName}]. A typical reason for \`AskTimeoutException\` is that the recipient actor didn't send a reply."`。 |
| `BehaviorTestKit.run`（canonicalize の分離） | `actor-testkit-typed/.../internal/BehaviorTestKitImpl.scala:170-185`, `BehaviorTestKitSpec.scala:369-375` | `returnedBehavior` は `Behaviors.same` 等の未解決値、`currentBehavior` は `canonicalize` 後の実 behavior を保持する。 |

---

## 2. `fraktor-actor-typed` の設計（`no_std`・object-safe）

`crates/fraktor-actor-typed/src/context/actor_context.rs` の既存設計（`trait ActorContext<T>` に型消去メソッドを置き、`impl<T: 'static> dyn ActorContext<T> + '_` に型付き facade を載せる）を踏襲する。`std` は一切使わず `core` + `alloc` と既存の `fraktor_actor_kernel::kernel::routing::TimeoutException` のみを用いる。

### 2.1 `trait ActorContext<T: 'static>` へ追加する object-safe メソッド

```rust
/// Erased message adapter function (`U -> T`).
pub type ErasedMessageAdapter<T> = Arc<dyn Fn(Box<dyn Any + Send>) -> T + Send + Sync>;

/// Erased ask response mapper (`Result<Res, TimeoutException> -> T`).
pub type ErasedAskResponseMapper<T> =
  Arc<dyn Fn(Result<Box<dyn Any + Send>, TimeoutException>) -> T + Send + Sync>;

/// Erased ask request sender. Receives an erased `reply_to` ref, sends the
/// request to the target, and optionally returns a boxed clone of the request
/// message for `Effect::AskInitiated` inspection.
pub type ErasedAskRequestSender =
  Box<dyn FnOnce(ActorRef<Box<dyn Any + Send>>) -> Option<Arc<dyn Any + Send + Sync>> + Send>;
```

`trait ActorContext<T: 'static>` に次の 3 メソッドを追加する：

1. `fn spawn_message_adapter_erased(&mut self, adapt: ErasedMessageAdapter<T>, name: Option<&str>) -> ActorRef<Box<dyn Any + Send>>;`
2. `fn message_adapter_erased(&mut self, message_type: TypeId, message_type_name: &'static str, adapt: ErasedMessageAdapter<T>) -> ActorRef<Box<dyn Any + Send>>;`
3. `fn ask_erased(&mut self, request: AskRequest<T>);`（宛先・時間切れ・応答の型・送る関数・応答の変換は `AskRequest` が持つ）

### 2.2 `impl<T: 'static> dyn ActorContext<T> + '_` へ追加する型付き facade

```rust
impl<T: 'static> dyn ActorContext<T> + '_ {
  /// Mirrors `ActorContext.spawnMessageAdapter(f)`.
  pub fn spawn_message_adapter<U: Send + 'static>(
    &mut self,
    f: impl Fn(U) -> T + Send + Sync + 'static,
  ) -> ActorRef<U> {
    let adapt: ErasedMessageAdapter<T> = Arc::new(move |boxed: Box<dyn Any + Send>| {
      let msg = *boxed.downcast::<U>().expect("message adapter received unexpected type");
      f(msg)
    });
    self.spawn_message_adapter_erased(adapt, None).typed()
  }

  /// Mirrors `ActorContext.spawnMessageAdapter(f, name)`.
  pub fn spawn_message_adapter_named<U: Send + 'static>(
    &mut self,
    f: impl Fn(U) -> T + Send + Sync + 'static,
    name: &str,
  ) -> ActorRef<U> {
    let adapt: ErasedMessageAdapter<T> = Arc::new(move |boxed: Box<dyn Any + Send>| {
      let msg = *boxed.downcast::<U>().expect("message adapter received unexpected type");
      f(msg)
    });
    self.spawn_message_adapter_erased(adapt, Some(name)).typed()
  }

  /// Mirrors `ActorContext.messageAdapter[U](f)`.
  pub fn message_adapter<U: Send + 'static>(
    &mut self,
    f: impl Fn(U) -> T + Send + Sync + 'static,
  ) -> ActorRef<U> {
    let adapt: ErasedMessageAdapter<T> = Arc::new(move |boxed: Box<dyn Any + Send>| {
      let msg = *boxed.downcast::<U>().expect("message adapter received unexpected type");
      f(msg)
    });
    self
      .message_adapter_erased(TypeId::of::<U>(), core::any::type_name::<U>(), adapt)
      .typed()
  }

  /// Mirrors `ActorContext.ask[Req, Res](target, createRequest)(mapResponse)`.
  pub fn ask<Req: Clone + Send + Sync + 'static, Res: Send + 'static>(
    &mut self,
    target: &ActorRef<Req>,
    response_timeout: Duration,
    create_request: impl FnOnce(ActorRef<Res>) -> Req + Send + 'static,
    map_response: impl Fn(Result<Res, TimeoutException>) -> T + Send + Sync + 'static,
  ) {
    self.ask_erased(AskRequest::new(target, response_timeout, create_request, map_response));
  }
}
```

- **なぜ `TimeoutException` を再利用するか**: `fraktor_actor_kernel::kernel::routing::TimeoutException` がすでに `no_std`・`Clone`・`Debug`・`PartialEq`・`Eq`・`Display`・`Error`・`.message(&self) -> &str` を備えており、Pekko の `Failure(new TimeoutException(msg))`（`Effect.scala:74`）と 1 対 1 に対応する。
- **`ActorContextAdapter`（kernel 側）の扱い**: `#1334` の「やらないこと」に従い、kernel 側 `ActorContextAdapter` では上記 3 メソッドを panic とし、実際の系での実装は #1942 で追う（差の一覧の一時的の行）。

---

## 3. `fraktor-testkit-typed` の設計（`Effect<T>`・`StubbedActorContext<T>`・`BehaviorTestKit<T>`）

### 3.1 `Effect<T>` への追加 variant

`crates/fraktor-testkit-typed/src/behavior_test_kit/effect.rs` の `Effect<T>` は `#[derive(Clone, Debug, PartialEq, Eq)]` を維持したまま、以下の 4 variant を追加する（各 struct は 1 ファイル 1 型規約に従い `behavior_test_kit/` 配下に配置）：

1. **`Effect::SpawnedAdapter(SpawnedAdapter)`** (`Effect.scala:157-182`)
   - フィールド: `name: String`, `adapter_ref: Option<ActorRef<Infallible>>`
   - `SpawnedAdapter::new(name: &str)`（期待値用、`adapter_ref: None`）、`pub(crate) fn of(name: &str, adapter_ref: ActorRef<Infallible>)`
   - `name(&self) -> &str`、`adapter_ref(&self) -> Option<&ActorRef<Infallible>>`
   - `PartialEq` / `Eq`: `self.name == other.name` のみ比較（`adapter_ref` は無視）。

2. **`Effect::SpawnedAnonymousAdapter(SpawnedAnonymousAdapter)`** (`Effect.scala:189-215`)
   - フィールド: `adapter_ref: Option<ActorRef<Infallible>>`
   - `SpawnedAnonymousAdapter::new()`（期待値用、`adapter_ref: None`）、`pub(crate) fn of(adapter_ref: ActorRef<Infallible>)`
   - `adapter_ref(&self) -> Option<&ActorRef<Infallible>>`
   - `PartialEq` / `Eq`: 常に `true`（`adapter_ref` は無視）。

3. **`Effect::MessageAdapter(MessageAdapter<T>)`** (`Effect.scala:220-226`)
   - フィールド: `message_type: TypeId`, `message_type_name: &'static str`, `adapt: ErasedMessageAdapter<T>`
   - メソッド:
     - `message_type_id(&self) -> TypeId`
     - `message_type_name(&self) -> &'static str`
     - `is_for<U: 'static>(&self) -> bool`（`self.message_type == TypeId::of::<U>()`）
     - `adapt<U: Send + 'static>(&self, message: U) -> T`（`TypeId::of::<U>() == self.message_type` を検証して適用）
   - `PartialEq` / `Eq`: `self.message_type == other.message_type && Arc::ptr_eq(&self.adapt, &other.adapt)`
   - **原典 `BehaviorTestKitSpec.scala:354` の JVM 型消去に関する注記**: 原典 L353 は `Class[Int]` でアダプタを作りながら L354 で `expectEffectType[MessageAdapter[String, Command]]` と書いている。JVM の型消去により実行時は `MessageAdapter[_, _]` しか見ないため通過している。Rust では `MessageAdapter<T>` の variant マッチまたは `m.is_for::<i32>()` で正確な型を検査できる。

4. **`Effect::AskInitiated(AskInitiated<T>)`** (`Effect.scala:55-92`, `scaladsl/Effects.scala:35-39`)
   - フィールド:
     - `target: ActorRef<Infallible>`
     - `response_timeout: Duration`
     - `response_type: TypeId`
     - `response_type_name: &'static str`
     - `request_type_name: &'static str`
     - `ask_message: Option<Arc<dyn Any + Send + Sync>>`（または `Arc<Mutex<Option<Box<dyn Any + Send>>>>` ではなく、`Req: Send + 'static` を `Arc<dyn Any + Send + Sync>` でなく `Clone` の `Box<dyn Any + Send>` にせず inspect 用に `Arc` 保持したい場合、`Req: Clone + Send + Sync + 'static` か `Arc<Mutex<Box<dyn Any + Send>>>` とすれば `Sync` 制約不要かつ `Effect<T>: Clone` を維持できる。`ask_message_clone<Req: Clone + 'static>(&self) -> Option<Req>` または `with_ask_message<Req: 'static, R>(&self, f: impl FnOnce(&Req) -> R) -> Option<R>` で安全に参照できる）
     - `map_response: Option<ErasedAskResponseMapper<T>>`
     - `completed: Arc<AtomicBool>`（`Effect<T>` を `clone()` しても一度きり完了の不変条件を共有する）
     - `emitted: bool`（`AskInitiated::expected` で作った期待値インスタンスは `false`）
   - 公開メソッド:
     - `pub fn expected<Req: 'static, Res: 'static>(target: &ActorRef<Req>, response_timeout: Duration) -> Self`（`Effects.askInitiated(target, timeout, classOf[Res])` 相当）
     - `pub fn target(&self) -> &ActorRef<Infallible>`
     - `pub fn response_timeout(&self) -> Duration`
     - `pub fn response_type_id(&self) -> TypeId`
     - `pub fn with_ask_message<Req: 'static, R>(&self, f: impl FnOnce(&Req) -> R) -> Option<R>`
     - `pub fn ask_message_cloned<Req: Clone + 'static>(&self) -> Option<Req>`
     - `pub fn adapt_response<Res: Send + 'static>(&self, response: Res) -> T`
     - `pub fn adapt_timeout(&self) -> T`
     - `pub fn adapt_timeout_with_message(&self, msg: &str) -> T`
     - `pub fn respond_with<Res: Send + 'static>(&self, testkit: &mut BehaviorTestKit<T>, response: Res)`
     - `pub fn timeout(&self, testkit: &mut BehaviorTestKit<T>)`
   - `PartialEq` / `Eq`（`Effect.scala:55-58` と同一）:
     ```rust
     self.target == other.target
       && self.response_timeout == other.response_timeout
       && self.response_type == other.response_type
     ```
   - 一度きり完了ガード（`Effect.scala:81-91` と同一）:
     - `if self.completed.swap(true, Ordering::AcqRel) { panic!("Can only complete the ask once"); }`
     - `if !self.emitted { panic!("Can only complete and ask from a BehaviorTestKit-emitted effect"); }`
     - 変換後の `T` を `testkit.run(adapted)` に直接渡す（`self_inbox()` には積まない。`BehaviorTestKitSpec.scala:610, 637, 676, 710` の `testKit.selfInbox().hasMessages shouldBe false` と完全一致）。
   - タイムアウト文言（`Effect.scala:76-79` と同一）:
     ```rust
     format!(
       "Ask timed out on [{:?}] after [{} ms]. Message of type [{}]. A typical reason for `AskTimeoutException` is that the recipient actor didn't send a reply.",
       self.target,
       self.response_timeout.as_millis(),
       self.request_type_name,
     )
     ```

### 3.2 `StubbedActorContext<T>` と `BehaviorTestKit<T>` の内部機構

1. **`spawn_message_adapter_erased` の実装（`StubbedActorContext.scala:175-189`, `EffectfulActorContext.scala:108-117`）**
   - 内部ヘルパ `internal_spawn_message_adapter(&mut self, adapt: ErasedMessageAdapter<T>, name: Option<&str>) -> ActorRef<Box<dyn Any + Send>>`:
     - 子名: `match name { Some(n) if !n.is_empty() => format!("{}-{n}", self.next_anonymous_name()), _ => self.next_anonymous_name() }`
     - `path = self.self_inbox.actor_ref().path().with_child(&child_name)`, `uid = next_uid()`
     - `StubbedChild::new(ChildBehavior::new(Behaviors::ignore::<Box<dyn Any + Send>>()), path.clone(), uid)` を `self.children` に登録。
     - `FunctionRef` 相当の `ActorRefImpl<Box<dyn Any + Send>>`（`path`, `uid`, `self_ref`, `adapt` を保持）を返す。`tell(boxed)` は `let msg = adapt(boxed); self_ref.tell(msg);` を実行。
   - `spawn_message_adapter_erased` は `internal_spawn_message_adapter` を呼んだあと、`name` の有無に応じて `Effect::SpawnedAdapter` または `Effect::SpawnedAnonymousAdapter` を `self.effects.push_back(...)` に積む。

2. **`message_adapter_erased` の実装（`ActorContextImpl.scala:316-333`, `EffectfulActorContext.scala:118-128`, `BehaviorTestKitImpl.scala:220-230`）**
   - `StubbedActorContext<T>` に以下を追加:
     - `message_adapters: Vec<(TypeId, ErasedMessageAdapter<T>)>`（先頭が最新登録、同一 `TypeId` は置換）
     - `message_adapter_ref: Option<ActorRef<Box<dyn Any + Send>>>`
   - `TestInbox<T>` / `MessageQueue<T>` の内部要素を `InboxItem<T> { Message(T), AdaptRegistered { message_type: TypeId, payload: Box<dyn Any + Send> } }` に拡張する（既存の `receive_message()` / `receive_all()` は `InboxItem::Message` を返し、`has_messages()` はいずれの要素も数える）。
   - 初回 `message_adapter_erased` 呼び出し時のみ、内部アダプタ `ActorRef` を `"adapter"` 名で遅延生成する（`Effect::SpawnedAdapter` は積まない）。その `tell(boxed)` は `self_inbox` のキューへ `InboxItem::AdaptRegistered { message_type: (*boxed).type_id(), payload: boxed }` を積む。
   - `BehaviorTestKit::run_one(&mut self)` は `self_inbox` から `InboxItem<T>` を取り出し、`InboxItem::AdaptRegistered { message_type, payload }` なら `self.context.adapt_registered(message_type, payload)` を呼んで（登録順の逆順検索で見つかった最新アダプタを実行し、無ければ `panic!("can't find a message adaptor for ...")`）、得られた `T` を `self.run(adapted)` へ渡す。
   - 最後に `self.effects.push_back(Effect::MessageAdapter(MessageAdapter::new(message_type, message_type_name, adapt)))` を積む。
   - これにより「`tell` 時点では `self_inbox().has_messages() == true`」「`run_one()` 時点で最新のアダプタ関数が actor 実行文脈内で評価される」「アダプタ関数が panic しても `BehaviorTestKit::advance` が `PostStop` を送る」という Pekko の振る舞いを完全に再現できる。

3. **`ask_erased` の実装（`EffectfulActorContext.scala:46-101`）**
   - `if response_timeout.is_zero() { panic!("Timeout length must be positive, question not sent to [{target:?}]"); }`
   - ignore 参照（path = `pekko://StubbedActorContext/ignore`、`tell` は no-op）を作り、`let ask_message = send_request(ignore_ref);` を呼ぶ（これにより `target` の inbox へリクエストが即時送信される）。
   - `Effect::AskInitiated(AskInitiated::emitted(target.clone(), response_timeout, response_type, response_type_name, request_type_name, ask_message, map_response))` を `self.effects.push_back(...)` に積む。

---

## 4. 解ける 10 ケースの一覧と Rust テスト本文（`#[ignore = "https://github.com/fraktor-io/fraktor-rs/issues/1334"]` 付き）

配置先: `crates/fraktor-testkit-typed/tests/behavior_test_kit_spec.rs`

| # | 原典行 | 原典ケース名 | 依存束 |
|--:|--:|---|---|
| 1 | 328 | `spawnMessageAdapter: create adapters without name and record effects` | T2 |
| 2 | 335 | `spawnMessageAdapter: create adapters with name and record effects` | T2 |
| 3 | 344 | `messageAdapter: create message adapters and record effects` | T2 |
| 4 | 350 | `messageAdapter: create message adapter and receive messages via the newly created adapter` | T1（済）, T2 |
| 5 | 369 | `run: run behaviors with messages without canonicalization` | T2 |
| 6 | 567 | `ask: reify the ask for inspection` | T2 |
| 7 | 591 | `ask: allow the ask to be completed with success` | T2, T5（#1336） |
| 8 | 619 | `ask: allow the ask to be manually timed out` | T2, T5（#1336） |
| 9 | 646 | `ask: not allow a completed ask to be completed or timed out again` | T2, T5（#1336） |
| 10 | 679 | `ask: not allow a timed-out ask to be completed or timed out again` | T2, T5（#1336） |

### 4.1 共通 fixture（`Command`・`CookieDistributor`・`parent_init` への追加分）

```rust
#[derive(Clone, Debug, PartialEq, Eq)]
struct Reproduce {
  times: usize,
}

#[derive(Clone, Debug, PartialEq)]
enum CookieDistributorCommand {
  GiveMeCookies { nr_cookies: usize, reply_to: ActorRef<CookiesForYou> },
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CookiesForYou {
  nr_cookies: usize,
}

// Command に追加する variant（BehaviorTestKitSpec.scala:49-55, 60, 66）:
//   SpawnAdapter,
//   SpawnAdapterWithName(String),
//   CreateMessageAdapterString(Arc<dyn Fn(String) -> Command + Send + Sync>, Option<ActorRef<ActorRef<String>>>),
//   CreateMessageAdapterUsize(Arc<dyn Fn(usize) -> Command + Send + Sync>, Option<ActorRef<ActorRef<usize>>>),
//   Log(String),
//   AskForCookiesFrom(ActorRef<CookieDistributorCommand>),
//
// parent_init() の match に追加する腕（BehaviorTestKitSpec.scala:100-109, 130-140, 161-173）:
//   Command::SpawnAdapter => {
//     context.spawn_message_adapter(|r: Reproduce| Command::SpawnAnonymous(r.times));
//   },
//   Command::SpawnAdapterWithName(name) => {
//     context.spawn_message_adapter_named(|r: Reproduce| Command::SpawnAnonymous(r.times), &name);
//   },
//   Command::CreateMessageAdapterString(f, reply_to) => {
//     let adaptor = context.message_adapter(move |s: String| f(s));
//     if let Some(reply) = reply_to {
//       reply.tell(adaptor);
//     }
//   },
//   Command::CreateMessageAdapterUsize(f, reply_to) => {
//     let adaptor = context.message_adapter(move |n: usize| f(n));
//     if let Some(reply) = reply_to {
//       reply.tell(adaptor);
//     }
//   },
//   Command::Log(what) => {
//     context.log().info(&what); // T5 (#1336)
//   },
//   Command::AskForCookiesFrom(distributor) => {
//     let nr_cookies = 3; // 原典の乱数範囲 0..=12 と同等の非負整数（テストは askMessage から実値を読み取る）
//     context.ask(
//       &distributor,
//       Duration::from_secs(10),
//       move |reply_to| CookieDistributorCommand::GiveMeCookies { nr_cookies, reply_to },
//       |result: Result<CookiesForYou, TimeoutException>| match result {
//         | Ok(cfy) => Command::Log(format!("Got {} cookies from distributor", cfy.nr_cookies)),
//         | Err(ex) => Command::Log(format!("Failed to get cookies: {}", ex.message())),
//       },
//     );
//   },
```

### 4.2 10 ケースのテスト本体

```rust
// 1. BehaviorTestKitSpec.scala:328
// BehaviorTestkit's spawnMessageAdapter must "create adapters without name and record effects".
#[test]
fn behavior_test_kit_spawn_message_adapter_must_create_adapters_without_name_and_record_effects() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::SpawnAdapter);
  let effects = testkit.retrieve_all_effects();
  assert_eq!(effects, vec![Effect::SpawnedAnonymousAdapter(SpawnedAnonymousAdapter::new())]);
}

// 2. BehaviorTestKitSpec.scala:335
// BehaviorTestkit's spawnMessageAdapter must "create adapters with name and record effects".
#[test]
fn behavior_test_kit_spawn_message_adapter_must_create_adapters_with_name_and_record_effects() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::SpawnAdapterWithName("adapter".to_owned()));
  let effects = testkit.retrieve_all_effects();
  assert_eq!(effects, vec![Effect::SpawnedAdapter(SpawnedAdapter::new("adapter"))]);
}

// 3. BehaviorTestKitSpec.scala:344
// BehaviorTestkit's messageAdapter must "create message adapters and record effects".
#[test]
fn behavior_test_kit_message_adapter_must_create_message_adapters_and_record_effects() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::CreateMessageAdapterString(Arc::new(|_: String| Command::SpawnChildren(1)), None));
  testkit.expect_effect_matching(|effect| match effect {
    | Effect::MessageAdapter(adapter) if adapter.is_for::<String>() => Some(()),
    | _ => None,
  });
}

// 4. BehaviorTestKitSpec.scala:350
// BehaviorTestkit's messageAdapter must "create message adapter and receive messages via the newly created adapter".
#[test]
fn behavior_test_kit_message_adapter_must_create_message_adapter_and_receive_messages_via_newly_created_adapter() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let reply_to = TestInbox::<ActorRef<usize>>::named("replyTo");
  testkit.run(Command::CreateMessageAdapterUsize(
    Arc::new(Command::SpawnChildren),
    Some(reply_to.actor_ref().clone()),
  ));
  testkit.expect_effect_matching(|effect| match effect {
    | Effect::MessageAdapter(adapter) if adapter.is_for::<usize>() => Some(()),
    | _ => None,
  });
  let adaptor_ref = reply_to.receive_message();
  adaptor_ref.tell(2);
  assert!(testkit.self_inbox().has_messages());
  testkit.run_one();
  let child0 = testkit.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) => Some(spawned.child_name().to_owned()),
    | _ => None,
  });
  assert_eq!(child0, "child0");
  let child1 = testkit.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) => Some(spawned.child_name().to_owned()),
    | _ => None,
  });
  assert_eq!(child1, "child1");
}

// 5. BehaviorTestKitSpec.scala:369
// BehaviorTestkit's run can "run behaviors with messages without canonicalization".
#[test]
fn behavior_test_kit_run_can_run_behaviors_with_messages_without_canonicalization() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::SpawnAdapterWithName("adapter".to_owned()));
  assert!(!testkit.current_behavior().is_same());
  assert!(testkit.returned_behavior().is_same());
}

// 6. BehaviorTestKitSpec.scala:567
// BehaviorTestKit's ask must "reify the ask for inspection".
#[test]
fn behavior_test_kit_ask_must_reify_the_ask_for_inspection() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let cd_inbox = TestInbox::<CookieDistributorCommand>::new();

  testkit.run(Command::AskForCookiesFrom(cd_inbox.actor_ref().clone()));

  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });

  assert_eq!(
    effect,
    AskInitiated::expected::<CookieDistributorCommand, CookiesForYou>(
      cd_inbox.actor_ref(),
      Duration::from_secs(10),
    )
  );
  let sent = cd_inbox.receive_message();
  assert_eq!(effect.ask_message_cloned::<CookieDistributorCommand>(), Some(sent));

  let success_response = effect.adapt_response(CookiesForYou { nr_cookies: 10 });
  match success_response {
    | Command::Log(what) => assert!(what.starts_with("Got 10 cookies"), "unexpected: {what}"),
    | other => panic!("expected Command::Log, got {other:?}"),
  }

  let timeout_response = effect.adapt_timeout();
  match timeout_response {
    | Command::Log(what) => assert!(what.starts_with("Failed to get cookies: Ask timed out on ["), "unexpected: {what}"),
    | other => panic!("expected Command::Log, got {other:?}"),
  }
}

// 7. BehaviorTestKitSpec.scala:591 (also relies on T5 #1336 log_entries / clear_log)
// BehaviorTestKit's ask must "allow the ask to be completed with success".
#[test]
fn behavior_test_kit_ask_must_allow_the_ask_to_be_completed_with_success() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let cd_inbox = TestInbox::<CookieDistributorCommand>::new();

  testkit.run(Command::AskForCookiesFrom(cd_inbox.actor_ref().clone()));
  assert!(cd_inbox.has_messages());

  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });

  let CookieDistributorCommand::GiveMeCookies { nr_cookies: cookies_requested, .. } =
    effect.ask_message_cloned::<CookieDistributorCommand>().expect("ask message present");
  let cookies_given = cookies_requested;
  effect.respond_with(&mut testkit, CookiesForYou { nr_cookies: cookies_given });

  assert!(!testkit.self_inbox().has_messages());
  let log_entries = testkit.log_entries();
  testkit.clear_log();
  assert_eq!(log_entries.len(), 1);
  assert_eq!(log_entries[0].message(), format!("Got {cookies_given} cookies from distributor"));
}

// 8. BehaviorTestKitSpec.scala:619 (also relies on T5 #1336 log_entries / clear_log)
// BehaviorTestKit's ask must "allow the ask to be manually timed out".
#[test]
fn behavior_test_kit_ask_must_allow_the_ask_to_be_manually_timed_out() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let cd_inbox = TestInbox::<CookieDistributorCommand>::new();

  testkit.run(Command::AskForCookiesFrom(cd_inbox.actor_ref().clone()));
  assert!(cd_inbox.has_messages());

  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });

  assert!(effect.ask_message_cloned::<CookieDistributorCommand>().is_some());

  effect.timeout(&mut testkit);

  assert!(!testkit.self_inbox().has_messages());
  let log_entries = testkit.log_entries();
  testkit.clear_log();
  assert_eq!(log_entries.len(), 1);
  assert!(
    log_entries[0].message().starts_with("Failed to get cookies: Ask timed out on ["),
    "unexpected log: {}",
    log_entries[0].message()
  );
}

// 9. BehaviorTestKitSpec.scala:646 (also relies on T5 #1336 log_entries)
// BehaviorTestKit's ask must "not allow a completed ask to be completed or timed out again".
#[test]
fn behavior_test_kit_ask_must_not_allow_a_completed_ask_to_be_completed_or_timed_out_again() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let cd_inbox = TestInbox::<CookieDistributorCommand>::new();

  testkit.run(Command::AskForCookiesFrom(cd_inbox.actor_ref().clone()));
  assert!(cd_inbox.has_messages());

  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });

  effect.respond_with(&mut testkit, CookiesForYou { nr_cookies: 0 });

  let second_reply = panic::catch_unwind(AssertUnwindSafe(|| {
    effect.respond_with(&mut testkit, CookiesForYou { nr_cookies: 1 });
  }));
  assert!(second_reply.is_err(), "completing an already-completed ask must fail");

  let late_timeout = panic::catch_unwind(AssertUnwindSafe(|| {
    effect.timeout(&mut testkit);
  }));
  assert!(late_timeout.is_err(), "timing out an already-completed ask must fail");

  let log_entries = testkit.log_entries();
  assert_eq!(log_entries.len(), 1);
  assert!(log_entries[0].message().starts_with("Got 0 cookies from distributor"));

  assert!(!testkit.has_effects());
  assert!(!testkit.self_inbox().has_messages());
}

// 10. BehaviorTestKitSpec.scala:679 (also relies on T5 #1336 log_entries / clear_log)
// BehaviorTestKit's ask must "not allow a timed-out ask to be completed or timed out again".
#[test]
fn behavior_test_kit_ask_must_not_allow_a_timed_out_ask_to_be_completed_or_timed_out_again() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let cd_inbox = TestInbox::<CookieDistributorCommand>::new();

  testkit.run(Command::AskForCookiesFrom(cd_inbox.actor_ref().clone()));
  assert!(cd_inbox.has_messages());

  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });

  effect.timeout(&mut testkit);

  let log_entries = testkit.log_entries();
  testkit.clear_log();
  assert_eq!(log_entries.len(), 1);
  assert!(log_entries[0].message().starts_with("Failed to get cookies: Ask timed out on ["));

  let late_reply = panic::catch_unwind(AssertUnwindSafe(|| {
    effect.respond_with(&mut testkit, CookiesForYou { nr_cookies: 1 });
  }));
  assert!(late_reply.is_err(), "completing a timed-out ask must fail");

  let second_timeout = panic::catch_unwind(AssertUnwindSafe(|| {
    effect.timeout(&mut testkit);
  }));
  assert!(second_timeout.is_err(), "timing out an already-timed-out ask must fail");

  assert!(testkit.log_entries().is_empty());
  assert!(!testkit.has_effects());
  assert!(!testkit.self_inbox().has_messages());
}
```
