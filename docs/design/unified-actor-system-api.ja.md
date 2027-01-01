# `ActorSystem` の起動とライフサイクルの統一 API

[English](unified-actor-system-api.md) | 日本語

オーナーは 2026-12-29 に D1 から D5 までを承認した（#3601）。以降の節では、その実装と検証の方法を提案する。API はまだ実装していない。

アプリケーションは、どの実行アダプタでも同じ書き方でアクターシステムを起動する。`ActorSystem::create` か `ActorSystem::create_with_setup` を呼び、ランタイムは setup として渡し、起動に成功すると `Ok(system)` を受け取る。Classic の API（`fraktor-actor`）と Typed の API（`fraktor-actor-typed`）のどちらも、`std`、`tokio`、`embassy`、`wasm`、手動のランタイムと、独自の `ShardBoundary` ポートで同じ形になる。

いまはアダプタごとに書き方が違う。`std` の `TypedActorBundle::create` は guardian の behavior を受け取るが、default dispatcher は呼び出し側が動かす。Tokio の `spawn_system` はシステムをドライバのタスクへ move し、`ActorSystem` の代わりに `SpawnedActorSystem` を返す。`TypedActorBundle::spawn_on_tokio` が起動するのは guardian でなく子アクターである。

行番号は fraktor-rs `1b70627152` と Apache Pekko v2.0.0 のものである。Pekko には `ActorSystem.scala` が 2 つあるので、引用には「Typed」（`actor-typed/src/main/scala/org/apache/pekko/actor/typed/`）か「Classic」（`actor/src/main/scala/org/apache/pekko/actor/`）を付ける。`reference.conf` は `actor/src/main/resources/reference.conf` を指す。この設計はソースを読んで決めた。実装のときに動かして確かめる点は、9 節に挙げる。

## 1. 決定事項

2026-12-29 にオーナーが次のとおり決めた（#3601）。いずれも確定している。

| ID | 決定 |
|---|---|
| D1 | `tools/syn-check` は変えない。型は定義元のクレートのパス（`fraktor_actor_typed_kernel::...`、`fraktor_actor_kernel::...`、`fraktor_actor::adaptor::...`）から import する。利用者向けの再エクスポートは対象外とし、PR-7 は作らない。 |
| D2 | PR-1 から PR-6a までと PR-8、PR-9 は、#2446 と並行してすぐに進める。#2446 を待つのは PR-6b だけである（#2321 の決定による）。PR-6b は `std` の既定をバックグラウンド実行に切り替え、`TypedActorBundle` を削除する。 |
| D3 | 1 ワーカーの Tokio では、ランタイムに入った専用スレッドで default dispatcher を動かす（`DefaultDispatcherDecision::RunOnEnteredThreads`）。ランタイムがシステムより先に終わったときは、`RunQueue::leave` が救済スレッドを起動する。承認済みの差異 #2298 と、その `CAUTION` はなくなる。 |
| D4 | `SystemDropDecision` と `SystemRunner::classify` を `fraktor-actor-domain` に置き、すべての入力について Lean 4 で証明する。非同期ランタイムの中で `ActorSystem` を drop したときは、終了処理を引き渡し、ワーカースレッドをブロックしない。この動作は `docs/pekko-differences/2778-drop-of-a-system.yaml` に `(2026-12-29, #3601)` を引用して記録する。 |
| D5 | boundary を受け取るコンストラクタ（`ActorSystem::new` と `with_setup`）と `ChannelBoundary::new()` は変えない。ランタイムを選ぶ setup を一緒に渡すと、`ConfigurationError` で拒否する。バックグラウンドで動くシステムで `run_until_idle()` か `run_one()` を呼ぶと、`ManualRuntimeSetup` を案内するメッセージで panic する。 |

**前提の確認。** この設計は、すべての dispatcher がスレッドプールで動くシステムなら、誰も動かさなくても最後まで進むことを前提にしている。PR-4a では、最初に `unattended_progress_mbt_test` でこの前提を確かめる。PR-6a では同じテストに `StdRuntimeSetup` を追加する。ドライバが必要と分かったランタイムには、その PR で Plan B（8 節）を適用する。公開 API はどちらでも同じである。

## 2. Pekko の動作

**作成の経路は 1 つである。** Typed の `apply` と `create` は、すべて `createInternal` に行き着く（Typed の `ActorSystem.scala:228-229, 247-253, 259-266, 284-292, 299-325`）。`createInternal` は guardian を検査し、`BootstrapSetup` を読み、Classic のシステムを起動してから guardian に `Start` を送る。Classic の `create` も同じ形をしている（Classic の `ActorSystem.scala:201, 207, 213-214, 271, 277-281, 290-291`）。

**setup は型をキーにして持つ。** `ActorSystemSetup` はクラスから setup へのマップで、同じクラスの setup を後から入れると前のものを置き換える（`actor/src/main/scala/org/apache/pekko/actor/setup/ActorSystemSetup.scala:64, 76, 85, 94`）。

**メールボックスは executor が動かす。** Pekko には、システムを動かし続けるタスクがない。`Dispatcher.dispatch` がメールボックスを executor に登録し、プールのスレッドが実行する（`actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:83, 146`）。default dispatcher は、システムに渡された `ExecutionContext` を使い、渡されていなければ fork-join プールを使う（`reference.conf:388-400`、`actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:597-603`）。プールのスレッド数は `ceil(プロセッサ数 * 1.0)` で、下限は 8、上限は 64 である（`reference.conf:476-486`）。

fraktor-rs も同じモデルに従う。`TokioRuntimeSetup` は「渡された `ExecutionContext`」に、`std` のランタイムは「fork-join のフォールバック」に当たる。カーネルは、guardian と default dispatcher がすべてプールで動くシステムに既に対応している（`is_fully_pooled`、`crates/actor/kernel/src/kernel/executor/executor_value.rs:2096-2106`）。default dispatcher に executor があれば、どのメールボックスにも属さない処理もその executor に渡す（`crates/actor/kernel/src/kernel/executor/executor_value.rs:1479-1492`）。足りないのは、default dispatcher にプールを選ぶランタイムである。

## 3. 公開 API

### 3.1 `std` と Tokio で同じ guardian を使う

guardian にはランタイムの名前が出てこない。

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

`std` では次のように書く。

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

Tokio では次のように書く。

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

2 つのプログラムで違うのは、setup と終了の待ち方だけである。`std` のバンドルをリンクしたバイナリなら `ActorSystem::create(hello_world(), "main")?` で同じランタイムを選べる（4.1 節）。

サンプルとガイドでは、必ず `when_terminated` を待つ。`tell` の直後にシステムを drop すると、メッセージが処理されないことがある。終了処理はシステムメッセージを使い、システムメッセージは通常のメッセージより先に処理されるためである。Pekko でも、`tell` の直後に `terminate()` を呼ぶと同じことが起きる。

### 3.2 コンストラクタ

Typed は `crates/actor-typed/kernel/src/actor_system.rs` に置く。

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

Classic は `crates/actor/kernel/src/kernel/actor/actor_system/startup.rs` に置く。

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

`try_create_with_setup` を含む新しいコンストラクタは、すべて同じ起動処理でエラーを返す。Classic では `ConfigurationError` を返す。Typed では `ExtensionError` を返し、設定エラーは `try_with_guardian_init` と同じ方法で変換する（`crates/actor/kernel/src/kernel/actor/actor_system/guardians.rs:79-90`）。起動前に名前と guardian の初期 behavior を検証する。入力に誤りがある場合や、ランタイムの選択、準備、初期化に失敗した場合は `Err` を返す。起動途中のシステムは、エラーを返す前に終了処理を始める（5.4 節）。

カーネルには `impl<S: Setup> From<S> for ActorSystemSetup` を追加するので、setup は 1 つだけでも、`.and(...)` でつないだ複数でも渡せる。Pekko には `BootstrapSetup` を受け取るオーバーロードもあるが（Typed の `ActorSystem.scala:291-292`、Classic の `ActorSystem.scala:213-214`）、`BootstrapSetup` は `Setup` なので、専用の関数は要らない。

Pekko の `Config` に当たるものは、これまでどおり型付きの setup である（`crates/actor-typed/kernel/src/actor_system.rs:103-106`）。HOCON の読み込みは、この設計に含めない。

### 3.3 ランタイムの setup

| 型 | クレート | feature | コンストラクタ |
|---|---|---|---|
| `StdRuntimeSetup` | `fraktor-actor` の `adaptor` モジュール | `std` | フィールドのない構造体 |
| `ManualRuntimeSetup` | `fraktor-actor` の `adaptor` モジュール | `std` | `new()`、`with_clock(Arc<dyn Clock>)` |
| `TokioRuntimeSetup` | `fraktor-actor` の `adaptor` モジュール | `tokio` | `current()`、`try_current()`、`new(handle)` |
| `EmbassyRuntimeSetup` | `fraktor-actor-adaptor-embassy` | `embassy` | `new(host: Arc<dyn EmbassyHost>)` |
| `WasmRuntimeSetup` | `fraktor-actor-adaptor-wasm` | `wasm` | `new(host: Arc<dyn Host>)` |
| `BoundaryRuntimeSetup` | `fraktor-actor-kernel` | なし（`no_std`） | `new(boundary: Arc<dyn ShardBoundary>)` |

置き場所は依存の規則で決まる。`Setup` はカーネルの trait だが、`scripts/check_crate_dependencies.py` は、`std` と `tokio` のアダプタに port と domain への依存しか許していない。`embassy` と `wasm` のアダプタはカーネルに依存してよい。

`BoundaryRuntimeSetup` は、独自のポートを使うアプリケーションのためのものである。1 つの boundary は 1 つのシステムでしか使えないので、同じ値を 2 つ目のシステムに使うと `ConfigurationError` を返す。

### 3.4 削除するものと残すもの

古い API は、最後の呼び出し元を移行する PR で削除する。互換レイヤーは置かない。

| 削除するもの | 置き換え |
|---|---|
| `spawn_system`、`SpawnedActorSystem` | `ActorSystem::create_with_setup(name, TokioRuntimeSetup::new(handle))?` |
| `TypedActorBundle::create`、`TypedActorBundle::create_with_setup` | `ActorSystem::create`、`ActorSystem::create_with_setup` |
| `TypedActorBundle::spawn_on_tokio` | guardian の中で `ctx.spawn` を呼ぶ |
| `ActorSystem::drive_async(self, ..)`、`DrivenSystem` | `SystemDriver`（4.3 節） |
| `TaskSpawner::detached_dropper` | 不要になる |

`spawn_on_tokio` はアクターを `/user` の子として起動していたので、そのアクターが止まってもシステムは動き続けた。新しい API ではアクターが guardian になり、Pekko と同じく、guardian が止まるとシステムも終わる。

boundary を受け取るコンストラクタは、多くのテストが使っているので残す。`create*` はこれらを呼ばない。どちらも内部の起動関数（`crates/actor/kernel/src/kernel/actor/actor_system/startup.rs:238`、`crates/actor-typed/kernel/src/actor_system.rs:196`）を共有し、ランタイムを選ぶ setup を拒否するのは、boundary を受け取る公開コンストラクタだけである。

いまの `try_start` は、呼び出し元に戻る前に公開メソッド `run_until_idle()` を呼び、dead letter listener と event stream unsubscriber の初期処理を済ませる（`startup.rs:375-385`）。PR-1 でこの処理を非公開のメソッドに移す。手動モードと boundary を明示した場合は、これまでどおりシステムを返す前に起動時の処理を済ませる。`std` と Tokio のランタイムでは各 dispatcher のプールに任せる。Classic でも Typed でも、起動時に公開の手動実行メソッドを呼ばない。Typed は Classic の起動に成功してから `GuardianStart` を 1 回だけ送る（Typed の `ActorSystem.scala:321-324`）。

`ChannelBoundary::new()` の意味は変えず、呼び出し側がシステムを動かす。これを使うテストは編集しなくてよい。上記のコミットで `git grep -l 'ChannelBoundary::new' | wc -l` を実行すると、文書とサンプルも含めて 710 ファイルになる。

## 4. ランタイムの選択と実行

### 4.1 ランタイムを選ぶ

カーネルに trait を 1 つ追加し、`Setup` に既定の実装を持つメソッドを 1 つ追加する。メソッドの形は `Setup::default_dispatchers`（`crates/actor/kernel/src/kernel/actor/setup.rs:70`）にならう。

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

Embassy や Wasm のようにカーネルの外で `SystemRuntime` を実装する場合は、既定の設定を加えて `Ok(PreparedRuntime::new(boundary, setup))` を返す。フィールドは非公開のままにする。

**`ActorSystemSetup` が持つランタイムは 1 つまでとする。** マップのキーは具象型なので（`crates/actor/kernel/src/kernel/actor/setup/actor_system_setup.rs:39-41`）、そのままでは `StdRuntimeSetup` と `TokioRuntimeSetup` を両方入れられてしまう。そこで `with_setup` は、ランタイムを選ぶ setup を受け取ると、先に入っていたランタイムを取り除いてから追加する。`from_setups` も同じ規則に従う。後から入れたランタイムが残るので、同じクラスの setup に対する Pekko の規則を、すべてのランタイムに広げた形になる。テストでは、本番用の setup に `.and(ManualRuntimeSetup::new())` を付ければランタイムを差し替えられる。

**既定のランタイムはリンク時に登録する。** カーネルは `no_std` なので、`std` のランタイムを名前で参照できない。そこで、`LIBRARY_EXTENSIONS`（`crates/actor/kernel/src/kernel/actor/extension/library_extension.rs:43-49`）と同じ作りの `linkme::distributed_slice` を `DEFAULT_RUNTIMES` という名前で宣言する。`fraktor-actor` の `std` feature が登録するものが、唯一の要素になる。`tokio` feature を有効にしても既定は変わらない。依存先のどれかが feature を有効にしただけで、既存のプログラムの動作が変わってはいけないからである。`LIBRARY_EXTENSIONS` は `wasm32-unknown-unknown` には存在せず、`DEFAULT_RUNTIMES` もそれに合わせる。このターゲットには既定のランタイムがない。

カーネルの型しか使わないプログラムでは、バンドルを明示的にリンクする。対応する依存クレートの `std` を有効にし、`ActorSystem` は定義元から import する（D1）。

| API | 型の import | バンドルのリンク |
|---|---|---|
| Classic | `use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;` | `use fraktor_actor as _;` |
| Typed | `use fraktor_actor_typed_kernel::actor_system::ActorSystem;` | `use fraktor_actor_typed as _;` |

Typed のバンドルは `fraktor-actor` をリンクする（`crates/actor-typed/bundle/src/lib.rs`）。このリンクが、既定のランタイムをバイナリに入れる。

どれを使うかは、`fraktor-actor-domain` の純粋関数 `RuntimeChoice` が決める。

| boundary の明示 | setup がランタイムを選ぶ | 登録された既定の数 | 結果 |
|---|---|---|---|
| あり | はい | 任意 | 拒否：両方が指定された |
| あり | いいえ | 任意 | その boundary を使う |
| なし | はい | 任意 | setup のランタイムを使う |
| なし | いいえ | 0 | 拒否：ランタイムがない |
| なし | いいえ | 1 | 既定のランタイムを使う |
| なし | いいえ | 2 以上 | 拒否：既定が 1 つに決まらない |

拒否はすべて `ConfigurationError` になる。ランタイムがないときのメッセージには、選べる setup の名前を並べる。Embassy と Wasm にはアプリケーションのホストが必要なので、既定を用意できない。何も言わずに手動モードへ切り替えると、いつまでも動かないシステムができてしまう。

### 4.2 アクターを動かすもの

| ランタイム | default dispatcher | internal dispatcher | システムを動かすもの |
|---|---|---|---|
| `std` | fork-join プール | 専用スレッド | 不要 |
| Tokio、2 ワーカー以上 | ランタイムのワーカー | 専用スレッド | 不要 |
| Tokio、1 ワーカー | ランタイムに入った専用スレッド | 専用スレッド | 不要 |
| `embassy`、`wasm` | executor なし | executor なし | 弱参照を持つポンプ |
| 手動 | executor なし | executor なし | 呼び出し側 |

**`std`。** `StdRuntimeSetup` は、`runs_default_dispatcher()` が `true` を返す `ChannelBoundary` を作る。setup に prerequisites がなければ `std_dispatcher_prerequisites()` も追加する。`ChannelBoundary` は fork-join のファクトリを既に持っている（`crates/actor/bundle/src/adaptor/channel_boundary.rs:89-91`）。いまはこのフラグが `false` なので、カーネルがファクトリを使わない（`crates/actor/kernel/src/kernel/executor/dispatcher_mailbox.rs:426-428`）。

**1 ワーカーの Tokio。** いまは `DefaultDispatcherDecision` が `DriveOnBlockingThreads` を選び、アクターは 1 つずつしか動かない（`crates/actor/domain/src/executor/default_dispatcher_decision.rs:23-44`）。これを新しい `RunOnEnteredThreads` で置き換える。`TokioDispatcherExecutor::on_thread` は、専用スレッドで `handle.enter()` を呼んでからワーカーを動かす処理を既に持っている（`crates/actor/adaptor-tokio/src/dispatcher/tokio_dispatcher_executor.rs:59-69`）。新しい `on_threads` は、このスレッドを 2 節の式で決まる数だけ起動する。これにより次のようになる。

- アクターがブロックしても、ランタイムの唯一のワーカーは止まらない。
- 複数のアクターが同時に動くので、#2298 で記録した差異はなくなる。PR-3 で YAML ファイルと、`crates/actor/kernel/specs/interface/dispatcher_fallback_executor_contract.qnt:32-37` の `CAUTION` を削除する。
- アクターの中の `tokio::spawn` は、これまでどおり動く。

`DefaultDispatcherDecision` 自体は残る。ワーカーが 2 つ以上あれば、アクターはこれまでどおりランタイムのワーカーで動く。

**Tokio のランタイムが先に終わる場合。** いまは最後のワーカーが `RunQueue::leave` を呼ぶと、キューを閉じて残りのタスクを捨てる（`crates/actor/adaptor-tokio/src/dispatcher/run_queue.rs:163-176`）。PR-3 では、ワーカーがキューを離れるまでの処理を次のように分ける。

- `RunOnWorkers` では、[Tokio の終了時](https://docs.rs/tokio/1.54.1/tokio/runtime/struct.Runtime.html#shutdown)にワーカーの future が drop される。各ワーカーの `Worker::drop` が `leave` を呼ぶ（`crates/actor/adaptor-tokio/src/dispatcher/worker.rs:118-120`）。
- `RunOnEnteredThreads` では、専用スレッドが [`Handle::enter`](https://docs.rs/tokio/1.54.1/tokio/runtime/struct.Handle.html#method.enter) でランタイムのコンテキストに入る。スレッドを所有するのは executor である。終了を通知するため、`on_threads` はキューへの弱参照を持つガードを作り、待機する Tokio タスクに渡す。最初の poll より前にキャンセルされても通知できるよう、ガードはタスクの起動前に用意する。ガードが drop されると、専用スレッドのワーカーに終了を指示する。実行中のタスクが後続のタスクを待っている場合に備え、ほかのワーカーは引き続きタスクを受け取る。実行中のタスクがなくなった時点で、待機中のワーカーを起こし、全員がキューを離れる。救済用にキューは開いたままにする。

どちらの場合も、キューが開いていれば、最後のワーカーがキューのロックを保持したまま救済スレッド 1 本の起動を予約する。ロックを放してから起動し、残りのタスクと以後のタスクを Tokio に頼らず実行する。executor の `shutdown()` が先なら、キューを閉じてからガードのタスクをキャンセルする。ガードは閉じたキューには何もしない。ワーカーは受け付けたタスクを実行してから終了し、救済スレッドは起動しない。救済スレッドを起動できなければ、これまでどおり `leave` がキューを閉じて残りのタスクを解放する。

### 4.3 ドライバは弱参照だけを持つ

`embassy` と `wasm` にはスレッドがないので、ホストがシステムを動かす。その場合も、システムを所有するのはアプリケーションである。

```text
アプリケーション --所有--> ActorSystem --Arc--> Executor <--Weak-- SystemDriver <--所有-- EmbassyPump <--所有-- ホストのタスク
```

```rust
let system = ActorSystem::create_with_setup(guardian(), "main", EmbassyRuntimeSetup::new(host))?;
let mut pump = EmbassyPump::attach(&system)?;
// In the host task
while pump.pump().is_pending() {
  PUMP_REQUEST.wait().await;
}
```

`SystemDriver` は `WeakActorSystem` と `TerminationFuture` を持つ。1 ターンごとに弱参照を upgrade し、1 ステップだけ進めて手放す。ターンとターンの間はシステムを生かし続けるものを何も持たないので、参照の循環はできない。1 つのシステムに付けられるドライバは 1 つで、2 回目の `attach` はエラーを返す。`WasmPump` も同じ仕組みである。

`EmbassyRuntimeSetup::prepare` は、システムの wake signal とホストをシステムの setup に入れる。`EmbassyPump::attach` はそれを `ActorSystem::setup()` から読むので、setup とポンプは可変の状態を共有しない。Embassy で動いていないシステムに `attach` するとエラーを返す。

ドライバの終わり方は 2 つある。`DriveEnd::Terminated` は `when_terminated` が完了したことを表す。`DriveEnd::Released` は、root guardian `/` が失敗し、その後で所有者がシステムを drop したことを表す。後者のために、強制解放のときにも wake signal を送る必要がある。送らないと、ドライバは待機したまま終わらない。

## 5. 終了と drop

### 5.1 操作の意味

| 操作・出来事 | 意味 | Pekko |
|---|---|---|
| `terminate()` | 終了処理を始めて戻る。2 回目も同じ future を返す。 | Classic の `ActorSystem.scala:1120-1135` |
| `when_terminated()` | root guardian が止まり、終了コールバックが実行された後に完了する。 | Classic の `ActorSystem.scala:1033, 1335-1363` |
| `close()` | `terminate()` を呼び、`close-actor-system-timeout`（60 秒）まで待つ。 | Classic の `ActorSystem.scala:1137-1141`、`reference.conf:1309` |
| `Drop` | 5.2 節の判定に従う。 | `2778-drop-of-a-system.yaml` に記録した差異 |
| user guardian の停止 | coordinated shutdown を通ってシステムが終わる。 | `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/GuardianStartupBehavior.scala:64-91` |
| root guardian `/` の失敗 | すべてのアクターが止まるが、`when_terminated` は完了しない。 | `actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:455-491` |

### 5.2 `SystemDropDecision`

`SystemRunner::classify` は、誰が終了処理を完了できるかを判定する。ドライバが付いていれば `Host` になる。ドライバがなく、すべての dispatcher がプールで動き、呼び出しスレッドの外で終了できれば `Pool` になる。それ以外は呼び出し側が動かす。呼び出し側が待てない場合やシステム自身の処理中なら、実行ホストに終了処理を 1 回だけ依頼する。ホストが予約を受け付けた場合に限り `Host` とする。誰も引き受けられなければ `Caller` になる。たとえば、まだ接続していない Embassy のポンプには引き渡せない。

| `runner` | `caller_may_block` | `inside_own_work` | 判定 |
|---|---|---|---|
| `Caller` | `true` | `false` | `DriveHere` で期限まで終了処理を進める |
| `Caller` | `false` | 任意 | `DriveHere` でブロックせずにできる後始末だけを行う |
| `Caller` | `true` | `true` | `DriveHere` でブロックせずにできる後始末だけを行う |
| `Pool` | `true` | `false` | `WaitForPool`：`close()` と同じ期限まで待つ |
| `Pool` | `true` | `true` | `HandOver` |
| `Pool` | `false` | 任意 | `HandOver` |
| `Host` | 任意 | 任意 | `HandOver` |

`HandOver` は終了を要求し、既存の `self_keep_alive` フィールド（`crates/actor/kernel/src/kernel/executor/executor_value.rs:454, 6670`）に executor の強参照を保存して戻る。強参照を保存してから、終了処理を引き受けた側を起こす。終了処理の完了時や強制解放時に強参照を外す。ホストが処理を拒否した場合は、終了を待たず、呼び出し元で利用者のコールバックを実行せずに、残った処理と強参照を解放する（5.4 節）。

- `caller_may_block` はシステムを作成したスレッドに関係なく、drop するスレッドで判定する。実行ホストが待機できると確認し、かつ `ShardBoundary::may_block_caller()` が許可した場合にだけ、domain が `true` と判定する。boundary 側の既定値は `true` である。非同期処理中や実行環境が不明な場合は必ず `false` とする。boundary の許可だけでは待てない。
- `inside_own_work` は、アクターが自分のシステムを drop したときに `true` になる。カーネルは `pool_drain_decision` のために、これを既に計算している（`crates/actor/kernel/src/kernel/executor/executor_value.rs:2049-2063`）。

バンドルは `ChannelBoundary` と `TokioBoundary` のどちらでも、現在の実行環境を調べる。`tokio` feature が有効なら、[`Handle::try_current()`](https://docs.rs/tokio/1.54.1/tokio/runtime/struct.Handle.html#method.try_current) の成功で `block_on` や起動したタスクを含む Tokio の実行環境を判別する。待機が可能だと確認できるのは、呼び出しスレッドを管理するホストだけである。確認できず、判別手段がないか取得に失敗した場合は `Unknown` とする。`std` だけでビルドした場合も同じである。Embassy と Wasm では常に待機を禁止する。カーネルにはホストの判定結果と boundary の許可の有無だけを渡す。

たとえば、Tokio タスクが `StdRuntimeSetup` で起動したプール上のシステムを drop すると、`Pool` かつ `caller_may_block == false` になる。アプリケーションがバンドルの `tokio` feature を有効にせずに Tokio を使う場合も、`Drop` は `HandOver` を選ぶ。同期処理で終了を明示的に待つには `close()` を使う。

`HandOver` の後、`post_stop` が実行される前にプロセスが終了することがある。Pekko では、デーモンでないスレッド（`daemonic = off`、`reference.conf:86`）が JVM を終了させない。非同期のプログラムでは終了前に `system.when_terminated().await` で完了を待つ。この違いを PR-2 で `2778-drop-of-a-system.yaml` に記録し、PR-9 でガイドに書く。

### 5.3 所有者とドライバが同時にいなくなる場合

所有者は既存のロック `Executor::inner` を 1 回取得し、ドライバの有無の確認と強参照の引き渡しをまとめて行う。既にドライバが外れていれば、ドライバなしで 5.2 節の判定を行う。`SystemDriver::drop` は同じロックを取得し、ドライバを外して保存済みの強参照を取り出す。ロックを放した後、残りの終了処理に同じ規則を適用する。どちらもロックを保持したまま相手を待ったり、ホストを呼んだりしない。

### 5.4 ほかの終了経路

PR-2 では、通常の drop だけでなく、システムが終わる経路をすべて確認してテストする。

- panic の巻き戻し中の drop
- 作成後に、拡張の準備、logger、provider のどれかで起動に失敗したシステム（`crates/actor/kernel/src/kernel/actor/actor_system/startup.rs:348-371`）
- root guardian が失敗したシステム
- 期限を過ぎて、バックグラウンドで終了処理を続けるシステム
- 最後のドライバが外れた後にホストが終了処理を拒否したシステム

## 6. 手動モード

`ManualRuntimeSetup` は、決定的な実行を残すためのものである。呼び出し側が `run_until_idle()` と `run_one()` でシステムを動かす。

- `ManualRuntimeSetup::new()` は、いまの `ChannelBoundary::new()` と同じ動作をする。scheduler は専用のスレッドで動く。
- `ManualRuntimeSetup::with_clock(clock)` は scheduler のスレッドを起動しない。タイマーも呼び出し側の呼び出しの中でだけ進むので、手動の時計を渡せば時間も決定的になる。

D5 では、`run_until_idle()` と `run_one()` は呼び出し側がシステムを動かす場合に使う。`StdRuntimeSetup` や `TokioRuntimeSetup` で作成したシステム、またはドライバが付いたシステムでこの公開メソッドを呼ぶと、`ManualRuntimeSetup` を案内するメッセージで panic する。何もせずに戻ると、処理が終わる前にテストが偶然成功することがある。boundary を明示した場合は、setup で default dispatcher に executor を登録していても、これまでどおり使える。

設定に応じてランタイムを選ぶ場合は、`run_until_idle_checked() -> Result<(), ManualRuntimeRequired>` か `run_one_checked() -> Result<bool, ManualRuntimeRequired>` を使える。バックグラウンドで動くシステムでは、処理を始める前に `Err(ManualRuntimeRequired)` を返す。エラーは `ManualRuntimeSetup` を案内する。どちらの形式でも同じ判定を使い、手動で処理している間はドライバを接続できないようにする。

呼び出し側がシステムを進めるほかの処理も、同じように排他する。対象は、ブロッキングの待機（`AskFuture::await_result`、`TerminationFuture::await_result`、`close()`）の 1 ステップ、`terminate_and_run()`、テストキットの `try_run_one()` である。その間の `attach` は `DriverAttachError::ManualDriveInProgress` を返す。ドライバが付いている間、ブロッキングの待機は待つだけになり、`terminate_and_run()` は終了を始めて残りをドライバに任せ、`try_run_one()` は `None` を返す。

起動処理（3.4 節）、`SystemDriver`、`close()`、ドライバを接続した待機処理、`Drop` は、公開の手動実行メソッドを呼ばない。担当する処理だけを非公開のメソッドで進める。`crates/actor/kernel/src/kernel/actor/actor_system/blocking/waits.rs:67-68` の `self.run_one()` の呼び出しを置き換え、プールで動くシステムの `close()` は終了を待つだけにする。

`ActorTestKit` は、渡された setup のランタイムを使う。setup がランタイムを選んでいなければ `ManualRuntimeSetup` を使うので、既存のテストは決定的なままである。

## 7. 構造の規則

- **`no_std`。** カーネルに追加する型は、`core` と `alloc`、カーネルが既に使っている `linkme` だけで書く。`*-kernel`、`*-domain`、`*-port` のクレートに `std` や `tokio` への依存は入れない。`thumbv7em-none-eabihf` のビルドは引き続き通す。
- **ロック。** `spin::Mutex` も `parking_lot` も追加しない。新しい共有状態は、`Executor::inner`、アトミック変数、port の `WakeSignal` のどれかに置く。ロックを持ったまま外部のオブジェクトを drop しない。
- **`syn-check`。** 規則は変えない（D1）。`module-wiring` は、ほかのクレートからの再エクスポートを拒否する。`tools/syn-check/notes/module-wiring.md` は、この規則の出どころを #1045 としている。新しいドライバの型は `system_driver/` サブモジュールに置き、`actor_system/` を `package-cohesion` の上限内に収める。

## 8. Plan B

Plan B を採るのは、前提の確認に失敗したとき、つまり、すべての dispatcher がプールで動くシステムにもドライバの必要な処理が残っていたときだけである。その場合、ランタイムは `SystemDrive` をバックグラウンドで起動する。`SystemDrive` は `SystemDriver` と同じく弱参照しか持たないので、`ActorSystem` を所有するのはアプリケーションのままである。

公開 API と、D3、D4、D5 の決定は変わらない。非同期ランタイムの中の `Drop` も、やはり待たない。Plan B を採る PR には、ドライバが必要だった処理と、それを示したテストの名前を記録する。

## 9. 検証

### 9.1 Quint

新しい spec と、変更する既存の spec は、`// spec-version: 0.2.0` で書く。

| spec | 種類 | 内容 |
|---|---|---|
| `crates/actor/kernel/specs/interface/actor_system_creation_contract.qnt`（新規） | `interface` | Pekko だけを見て書く。出典は、Typed の `ActorSystem.scala:228-325`、`ActorSystemSetup.scala:64-94`、`actor-tests/src/test/scala/org/apache/pekko/actor/setup/ActorSystemSetupSpec.scala:31-73`、`actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/internal/ActorSystemSpec.scala:74-135` である。後の setup が優先されること、guardian が 1 回だけ起動すること、不正な guardian ではシステムができないことを表す。 |
| `crates/actor/kernel/specs/interface/dispatcher_fallback_executor_contract.qnt`（書き直し） | `interface` | default dispatcher は必ず executor を持つ。#2298 の `CAUTION` はなくなる。 |
| `crates/actor/kernel/specs/boundary/system_driver_lifetime_boundary.qnt`（新規） | `boundary` | 下の不変条件を表す。 |
| `crates/actor/adaptor-tokio/specs/boundary/tokio_dispatcher_boundary.qnt`（変更） | `boundary` | ランタイムが先に終わっても、受け付けたタスクは実行される。 |

`system_driver_lifetime_boundary.qnt` の不変条件は次のとおりである。

- `noStrandedSystem`：強参照を保持するシステムでは、プール、接続中のドライバ、ホストが引き受けたジョブのいずれかが終了処理を完了する。
- `ownerNeverWaitsOnSelf`：ランタイムやアクターの中で drop しても待たない。
- `driverHoldsNoSystem`：ドライバだけではシステムは残らない。
- `rootFailureStaysOpen`：`/` が失敗した後、`when_terminated` は完了しない。
- `releaseWakesDriver`：強制解放は、付いているドライバを起こす。
- `turnsHaveOneOwner`：ブロッキングの待機がシステムを進めている間はドライバが付かず、ドライバが付いている間はブロッキングの待機が何も進めない。

### 9.2 モデルベーステスト

リプレイはすべて `"mode": "quint-connect"` で登録し、実際のコードの経路で実行する。負例のテストでは、検出した食い違いを名前で示す。

| リプレイ | 実行するもの | 負例 |
|---|---|---|
| `unattended_progress_mbt_test` | 1 ワーカーと 4 ワーカーの Tokio、および `std`。テストはシステムを一度も動かさない。PR-4a の最初に、dispatcher をプールで動かすシステムで実行し、PR-6a で `StdRuntimeSetup` の場合を追加する。 | `runs_default_dispatcher()` が `false` を返す：メッセージが 1 つも処理されない |
| `actor_system_creation_mbt_test` | Classic と Typed の起動、不正な入力、すべてのランタイム選択を試す。手動モードで起動時の処理が完了すること、プールでの起動と `close()` が公開の手動実行メソッドを呼ばないことを確かめる。Rust の境界で D5 の panic とエラーを返す形式を別々に試す。 | 先に入れたランタイムが残る、guardian が 2 回起動する、起動失敗で panic する、または起動中や `close()` 中に公開メソッドが手動実行を拒否する |
| `system_driver_lifetime_mbt_test` | テスト用のホストで動かす `EmbassyPump` と `WasmPump`、別スレッドのブロッキングの ask | いなくなるドライバが強参照を捨てる、強制解放がドライバを起こさない、ブロッキングの待機がシステムを進めている間にドライバが付く、またはドライバが付いているのにブロッキングの待機がシステムを進める |
| `system_drop_mbt_test` | ランタイム外、`receive` 内、Tokio の `block_on` とタスク内で drop する。Tokio は 1 ワーカーと複数ワーカーを試す。PR-6a ではバンドルの `tokio` feature の有無にかかわらず `StdRuntimeSetup` でも試す。5.4 節の経路も含める。 | 同じランタイムでしか再開できない `post_stop` をワーカーが待つ、または引き渡しを拒否されても強参照が残る |
| `tokio_dispatcher_boundary.qnt` の既存のリプレイ | `RunOnWorkers` と `RunOnEnteredThreads` の両方で先に Tokio を終了し、キューに残っていた停止メッセージと後続の停止メッセージを各 1 回処理することを確かめる。executor を先に終了する場合も試す。 | ガードが専用スレッドのワーカーを起こさない、最後のワーカーが停止メッセージを捨てる、または通常の終了時に救済スレッドを起動する |

### 9.3 Lean 4

証明はすべての入力を対象とし、境界の入力を除く仮定を置かない。定理は、抽出したコードの言い換えにせず、4.1 節と 5.2 節の表から書く。

- `RuntimeChoice`：4.1 節の 6 行を、登録された既定の数がいくつの場合についても証明する。拒否以外の結果は、ランタイムをちょうど 1 つ指す。
- `SystemDropDecision` では 12 通りの入力について `waits_iff`、`never_waits_in_runtime`、`hand_over_has_runner`、`caller_drives_here` を証明する。`classify` の 8 通りの入力については、結果ごとに `iff` の定理を証明する。別に、ホストの実行環境と boundary の許可の全組み合わせについて、待機できると確認して許可を得た場合にだけ `caller_may_block` が真になることを証明する。両者から、非同期処理中や実行環境が不明な場合は `WaitForPool` を選ばず、`DriveHere` でも待たないことを導く。実際のホストが正しい実行環境を通知することはリプレイで確かめる。
- `DefaultDispatcherChoice`（更新）：`RunOnWorkers` になるのは、ワーカーが 2 つ以上のとき、かつそのときに限る。0 と最大値も含める。

setup が持つランタイムは 1 つまで、という規則は trait オブジェクトのマップに依存する。そのため Lean の対象にせず、Quint とプロパティベーステストで確かめる。

### 9.4 PR の最初に確かめること

| 確かめること | PR |
|---|---|
| dispatcher をすべてプールで動かすシステムが、`tell`、`ask` の期限切れ、receive timeout、`terminate()`、終了コールバックを、誰も動かさずに終えられること（前提の確認） | PR-4a |
| `impl<S: Setup> From<S> for ActorSystemSetup` が、標準の包括的な `From` の実装と衝突せずにコンパイルできること | PR-1 |
| `current_thread` と 1 ワーカーのマルチスレッド版では、最初の poll より前でもガードのタスクをキャンセルすると専用スレッドに終了が通知されること。executor の終了処理中でも、実行中のタスクが待つ後続のタスクが動くこと。2 ワーカー以上ではワーカーの future が drop されること。どちらも executor が開いていれば、最後の `RunQueue::leave` が救済スレッドを 1 本だけ起動すること。 | PR-3 |
| `RunOnEnteredThreads` のときに `uses_async_pool_for_drop` が `true` になること | PR-3 |
| 1 ワーカーの Tokio で多数のアクターを作るコストの、変更前と変更後の値。#2321 は、#2446 が終わる前にアクターをスレッドへ移すと作成が遅くなると報告している。 | PR-3 |
| 4.1 節の import を使い、setup を明示しない Classic と Typed のバイナリを別々に実行する。どちらの `create` でも `std` の既定が 1 件だけ見つかること。ガイドには両方のリンク方法を載せる。 | PR-6b |

## 10. PR の順序

どの PR も、単独で `main` の CI が通る状態を保つ。変更行数の目安は 600〜1,400 行である。

| PR | 内容 | 先に必要なもの |
|---|---|---|
| PR-0 | この文書 | |
| PR-1 | domain に `RuntimeChoice`、`SystemDropDecision` とその証明を追加する。カーネルに `SystemRuntime`、`PreparedRuntime`、`BoundaryRuntimeSetup`、`DEFAULT_RUNTIMES`、`Setup::system_runtime`、`From<S: Setup>`、コンストラクタ、`actor_system_creation_contract.qnt` とそのリプレイを追加する。domain とカーネルに分けてもよい。 | PR-0 |
| PR-2 | 呼び出し元の実行環境、`ShardBoundary::may_block_caller`、3 通りの `Drop`、ホストへの引き渡しとほかの終了経路、`system_drop_mbt_test`、`2778-drop-of-a-system.yaml` | PR-1 |
| PR-3 | `RunOnEnteredThreads`、救済スレッド、証明の更新、性能の測定、#2298 の YAML ファイルと `CAUTION` の削除 | PR-0 |
| PR-4a | 最初に `unattended_progress_mbt_test`、続けて `TokioRuntimeSetup` と `actor` のテストの移行 | PR-1、PR-2、PR-3 |
| PR-4b | `edge` と `stream` のテストの移行と、`SpawnedActorSystem`、`spawn_system`、`spawn_on_tokio` の削除 | PR-4a |
| PR-5 | `SystemDriver`、Embassy と Wasm の setup とポンプ、`system_driver_lifetime_boundary.qnt` とそのリプレイ、`drive_async(self, ..)`、`DrivenSystem`、`detached_dropper` の削除 | PR-4b |
| PR-6a | 明示して選ぶ `StdRuntimeSetup` と `ManualRuntimeSetup`、`ActorTestKit` の対応。PR-4a のリプレイに `StdRuntimeSetup` を追加し、自力で終了まで進めない場合は Plan B を採る。 | PR-1、PR-2、PR-4a |
| PR-6b | `std` の既定の登録、バックグラウンドで動く `ActorSystem::create`、`TypedActorBundle` の削除 | PR-6a、**#2446** |
| PR-8 | 同じ guardian を使う `std` と Tokio の Typed のサンプル（`examples/examples/actor/adaptor/typed_adaptor_{std,tokio}_hello.rs`）と、Classic のサンプルの更新 | PR-4a、PR-6a |
| PR-9 | `website/docs/user/{guides,getting-started,api-reference}` とルートの `README`（英語と日本語） | PR-8 |

PR-8 と PR-9 は #2446 を待たない。どちらも `create_with_setup` に `StdRuntimeSetup` を渡して書き、PR-6b で `std` のサンプルを `create` に変える。

PR-4a から PR-4b までの間は、`spawn_system` と新しい API が両方ある。その間は `spawn_system` にまだ呼び出し元があるので、互換レイヤーには当たらない。公開 API を削除する PR では、`docs/verification/public-api-evidence.json` と `docs/verification/public-api-baseline.sha256` も更新する。

## 11. 採用しなかった案

| 案 | 採用しない理由 |
|---|---|
| `ActorSystem` を clone できるようにし、片方をドライバに渡す | アプリケーションが drop した後も、ドライバがシステムを残し続ける。 |
| バンドルのクレートに、`create` を持つ拡張 trait を置く | どのプログラムも、Pekko にない trait を import することになる。 |
| バンドルのクレートに、もう 1 つの `ActorSystem` 型を置く | `ctx.system()` はカーネルの型を返すので、利用者から見て同じ名前の型が 2 つになる。 |
| `ActorSystem<T, R: Runtime>` | 戻り値の型がアダプタごとに変わり、`R` がすべてのシグネチャに広がる。 |
| `ChannelBoundary::new()` をバックグラウンド実行に変える | これを使うテストが、一度にすべて非決定的になる。 |
| 既定のランタイムを `extern "Rust"` のシンボルで定義する | カーネルの単体テストのように、バンドルをリンクしないバイナリのリンクが失敗する。`linkme` のスライスなら、その場合は空になる。 |
| `Drop` の中で `tokio::task::block_in_place` を使って待つ | `current_thread` のランタイムで panic する。 |
