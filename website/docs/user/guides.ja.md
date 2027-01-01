# ガイド

[English](guides.md) | 日本語

このページでは、`fraktor-rs` でよくある実装タスクを手順ごとに説明します。コード例はいずれも現在のワークスペース API と `examples/` の実行可能サンプルに基づいています。

## 実行ランタイムを選ぶ

どの実行アダプターでも、アクターシステムは `ActorSystem::create` または `ActorSystem::create_with_setup` から起動します。型付き（`fraktor_actor_typed_kernel::actor_system::ActorSystem<T>`）でもクラシック（`fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem`）でも同じです。

`ActorSystemSetup` が保持できるランタイム setup は最大 1 つです。`.and(...)` や `.with_setup(...)` で別のランタイム setup を追加すると先のものが置き換わるため、テストではアプリケーションの setup に `.and(ManualRuntimeSetup::new())` を足して切り替えられます。

### 同じ型付きガーディアンを `std` と Tokio で動かす

型付きガーディアンのビヘイビアは、実行アダプターに依存しません。

```rust
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};

fn hello_world() -> Behavior<String> {
  Behaviors::receive_message(|whom: String| {
    println!("Hello, {whom}!");
    Behaviors::stopped()
  })
}
```

#### `std` で動かす（既定ランタイムと `StdRuntimeSetup`）

`ActorSystem::create` は既定の `std` ランタイムでシステムを起動します。既定ディスパッチャーはフォークジョインのスレッドプールで動くため、呼び出し側が駆動する必要はありません。`run_until_idle` や `run_one` を呼ぶと panic し、`ManualRuntimeSetup` の利用を案内します。

```rust
use std::{error::Error, time::Duration};

use fraktor_actor_typed as _;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;

fn main() -> Result<(), Box<dyn Error>> {
  let system = ActorSystem::create(hello_world(), "hello")?;
  system.tell(String::from("fraktor"));
  system.when_terminated().try_await_result(Duration::from_secs(10))?;
  Ok(())
}
```

`fraktor-actor` の `std` フィーチャ（既定で有効）は、リンク時に `StdRuntimeSetup` を `DEFAULT_RUNTIMES` へ登録します。カーネルの型だけをインポートするバイナリでは、実行ホストと既定ランタイムを含めるために次の 1 行を追加してください。

| API | import | バンドルのリンク |
| :--- | :--- | :--- |
| Classic | `use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;` | `use fraktor_actor as _;` |
| Typed | `use fraktor_actor_typed_kernel::actor_system::ActorSystem;` | `use fraktor_actor_typed as _;` |

`std` ランタイムを明示して起動したい場合や、`ActorSystemSetup` 内の別のランタイム setup を上書きしたい場合は、`ActorSystem::create_with_setup` に `StdRuntimeSetup` を渡します。

```rust
use std::{error::Error, time::Duration};

use fraktor_actor::adaptor::StdRuntimeSetup;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;

fn main() -> Result<(), Box<dyn Error>> {
  let system = ActorSystem::create_with_setup(hello_world(), "hello", StdRuntimeSetup)?;
  system.tell(String::from("fraktor"));
  system.when_terminated().try_await_result(Duration::from_secs(10))?;
  Ok(())
}
```

`tokio` フィーチャを有効にしても、既定ランタイムは変わりません。リポジトリのサンプルは `cargo run -p fraktor-examples --example typed_adaptor_std_hello`（型付き）または `cargo run -p fraktor-examples --example adaptor_std_hello`（クラシック）で実行できます。

#### 同じガーディアンを Tokio で動かす（`TokioRuntimeSetup`）

`fraktor-actor`（または `fraktor-actor-typed`）の `tokio` フィーチャを有効にし、`ActorSystem::create_with_setup` に `TokioRuntimeSetup` を渡します。コンストラクタは `TokioRuntimeSetup::try_current()`、`TokioRuntimeSetup::current()`、`TokioRuntimeSetup::new(handle)` の 3 つです。

```rust
use std::error::Error;

use fraktor_actor::adaptor::TokioRuntimeSetup;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
  let system = ActorSystem::create_with_setup(hello_world(), "hello", TokioRuntimeSetup::try_current()?)?;
  system.tell(String::from("fraktor"));
  system.when_terminated().await?;
  Ok(())
}
```

Tokio 上のアクターシステムは呼び出し側で駆動する必要がありません。

- `current_thread` ランタイムやワーカーが 1 本のマルチスレッドランタイムでは、既定ディスパッチャーが Tokio ランタイムに入った専用スレッド上でアクターを実行します。アクターがブロッキング処理を行っても Tokio ワーカーが止まらず、複数のアクターが並行に動きます。
- ワーカーが 2 本以上のマルチスレッドランタイムでは、既定ディスパッチャーが Tokio ワーカー上で直接アクターを実行します。
- どちらの構成でも、アクター内から `tokio::spawn` などの Tokio API を使えます。
- アクターシステムが終わる前に Tokio ランタイムが停止した場合、レスキュースレッドがキューに残った処理を完了させます。

リポジトリのサンプルは `cargo run -p fraktor-examples --example typed_adaptor_tokio_hello --features tokio`（型付き）または `cargo run -p fraktor-examples --example adaptor_tokio_hello --features tokio`（クラシック）で実行できます。

### Embassy で協調駆動する（`EmbassyRuntimeSetup` と `EmbassyPump`）

単一エグゼキューターの Cortex-M ターゲットでは、`EmbassyRuntimeSetup::new(host)` を `ActorSystem::create_with_setup` に渡し、`EmbassyPump` を接続します。`EmbassyPump` は弱参照の `SystemDriver` を保持するため、参照循環を作らずにアプリケーションが `ActorSystem` の所有権を持ち続けられます。

```rust
use core::task::Poll;

use fraktor_actor_adaptor_embassy::{EmbassyPump, EmbassyRuntimeSetup};
use fraktor_actor_kernel::kernel::actor::system_driver::DriveEnd;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;

let system = ActorSystem::create_with_setup(hello_world(), "embassy", EmbassyRuntimeSetup::new(host))?;
let mut pump = EmbassyPump::attach(&system)?;

// ホストタスクのループ内で駆動する
loop {
  match pump.pump() {
    Poll::Pending => pump_signal.wait().await,
    Poll::Ready(DriveEnd::Terminated(_)) | Poll::Ready(DriveEnd::Released) => break,
    Poll::Ready(DriveEnd::Failed(failure)) => return Err(failure.into()),
  }
}
```

キュー容量やスケジューラーの有界設定を適用するには `EmbassyRuntimeSetup::with_profile` または `with_boundary_capacity` を使い、ホストのタイマー発火時は `pump.on_timer(token)` へトークンを渡します。1 つのシステムに接続できるドライバーは最大 1 つで、2 回目の `attach` は `DriverAttachError::AlreadyAttached` を返します。Embassy は既定ランタイムを登録せず、ブロッキング待機を許可しません。

### WebAssembly で協調駆動する（`WasmRuntimeSetup` と `WasmPump`）

シングルスレッドのブラウザーや Node のイベントループでは、`WasmRuntimeSetup::new(host)` でシステムを起動し、`WasmPump` で駆動します。

```rust
use core::task::Poll;

use fraktor_actor_adaptor_wasm::{WasmPump, WasmRuntimeSetup};
use fraktor_actor_kernel::kernel::actor::system_driver::DriveEnd;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;

let system = ActorSystem::create_with_setup(hello_world(), "wasm", WasmRuntimeSetup::new(host))?;
let mut pump = WasmPump::attach(&system)?;

// ホストから呼ばれるポンプコールバック内で 1 ターン進める
match pump.pump() {
  Poll::Pending => {}
  Poll::Ready(DriveEnd::Terminated(_)) | Poll::Ready(DriveEnd::Released) => {}
  Poll::Ready(DriveEnd::Failed(failure)) => report(&failure),
}
```

ホストのタイマー発火は `pump.on_timer(token)` へ渡します。`WasmPump` を回すスレッド上では `await_result` などのブロッキング待機を呼ばないでください。応答や期限の到来には後続のイベントループのターンが必要です。`wasm32-unknown-unknown` では既定ランタイムは登録されません。

### 手動モードで決定論的に動かす（`ManualRuntimeSetup`）

テストやシミュレーションで呼び出しスレッドからアクターを明示的に駆動したい場合は、`ManualRuntimeSetup` を使います。

```rust
use fraktor_actor::adaptor::ManualRuntimeSetup;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;

let mut system = ActorSystem::create_with_setup(hello_world(), "manual", ManualRuntimeSetup::new())?;
system.tell(String::from("fraktor"));
system.run_until_idle();
```

- `ManualRuntimeSetup::new()` はシステム時計を使い、スケジューラーは専用スレッドで動かしつつ、メッセージ配送は呼び出し側が `run_until_idle()` や `run_one()` で進めます。
- `ManualRuntimeSetup::with_clock(clock)` はスケジューラースレッドを起動せず、期限を迎えたタイマーも `run_until_idle()` や `run_one()` の呼び出し時だけ進みます。手動時計を渡すと配送と時間の両方が決定論的になります。

バックグラウンド駆動のシステム（`StdRuntimeSetup`、`TokioRuntimeSetup`）や `SystemDriver` を接続したシステムで `run_until_idle()` や `run_one()` を呼ぶと panic し、`ManualRuntimeSetup` の利用を案内します。

### 独自の境界を渡す（`BoundaryRuntimeSetup`）

独自の `no_std` プラットフォームなどで `Arc<dyn ShardBoundary>` を用意する場合は、`fraktor_actor_kernel::kernel::runtime_setup::BoundaryRuntimeSetup::new(boundary)` を `ActorSystem::create_with_setup` に渡します。

```rust
use fraktor_actor_kernel::kernel::runtime_setup::BoundaryRuntimeSetup;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;

let system = ActorSystem::create_with_setup(hello_world(), "custom", BoundaryRuntimeSetup::new(boundary))?;
```

1 つの `BoundaryRuntimeSetup` で起動できるシステムは 1 つだけです。同じ値を 2 つ目のシステムに再利用すると `ConfigurationError` が返ります。

テストで `ChannelBoundary::new()` を直接渡すための低水準コンストラクタ（`ActorSystem::new`、`ActorSystem::with_setup`）も引き続き使えます。ただし、ランタイムを選択する setup を同時に渡すと `ConfigurationError` で拒否されます。

## 終了と `Drop` の挙動

Rust のプロセスは、バックグラウンドスレッドでアクターシステムが動いていても、`main` が戻ると終了します。終了のタイミングは `main` 側で明示的に制御してください。

### `terminate()`、`when_terminated()`、`close()`

- `system.terminate()` は協調シャットダウンを開始して `TerminationFuture` を返します。2 回目以降の呼び出しも同じ future を返します。終了はユーザーメッセージより先に処理されるシステムメッセージを使うため、`tell()` の直後に `terminate()` を呼ぶとユーザーメッセージが処理される前に終了することがあります。これは Pekko と同じ挙動です。
- `system.when_terminated()` は、ルートガーディアンが停止して終了コールバックがすべて完了すると完了する `TerminationFuture` を返します。`std` では `await_result(timeout)` または `try_await_result(timeout)` で同期待機し、Tokio では `system.when_terminated().await` で非同期待機します。正常に終われば `Ok(Terminated)` で完了します。終了コールバックの失敗、またはスケジューラの停止の失敗を報告している途中でログの受け手（システムに設定した `EventSink`）が panic すると、残りのコールバックは最後まで動き、future はその panic を持つ `TerminationFailure` で失敗します。これは Pekko と同じ挙動です。
- `system.close()` は `terminate()` を呼び、`close-actor-system-timeout`（既定 60 秒）を上限に完了を待ちます。上限を過ぎると `TerminationWaitError::WaitTimedOut` を、`when_terminated()` が失敗すると `TerminationWaitError::Failed` を返します。
- ルートガーディアン `/` 自身が失敗した場合（`/` に `Kill` を送った場合など）は、すべてのアクターが止まる一方で `when_terminated()` は完了しません。これは Pekko と同じ挙動です。ユーザーガーディアンや子アクターの失敗ではシステムは通常どおり終了します。

### `Drop` による終了処理

`ActorSystem` を破棄すると終了処理が始まります。`Drop` がその場で完了を待つか、すぐ戻るかは、システムの駆動者と破棄するスレッドがブロック可能かによって決まります。

- **自動待機（`WaitForPool` / `DriveHere`）**: 実行ホストがブロック可能と確認したスレッド上であり、境界もブロックを許可し（`ShardBoundary::may_block_caller`）、かつそのシステム自身のアクター処理の外側であれば、プール駆動システムでは `close-actor-system-timeout` まで完了を待ちます（`WaitForPool`）。呼び出し側駆動のシステムでは上限まで終了処理を駆動します（`DriveHere`）。
- **引き渡し（`HandOver`）**: 非同期ランタイムの中（Tokio タスクや `block_on` 内）、アクターが自身のシステムを破棄した場合、ホストがブロック可否を確認できないスレッド上、または `SystemDriver`（`EmbassyPump` や `WasmPump`）が接続されている場合は、`Drop` が終了処理を開始して内部でエグゼキューターを終了完了まで生かし、ランタイムのワーカーをブロックせず即座に戻ります。

`HandOver` は `PostStop` ハンドラの完了を待たずに戻るため、`system` を破棄した直後に `main` が終わると後処理が完了する前にプロセスが終了することがあります。`main` を抜ける前に必ず `system.when_terminated()` で完了を待つか、同期スレッドから `system.close()` を呼んでください。

`ActorSystem` の値を `static` だけに置かないでください。破棄されないため、システムが動いたままプロセスが終わり、アクターは `PostStop` を受け取りません。

## リクエスト・レスポンスを実装する

別のアクターから型付きの応答を受け取るには、リクエストに `reply_to: ActorRef<Response>` を含め、受信側で `ctx.message_adapter` を使って自アクターのコマンド型へ変換します。

```rust
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};

struct Request {
  query: String,
  reply_to: ActorRef<Response>,
}

struct Response {
  result: String,
}

enum Command {
  Ask(String),
  GotResponse(Response),
}

fn requester(worker: ActorRef<Request>) -> Behavior<Command> {
  Behaviors::setup(move |ctx| {
    let worker = worker.clone();
    let reply_adapter = ctx.message_adapter(Command::GotResponse);
    Behaviors::receive_message(move |command| match command {
      Command::Ask(query) => {
        worker.tell(Request { query, reply_to: reply_adapter.clone() });
        Behaviors::same()
      }
      Command::GotResponse(_resp) => Behaviors::same(),
    })
  })
}
```

タイムアウト付きの問い合わせには `ctx.ask` または `ctx.ask_with_status` を使います（`examples/examples/actor/typed/typed_actor_ask.rs`、`examples/examples/actor/typed/typed_actor_ask_with_status.rs`）。

## アクターの障害をスーパービジョンで回復する

失敗し得るハンドラを `Behaviors::try_receive_message` で書き、`Behaviors::supervise` にエラー型ごとの回復方針を指定します。

```rust
use std::{io, num::TryFromIntError, time::Duration};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, SupervisorStrategy},
};

enum Command {
  Increment(i32),
  Read(ActorRef<u64>),
  Fail,
}

fn counter(count: u64) -> Behavior<Command> {
  Behaviors::try_receive_message(move |command| match command {
    Command::Increment(amount) => {
      let amount = u64::try_from(amount)?;
      let next = count.checked_add(amount).ok_or_else(|| io::Error::other("counter overflow"))?;
      Ok(counter(next))
    }
    Command::Read(reply_to) => {
      reply_to.tell(count);
      Ok(Behaviors::same())
    }
    Command::Fail => Err(io::Error::other("counter interrupted").into()),
  })
}

fn supervised_counter() -> Behavior<Command> {
  let restart = SupervisorStrategy::restart().with_limit(2, Duration::from_secs(10));
  Behaviors::supervise(counter(1))
    .on_failure::<io::Error>(restart)
    .on_failure::<TryFromIntError>(SupervisorStrategy::stop())
}
```

再起動と再開の違い、子アクターのライフサイクルシグナル、指数バックオフ、親への障害伝播は、[サンプル](examples.ja.md)の `typed_supervision_strategies`、`typed_supervision_lifecycle`、`typed_supervision_backoff`、`typed_supervision_bubbling` で確認できます。

## タイマーとスタッシュを使う

### タイマー

`Behaviors::with_timers` でビヘイビアを包むと、`TimerScheduler<T>` を通じてキー付きの単発・周期タイマーを予約できます。

`typed_timer_buncher` は最初の要素でタイマーを開始し、2 件目以降にだけ件数を判定します。`max_size = 1` の場合、最初の要素も後続の要素も最初の期限まで保持します。件数で送信するには 2 以上を指定してください。

```rust
use std::{num::NonZeroUsize, time::Duration};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  timer::TimerScheduler,
};

#[derive(Clone)]
enum Command {
  Add(String),
  Timeout,
}

fn buncher(target: ActorRef<Vec<String>>, max_size: NonZeroUsize, after: Duration) -> Behavior<Command> {
  Behaviors::with_timers(move |timers: TimerScheduler<Command>| {
    collect(target.clone(), max_size, after, timers, Vec::new())
  })
}

fn collect(
  target: ActorRef<Vec<String>>,
  max_size: NonZeroUsize,
  after: Duration,
  timers: TimerScheduler<Command>,
  pending: Vec<String>,
) -> Behavior<Command> {
  Behaviors::try_receive_message(move |command| match command {
    Command::Add(item) => {
      let mut next = pending.clone();
      next.push(item);
      if pending.is_empty() {
        timers.start_single_timer("flush-batch", Command::Timeout, after)?;
      } else if next.len() == max_size.get() {
        timers.cancel("flush-batch");
        target.tell(next);
        return Ok(collect(target.clone(), max_size, after, timers.clone(), Vec::new()));
      }
      Ok(collect(target.clone(), max_size, after, timers.clone(), next))
    }
    Command::Timeout if !pending.is_empty() => {
      target.tell(pending.clone());
      Ok(collect(target.clone(), max_size, after, timers.clone(), Vec::new()))
    }
    Command::Timeout => Ok(Behaviors::unhandled()),
  })
}
```

### スタッシュバッファ

初期状態の読み込み中や書き込み完了待ちの間に届いたメッセージを一時退避するには、`Behaviors::with_stash` を使い、準備が整ったら `buffer.unstash_all(ctx, next_behavior)` で到着順に再生します。

```rust
use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  stash::StashBuffer,
};

fn loading<T: Clone + Send + 'static>(
  buffer: StashBuffer<T>,
  is_ready: fn(&T) -> bool,
  active: fn(StashBuffer<T>, T) -> Behavior<T>,
) -> Behavior<T> {
  Behaviors::receive(move |ctx, message| {
    if is_ready(&message) {
      let next = active(buffer.clone(), message);
      buffer.unstash_all(ctx, next)
    } else {
      buffer.stash(message);
      Behaviors::same()
    }
  })
}
```

`DataAccess` の完全な例は `cargo run -p fraktor-examples --example typed_stash_buffer` で確認できます。

## 型付きアクターをテストする

`[dev-dependencies]` に `fraktor-testkit-typed` を追加すると、2 通りの方法でテストを書けます。

- **同期ユニットテスト（`BehaviorTestKit` と `TestInbox`）**: `ActorSystem` を起動せず決定論的に `Behavior<T>` を進め、記録された `Effect`（`Effect::Spawned`、`Effect::AskInitiated`、キャプチャされたログなど）を検証します。`examples/tests/typed_sync_testing.rs` を参照してください。
- **非同期ランタイムテスト（`ActorTestKit` と `TestProbe`）**: 実際の `ActorSystem` 上でアクターを動かし、`probe.expect_message(...)` で応答を検証します。

以下では `examples/tests/typed_async_testing.rs` の `echo` モジュールを使います。

```rust
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

let mut test_kit = ActorTestKit::new("async-testing-named");
let pinger = test_kit.spawn_named(echo::behavior(), "ping");
let probe: TestProbe<echo::Pong> = test_kit.create_test_probe();

pinger.tell(echo::Ping { message: "hello".to_string(), response: probe.actor_ref().clone() });
probe.expect_message(echo::Pong { message: "hello".to_string() });

test_kit.shutdown_test_kit();
```

2 つのテストスイートは `cargo test -p fraktor-examples --test integration typed_sync_testing::` と `cargo test -p fraktor-examples --test integration typed_async_testing::` で実行できます。

## リアクティブストリームを構築する

ストリームはアクターの上で動きます。`ActorSystem` で `StreamSupervisor` を起動し、`StreamMaterializer` に渡してください。スーパーバイザーがない場合、`run` と `run_with` はエラーを返します。

`Source::from_vec` を `Flow` 経由で `Sink::as_publisher(false)` に接続します。生成されたパブリッシャーは購読者を 1 つだけ受け付け、2 つ目の購読を拒否します。

`CollectingSubscriber` は `examples/examples/stream/classic/stream_quickstart_sample.rs` にあります。その `request` は、需要を伝える前後に `run_until_idle` でシステムのアクターを実行します。`request(2)` を呼ぶと、ストリームが `10` と `20` を配送します。

```rust
use std::sync::Arc;
use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::{
  boundary::Publisher,
  dsl::{Flow, Sink, Source},
  materializer::StreamMaterializer,
  stage_actor::StreamSupervisor,
};

let mut system = ActorSystem::new("quickstart", Arc::new(ChannelBoundary::new()));
let supervisor = StreamSupervisor::start(&system)?;
let mat = StreamMaterializer::defaults().with_supervisor(&supervisor);

let source = Source::from_vec(vec![1_i32, 2, 3, 4]).via(Flow::from_function(|value: i32| value * 10));
let publisher = source.run_with(&Sink::as_publisher(false), &mat)?;
let subscriber = Arc::new(CollectingSubscriber::default());
publisher.subscribe(subscriber.clone());
subscriber.request(2, &mut system);
println!("{subscriber}"); // items=[10, 20] completed=false error=None
mat.shutdown();
```

`cargo run -p fraktor-examples --example stream_quickstart_sample` で完全な例を実行できます。さらに 2 件を要求すると、`items=[10, 20, 30, 40] completed=true` と表示されます。

## リモート通信の方式を選ぶ

同期 TCP には `fraktor_remote::StdRemoteBundle` を使います。非同期 TCP には `fraktor-remote` の `tokio` を有効にして `fraktor_remote::TokioRemoteBundle` を使います。`fraktor-actor` の `tokio` はアクターの実行を制御する別の設定です。ソケットを使わないテストには `fraktor_remote_testkit::FakeTransport` を使います。

## `no_std` 組み込み互換性を確認する

次のコマンドはサンプルライブラリを組み込みターゲット向けに検査し、ホスト上でサンプルのテストを実行します。

```sh
cargo check -p fraktor-examples --no-default-features --target thumbv7em-none-eabihf
cargo test -p fraktor-examples --test no_std_minimal_test
```

自分のコードは、自分のワークスペースで次のように検査します。`my-app` を対象の Cargo パッケージ名に置き換えてください。

```sh
cargo check -p my-app --no-default-features --target thumbv7em-none-eabihf
```

仮想クロックと手動駆動ループで独自の `fraktor-actor-port` を実装する例は `examples/examples/actor/adaptor/custom_port_minimal.rs` にあります。
