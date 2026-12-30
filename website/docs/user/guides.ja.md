# ガイド

[English](guides.md) | 日本語

このページでは、`fraktor-rs` でよくある実装タスクを手順ごとに説明します。コード例はいずれも現在のワークスペース API と `examples/` の実行可能サンプルに基づいています。

## 実行アダプターを選ぶ（`std` と `tokio`）

アクターカーネルは、バイナリが接続したアダプター上で動作します。

### 標準ライブラリのスレッドで動かす

`ActorSystem::create` で起動したシステムは、自分のスレッドで動きます。呼び出し側が駆動する必要はなく、`run_until_idle` や `run_one` を呼ぶと panic します。

```rust
use std::time::Duration;

use fraktor_actor_typed as _;
use fraktor_actor_typed_kernel::{actor_system::ActorSystem, behavior::Behaviors};

let guardian = Behaviors::receive_message(|name: String| {
  println!("Hello, {name}!");
  Behaviors::stopped()
});
let system = ActorSystem::create(guardian, "hello").expect("the system starts");
system.tell(String::from("fraktor"));
system.when_terminated().await_result(Duration::MAX);
```

このランタイムは、`fraktor-actor` をバイナリにリンクすると、既定で有効な `std` フィーチャが登録します。カーネルの型だけを使うプログラムでは、次の 1 行でバンドルをリンクしてください。この行がないと実行ホストが見つからず、プログラムをリンクできません。

| API | import | バンドルのリンク |
| :--- | :--- | :--- |
| Classic | `use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;` | `use fraktor_actor as _;` |
| Typed | `use fraktor_actor_typed_kernel::actor_system::ActorSystem;` | `use fraktor_actor_typed as _;` |

別のランタイムを使う場合は、その setup を `ActorSystem::create_with_setup` に渡します。`tokio` フィーチャを有効にしても、既定のランタイムは変わりません。

### `fraktor-actor-adaptor-std` で同期実行する

標準スレッドからアクターシステムを駆動する場合は、`ChannelBoundary` と `SystemClock` を組み合わせます。

```rust
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::SystemClock;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::ActorSystem, logging::LogLevel, setup::ActorSystemSetup, LoggingSettings,
};

let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
let mut system = ActorSystem::with_setup("adaptor-std-hello", Arc::new(ChannelBoundary::new()), setup);
system.set_clock(Arc::new(SystemClock::new()));
system.attach_wait_driver();
```

完全なサンプルは `cargo run -p fraktor-examples --example adaptor_std_hello` で実行できます。

### `fraktor-actor-adaptor-tokio` で Tokio 上で動かす

`fraktor-actor` の `tokio` フィーチャを有効にし、`ActorSystem::create_with_setup` に `TokioRuntimeSetup` を渡して起動します。

```rust
use std::time::Duration;

use fraktor_actor::adaptor::TokioRuntimeSetup;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::{configuration::LoggingSettings, ActorSystem}, logging::LogLevel, setup::ActorSystemSetup,
};
use fraktor_examples::adaptor_greeter::{AdaptorGreeterActor, GreeterCommand, GreeterReply};
use tokio::{runtime::Builder, time::timeout};

fn main() -> std::io::Result<()> {
  let limit = Duration::from_secs(5);
  let executor = Builder::new_current_thread().enable_time().build()?;
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
    .with_setup(TokioRuntimeSetup::new(executor.handle().clone()));
  let mut system = ActorSystem::create_with_setup("adaptor-tokio-hello", setup).expect("the system starts");
  let greeter = system.actor_of(AdaptorGreeterActor::props());

  let (answer, termination) = executor.block_on(async {
    greeter.tell(GreeterCommand::RecordHello("fraktor".into()), system.dead_letters());
    let answer = timeout(limit, greeter.ask(GreeterCommand::AskGreeting("fraktor".into()))).await;
    let termination = timeout(limit, system.terminate()).await;
    (answer, termination)
  });
  executor.shutdown_timeout(limit);
  termination.expect("termination timed out");
  let message = answer.expect("ask timed out").expect("ask failed");
  let reply = message.downcast_ref::<GreeterReply>().expect("unexpected reply");
  println!("adaptor=tokio");
  println!("tell={}", reply.last_hello);
  println!("ask={}", reply.greeting);
  Ok(())
}
```

システムを駆動するコードは要りません。単一スレッドのランタイムや、ワーカーが 1 本のランタイムでは、既定ディスパッチャが、ランタイムに入った自分のスレッドでアクターを動かします。ワーカーが 2 本以上あるマルチスレッドのランタイムでは、アクターがそれらのワーカーの上で同時に動きます。どちらでも、アクターから `tokio::spawn` などの Tokio の機能を使えます。リクエストがタイムアウトした場合も、システムが終わるまで待ちます。リポジトリのサンプルは `cargo run -p fraktor-examples --example adaptor_tokio_hello --features tokio` で実行できます。

## システムが終わるまでプロセスを動かし続ける

Rust のプロセスは、アクターシステムが自分のスレッドでまだ動いていても、`main` が戻ると終わります。プロセスをいつまで動かすかは、`main` で決めます。

ガーディアンが停止するなど、システムが自分で終わるまで動かすには、`main` の末尾で待ちます。

```rust
use std::time::Duration;

system.when_terminated().await_result(Duration::MAX);
```

この待機がシステムを駆動するのは、`attach_wait_driver` を呼んだ場合だけです。それ以外では、`ForkJoinExecutorFactory` などで、ディスパッチャーに自分のスレッドを持たせておく必要があります。Tokio では、代わりに `executor.block_on(system.when_terminated())` を使います。

ルートガーディアン `/` 自身が失敗すると（`/` に `Kill` を送った場合など）、すべてのアクターが止まりますが、Pekko と同じく `when_terminated` は完了しません。自分で渡したガーディアンや、ほかのアクターの失敗では、こうなりません。

`main` が戻るときにシステムを終わらせるには、`main` に `ActorSystem` を所有させます。値を破棄すると、システムを停止し、終わるまで待ちます。Tokio では、破棄しても終わりを待ちません。`main` が戻る前に `terminate()` の完了を待ってください。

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
