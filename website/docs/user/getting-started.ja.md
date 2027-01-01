# はじめに

[English](getting-started.md) | 日本語

このチュートリアルでは、`fraktor-rs` で最小の型付きアクターアプリケーションを作成して実行する手順と、リポジトリ付属のサンプルを動かす手順を説明します。

## 前提条件

- Rust 1.95 以降の stable ツールチェイン（ワークスペースで `rust-version = "1.95"` を指定）
- Git

## 依存関係を追加する

新しいバイナリクレートを作成し、`fraktor-actor-typed` と `fraktor-actor-typed-kernel` を追加します。下の依存関係は、どちらも `main` に追従する Git から取得します。リリース済みのバージョンは、crates.io の [`fraktor-actor-typed`](https://crates.io/crates/fraktor-actor-typed)（[docs.rs](https://docs.rs/fraktor-actor-typed/latest/fraktor_actor_typed/)）と [`fraktor-actor-typed-kernel`](https://crates.io/crates/fraktor-actor-typed-kernel)（[docs.rs](https://docs.rs/fraktor-actor-typed-kernel/latest/fraktor_actor_typed_kernel/)）にあります。

```sh
cargo new fraktor-hello
cd fraktor-hello
```

`Cargo.toml` の空の `[dependencies]` セクションを次の内容に置き換えます。

```toml
[dependencies]
fraktor-actor-typed = { git = "https://github.com/fraktor-io/fraktor-rs" }
fraktor-actor-typed-kernel = { git = "https://github.com/fraktor-io/fraktor-rs" }
```

`fraktor-actor-typed` は既定で `std` フィーチャを有効にします。これにより `fraktor-actor` がリンクされ、`StdRuntimeSetup` が既定ランタイムとして登録され、標準ライブラリの実行ホストが組み込まれます。

## 型付きアクターを書く

`src/main.rs` を次のコードに置き換えます。型付きの返信先 `ActorRef<Greeted>` に応答する `greeter` アクターを定義し、`Behaviors::setup` 内で `greeter` と `bot` を起動します。ガーディアンは `bot` を監視して応答確認後に自身を停止し、`ActorSystem::create` でシステムを起動します。

```rust
use std::{error::Error, time::Duration};

use fraktor_actor_typed as _;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors, Signal},
};

struct Greet {
  whom: String,
  reply_to: ActorRef<Greeted>,
}

struct Greeted {
  whom: String,
}

fn greeter() -> Behavior<Greet> {
  Behaviors::receive_message(|msg: Greet| {
    println!("Hello, {}!", msg.whom);
    msg.reply_to.tell(Greeted { whom: msg.whom });
    Behaviors::same()
  })
}

fn main() -> Result<(), Box<dyn Error>> {
  let guardian = Behaviors::setup(|ctx| {
    let greeter = ctx.spawn(greeter(), "greeter");
    let bot = ctx.spawn(
      Behaviors::receive_message(|msg: Greeted| {
        println!("Greeting confirmed for {}.", msg.whom);
        Behaviors::stopped()
      }),
      "bot",
    );
    ctx.watch(&bot);

    Behaviors::receive_with_signal(
      move |_ctx, whom: String| {
        greeter.tell(Greet { whom, reply_to: bot.clone() });
        Behaviors::same()
      },
      |_ctx, signal| match signal {
        Signal::Terminated(_) => Behaviors::stopped(),
        _ => Behaviors::unhandled(),
      },
    )
  });

  let system = ActorSystem::create(guardian, "hello")?;
  system.tell(String::from("fraktor"));
  system.when_terminated().try_await_result(Duration::from_secs(5))?;
  Ok(())
}
```

## プログラムを実行する

Cargo でビルドして実行します。

```sh
cargo run
```

アプリケーションは標準出力に次の 2 行を出力します。

```text
Hello, fraktor!
Greeting confirmed for fraktor.
```

その後、ガーディアンが停止して終了処理が始まると、時刻付きの `CoordinatedShutdown` の INFO ログが標準出力に 1 行表示されることがあります。

`main` の各処理の役割は次のとおりです。

1. `use fraktor_actor_typed as _;` が `fraktor-actor-typed` バンドルをリンクし、既定の `std` ランタイムと実行ホストをバイナリに含めます。
2. `ActorSystem::create(guardian, "hello")?` が既定の `std` スレッドプール上で型付きアクターシステムを起動します。手動で駆動する必要はありません。
3. `system.tell` がガーディアンへ `String` メッセージを送り、ガーディアンが `greeter` へ `Greet` を転送します。
4. `bot` が `Greeted` を受け取って `Behaviors::stopped()` を返すと、ガーディアンが `Signal::Terminated(_)` を受けて停止し、システムが終了します。
5. `system.when_terminated().try_await_result(...)` が終了処理の完了を待ってから `main` を抜けます。

`TokioRuntimeSetup` や `ManualRuntimeSetup` など別のランタイムを選ぶ場合は、`ActorSystem::create_with_setup` に渡します。各ランタイムの setup は[ガイド](guides.ja.md)を参照してください。

## クラシックアクターのクイックスタート

クラシックアクター API を直接使う場合は、`fraktor-actor` と `fraktor-actor-kernel` を依存関係に追加し、各型を定義元のクレートパスからインポートします。

```toml
[dependencies]
fraktor-actor = { git = "https://github.com/fraktor-io/fraktor-rs" }
fraktor-actor-kernel = { git = "https://github.com/fraktor-io/fraktor-rs" }
```

```rust
use std::{error::Error, time::Duration};

use fraktor_actor as _;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};

struct Greeter;

impl Actor for Greeter {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(name) = message.downcast_ref::<String>() {
      println!("Hello, {name}!");
      ctx.sender().tell(format!("greeted:{name}"), ctx.self_ref());
    }
    Ok(())
  }
}

fn main() -> Result<(), Box<dyn Error>> {
  let mut system = ActorSystem::create("hello-classic")?;
  let greeter = system.actor_of(Props::new(|| Greeter));
  let reply = greeter
    .ask(String::from("fraktor"))
    .try_await_result(Duration::from_secs(5))?;
  if let Some(text) = reply.downcast_ref::<String>() {
    println!("{text}");
  }
  system.terminate().try_await_result(Duration::from_secs(5))?;
  Ok(())
}
```

同じクラシックアクターを別のランタイムで動かすには、`ActorSystem::create_with_setup("hello-classic", setup)` に `TokioRuntimeSetup` や `ManualRuntimeSetup` などを渡します。

## リポジトリ付属のサンプルを実行する

`fraktor-rs` リポジトリをクローンすれば、`fraktor-examples` クレートの実行可能サンプルをそのまま動かせます。

```sh
git clone https://github.com/fraktor-io/fraktor-rs.git
cd fraktor-rs
```

型付き Hello World サンプルを実行します。

```sh
cargo run -p fraktor-examples --example typed_intro_hello_world
```

期待される出力は次のとおりです。

```text
Hello World!
Greeting 1 for World
Hello World!
Greeting 2 for World
Hello World!
Greeting 3 for World
Hello Pekko!
Greeting 1 for Pekko
Hello Pekko!
Greeting 2 for Pekko
Hello Pekko!
Greeting 3 for Pekko
```

リアクティブストリームのクイックスタートを実行します。

```sh
cargo run -p fraktor-examples --example stream_quickstart_sample
```

期待される出力は次のとおりです。

```text
single: items=[42] completed=true error=None
flow(scale-x10) after request(2): items=[10, 20] completed=false error=None
flow(scale-x10) after request(2): items=[10, 20, 30, 40] completed=true error=None
failing: items=[7, 8] completed=false error=Some("upstream boom")
materializer: is_shutdown=true retained=0
```

## 次のステップ

- [コンセプト](concepts.ja.md)で、型付きアクター、スーパービジョン、Port & Adaptor 境界、リアクティブストリームの設計を確認する。
- [ガイド](guides.ja.md)で、`std` / `tokio` アダプターの使い分け、スーパービジョン、タイマー、スタッシュ、テストの実装手順を確認する。
- [サンプル](examples.ja.md)で、`fraktor-examples` の全サンプル一覧を見る。
- [API リファレンス](api-reference.ja.md)で、ワークスペースクレート構成と rustdoc の生成手順を確認する。
