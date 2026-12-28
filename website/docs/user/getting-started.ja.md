# はじめに

[English](getting-started.md) | 日本語

このチュートリアルでは、`fraktor-rs` で最小の型付きアクターアプリケーションを作成して実行する手順と、リポジトリ付属のサンプルを動かす手順を説明します。

## 前提条件

- Rust 1.95 以降の stable ツールチェイン（ワークスペースで `rust-version = "1.95"` を指定）
- Git

## 依存関係を追加する

`fraktor-rs` の各クレートはまだ crates.io に公開されていません（`publish = false`）。新しいバイナリクレートを作成し、`fraktor-actor` と `fraktor-actor-typed-kernel` を Git 依存として追加します。

```sh
cargo new fraktor-hello
cd fraktor-hello
```

`Cargo.toml` の空の `[dependencies]` セクションを次の内容に置き換えます。

```toml
[dependencies]
fraktor-actor = { git = "https://github.com/fraktor-io/fraktor-rs" }
fraktor-actor-typed-kernel = { git = "https://github.com/fraktor-io/fraktor-rs" }
```

`fraktor-actor` は既定で `std` フィーチャを有効にします。これにより `fraktor-actor-adaptor-std` がリンクされ、標準ライブラリ向けの実行ホストと `ChannelBoundary` が利用可能になります。

## 型付きアクターを書く

`src/main.rs` を次のコードに置き換えます。型付きの返信先 `ActorRef<Greeted>` に応答する `greeter` アクターを定義し、`Behaviors::setup` 内で `greeter` と `bot` を起動したうえで、`ActorSystem::tell` でメッセージを送り、システムを終了します。

```rust
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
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

fn main() {
  let guardian = Behaviors::setup(|ctx| {
    let greeter = ctx.spawn(greeter(), "greeter");
    let bot = ctx.spawn(
      Behaviors::receive_message(|msg: Greeted| {
        println!("Greeting confirmed for {}.", msg.whom);
        Behaviors::stopped()
      }),
      "bot",
    );

    Behaviors::receive_message(move |whom: String| {
      greeter.tell(Greet { whom, reply_to: bot.clone() });
      Behaviors::same()
    })
  });

  let mut system = ActorSystem::new(guardian, "hello", Arc::new(ChannelBoundary::new()));
  system.tell(String::from("fraktor"));
  system.run_until_idle();
  let _ = system.terminate();
  system.run_until_idle();
}
```

## プログラムを実行する

Cargo でビルドして実行します。

```sh
cargo run
```

アプリケーション自身が標準出力に書き込むのは次の2行です。

```text
Hello, fraktor!
Greeting confirmed for fraktor.
```

その後、時刻付きの `CoordinatedShutdown` の INFO ログが標準出力に1行表示されることがあります。`system.terminate()` が終了処理を開始すると、ランタイムが終了理由 `ActorSystemTerminateReason` を記録するためです。

`main` 内の各呼び出しの役割は次のとおりです。

1. `ActorSystem::new` が、`ChannelBoundary` 上で `guardian` を動かす型付きアクターシステムを起動します。
2. `system.tell` が、`String` メッセージをガーディアンへ送信します。
3. `system.run_until_idle` が、呼び出しスレッド上で保留中の配信をメールボックスが空になるまで進めます。
4. `system.terminate` が終了を開始し、2 回目の `system.run_until_idle` で終了シグナルを処理しきります。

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
