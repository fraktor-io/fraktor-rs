# fraktor-rs

Rust 向けの型付き（Typed ファースト）アクターおよびストリームランタイムです。`no_std` 対応のカーネルと Port & Adaptor 構成を備え、Quint・モデルベーステスト（MBT）・Lean 4 による形式検証を組み合わせて開発しています。

[English](README.md) | 日本語

[![CI](https://github.com/fraktor-io/fraktor-rs/actions/workflows/main-pr-ci.yml/badge.svg?event=merge_group)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/main-pr-ci.yml?query=event%3Amerge_group)
[![CodeQL](https://github.com/fraktor-io/fraktor-rs/actions/workflows/codeql.yml/badge.svg?branch=main&event=push)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/codeql.yml?query=branch%3Amain+event%3Apush)
[![Trivy](https://img.shields.io/github/actions/workflow/status/fraktor-io/fraktor-rs/security.yml?branch=main&event=push&label=Trivy)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/security.yml?query=branch%3Amain+event%3Apush)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE-APACHE)
[![Rust: stable](https://img.shields.io/badge/rust-stable-orange.svg)](rust-toolchain.toml)
[![no_std](https://img.shields.io/badge/no__std-kernel-lightgrey.svg)](https://doc.rust-lang.org/reference/names/preludes.html#the-no_std-attribute)
[![Renovate](https://img.shields.io/badge/renovate-enabled-brightgreen.svg)](https://renovatebot.com)
[![Dependabot Alerts](https://img.shields.io/badge/dependabot-alerts-025e8c.svg)](https://github.com/fraktor-io/fraktor-rs/security/dependabot)
[![Lines of code](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/fraktor-io/fraktor-rs/badges/loc.json)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/line-count.yml)
[![Rust lines of code](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/fraktor-io/fraktor-rs/badges/loc-rust.json)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/line-count.yml)
[![CodSpeed](https://img.shields.io/endpoint?url=https://codspeed.io/badge.json)](https://app.codspeed.io/fraktor-io/fraktor-rs?utm_source=badge)

> **開発中です。** crate はまだ crates.io に公開していません（すべての crate が `publish = false` です）。アクターのカーネルと型付き crate は `std` なしでビルドでき、CI で `thumbv7em-none-eabihf` 向けのビルドを確認しています（ストリームカーネルも `no_std` で構成しています）。振る舞いは [Apache Pekko](https://pekko.apache.org/) v2.0.0 に準拠しており、残っている差分は [docs/pekko-differences/](docs/pekko-differences/README.md) で管理しています。

## 主な特徴

- **Typed ファーストのアクターモデル。** `fraktor-actor-typed` は `Behavior<T>`・`Behaviors`・`ActorRef<T>` を提供し、メッセージのプロトコルをコンパイル時に検査します。監督・タイマー・stash も同じ `no_std` の型付き層に収めています。
- **ストリームランタイム。** `fraktor-stream-kernel` は `no_std` で動くリアクティブストリームの実行カーネルを提供します。純粋なドメインロジックは `fraktor-stream-kernel-domain` に分離し、テスト用のプローブは `fraktor-stream-testkit` に用意しています。
- **`no_std` カーネルと Port & Adaptor 構成。** アクターとストリームのカーネルは標準ライブラリや非同期ランタイムを直接呼び出しません。外部環境とのやり取りは `fraktor-actor-port` の trait だけを通し、`fraktor-actor-adaptor-std` と `fraktor-actor-adaptor-tokio` が実行環境ごとの実装を提供します。最終的なバイナリは実行ホストを 1 つリンクします。
- **形式検証。** 状態遷移や並行プロトコルは Quint（`.qnt`）で仕様化し、Rust 実装に対して 1 対 1 のモデルベーステスト（MBT）で再生しています。`fraktor-actor-kernel-domain`・`fraktor-actor-typed-domain`・`fraktor-stream-kernel-domain` の純粋な判定ロジックは、Aeneas を通じて Lean 4 で証明しています。
- **Apache Pekko v2.0.0 互換。** ランタイムの意味論は Apache Pekko v2.0.0（Akka 由来）に合わせています。既知の差分は [docs/pekko-differences/](docs/pekko-differences/README.md) に記録し、テストクラス単位の互換状況は [ledger/nodes.yaml](ledger/nodes.yaml) の台帳で追跡しています。

## クイックスタート

### 必要な環境

- Rust の stable ツールチェーン（[rust-toolchain.toml](rust-toolchain.toml) で `stable` を指定）
- Git

### 導入

crate は crates.io に公開していないため、`Cargo.toml` に Git 依存として追加します。

```toml
[dependencies]
fraktor-actor = { git = "https://github.com/fraktor-io/fraktor-rs" }
fraktor-actor-typed = { git = "https://github.com/fraktor-io/fraktor-rs" }
```

### 実行

`cargo new` でバイナリ crate を作り、上の依存を `Cargo.toml` に追加して、`src/main.rs` を下の「使い方」のコードに置き換えて実行します。

```sh
cargo run
```

実行すると次の出力が表示されます。

```text
Hello, fraktor!
Greeting confirmed for fraktor.
```

## 使い方

型付きアクターは受け取るメッセージ型を `Behavior<T>` で宣言し、`ActorRef<T>` を通してメッセージを受け取ります。次の例では、型付きの返送先 `ActorRef<Greeted>` に応答する `greeter` アクターを定義します。`Behaviors::setup` の中で `greeter` と `bot` を起動し、`ActorSystem::tell` でメッセージを送ってからシステムを終了します。

```rust
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed::{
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

`ActorSystem::new` は `ChannelBoundary` 上で guardian の振る舞いを持つアクターシステムを起動します。`system.tell` で guardian にメッセージを送り、`system.run_until_idle` で呼び出しスレッド上の未処理メッセージを処理しきってから、`system.terminate` で終了します。

## crate の構成

| crate | 役割 | `std` |
|:---|:---|:---|
| `fraktor-actor-port` | カーネルが外部環境に触れるための trait 群（実行ホスト、時計、タスク起動など）。 | `no_std` |
| `fraktor-actor-kernel-domain` | アクターカーネルから切り出した純粋なドメインモデルと判定ロジック（Lean 4 / Aeneas の証明対象）。 | `no_std` |
| `fraktor-actor-kernel` | `fraktor-actor-port` の trait だけを参照して実装したアクターカーネル本体。 | `no_std` |
| `fraktor-actor-typed` | `fraktor-actor-kernel` と `fraktor-actor-port` の上に載る型付きアクター層（`Behavior`・`Behaviors`・`ActorContext`・`ActorSystem`・監督・タイマー・stash）。 | `no_std` |
| `fraktor-actor-typed-domain` | 型付きアクター層から切り出した純粋な判定ロジック。Aeneas を通じて Lean 4 で証明します。 | `no_std` |
| `fraktor-actor-adaptor-std` | 標準ライブラリ上で port を実装するアダプター。 | `std` |
| `fraktor-actor-adaptor-tokio` | Tokio 上で port を実装するアダプター。 | Tokio |
| `fraktor-actor` | `std` 環境でシステムを組み立てるバンドル。`adaptor` モジュールを持ち、`std` と `tokio` の feature を提供する。 | 任意 |
| `fraktor-stream-kernel-domain` | ストリームカーネルから切り出した純粋な値オブジェクトと判定ロジック（Lean 4 / Aeneas の証明対象）。 | `no_std` |
| `fraktor-stream-kernel` | `no_std` + `alloc` で動くリアクティブストリームの実行カーネル。 | `no_std` |
| `fraktor-stream-testkit` | ストリームのテスト用プローブ（`TestSubscriber`・`TestPublisher`・`TestSink`）。 | `std` |
| `fraktor-testkit-typed` | 型付きアクターを試験する `BehaviorTestKit`・`ActorTestKit`・`TestProbe`・`LoggingTestKit`。 | `std` |
| `fraktor-testkit` | classic カーネル上に書いたコードを試験するテスト用アクターとプローブ。 | `std` |

**Port & Adaptor の仕組み。** カーネルは標準ライブラリや非同期ランタイムを直接呼び出しません。外部環境とのやり取りは `fraktor-actor-port` の trait だけを通し、`fraktor-actor-adaptor-std` か `fraktor-actor-adaptor-tokio` が環境ごとの実装を渡します。最終的なバイナリがリンクする実行ホストは 1 つです。カーネルは port にしか依存しないため、同じコードを標準ライブラリのある環境でも `thumbv7em-none-eabihf` のような組み込みターゲットでもビルドできます。実行ホストはアクターシステムの UID 生成に使う乱数源（`ExecutionHost::random_u64`）も担うため、`std` なしの環境ではプラットフォームの乱数源を読むアダプターが必要です。このアダプターは未整備のため、現状 `std` なしで組んだバンドルはシステム生成時に panic する仮のホストをリンクします。

バンドルの `fraktor-actor` は既定で `std` の feature を有効にしており、`tokio` も選べます。利用者向けの再エクスポートは最初のリリース前に整備する予定のため、現時点では上の例のように定義元の crate パスから import します。

### アクターカーネル分割後の移行手順

- ログや `Message::payload_type_name()` で型名を照合している場合は、カーネルと ask 関連の型名の接頭辞を `fraktor_actor_kernel::kernel::` に変更してください。カーネルの型は `fraktor_actor_kernel` からインポートします。たとえば `AskFuture` は `use fraktor_actor_kernel::kernel::pattern::AskFuture;` と書きます。
- `fraktor-actor` は実行ホストを自動で登録します。[独自の実行ホストを使う](website/docs/common/architecture.ja.md)場合、`fraktor-actor-kernel/blocking-api` が有効なら、`DeadlineTimer` を実装し、`define_execution_host!(Host, deadlines)` で一度だけ登録してください。無効なら従来の `define_execution_host!(Host)` を使えます。

## ドキュメント

- 各バージョンの変更点は [GitHub Releases](https://github.com/fraktor-io/fraktor-rs/releases) で自動生成されるリリースノートにまとめます。
- 開発ガイド（移植・試験・Quint/MBT・Lean 4/Aeneas・GitHub 運用）: [docs/guides/README.md](docs/guides/README.md)
- 実行可能なサンプル集: [examples/README.ja.md](examples/README.ja.md)（[English](examples/README.md)）
- 設計判断: [docs/decisions/](docs/decisions/)
- Pekko v2.0.0 との差分一覧: [docs/pekko-differences/](docs/pekko-differences/README.md)
- actor-typed の計画: [docs/design/actor-typed-plan.md](docs/design/actor-typed-plan.md)
- stream の計画: [docs/design/stream-port-plan.md](docs/design/stream-port-plan.md)
- 進捗台帳: [ledger/README.md](ledger/README.md)
- ビルドと検査の規約: [AGENTS.ja.md](AGENTS.ja.md)（[English](AGENTS.md)）

## 困ったときは

- Issue: https://github.com/fraktor-io/fraktor-rs/issues
- Pekko と異なる振る舞いを見つけたときは、先に [docs/pekko-differences/](docs/pekko-differences/README.md) を確認してください。すでに一覧に載っていれば、追跡している issue がそこに書かれています。

## 参加する

[AGENTS.ja.md](AGENTS.ja.md)（[English](AGENTS.md)）に変更が従う規約をまとめています。規約ごとに、それを確かめるローカルのコマンドを表で対応づけています。Pekko v2.0.0 の意味論を基準とし、各ケースは実装の前にテストを書きます。

## 謝辞

このプロジェクトは、[Apache Pekko](https://pekko.apache.org/) と、その元になった Akka の設計と意味論の上に成り立っています。Apache Pekko のコミュニティと貢献者の皆さんに感謝します。

Pekko は [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0) のもとで利用し、ライセンスが求める表示をそのまま残しています。Pekko 自身が依存するプロジェクトの表示も含めた全文は [NOTICE](NOTICE) にあります。

fraktor-rs は独立したプロジェクトです。Apache Software Foundation のプロジェクトではなく、Apache Pekko のコミュニティから承認を受けたものでもありません。Apache Pekko の名前とロゴはその所有者のものであり、このプロジェクトの名前としては使いません。

## ライセンス

Apache-2.0 です。詳細は [LICENSE-APACHE](LICENSE-APACHE) を参照してください。各ソースファイルのライセンスはファイル先頭の `SPDX-License-Identifier` ヘッダーで確認できます。Apache Pekko（および Akka）に由来するファイルに必要な表示は [NOTICE](NOTICE) にあります。
