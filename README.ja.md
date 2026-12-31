<p align="center">
  <img src="docs/assets/logo.png" alt="fraktor-rs logo" width="180" />
</p>

# fraktor-rs

Rust 向けの型付き（Typed ファースト）アクター・リアクティブストリーム・リモート通信・永続化・設定（HOCON）・コーディネーション・エッジ、およびクラスタ機能（企画・ドメイン層整備中）を備えたランタイムです。`no_std` 対応のカーネルと Port & Adaptor 構成を軸に、Quint・モデルベーステスト（MBT）・Lean 4 による形式検証を組み合わせて開発しています。

[English](README.md) | 日本語 · [ドキュメントサイト](https://docs.fraktor.io/ja/)

**プロジェクトの状況**　Main Smoke は `main` への push ごとに実行します。PR の検査結果は [Main PR CI](https://github.com/fraktor-io/fraktor-rs/actions/workflows/main-pr-ci.yml?query=event%3Apull_request) で確認できます。

| カテゴリ | バッジ |
| --- | --- |
| **CI** | [![Main Smoke](https://github.com/fraktor-io/fraktor-rs/actions/workflows/main-smoke.yml/badge.svg?branch=main&event=push)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/main-smoke.yml?query=branch%3Amain+event%3Apush) |
| **Rust / ツールチェーン** | [![MSRV: 1.95](https://img.shields.io/badge/MSRV-1.95-orange.svg)](Cargo.toml) [![no_std](https://img.shields.io/badge/no__std-kernel-lightgrey.svg)](https://doc.rust-lang.org/reference/names/preludes.html#the-no_std-attribute) |
| **レビュー** | [![CodeRabbit Pull Request Reviews](https://img.shields.io/coderabbit/prs/github/fraktor-io/fraktor-rs?utm_source=oss&utm_medium=github&utm_campaign=fraktor-io%2Ffraktor-rs&labelColor=171717&color=FF570A&link=https%3A%2F%2Fcoderabbit.ai&label=CodeRabbit+Reviews)](https://coderabbit.ai) [![Sourcery](https://img.shields.io/badge/Sourcery-enabled-brightgreen)](https://sourcery.ai) |
| **品質・メトリクス** | [![SonarQube Cloud Quality Gate](https://sonarcloud.io/api/project_badges/measure?project=fraktor-io_fraktor-rs&metric=alert_status)](https://sonarcloud.io/dashboard?id=fraktor-io_fraktor-rs) [![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/fraktor-io/fraktor-rs/badges/coverage.json)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/linux-coverage.yml) [![Lines of code](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/fraktor-io/fraktor-rs/badges/loc.json)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/line-count.yml) [![Rust lines of code](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/fraktor-io/fraktor-rs/badges/loc-rust.json)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/line-count.yml) |
| **セキュリティ・依存関係** | [![Renovate](https://img.shields.io/badge/renovate-enabled-brightgreen.svg)](https://renovatebot.com) [![Dependabot Alerts](https://img.shields.io/badge/dependabot-alerts-025e8c.svg)](https://github.com/fraktor-io/fraktor-rs/security/dependabot) |
| **ライセンス** | [![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE-APACHE) |

すべてのワークフローの実行結果は [GitHub Actions](https://github.com/fraktor-io/fraktor-rs/actions) で確認できます。`main` での主要な定期実行と検証のワークフロー（CI、Main Smoke、Quint Verify、Docs deploy）が失敗すると、GitHub Issue に自動で記録します。

> **開発中です。** crate はまだ crates.io に公開していません（すべての crate が `publish = false` です）。`*-domain`・`*-port`・`*-kernel` の各 crate は `std` なしでビルドでき、アクター層は CI で `thumbv7em-none-eabihf` 向けのビルドを確認しています。Cluster・Cluster Sharding・Distributed Data は純粋な `no_std` ドメイン層を整備中で、ランタイム層は企画段階です。各 crate の最新状況は [Crate status matrix](https://docs.fraktor.io/ja/common/crate-status-matrix/) を参照してください。

## 主な特徴

- **Typed ファーストと classic のアクターモデル。** `crates/actor` と `crates/actor-typed` は `no_std` のアクターカーネル上でコンパイル時型安全なメッセージプロトコル（`Behavior<T>`・`Behaviors`・`ActorRef<T>`）、監督・タイマー・stash を提供し、`std`・Tokio・WebAssembly・Embassy 向けアダプターを備えています。
- **リアクティブストリーム。** `crates/stream` と `crates/stream-typed` は `no_std` のストリーム実行カーネル、型付きマテリアライズ、`std`/Tokio I/O アダプター、deflate/gzip・zstd コーデック、決定論的テストプローブを提供します。
- **Sans-IO リモート通信とエッジ接続。** `crates/remote` は Artery リモート通信を sans-IO カーネル＋`std`/Tokio アダプターで実装し、`crates/remote-testkit` で決定論的テストポートを提供します。`crates/edge` は `no_std` のエッジクライアントブリッジと Tokio TCP/TLS/WebSocket ゲートウェイプロキシを提供します。
- **永続化とイベントソーシング。** `crates/persistence`・`crates/persistence-typed`・`crates/persistence-query`・`crates/persistence-testkit`・`crates/persistence-tck` は `no_std` の sans-IO プラグイン SPI、classic・型付きイベントソーシング、需要駆動の永続化クエリ、インメモリテストプラグイン、再利用可能なプラグイン適合テスト（TCK）を提供します。
- **設定（HOCON）とコーディネーション。** HOCON と JSON の設定は、別のリポジトリで開発している `no_std` の [`fraktor-config-*`](https://github.com/fraktor-io/config-rs) クレートで読みます。`crates/coordination` は名前付き資源の所有者を最大 1 つに保つリース機構を提供します。
- **クラスタ機能（ドメイン層整備中・ランタイム企画中）。** `crates/cluster`・`crates/cluster-sharding`・`crates/distributed-data` には純粋な `no_std` のメンバーシップ・シャーディング・CRDT ドメインモデルを配置し、ランタイム・通信層を後続で整備します。
- **形式検証と静的アーキテクチャ検査。** プロトコルを Quint（`.qnt`）で仕様化して 1 対 1 のモデルベーステスト（MBT）で Rust 実経路を再生し、全 12 個の `*-domain` crate の純粋な判定ロジックを Aeneas 経由で Lean 4 により証明しています。`tools/syn-check` が抑制コメントなしで構造ルールを強制し、[fuzz/](fuzz/README.ja.md) の日次 `cargo-fuzz` ターゲットが外部入力のパーサーとコーデックを検証します。

## クイックスタート

### 必要な環境

- Rust ツールチェーン `1.100.1`（[rust-toolchain.toml](rust-toolchain.toml) で固定）と最小対応バージョン `1.95`（[Cargo.toml](Cargo.toml) の `rust-version`）
- Git

### 導入

crate は crates.io に公開していないため、`Cargo.toml` に Git 依存として追加します。

```toml
[dependencies]
fraktor-actor-typed = { git = "https://github.com/fraktor-io/fraktor-rs" }
fraktor-actor-typed-kernel = { git = "https://github.com/fraktor-io/fraktor-rs" }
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

ガーディアンが停止して終了処理が始まると、ランタイムが時刻付きの `CoordinatedShutdown` の INFO ログも 1 行出力することがあります。

## 使い方

型付きアクターは受け取るメッセージ型を `Behavior<T>` で宣言し、`ActorRef<T>` を通してメッセージを受け取ります。次の例では、型付きの返送先 `ActorRef<Greeted>` に応答する `greeter` アクターを定義します。`Behaviors::setup` の中で `greeter` と `bot` を起動し、`bot` を監視して応答確認後にガーディアンを停止させ、`ActorSystem::create` でシステムを起動します。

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

fn guardian() -> Behavior<String> {
  Behaviors::setup(|ctx| {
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
  })
}

fn main() -> Result<(), Box<dyn Error>> {
  let system = ActorSystem::create(guardian(), "hello")?;
  system.tell(String::from("fraktor"));
  system.when_terminated().try_await_result(Duration::from_secs(5))?;
  Ok(())
}
```

`use fraktor_actor_typed as _;` が既定の `std` ランタイムと実行ホストをリンクし、`ActorSystem::create` が手動駆動不要のバックグラウンドスレッドプール上でシステムを起動します。`system.tell` でガーディアンにメッセージを送り、`system.when_terminated().try_await_result(...)` で終了の完了を待ちます。

### 同じガーディアンを Tokio で動かす

`Cargo.toml` に `fraktor-actor = { git = "https://github.com/fraktor-io/fraktor-rs", features = ["tokio"] }` と `tokio = { version = "1", features = ["macros", "rt-multi-thread"] }` を追加し、`TokioRuntimeSetup::try_current()?` を `ActorSystem::create_with_setup` に渡します。

```rust
use std::error::Error;

use fraktor_actor::adaptor::TokioRuntimeSetup;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
  let system = ActorSystem::create_with_setup(guardian(), "hello", TokioRuntimeSetup::try_current()?)?;
  system.tell(String::from("fraktor"));
  system.when_terminated().await;
  Ok(())
}
```

同じガーディアンを他のランタイム（`ManualRuntimeSetup`、`EmbassyRuntimeSetup`、`WasmRuntimeSetup`、`BoundaryRuntimeSetup`）で動かす手順は[ガイド](website/docs/user/guides.ja.md)を参照してください。

## クレートグループ構成

ライブラリ crate は `crates/<group>/<role>`（例: `crates/actor-typed/kernel` が `fraktor-actor-typed-kernel`）に配置し、実行可能なサンプル集 `examples` を併設しています。各グループ配下の crate 一覧は下のグループ README を参照してください。全体の概要・アーキテクチャ・自動生成される最新の状況一覧は `docs.fraktor.io` の [概要](https://docs.fraktor.io/ja/common/overview/)・[アーキテクチャ](https://docs.fraktor.io/ja/common/architecture/)・[Crate status matrix](https://docs.fraktor.io/ja/common/crate-status-matrix/) にまとめています。

| グループ | 役割 | 配置済みロール |
| :--- | :--- | :--- |
| [actor](crates/actor/README.md) | classic `no_std` アクターカーネル・ポート・ドメイン・各種アダプター（`std` / Tokio / Wasm / Embassy）・バンドル | `domain`, `port`, `kernel`, `adaptor-*`, `bundle` |
| [actor-typed](crates/actor-typed/README.md) | 型付きアクター層（`Behavior<T>`・`ActorRef<T>`）とバンドル | `domain`, `kernel`, `bundle` |
| [actor-testkit](crates/actor-testkit/README.md) | classic アクター向けテストプローブとテスト用アクター | `bundle` |
| [actor-testkit-typed](crates/actor-testkit-typed/README.md) | `BehaviorTestKit`・`ActorTestKit` と型付きテストプローブ | `bundle` |
| [stream](crates/stream/README.md) | リアクティブストリームカーネル・ポート・ドメイン・I/O とコーデックアダプター（`std` / Tokio / deflate / zstd）・バンドル | `domain`, `port`, `kernel`, `adaptor-*`, `bundle` |
| [stream-typed](crates/stream-typed/README.md) | 型付きストリームのマテリアライズとアクター連携 | `kernel`, `bundle` |
| [stream-testkit](crates/stream-testkit/README.md) | ストリーム用テストプローブ（`TestSubscriber`・`TestPublisher`・`TestSink`） | `bundle` |
| [remote](crates/remote/README.md) | Sans-IO Artery リモート通信カーネル・ポート・ドメイン・`std`/Tokio アダプター・バンドル | `domain`, `port`, `kernel`, `adaptor-*`, `bundle` |
| [remote-testkit](crates/remote-testkit/README.md) | リモート通信試験用の決定論的フェイク時計・タイマー・トランスポートポート | `bundle` |
| [persistence](crates/persistence/README.md) | Sans-IO プラグイン SPI・classic イベントソーシングカーネル・ドメイン・`std`/Tokio アダプター・バンドル | `domain`, `port`, `kernel`, `adaptor-*`, `bundle` |
| [persistence-typed](crates/persistence-typed/README.md) | ムーブ専用の状態とイベントによる型付きイベントソーシング | `domain`, `kernel`, `bundle` |
| [persistence-query](crates/persistence-query/README.md) | 需要駆動の永続化クエリソース | `bundle` |
| [persistence-testkit](crates/persistence-testkit/README.md) | インメモリ永続化プラグインと障害注入フック | `bundle` |
| [persistence-tck](crates/persistence-tck/README.md) | サードパーティ永続化プラグイン向けの再利用可能な適合テスト（TCK） | `bundle` |
| [coordination](crates/coordination/README.md) | 名前付き資源の所有者を最大 1 つに保つリース機構 | `domain`, `bundle` |
| [edge](crates/edge/README.md) | `no_std` エッジクライアントブリッジと Tokio TCP/TLS/WebSocket ゲートウェイプロキシ | `domain`, `port`, `kernel`, `adaptor-tokio`, `bundle` |
| [cluster](crates/cluster/README.md) | クラスタメンバーシップの値オブジェクトと判定ロジック（ランタイム層は企画中） | `domain` |
| [cluster-sharding](crates/cluster-sharding/README.md) | クラスタシャーディングの割り当て・エンティティ状態ロジック（ランタイム層は企画中） | `domain` |
| [distributed-data](crates/distributed-data/README.md) | レプリケートデータ型（CRDT）とマージ判定ロジック（レプリケーター層は企画中） | `domain` |

**Port & Adaptor の仕組み。** 各カーネルは `std` や非同期ランタイムを直接呼び出さず、`*-port` の trait 越しに環境へアクセスし、`*-adaptor-*` が `std`・Tokio・Wasm・Embassy 向けの実装を渡します。最終的なバイナリは実行ホストを 1 つリンクします。依存方向や独自実行ホストの登録（`define_execution_host!(Host)`）は [アーキテクチャ](https://docs.fraktor.io/ja/common/architecture/) を参照してください。

## 検証と CI

- **Quint と 1 対 1 MBT。** 振る舞いのプロトコルを Quint（`.qnt`）で仕様化し、負の対照を含むモデルベース再生テストで Rust の実経路を検証しています。詳細は[テストと検証](docs/guides/testing-and-verification.ja.md)を参照してください。
- **Lean 4 と Aeneas。** 全 12 個の `*-domain` crate の純粋な判定ロジックを、Charon と Aeneas を通じて Lean 4 で検証しています（`tools/lean/targets/`）。詳細は[Lean 4 と Aeneas](docs/guides/lean-aeneas.ja.md)を参照してください。
- **静的構造チェッカー。** [tools/syn-check](tools/syn-check/README.md) は stable ツールチェーンで動作し、`type-per-file`・`module-wiring`・`port-adaptor-boundary`・`cfg-std-forbid`・`lock-callback`・`tell-self-sender`・`inline-qualified-path`・`package-cohesion`（`tools/syn-check/cohesion.lock`）を抑制コメントなしで強制します。
- **日次ファジング。** 独立した `cargo-fuzz` ワークスペース（[fuzz/](fuzz/README.ja.md)）が毎日実行され、外部入力のパーサー・フレーミング・コーデックを検証します。

## ドキュメント

- ドキュメントサイト: https://docs.fraktor.io/ja/（ソース: [website/docs/index.ja.md](website/docs/index.ja.md)）
- Crate status matrix: https://docs.fraktor.io/ja/common/crate-status-matrix/
- [リポジトリ内の規約と検証記録の案内](docs/README.ja.md)
- リリースノート: [リリース方針](docs/guides/releasing.ja.md)を参照してください。
- 開発ガイド（移植・コーディング規約・試験・Quint/MBT・Lean 4/Aeneas・GitHub 運用）: [docs/guides/README.ja.md](docs/guides/README.ja.md)
- セキュリティガイド: [website/docs/user/security.ja.md](website/docs/user/security.ja.md)
- 実行可能なサンプル集: [examples/README.ja.md](examples/README.ja.md)
- 振る舞いの差分一覧: [docs/pekko-differences/](docs/pekko-differences/README.ja.md)
- 構造チェッカー（`syn-check`）: [tools/syn-check/README.md](tools/syn-check/README.md)
- ファジング対象一覧: [fuzz/README.ja.md](fuzz/README.ja.md)
- サブシステム設計計画: [actor-typed](docs/design/actor-typed-plan.ja.md)、[stream](docs/design/stream-port-plan.ja.md)、[remote](docs/design/remote-port-plan.md)、[config](docs/design/config-hocon-architecture.ja.md)、[cluster](docs/design/cluster-port-plan.ja.md)
- 進捗台帳: [ledger/README.md](ledger/README.md)
- ビルドと検査の規約: [AGENTS.ja.md](AGENTS.ja.md)

## 困ったときは

- Issue: https://github.com/fraktor-io/fraktor-rs/issues
- 振る舞いの違いを見つけたときは、先に [docs/pekko-differences/](docs/pekko-differences/README.ja.md) を確認してください。すでに一覧に載っていれば、追跡している issue がそこに書かれています。

## 参加する

環境の準備、変更の確かめ方、pull request の出し方は[CONTRIBUTING.md](CONTRIBUTING.md)で説明しています。参加する人は全員、[行動規範](CODE_OF_CONDUCT.md)に従います。脆弱性は公開の issue に書かず、[SECURITY.md](SECURITY.md)に従って非公開で報告してください。アクセシビリティの対応範囲と既知の制限、問題の報告方法は[ACCESSIBILITY.md](ACCESSIBILITY.md)にあります。この 4 つの文書は英語です。

[AGENTS.ja.md](AGENTS.ja.md)に変更が従う規約をまとめています。規約ごとに、それを確かめるローカルのコマンドを表で対応づけています。

## 謝辞

このプロジェクトは、[Apache Pekko](https://pekko.apache.org/) と、その元になった Akka の設計と意味論の上に成り立っています。Apache Pekko のコミュニティと貢献者の皆さんに感謝します。

Pekko は [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0) のもとで利用し、ライセンスが求める表示をそのまま残しています。Pekko 自身が依存するプロジェクトの表示も含めた全文は [NOTICE](NOTICE) にあります。

fraktor-rs は独立したプロジェクトです。Apache Software Foundation のプロジェクトではなく、Apache Pekko のコミュニティから承認を受けたものでもありません。Apache Pekko の名前とロゴはその所有者のものであり、このプロジェクトの名前としては使いません。

## ライセンス

Apache-2.0 です。詳細は [LICENSE-APACHE](LICENSE-APACHE) を参照してください。各ソースファイルのライセンスはファイル先頭の `SPDX-License-Identifier` ヘッダーで確認できます。Apache Pekko（および Akka）に由来するファイルに必要な表示は [NOTICE](NOTICE) にあります。
