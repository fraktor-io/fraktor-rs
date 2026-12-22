# fraktor-rs

Rust 向けの型付き（Typed ファースト）アクター・ストリーム・リモート・永続化ランタイムです。`no_std` 対応のカーネルと Port & Adaptor 構成を備え、Quint・モデルベーステスト（MBT）・Lean 4 による形式検証を組み合わせて開発しています。

[English](README.md) | 日本語

**プロジェクトの状況**　Main Smoke は `main` への push ごとに実行します。PR の検査結果は [Main PR CI](https://github.com/fraktor-io/fraktor-rs/actions/workflows/main-pr-ci.yml?query=event%3Apull_request) で確認できます。

| カテゴリ | バッジ |
| --- | --- |
| **CI** | [![Main Smoke](https://github.com/fraktor-io/fraktor-rs/actions/workflows/main-smoke.yml/badge.svg?branch=main&event=push)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/main-smoke.yml?query=branch%3Amain+event%3Apush) |
| **Rust / ツールチェーン** | [![MSRV: 1.95](https://img.shields.io/badge/MSRV-1.95-orange.svg)](Cargo.toml) [![no_std](https://img.shields.io/badge/no__std-kernel-lightgrey.svg)](https://doc.rust-lang.org/reference/names/preludes.html#the-no_std-attribute) |
| **レビュー** | [![CodeRabbit Pull Request Reviews](https://img.shields.io/coderabbit/prs/github/fraktor-io/fraktor-rs?utm_source=oss&utm_medium=github&utm_campaign=fraktor-io%2Ffraktor-rs&labelColor=171717&color=FF570A&link=https%3A%2F%2Fcoderabbit.ai&label=CodeRabbit+Reviews)](https://coderabbit.ai) [![Sourcery](https://img.shields.io/badge/Sourcery-enabled-brightgreen)](https://sourcery.ai) |
| **品質・メトリクス** | [![SonarQube Cloud Quality Gate](https://sonarcloud.io/api/project_badges/measure?project=fraktor-io_fraktor-rs&metric=alert_status)](https://sonarcloud.io/dashboard?id=fraktor-io_fraktor-rs) [![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/fraktor-io/fraktor-rs/badges/coverage.json)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/linux-coverage.yml) [![Lines of code](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/fraktor-io/fraktor-rs/badges/loc.json)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/line-count.yml) [![Rust lines of code](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/fraktor-io/fraktor-rs/badges/loc-rust.json)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/line-count.yml) [![CodSpeed](https://img.shields.io/endpoint?url=https://codspeed.io/badge.json)](https://app.codspeed.io/fraktor-io/fraktor-rs?utm_source=badge) |
| **セキュリティ・依存関係** | [![Renovate](https://img.shields.io/badge/renovate-enabled-brightgreen.svg)](https://renovatebot.com) [![Dependabot Alerts](https://img.shields.io/badge/dependabot-alerts-025e8c.svg)](https://github.com/fraktor-io/fraktor-rs/security/dependabot) |
| **ライセンス** | [![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE-APACHE) |

**main の毎時起動と手動実行（混在）**　Heavy Dispatch による毎時実行と、手動実行（一部の検証だけを実行した場合も含む）の結果が混在します。Main Smoke が完了すると、Heavy Dispatch が次の毎時実行の要否を判定します。

| カテゴリ | バッジ |
| --- | --- |
| **CI** | [![CI](https://github.com/fraktor-io/fraktor-rs/actions/workflows/ci.yml/badge.svg?branch=main&event=workflow_dispatch)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/ci.yml?query=branch%3Amain+event%3Aworkflow_dispatch) [![Main Smoke 完了後の Heavy Dispatch](https://github.com/fraktor-io/fraktor-rs/actions/workflows/heavy-dispatch.yml/badge.svg?branch=main&event=workflow_run)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/heavy-dispatch.yml?query=branch%3Amain+event%3Aworkflow_run) |
| **形式検証** | [![Quint Verify](https://github.com/fraktor-io/fraktor-rs/actions/workflows/quint-verify.yml/badge.svg?branch=main&event=workflow_dispatch)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/quint-verify.yml?query=branch%3Amain+event%3Aworkflow_dispatch) [![Lean Verify](https://github.com/fraktor-io/fraktor-rs/actions/workflows/lean-verify.yml/badge.svg?branch=main&event=workflow_dispatch)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/lean-verify.yml?query=branch%3Amain+event%3Aworkflow_dispatch) |

**main の定期実行一覧**　各バッジを開くと、そのワークフローの定期実行だけをまとめて確認できます。

| カテゴリ | バッジ |
| --- | --- |
| **CI** | [![CI](https://github.com/fraktor-io/fraktor-rs/actions/workflows/ci.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/ci.yml?query=branch%3Amain+event%3Aschedule) [![Heavy Dispatch](https://github.com/fraktor-io/fraktor-rs/actions/workflows/heavy-dispatch.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/heavy-dispatch.yml?query=branch%3Amain+event%3Aschedule) [![Ignored tests](https://github.com/fraktor-io/fraktor-rs/actions/workflows/ignored-tests.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/ignored-tests.yml?query=branch%3Amain+event%3Aschedule) [![Fuzz](https://github.com/fraktor-io/fraktor-rs/actions/workflows/fuzz.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/fuzz.yml?query=branch%3Amain+event%3Aschedule) [![PR Readiness](https://github.com/fraktor-io/fraktor-rs/actions/workflows/pr-readiness.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/pr-readiness.yml?query=branch%3Amain+event%3Aschedule) [![Labeler](https://github.com/fraktor-io/fraktor-rs/actions/workflows/labeler.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/labeler.yml?query=branch%3Amain+event%3Aschedule) |
| **形式検証** | [![Quint Verify](https://github.com/fraktor-io/fraktor-rs/actions/workflows/quint-verify.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/quint-verify.yml?query=branch%3Amain+event%3Aschedule) [![Lean Verify](https://github.com/fraktor-io/fraktor-rs/actions/workflows/lean-verify.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/lean-verify.yml?query=branch%3Amain+event%3Aschedule) [![Requirements trace daily](https://github.com/fraktor-io/fraktor-rs/actions/workflows/requirements-trace-daily.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/requirements-trace-daily.yml?query=branch%3Amain+event%3Aschedule) [![Spec port gaps](https://github.com/fraktor-io/fraktor-rs/actions/workflows/spec-port-gaps.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/spec-port-gaps.yml?query=branch%3Amain+event%3Aschedule) |
| **品質・メトリクス** | [![SonarQube Cloud](https://github.com/fraktor-io/fraktor-rs/actions/workflows/sonarqube-cloud.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/sonarqube-cloud.yml?query=branch%3Amain+event%3Aschedule) [![Linux line coverage](https://github.com/fraktor-io/fraktor-rs/actions/workflows/linux-coverage.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/linux-coverage.yml?query=branch%3Amain+event%3Aschedule) [![Line count](https://github.com/fraktor-io/fraktor-rs/actions/workflows/line-count.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/line-count.yml?query=branch%3Amain+event%3Aschedule) [![CodSpeed](https://github.com/fraktor-io/fraktor-rs/actions/workflows/codspeed.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/codspeed.yml?query=branch%3Amain+event%3Aschedule) [![Actor Compare Benchmarks](https://github.com/fraktor-io/fraktor-rs/actions/workflows/bench-actor-compare.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/bench-actor-compare.yml?query=branch%3Amain+event%3Aschedule) |
| **セキュリティ・依存関係** | [![Trivy](https://img.shields.io/github/actions/workflow/status/fraktor-io/fraktor-rs/security.yml?branch=main&event=schedule&label=Trivy)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/security.yml?query=branch%3Amain+event%3Aschedule) [![CodeQL](https://github.com/fraktor-io/fraktor-rs/actions/workflows/codeql.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/codeql.yml?query=branch%3Amain+event%3Aschedule) [![Scorecard](https://github.com/fraktor-io/fraktor-rs/actions/workflows/scorecard.yml/badge.svg?branch=main&event=schedule)](https://github.com/fraktor-io/fraktor-rs/actions/workflows/scorecard.yml?query=branch%3Amain+event%3Aschedule) |

Trivy はドラフト以外の PR でも実行します（Trivy バッジには `main` での定期実行における Security ワークフロー全体の結果を表示します）。Heavy Dispatch の毎時定期実行は予備で、Scorecard は初回の週次定期実行が完了するまで `no status` と表示されます。

> **開発中です。** crate はまだ crates.io に公開していません（すべての crate が `publish = false` です）。アクター・ストリーム・リモート・永続化の各カーネルとドメイン crate は `std` なしでビルドでき、アクター層は CI で `thumbv7em-none-eabihf` 向けのビルドを確認しています。振る舞いは [Apache Pekko](https://pekko.apache.org/) v2.0.0 に準拠しており、残っている差分は [docs/pekko-differences/](docs/pekko-differences/README.ja.md) で管理しています。

## 主な特徴

- **Typed ファーストのアクターモデル。** `fraktor-actor-typed` は `Behavior<T>`・`Behaviors`・`ActorRef<T>` を提供し、メッセージのプロトコルをコンパイル時に検査します。監督・タイマー・stash も同じ `no_std` の型付き層に収めています。
- **リアクティブストリームランタイム。** `fraktor-stream-kernel` は `no_std` で動くリアクティブストリームの実行カーネルを提供します。型付きマテリアライズ用の `fraktor-stream-typed`、圧縮コーデック用の `fraktor-stream-adaptor-deflate` と `fraktor-stream-adaptor-zstd`、`std` 向けバンドルの `fraktor-stream`、テスト用プローブの `fraktor-stream-testkit` を備えています。
- **Sans-IO リモート通信と永続化基盤。** `fraktor-remote-kernel`・`fraktor-remote-port`・`fraktor-remote-adaptor-std` が Artery リモート通信を実装し、`fraktor-remote-testkit` が決定論的なテスト用ポートを提供します。`fraktor-persistence-port` と `fraktor-persistence-domain` は `no_std` の sans-IO プラグイン SPI と純粋な永続化ドメインロジックを定義します。
- **`no_std` カーネルと Port & Adaptor 構成。** 各カーネルは標準ライブラリや非同期ランタイムを直接呼び出しません。外部環境とのやり取りは `*-port` の trait だけを通し、`*-adaptor-std` と `fraktor-actor-adaptor-tokio` が実行環境ごとの実装を提供します。最終的なバイナリは実行ホストを 1 つリンクします。
- **形式検証と静的アーキテクチャ検査。** 状態遷移や並行プロトコルは Quint（`.qnt`）で仕様化し、Rust 実装に対して 1 対 1 のモデルベーステスト（MBT）で再生しています。`fraktor-actor-kernel-domain`・`fraktor-actor-typed-domain`・`fraktor-stream-kernel-domain`・`fraktor-remote-kernel-domain`・`fraktor-persistence-domain` の純粋な判定ロジックは、Aeneas を通じて Lean 4 で証明しています。さらに `tools/syn-check` が `package-cohesion` を含む構造ルールを抑制コメントなしで検査し、[fuzz/](fuzz/README.ja.md) の日次 `cargo-fuzz` ターゲットが外部入力のパーサーとコーデックを検証します。
- **Apache Pekko v2.0.0 互換。** ランタイムの意味論は Apache Pekko v2.0.0（Akka 由来）に合わせています。既知の差分は [docs/pekko-differences/](docs/pekko-differences/README.ja.md) に記録し、テストクラス単位の互換状況は [ledger/nodes.yaml](ledger/nodes.yaml) の台帳で追跡しています。

## クイックスタート

### 必要な環境

- Rust ツールチェーン `1.100.1`（[rust-toolchain.toml](rust-toolchain.toml) で固定）と最小対応バージョン `1.95`（[Cargo.toml](Cargo.toml) の `rust-version`）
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

### アクターを複数のスレッドで動かす

既定では、`run_until_idle` を呼んだスレッドがすべてのアクターを順に動かします。`std_threaded_setup()` を渡すと、既定のディスパッチャのアクターはスレッドプールで動きます。スレッドの数は Pekko v2.0.0 と同じ決め方です。

```rust
use std::{sync::Arc, time::Duration};

use fraktor_actor::adaptor::{std_threaded_setup, ChannelBoundary};
use fraktor_actor_typed::{actor_system::ActorSystem, behavior::Behaviors};

fn main() {
  let guardian = Behaviors::receive_message(|name: String| {
    println!("Hello, {name}!");
    Behaviors::stopped()
  });

  let system = ActorSystem::with_setup(guardian, "hello", Arc::new(ChannelBoundary::new()), std_threaded_setup());
  system.tell(String::from("fraktor"));
  system.when_terminated().await_result(Duration::from_secs(10)).expect("the system ends normally");
}
```

- **向いている使い方**：多くのアクターに同時に仕事がある場合です。決まった順番が要る試験や、アクターが交代で動くだけのプログラムでは、呼び出しスレッドのままにします。
- **終わりの待ち方**：システムを動かす呼び出しは要りません。`run_until_idle` はこれらのアクターを待たないので、`when_terminated()` で待ちます。この例では guardian が止まるとシステムも終わります。そうでない場合は、仕事が済んだところで `terminate()` を呼びます。システムを drop しても終了が始まります。
- **順番**：1 つのアクターが処理するメッセージは、これまでどおり一度に 1 件です。同じ送り手から同じ宛先へのメッセージの順番も変わりません。別々のアクターの間の順番は決まりません。
- **ディスパッチャの追加**：セットアップが持つ `Dispatchers` は 1 つです。`with_setup` で別の `Dispatchers` を足すと登録が置き換わり、アクターは呼び出しスレッドに戻ります。`std_threaded_setup` の API 文書にあるとおり、セットアップが持つものを取り出して広げてください。
- **Tokio**：`spawn_system` にも同じセットアップを渡せます。アクターは Tokio のワーカーではなく、このプールで動きます。

## crate の構成

ワークスペースには `crates/` 配下の 26 個のライブラリ crate（および実行可能な `examples` メンバー）が含まれます。

| crate | 役割 | `std` |
|:---|:---|:---|
| `fraktor-actor-port` | アクターカーネルが外部環境に触れるための trait 群（実行ホスト、時計、タスク起動など）。 | `no_std` |
| `fraktor-actor-kernel-domain` | アクターカーネルから切り出した純粋なドメインモデルと判定ロジック（Lean 4 / Aeneas の証明対象）。 | `no_std` |
| `fraktor-actor-kernel` | `fraktor-actor-port` の trait だけを参照して実装したアクターカーネル本体。 | `no_std` |
| `fraktor-actor-typed-domain` | 型付きアクター層から切り出した純粋なドメインモデルと判定ロジック（Lean 4 / Aeneas の証明対象）。 | `no_std` |
| `fraktor-actor-typed` | `fraktor-actor-kernel` と `fraktor-actor-port` の上に載る型付きアクター層（`Behavior`・`Behaviors`・`ActorContext`・`ActorSystem`・監督・タイマー・stash）。 | `no_std` |
| `fraktor-actor-adaptor-std` | 標準ライブラリ上でアクター用の実行ホストと port を実装するアダプター。 | `std` |
| `fraktor-actor-adaptor-tokio` | Tokio ランタイム上でアクター用の実行ホストと port を実装するアダプター。 | Tokio |
| `fraktor-actor` | `std` 環境でアクターシステムを組み立てるバンドル。`adaptor` モジュールを持ち、`std`・`tokio`・`tracing` の feature を提供する。 | 任意 |
| `fraktor-stream-port` | リアクティブストリームカーネル向けの sans-IO port trait 群。 | `no_std` |
| `fraktor-stream-kernel-domain` | ストリームカーネルから切り出した純粋な値オブジェクトと判定ロジック（Lean 4 / Aeneas の証明対象）。 | `no_std` |
| `fraktor-stream-kernel` | `no_std` + `alloc` で動くリアクティブストリームの実行カーネル。 | `no_std` |
| `fraktor-stream-typed` | 型付きストリームのマテリアライザーと型付きアクター連携。 | `no_std` |
| `fraktor-stream-adaptor-std` | ストリーム向けの標準ライブラリ IO port アダプター。 | `std` |
| `fraktor-stream-adaptor-deflate` | ストリーム向けの純 Rust 製 deflate・gzip コーデックアダプター。 | `no_std` |
| `fraktor-stream-adaptor-zstd` | ストリーム向けの Zstandard（`zstd`）コーデックアダプター。 | `std` |
| `fraktor-stream` | `std` アダプターとコーデックアダプターをストリームカーネルに組み込むバンドル。 | `std` |
| `fraktor-remote-port` | Artery リモートカーネル向けの sans-IO port trait 群。 | `no_std` |
| `fraktor-remote-kernel-domain` | Artery リモートカーネルから切り出した純粋なドメインモデルと判定ロジック（Lean 4 / Aeneas の証明対象）。 | `no_std` |
| `fraktor-remote-kernel` | Sans-IO の Artery リモート通信カーネル。 | `no_std`（任意で `std`） |
| `fraktor-remote-adaptor-std` | リモート通信向けの標準ライブラリ TCP・タイマー・時計・フライトレコーダーアダプター。 | `std` |
| `fraktor-persistence-port` | 永続化向けの sans-IO プラグイン SPI trait とプラグインレジストリ契約。 | `no_std` |
| `fraktor-persistence-domain` | 永続化向けの純粋な値オブジェクトと判定ロジック（Lean 4 / Aeneas の証明対象）。 | `no_std` |
| `fraktor-testkit` | classic カーネル上に書いたコードを試験するテスト用アクターとプローブ。 | `std` |
| `fraktor-testkit-typed` | 型付きアクターを試験する `BehaviorTestKit`・`ActorTestKit`・`TestProbe`・`LoggingTestKit`。 | `std` |
| `fraktor-stream-testkit` | ストリームのテスト用プローブ（`TestSubscriber`・`TestPublisher`・`TestSink`）。 | `std` |
| `fraktor-remote-testkit` | リモート通信の試験に使う決定論的なフェイク時計・タイマー・トランスポート port。 | `std` |

**Port & Adaptor の仕組み。** 各カーネルは標準ライブラリや非同期ランタイムを直接呼び出しません。外部環境とのやり取りは `*-port` の trait だけを通し、`*-adaptor-std` か `fraktor-actor-adaptor-tokio` が環境ごとの実装を渡します。最終的なバイナリがリンクする実行ホストは 1 つです。アクターカーネルは `fraktor-actor-port` にしか依存しないため、同じコードを標準ライブラリのある環境でも `thumbv7em-none-eabihf` のような組み込みターゲットでもビルドできます。実行ホストはアクターシステムの UID 生成に使う乱数源（`ExecutionHost::random_u64`）も担うため、`std` なしの環境ではプラットフォームの乱数源を読むアダプターが必要です。このアダプターは未整備のため、現状 `std` なしで組んだバンドルはシステム生成時に panic する仮のホストをリンクします。

バンドルの `fraktor-actor` は既定で `std` の feature を有効にしており、`tokio` と `tracing` も選べます。利用者向けの再エクスポートは最初のリリース前に整備する予定のため、現時点では上の例のように定義元の crate パスから import します。

### アクターカーネル分割後の移行手順

- ログや `Message::payload_type_name()` で型名を照合している場合は、カーネルと ask 関連の型名の接頭辞を `fraktor_actor_kernel::kernel::` に変更してください。カーネルの型は `fraktor_actor_kernel` からインポートします。たとえば `AskFuture` は `use fraktor_actor_kernel::kernel::pattern::AskFuture;` と書きます。
- `fraktor-actor` は実行ホストを自動で登録します。[独自の実行ホストを使う](website/docs/common/architecture.ja.md)場合、`fraktor-actor-kernel/blocking-api` が有効なら、`DeadlineTimer` を実装し、`define_execution_host!(Host, deadlines)` で一度だけ登録してください。無効なら従来の `define_execution_host!(Host)` を使えます。

## 検証と CI

- **Quint と 1 対 1 MBT。** 振る舞いのプロトコルを Quint（`.qnt`）で仕様化し、負の対照を含むモデルベース再生テストで Rust の実経路を検証しています。詳細は[テストと検証](docs/guides/testing-and-verification.ja.md)を参照してください。
- **Lean 4 と Aeneas。** 5 つのドメイン crate（`fraktor-actor-kernel-domain`・`fraktor-actor-typed-domain`・`fraktor-stream-kernel-domain`・`fraktor-remote-kernel-domain`・`fraktor-persistence-domain`）の純粋な判定ロジックを、Charon と Aeneas を通じて Lean 4 で検証しています（`tools/lean/targets/`）。詳細は[Lean 4 と Aeneas](docs/guides/lean-aeneas.ja.md)を参照してください。
- **静的構造チェッカー。** [tools/syn-check](tools/syn-check/README.md) は stable ツールチェーンで動作し、`type-per-file`・`module-wiring`・`port-adaptor-boundary`・`cfg-std-forbid`・`lock-callback`・`tell-self-sender`・`inline-qualified-path`・`package-cohesion`（`tools/syn-check/cohesion.lock`）を抑制コメントなしで強制します。
- **日次ファジング。** 独立した `cargo-fuzz` ワークスペース（[fuzz/](fuzz/README.ja.md)）が毎日実行され、リモート通信のフレーミング・protobuf デコーダー、アクターパスと `ByteString` パーサー、ストリームの JSON フレーミングおよび deflate・gzip デコーダーを検証します。

## ドキュメント

- ドキュメント: [website/docs/index.ja.md](website/docs/index.ja.md)
- [リポジトリ内の規約と検証記録の案内](docs/README.ja.md)
- リリースノート: 製品のリリースはまだありません。方針は[リリース方針](docs/guides/releasing.ja.md)を参照してください。
- 開発ガイド（移植・コーディング規約・試験・Quint/MBT・Lean 4/Aeneas・GitHub 運用）: [docs/guides/README.ja.md](docs/guides/README.ja.md)
- セキュリティガイド: [website/docs/user/security.ja.md](website/docs/user/security.ja.md)
- 実行可能なサンプル集: [examples/README.ja.md](examples/README.ja.md)
- Pekko v2.0.0 との差分一覧: [docs/pekko-differences/](docs/pekko-differences/README.ja.md)
- 構造チェッカー（`syn-check`）: [tools/syn-check/README.md](tools/syn-check/README.md)
- ファジング対象一覧: [fuzz/README.ja.md](fuzz/README.ja.md)
- サブシステム設計計画: [actor-typed](docs/design/actor-typed-plan.ja.md)、[stream](docs/design/stream-port-plan.ja.md)、[remote](docs/design/remote-port-plan.md)
- 進捗台帳: [ledger/README.md](ledger/README.md)
- ビルドと検査の規約: [AGENTS.ja.md](AGENTS.ja.md)

## 困ったときは

- Issue: https://github.com/fraktor-io/fraktor-rs/issues
- Pekko と異なる振る舞いを見つけたときは、先に [docs/pekko-differences/](docs/pekko-differences/README.ja.md) を確認してください。すでに一覧に載っていれば、追跡している issue がそこに書かれています。

## 参加する

[AGENTS.ja.md](AGENTS.ja.md)に変更が従う規約をまとめています。規約ごとに、それを確かめるローカルのコマンドを表で対応づけています。Pekko v2.0.0 の意味論を基準とし、各ケースは実装の前にテストを書きます。

## 謝辞

このプロジェクトは、[Apache Pekko](https://pekko.apache.org/) と、その元になった Akka の設計と意味論の上に成り立っています。Apache Pekko のコミュニティと貢献者の皆さんに感謝します。

Pekko は [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0) のもとで利用し、ライセンスが求める表示をそのまま残しています。Pekko 自身が依存するプロジェクトの表示も含めた全文は [NOTICE](NOTICE) にあります。

fraktor-rs は独立したプロジェクトです。Apache Software Foundation のプロジェクトではなく、Apache Pekko のコミュニティから承認を受けたものでもありません。Apache Pekko の名前とロゴはその所有者のものであり、このプロジェクトの名前としては使いません。

## ライセンス

Apache-2.0 です。詳細は [LICENSE-APACHE](LICENSE-APACHE) を参照してください。各ソースファイルのライセンスはファイル先頭の `SPDX-License-Identifier` ヘッダーで確認できます。Apache Pekko（および Akka）に由来するファイルに必要な表示は [NOTICE](NOTICE) にあります。
