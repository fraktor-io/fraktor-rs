# クレートの状況一覧

[English](crate-status-matrix.md) | 日本語

<!-- `makers crate-status-matrix` が生成します。直接編集しないでください。 -->

`fraktor-rs` は `actor` や `stream` などのクレートグループに分かれています。このページでは、グループごとの成熟度、検証の進み具合、実行できるサンプルの数を示します。各クレートの役割は[概要](overview.ja.md)を参照してください。

> 成熟度は、リポジトリにある実装や検証の量から決めています。API の安定を約束するものではありません。各クレートは crates.io にまだ公開していません。

## グループごとの状況

| グループ | 成熟度 | green のスイート | 通過ケース | Quint 仕様 | Lean 4 | サンプル |
|:---|---|---|---|---|---|---|
| [actor](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/actor) | L3 実用可 | 90% (157 / 173) | 1552 | 200 / 378 | 79 | 36 |
| [actor-typed](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/actor-typed) | L3 実用可 | 100% (113 / 113) | 630 | 67 / 82 | 12 | 38 |
| [stream-typed](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/stream-typed) | L3 実用可 | 100% (5 / 5) | 43 | 1 / 11 | 0 | 5 |
| [coordination](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/coordination) | L2 ベータ | 100% (3 / 3) | 12 | 1 / 4 | 2 | 1 |
| [edge](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/edge) | L2 ベータ | n/a (0 / 0) | 0 | 7 / 9 | 1 | 1 |
| [persistence-typed](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/persistence-typed) | L2 ベータ | 25% (19 / 74) | 126 | 13 / 17 | 5 | 2 |
| [remote](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/remote) | L2 ベータ | 23% (37 / 157) | 254 | 59 / 66 | 12 | 6 |
| [stream](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/stream) | L2 ベータ | 35% (102 / 287) | 1423 | 118 / 148 | 15 | 9 |
| [actor-testkit](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/actor-testkit) | L1 開発中 | 100% (14 / 14) | 82 | 20 / 22 | 2 | 0 |
| [actor-testkit-typed](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/actor-testkit-typed) | L1 開発中 | 100% (16 / 16) | 123 | 7 / 7 | 1 | 0 |
| [config](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/config) | L1 開発中 | n/a (0 / 0) | 0 | 11 / 13 | 8 | 0 |
| [persistence](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/persistence) | L1 開発中 | 6% (3 / 44) | 15 | 24 / 35 | 1 | 0 |
| [persistence-query](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/persistence-query) | L1 開発中 | 0% (0 / 7) | 0 | 2 / 2 | 0 | 0 |
| [persistence-tck](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/persistence-tck) | L1 開発中 | 0% (0 / 6) | 0 | 0 / 0 | 0 | 0 |
| [persistence-testkit](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/persistence-testkit) | L1 開発中 | 0% (0 / 26) | 14 | 3 / 3 | 0 | 0 |
| [remote-testkit](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/remote-testkit) | L1 開発中 | n/a (0 / 0) | 0 | 5 / 5 | 2 | 0 |
| [stream-testkit](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/stream-testkit) | L1 開発中 | 50% (2 / 4) | 25 | 6 / 6 | 0 | 0 |
| [cluster](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/cluster) | L1 ドメインのみ | 0% (0 / 85) | 0 | 2 / 2 | 1 | 0 |
| [cluster-sharding](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/cluster-sharding) | L1 ドメインのみ | 0% (0 / 71) | 0 | 3 / 3 | 1 | 0 |
| [distributed-data](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/distributed-data) | L1 ドメインのみ | 0% (0 / 23) | 0 | 4 / 4 | 1 | 0 |
| その他 | - | 0% (0 / 16) | 0 | 0 / 0 | 2 | 0 |
| **合計** | - | 41% (471 / 1124) | 4299 | 553 / 817 | 144 | 98 |

「green のスイート」と「通過ケース」は、後述の「リファレンススイート」の集計です。「Quint 仕様」は interface の数 / 全体の数、「Lean 4」は証明ターゲットの数です。

2 つのグループのコードを検証する Lean 4 の証明ターゲットも、合計では 1 件と数えます。「その他」は、どのグループにも属さないものです。

## 成熟度の基準

上から順に見て、最初に条件を満たしたレベルをそのグループの成熟度とします。

| レベル | 条件 | 目安 |
|:---|---|---|
| L3 実用可 | `bundle` クレートがあり、リファレンススイートの 50% 以上が green で、実行できるサンプルが 5 件以上ある | アプリケーションの開発に使えます。足りない機能はリファレンススイートの状況で確認できます。 |
| L2 ベータ | `bundle` クレートがあり、実行できるサンプルが 1 件以上ある | 一通り動かして試せます。まだない機能もあります。 |
| L1 開発中 | `domain` 以外のクレートがある | ランタイムの一部はありますが、組み合わせて動かすサンプルはありません。 |
| L1 ドメインのみ | `domain` クレートだけがある | 判定ロジックだけがあり、ランタイムはまだありません。 |

リファレンススイートがないグループは割合を計算できないため「n/a」と表示し、L3 にはしません。

## グループごとのクレート

各クレートは `crates/<group>/<role>` にあります。`bundle` はアプリケーションから使う入口のクレート、`domain` は I/O を持たない判定ロジックのクレートです。層の構成は[アーキテクチャ](architecture.ja.md)で説明します。

| グループ | ロール |
|:---|---|
| [actor](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/actor) | `adaptor-embassy`, `adaptor-std`, `adaptor-tokio`, `adaptor-wasm`, `bundle`, `domain`, `kernel`, `port` |
| [actor-typed](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/actor-typed) | `bundle`, `domain`, `kernel` |
| [stream-typed](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/stream-typed) | `bundle`, `kernel` |
| [coordination](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/coordination) | `bundle`, `domain` |
| [edge](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/edge) | `adaptor-tokio`, `bundle`, `domain`, `kernel`, `port` |
| [persistence-typed](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/persistence-typed) | `bundle`, `domain`, `kernel` |
| [remote](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/remote) | `adaptor-std`, `adaptor-tokio`, `bundle`, `domain`, `kernel`, `port` |
| [stream](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/stream) | `adaptor-deflate`, `adaptor-std`, `adaptor-tokio`, `adaptor-zstd`, `bundle`, `domain`, `kernel`, `port` |
| [actor-testkit](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/actor-testkit) | `bundle` |
| [actor-testkit-typed](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/actor-testkit-typed) | `bundle` |
| [config](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/config) | `adaptor-std`, `bundle`, `domain`, `kernel`, `port` |
| [persistence](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/persistence) | `adaptor-std`, `adaptor-tokio`, `bundle`, `domain`, `kernel`, `port` |
| [persistence-query](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/persistence-query) | `bundle` |
| [persistence-tck](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/persistence-tck) | `bundle` |
| [persistence-testkit](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/persistence-testkit) | `bundle` |
| [remote-testkit](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/remote-testkit) | `bundle` |
| [stream-testkit](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/stream-testkit) | `bundle` |
| [cluster](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/cluster) | `domain` |
| [cluster-sharding](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/cluster-sharding) | `domain` |
| [distributed-data](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/distributed-data) | `domain` |

## リファレンススイート

[仕様の台帳](https://github.com/fraktor-io/fraktor-rs/blob/main/ledger/nodes.yaml)に、参照するテストスイートとその状態を記録しています。

- **green:** Rust に当てはまるケースをすべて移植し、すべて通っています。
- **red:** 一部だけ移植したか、移植したケースの一部が通っていません。
- **未移植:** 移植の記録がまだありません。
- **作らない:** Rust では不要な言語ヘルパーのテストです。
- **対象外:** 移植しないと決めたスイートです。

green の割合は、green /（green + red + 未移植）で計算します。「作らない」と「対象外」は含めません。通過したテストケースには、red のスイートで通ったケースも含みます。

| グループ | green | red | 未移植 | green の割合 | 作らない | 対象外 | 通過したテストケース |
|:---|---:|---:|---:|---:|---:|---:|---:|
| [actor](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/actor) | 157 | 1 | 15 | 90% | 23 | 6 | 1552 |
| [actor-typed](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/actor-typed) | 113 | 0 | 0 | 100% | 6 | 0 | 630 |
| [stream-typed](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/stream-typed) | 5 | 0 | 0 | 100% | 0 | 3 | 43 |
| [coordination](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/coordination) | 3 | 0 | 0 | 100% | 0 | 0 | 12 |
| [edge](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/edge) | 0 | 0 | 0 | n/a | 0 | 0 | 0 |
| [persistence-typed](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/persistence-typed) | 19 | 6 | 49 | 25% | 0 | 0 | 126 |
| [remote](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/remote) | 37 | 18 | 102 | 23% | 0 | 2 | 254 |
| [stream](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/stream) | 102 | 47 | 138 | 35% | 0 | 6 | 1423 |
| [actor-testkit](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/actor-testkit) | 14 | 0 | 0 | 100% | 0 | 0 | 82 |
| [actor-testkit-typed](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/actor-testkit-typed) | 16 | 0 | 0 | 100% | 10 | 0 | 123 |
| [config](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/config) | 0 | 0 | 0 | n/a | 0 | 0 | 0 |
| [persistence](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/persistence) | 3 | 0 | 41 | 6% | 0 | 1 | 15 |
| [persistence-query](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/persistence-query) | 0 | 0 | 7 | 0% | 0 | 0 | 0 |
| [persistence-tck](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/persistence-tck) | 0 | 0 | 6 | 0% | 0 | 0 | 0 |
| [persistence-testkit](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/persistence-testkit) | 0 | 1 | 25 | 0% | 0 | 0 | 14 |
| [remote-testkit](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/remote-testkit) | 0 | 0 | 0 | n/a | 0 | 0 | 0 |
| [stream-testkit](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/stream-testkit) | 2 | 2 | 0 | 50% | 0 | 0 | 25 |
| [cluster](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/cluster) | 0 | 0 | 85 | 0% | 0 | 0 | 0 |
| [cluster-sharding](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/cluster-sharding) | 0 | 0 | 71 | 0% | 0 | 0 | 0 |
| [distributed-data](https://github.com/fraktor-io/fraktor-rs/tree/main/crates/distributed-data) | 0 | 0 | 23 | 0% | 0 | 0 | 0 |
| その他 | 0 | 0 | 16 | 0% | 0 | 183 | 0 |
| **合計** | 471 | 75 | 578 | 41% | 39 | 201 | 4299 |

## 実行できるサンプル

サンプルは `cargo run -p fraktor-examples --example <name>` で実行します。内容は[サンプル](../user/examples.ja.md)のページで紹介しています。

| ディレクトリ | サンプル数 |
|:---|---:|
| [`actor/adaptor`](https://github.com/fraktor-io/fraktor-rs/tree/main/examples/examples/actor/adaptor) | 4 |
| [`actor/classic`](https://github.com/fraktor-io/fraktor-rs/tree/main/examples/examples/actor/classic) | 32 |
| [`actor/typed`](https://github.com/fraktor-io/fraktor-rs/tree/main/examples/examples/actor/typed) | 38 |
| [`coordination`](https://github.com/fraktor-io/fraktor-rs/tree/main/examples/examples/coordination) | 1 |
| [`edge`](https://github.com/fraktor-io/fraktor-rs/tree/main/examples/examples/edge) | 1 |
| [`persistence/typed`](https://github.com/fraktor-io/fraktor-rs/tree/main/examples/examples/persistence/typed) | 2 |
| [`remote`](https://github.com/fraktor-io/fraktor-rs/tree/main/examples/examples/remote) | 6 |
| [`stream/classic`](https://github.com/fraktor-io/fraktor-rs/tree/main/examples/examples/stream/classic) | 9 |
| [`stream/typed`](https://github.com/fraktor-io/fraktor-rs/tree/main/examples/examples/stream/typed) | 5 |

## 数値の出どころ

`xtask crate-status-matrix` が、リポジトリ内のファイルだけを読んで集計します。ネットワークへの接続も手入力もありません。

| 数値 | 集計元 |
|:---|:---|
| グループとロール | `crates/<group>/<role>/Cargo.toml` |
| リファレンススイートと通過したテストケース | `ledger/nodes.yaml` |
| Quint 仕様 | `crates/<group>/` の `*.qnt`。`// spec-kind: interface` の行があるものを interface と数えます。 |
| Lean 4 の証明ターゲット | `tools/lean/product/` に証明がある `tools/lean/targets/*.json` |
| 実行できるサンプル | `examples/Cargo.toml` |

ページを更新するには `makers crate-status-matrix` を実行します。最新かどうかは `makers crate-status-matrix-check` で確認できます。
