// SPDX-License-Identifier: Apache-2.0
use super::{Level, Words};

pub(super) const WORDS: Words = Words {
  opening:         "
# クレートの状況一覧

[English](crate-status-matrix.md) | 日本語

<!-- `makers crate-status-matrix` が生成します。直接編集しないでください。 -->

`fraktor-rs` は `actor` や `stream` などのクレートグループに分かれています。このページでは、グループごとの成熟度、検証の進み具合、実行できるサンプルの数を示します。各クレートの役割は[概要](overview.ja.md)を参照してください。

> 成熟度は、リポジトリにある実装や検証の量から決めています。API の安定を約束するものではありません。各クレートは crates.io にまだ公開していません。

## グループごとの状況
",
  overview_header: [
    "グループ",
    "成熟度",
    "green のスイート",
    "通過ケース",
    "Quint 仕様",
    "Lean 4",
    "サンプル",
  ],
  levels:          "
「green のスイート」と「通過ケース」は、後述の「リファレンススイート」の集計です。「Quint 仕様」は interface の数 / 全体の数、「Lean 4」は証明ターゲットの数です。

2 つのグループのコードを検証する Lean 4 の証明ターゲットも、合計では 1 件と数えます。「その他」は、どのグループにも属さないものです。

## 成熟度の基準

上から順に見て、最初に条件を満たしたレベルをそのグループの成熟度とします。
",
  levels_header:   ["レベル", "条件", "目安"],
  usable:          Level {
    name:    "実用可",
    rule:    "`bundle` クレートがあり、リファレンススイートの {coverage}% 以上が green で、実行できるサンプルが {examples} 件以上ある",
    meaning: "アプリケーションの開発に使えます。足りない機能はリファレンススイートの状況で確認できます。",
  },
  beta:            Level {
    name:    "ベータ",
    rule:    "`bundle` クレートがあり、実行できるサンプルが {examples} 件以上ある",
    meaning: "一通り動かして試せます。まだない機能もあります。",
  },
  in_progress:     Level {
    name:    "開発中",
    rule:    "`domain` 以外のクレートがある",
    meaning: "ランタイムの一部はありますが、組み合わせて動かすサンプルはありません。",
  },
  domain_only:     Level {
    name:    "ドメインのみ",
    rule:    "`domain` クレートだけがある",
    meaning: "判定ロジックだけがあり、ランタイムはまだありません。",
  },
  crates:          "
リファレンススイートがないグループは割合を計算できないため「n/a」と表示し、L3 にはしません。

## グループごとのクレート

各クレートは `crates/<group>/<role>` にあります。`bundle` はアプリケーションから使う入口のクレート、`domain` は I/O を持たない判定ロジックのクレートです。層の構成は[アーキテクチャ](architecture.ja.md)で説明します。
",
  crates_header:   ["グループ", "ロール"],
  suites:          "
## リファレンススイート

[仕様の台帳](https://github.com/fraktor-io/fraktor-rs/blob/main/ledger/nodes.yaml)に、参照するテストスイートとその状態を記録しています。

- **green:** Rust に当てはまるケースをすべて移植し、すべて通っています。
- **red:** 一部だけ移植したか、移植したケースの一部が通っていません。
- **未移植:** 移植の記録がまだありません。
- **作らない:** Rust では不要な言語ヘルパーのテストです。
- **対象外:** 移植しないと決めたスイートです。

green の割合は、green /（green + red + 未移植）で計算します。「作らない」と「対象外」は含めません。通過したテストケースには、red のスイートで通ったケースも含みます。
",
  suites_header:   [
    "グループ",
    "green",
    "red",
    "未移植",
    "green の割合",
    "作らない",
    "対象外",
    "通過したテストケース",
  ],
  examples:        "
## 実行できるサンプル

サンプルは `cargo run -p fraktor-examples --example <name>` で実行します。内容は[サンプル](../user/examples.ja.md)のページで紹介しています。
",
  examples_header: ["ディレクトリ", "サンプル数"],
  closing:         "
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
",
  unassigned:      "その他",
  total:           "**合計**",
};
