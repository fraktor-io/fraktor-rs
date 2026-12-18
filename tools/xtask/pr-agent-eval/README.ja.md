<!-- SPDX-License-Identifier: Apache-2.0 -->
# PR-Agent 評価ハーネス

[English](README.md) | 日本語

このハーネスは、固定したプルリクエストで PR-Agent の設定を測ります。プロンプトや設定の変更は、数値が動いたときだけ採用します（#1118）。実行は専用ランナーで手で行います。CI が実行するのはハーネスのテストだけです。

## ファイル

| ファイル | 内容 |
|---|---|
| `manifest.json` | 固定セット。Tier 1 は、レビューされたコミットが今も head であるマージ済みプルリクエスト 17 件です。内訳は、ノイズを測る 14 件と、指摘ゼロの対照 #919、#971、#986 です。Tier 2 は、非公開のサンドボックスリポジトリに push する 6 件です。#938、#939、#961、#973、#977 は、センサスの妥当な指摘 5 件が出たコミットで登録しています。#1048 は、Cursor Bugbot が見た、採用された 5 件の修正より前のコミットで登録し、その 5 件の欠陥を再現率の対象にしています。各エントリにはレビューされたコミットとそのマージベースがあります。 |
| `labels.json` | #1117 のセンサスで手で付けたラベルです。162 件すべてを、PR、レビューされたコミット、パス、行範囲をキーに、分類と根拠つきで 1 行に 1 件ずつ持ちます。固定セットが使うのは Tier 1 の 66 件と Tier 2 の 37 件です。 |
| `arms.json` | 設定のアームです。A0 は #1117 より前の `main` の `agent` ジョブの環境です。A1 は #1117 の指示を加え、A2 は無視リストを加え、A3 はリポジトリのコンテキストファイルを外し、A4 はキーイシューを 2 件までに絞ります。M1 は最良のアームをより強いモデルで実行します。 |

ランナーは `xtask` クレートの `pr-agent-eval` です。判定規則は `pr-agent-eval-domain` にあり、`specs/pr_agent_eval.qnt` がモデル化し、`tools/lean/PrAgentEval.lean` が証明します。

## アームを実行する

1. ランナーに固定版のクライアントを入れます。`pr-agent==0.50.0` です。
2. ランナーの設定を環境変数で渡します。`OPENAI__API_BASE`、`CONFIG__MODEL`、`GITHUB__USER_TOKEN` です。トークンには、このリポジトリとサンドボックスリポジトリの読み取り権限が必要です。
3. Tier 2 の各エントリをサンドボックスリポジトリに push します。`base` と `commit` を 2 本のブランチとして push し、後者から前者へのプルリクエストを開きます。プルリクエストの URL は、元の番号をキーにしてリポジトリの外のファイルに書きます。

   ```json
   {"938": "https://github.com/<owner>/<sandbox>/pull/1", "1048": "https://github.com/<owner>/<sandbox>/pull/6"}
   ```

4. 各アームを 3 回実行します。最初は A0 です。

   ```sh
   cargo build --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin pr-agent-eval
   eval=tools/xtask/target/debug/pr-agent-eval
   for run in 1 2 3; do
     "$eval" run --arm A0 --run "$run" --out "$OUT" --sandbox "$SANDBOX_MAP"
   done
   ```

   M1 では、モデルを `PR_AGENT_EVAL_M1_MODEL` に設定し、土台にするアームを `--best <arm>` で指定します。`--tier 1` または `--tier 2` で片方の Tier だけを実行できます。クライアントを入れた Python が `python3` でないときは `PR_AGENT_EVAL_PYTHON` を設定します。

各コマンドは `<out>/<arm>/run-<n>/<entry>.<command>.json` を書きます。書き終えた出力は再実行しません。失敗のあとで実行し直すと、失敗したコマンドだけが動きます。ランナーは次のように動きます。

- アームの設定のあとで `CONFIG__PUBLISH_OUTPUT=false`、`PR_REVIEWER__PERSISTENT_FINDING_STATE=false`、`PR_REVIEWER__MAX_PREVIOUS_FINDINGS_CHARS=0` を設定します。何も投稿されず、以前の PR-Agent コメントがプロンプトに入りません。この 3 つのどれかを設定するアームは拒否します。
- シェルから引き継いだ他の `SECTION__KEY` 形式の変数をすべて外します。PR-Agent を設定するのはアームだけです。
- PR-Agent の stdout と stderr は捨て、`--json-output` のモデル出力だけを残します。エンドポイント、そのホスト、モデル名、トークン、サンドボックスリポジトリ、github.com 以外のすべての URL を取り除きます。それでも秘密が残っていれば、何も書かずに実行を止めます。
- 表示するのは `command_failed entry=t1-961 command=review` のような決まった文言だけです。

## 採点してレポートを読む

```sh
"$eval" score --out "$OUT" A0
"$eval" score --out "$OUT" --baseline A0 A1 A2 A3 A4
```

`score` は各アームの実行結果の隣に `report.json` と `unlabelled.json` を書き、要約を表示します。指摘は、同じパスの重なる行にある同じ本文のラベルがあれば、その分類を取ります。なければ、重なるラベルすべてに共通する分類を取ります。どちらでもない指摘はラベルなしです。`unlabelled.json` の指摘には #1117 の分類で手でラベルを付け、根拠と一緒に `labels.json` に追記し、採点し直します。後のアームはそのラベルを再利用します。この規則から次の 2 点が生じます。

- 妥当なラベルの行に出た指摘は、内容にかかわらず妥当として数えます。`blocking` の判定で動く前に、それらの指摘を手で確かめてください。
- 固定セットには、異なる分類のラベルが重なる行範囲が 8 か所あり、そのうち 4 か所に妥当なラベルがあります。そこに出た指摘は、本文がラベルと完全に一致しない限り手でラベルを付ける必要があります。ラベルが付くまでは妥当でない指摘として数え、基準はそのアームを拒否します。

| レポートの項目 | 意味 |
|---|---|
| `runs` | 実行ごとの値です。指摘数、PR あたりの指摘数、妥当でない指摘数、パターンに一致した数、対照 PR への指摘数、妥当、誤り、ラベルなしの数です |
| `spread` | 3 回の実行の最大値と最小値の差です。A0 の差がノイズの下限です |
| `precision` | 3 回分の valid / (valid + false) と、その 95% Wilson 区間です |
| `false_rate`、`non_valid_share`、`pattern_share` | 全指摘に対する割合と、それぞれの 95% Wilson 区間です |
| `non_valid_per_pr` | 1 回の実行での PR あたりの妥当でない指摘数です |
| `recurrence`、`valid_recurrence` | ラベル付きの各指摘が 3 回のうち何回出たかです。同じパスで行が重なれば出たとみなします |
| `recall` | Tier 2 のコミットで Cursor Bugbot が #1048 に見つけた各欠陥が、3 回のうち何回出たかです |
| `bar` | `blocking`、または最初に満たさなかった規則を示す `rejected:<rule>` です |
| `adopted`、`halves` | `--baseline` を付けたときに出ます。判定規則を参照してください |

「妥当」は `TP_UNIQUE` または `TP_OVERLAP` です。「誤り」は `FP_FACTUAL` または `FP_REPO_CONVENTION` です。「妥当でない」は、ラベルなしの指摘も含めて妥当でない指摘すべてです。ラベルなしの指摘でアームが良く見えることはありません。4 つの非指摘パターンは #1117 の正規表現です。

## 判定規則

この規則は最初の実行より前に決めています。

- **採用。** アームを採用するのは、ラベル付きの妥当な指摘がどれも A0 以上の回数で再現し、妥当でない指摘数の平均が A0 の平均より A0 の差を超えて小さいときだけです。
- **ブロッキングの基準。** PR-Agent の出力を再びブロッキングにできるのは、Tier 1 と Tier 2 を合わせて次がすべて成り立つときだけです。すべての指摘にラベルがある。valid / (valid + false) が 50% 以上である。その 95% Wilson 区間の下限が 30% を超える。PR あたりの妥当でない指摘が平均 1 件以下である。非指摘パターンに一致する指摘がない。
- **停止規則。** A0 の妥当でない指摘数の平均を半分以下にするアームがひとつもなければ、要約に `"automatic_runs": "off"` と表示し、自動実行を止めます。

`pr-agent-eval census` は `labels.json` から #1117 のセンサスを計算し直します。結果は 162 件中 5 件が妥当（3.1%、1.3% から 7.0%）、パターン一致が 50 件でそのうち妥当な指摘は 0 件、基準の判定は `rejected:PrecisionBelowHalf` です。
