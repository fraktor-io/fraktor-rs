# PR のラベルで起動する cargo-mutants の試行

ラベルを付けた PR で変更行の変異を検査するため、実際の PR 3本を使って、差分から試験範囲を選ぶ条件と所要時間を調べた。通常の単体試験に加え、Quint の固定トレース再生と Quint CLI を使う再生も実行した。 [#1057](https://github.com/fraktor-io/fraktor-rs/issues/1057) · [前回の試行 #1054](https://github.com/fraktor-io/fraktor-rs/pull/1054)

## 裁定は試行報告の採用

オーナー裁定で、#1057 はこの報告書だけを取り込む。ラベルで起動するジョブの main への接続は見送る。

- 通常の4ジョブで変異29件を選び、14件を検出した。4件を見逃し、11件はビルドできなかった。ビルドできなかった11件のうち9件は #1051 で選んだ変異だった。 [計測結果](https://github.com/fraktor-io/fraktor-rs/actions/runs/47376340054)
- ラベルなしで変異検査をスキップすることは手動起動の入力で確認した。実際の PR へのラベル追加と、ラベルを付けた PR の head を更新したときの起動は未検証である。
- 75秒の対照では、未完了7件の名前と残った差分を先に保存した。復元後に、対象2ファイルの blob が検査時の PR head と一致することをログで確認した。 [打ち切りの結果](https://github.com/fraktor-io/fraktor-rs/actions/runs/47377567445)

接続を再検討する場合は、試験の選び方を見直す。たとえば #959 では、`fraktor-actor` に変異を入れた状態で、PR が変えた `fraktor-testkit` の試験を実行する余地がある。ジョブを追加する場合は必須チェックから独立させる。現在の `Main PR CI` は、呼び出した `ci.yml` 全体の結果を `Fraktor CI Gate` の判定に使う。 [Fraktor CI Gate の定義](https://github.com/fraktor-io/fraktor-rs/blob/3025e50273b58bf555dcb79ffcbf3f3412372770/.github/workflows/main-pr-ci.yml#L19-L42)

## 選択した変異と試験の結果

| 試行 | 選択 | 検出 | 見逃し | ビルド不能 | タイムアウト | 未完了 | 成果物 |
|---|---:|---:|---:|---:|---:|---:|---|
| #1051 adaptor-std | 12 | 3 | 0 | 9 | 0 | 0 | [ログと集計](https://github.com/fraktor-io/fraktor-rs/actions/runs/47376340054/artifacts/15861587781) |
| #919 actor 固定トレース再生 | 1 | 1 | 0 | 0 | 0 | 0 | [ログと集計](https://github.com/fraktor-io/fraktor-rs/actions/runs/47376340054/artifacts/15862169929) |
| #959 actor | 8 | 4 | 3 | 1 | 0 | 0 | [ログと集計](https://github.com/fraktor-io/fraktor-rs/actions/runs/47376340054/artifacts/15862344852) |
| #959 testkit Quint CLI | 8 | 6 | 1 | 1 | 0 | 0 | [ログと集計](https://github.com/fraktor-io/fraktor-rs/actions/runs/47376340054/artifacts/15860679482) |
| #959 testkit 上限230秒 | 8 | 6 | 1 | 1 | 0 | 0 | [ログと集計](https://github.com/fraktor-io/fraktor-rs/actions/runs/47376340054/artifacts/15861108520) |
| #959 testkit 上限75秒 | 8 | 1 | 0 | 0 | 0 | 7 | [打ち切り前の成果物](https://github.com/fraktor-io/fraktor-rs/actions/runs/47377567445/artifacts/15863100477) |

見逃しは変異を入れても選んだ試験がすべて通った件数。ビルド不能はコンパイル段階で落ちた件数で、試験の検出数には含めていない。タイムアウトは cargo-mutants が判定した変異単位の時間切れ、未完了は判定が記録される前に止まった件数である。

- #1051 では単体試験6件を実行し、79件をフィルタで除いた。ビルドできた変異3件をすべて検出した。 [ジョブ](https://github.com/fraktor-io/fraktor-rs/actions/runs/47376340054/job/145192333392)
- #919 では結合試験2件を実行した。`SharedTables::set_event_sink` の本体を空にする変異は `event_sink_replacement_replay` が検出した。 [ジョブ](https://github.com/fraktor-io/fraktor-rs/actions/runs/47376340054/job/145192333523)
- #959 の actor はフィルタなしで単体試験1,052件を実行し、`#[ignore]` の64件を除いた。`DeadLetterKind::classify` の `dead_letter.sender() == local_dead_letters` を書き換える3件を見逃した。 [ジョブ](https://github.com/fraktor-io/fraktor-rs/actions/runs/47376340054/job/145192333750)
- #959 の testkit は単体試験132件と結合試験3件を実行した。単体試験には `#[ignore]` 付きの Quint 再生2件を含む。検出した6件すべてで `dead_letter_warning_subscription_matches_quint_spec` が失敗し、それぞれ通常の単体試験も失敗した。`EventSinkRegistry::handles_routed_dead_letters` を常に `false` にする変異は両方の試行で見逃した。 [ジョブ](https://github.com/fraktor-io/fraktor-rs/actions/runs/47376340054/job/145192333222)
- ラベルなしの対照では、`eligibility.json` の `eligible` が `false` になった。checkout、Rust と Quint の準備、変異検査のステップはすべてスキップされた。 [ジョブ](https://github.com/fraktor-io/fraktor-rs/actions/runs/47376340054/job/145192333755) · [成果物](https://github.com/fraktor-io/fraktor-rs/actions/runs/47376340054/artifacts/15862234426)

## ランナー待ちを含む所要時間

| 試行 | 基準ビルド | 基準試験 | 変異のビルド計 | 変異の試験計 | cargo-mutants 全体 | ジョブ | ランナー待ち |
|---|---:|---:|---:|---:|---:|---:|---:|
| #1051 adaptor-std | 1.96 | 0.30 | 1.71 | 60.62 | 64.63 | 82 | 291 |
| #919 actor 固定トレース再生 | 28.31 | 0.05 | 12.50 | 0.05 | 41.43 | 68 | 420 |
| #959 actor | 88.49 | 0.90 | 322.65 | 6.33 | 418.89 | 437 | 387 |
| #959 testkit Quint CLI | 41.48 | 9.16 | 7.66 | 64.52 | 122.94 | 151 | 166 |
| #959 testkit 上限230秒 | 35.09 | 8.04 | 7.04 | 56.36 | 106.71 | 131 | 445 |
| #959 testkit 上限75秒 | 44.85 | 9.61 | 0.96 | 9.56 | 75.00 | 109 | 58 |
| ラベルなし | — | — | — | — | — | 6 | 423 |

単位は秒。変異のビルド計と試験計は判定済みの変異だけを集計した。ジョブは GitHub Actions の開始から完了まで。ランナー待ちは run の作成から各ジョブの開始までで、ジョブの30分の上限とは別にかかる。#959 の actor では変異のビルドが合計322.65秒、試験は合計6.33秒だった。#1051 では変異の試験が合計60.62秒を占めた。

## 75秒で止めても復元前後の証跡が残った

初めの短縮対照は上限230秒で、8件すべてが106.71秒で判定された。そこで同じ PR head と試験条件で上限を75秒にした。`cargo-mutants` は2件目の実行中に終了コード137で止まった。`selected.json` に変異8件、`outcomes.json` に判定1件、`summary.json` の `unfinished_names` に未完了7件の名前が残った。 [75秒のジョブ](https://github.com/fraktor-io/fraktor-rs/actions/runs/47377567445/job/145196624806)

`tree-before-restore.txt` は `event_sink_registry.rs` の変更を示した。`left-mutant.diff` には `with_dead_letter_subscription` から `dead_letters_via_event_stream` の初期化を削る変異が入っている。ジョブはこれらをアップロードしてから、隔離した worktree のソースを復元した。 [復元前の成果物](https://github.com/fraktor-io/fraktor-rs/actions/runs/47377567445/artifacts/15863100477)

復元後は作業ツリーと index の両方で `git diff --exit-code` が成功し、`tree-restored.txt` は空だった。`restored-blobs.tsv` には対象2ファイルの Git blob を記録した。どちらも PR head `221a93ee2b` の対応する blob と一致した。 [復元後の成果物](https://github.com/fraktor-io/fraktor-rs/actions/runs/47377567445/artifacts/15862980632)

## 適用範囲

試行は3本の既存 PR と、その時点の Linux ランナーの実測である。フィルタや crate の選択はファイルの配置と名前に基づく。変更していない関連試験、別 crate の試験、通常の feature で流れない試験をどこまで加えるかは採用前の検討事項になる。

## PR の差分から試験を選ぶ条件

GitHub API が返した PR の base と head を取り、`git merge-base` から head までの `crates/**/*.rs` の差分を `cargo mutants --in-diff` に渡した。試験するソースは、probe の先端から離した worktree に PR の head を展開した。 [cargo-mutants の差分指定](https://mutants.rs/in-diff.html)

| PR | base | head | 差分から選んだ対象 | 試験の範囲 |
|---|---|---|---|---|
| [#1051](https://github.com/fraktor-io/fraktor-rs/pull/1051) | `6c97aa518` | `175808db2` | `fraktor-actor-adaptor-std` の `boundary.rs` | `--lib`、`boundary::` |
| [#919](https://github.com/fraktor-io/fraktor-rs/pull/919) | `44739ab80` | `b7c0c8aff` | `fraktor-actor` の `executor_value.rs` | `--test=event_sink_replacement_replay_test` |
| [#959](https://github.com/fraktor-io/fraktor-rs/pull/959) | `124192a0c` | `221a93ee2` | `fraktor-actor` の `event_sink.rs`、`dead_letter.rs`、`dead_letters_shared.rs`、`dead_letter_kind.rs` | フィルタなしの `--lib` |
| [#959](https://github.com/fraktor-io/fraktor-rs/pull/959) | 同上 | 同上 | `fraktor-testkit` の `event_sink_registry.rs`、`fraktor_spec.rs` | フィルタなしの `--lib` と `--test=dead_letter_warning_test`、`--include-ignored` |

1. head にある `crates/<crate>/src/**/*.rs` の変更ファイルを crate ごとにまとめる。`_test.rs` で終わるファイルは試験として扱う。試行では PR 番号、head、ディレクトリ名順の crate の番号をジョブに与えた。各 crate の `Cargo.toml` からパッケージ名を読み、変異の候補を `--package` と `--file` で絞る。`--in-diff` が実際の変更行に重なるものを選ぶ。
2. 変更した `tests/*.rs` のファイル名を結合試験のターゲットにする。単体試験にも変更がある場合と、結合試験の変更がない場合は `--lib` を使う。候補が crate の `src/` 直下の実装1ファイルと、それが `#[path = "..."]` で結ぶ単体試験1ファイルだけなら、実装のファイル名から libtest のモジュールフィルタを作る。
3. 同じ crate の `specs/*.qnt` と試験ファイルに変更があり、試験ファイルに `#[ignore]` があれば `--include-ignored` を渡す。#959 の testkit は Quint CLI を使う再生2件が該当した。#919 では固定トレースを読む結合試験を実行した。

ラベル名は仮に `cargo-mutants` とした。`workflow_dispatch` のジョブにラベルの配列を与え、配列にこの名前があれば試験する。ラベルなしの対照では同じ #1051 に `ci` だけを与えた。

## 再現に使う設定

Ubuntu x86_64 の4 CPU ランナーで Rust 1.100.0 と cargo-mutants 27.1.0 を使った。ビルドは2並列で、インクリメンタルビルドを使った。試験対象の crate はデフォルト feature でビルドした。Quint CLI の試行では Node.js 22、PR の lockfile が指定する Quint 0.35.0、配布物と実行ファイルのハッシュを検証した Rust evaluator v0.8.0 を使った。

ジョブの上限は30分。最初のステップから25分を締め切りにし、終了シグナルから強制終了までの10秒もその枠に含めた。各変異のビルドの上限は480秒、試験の上限は120秒とした。

検査の前に `--list --json` で選択一覧を保存した。検出数は `outcomes.json` の `CaughtMutant` を数えた。未完了の変異は選択一覧から判定済みの名前を除いて求めた。

試行の定義は検証ブランチに置いた。 [実 PR 3本の workflow](https://github.com/fraktor-io/fraktor-rs/blob/ce1bba846e6d394cd2992df5f6eff9317e7fa79e/.github/workflows/ci.yml#L520) · [75秒の対照の workflow](https://github.com/fraktor-io/fraktor-rs/blob/22eff6134f6f74eb10bc7e6910920c77a7f36d8d/.github/workflows/ci.yml#L520) · [ブランチ CI の手順](ci-branch-run.md)

```sh
gh workflow run ci.yml -R fraktor-io/fraktor-rs --ref probe/1057-labeled-cargo-mutants -f jobs=cargo-mutants
gh workflow run ci.yml -R fraktor-io/fraktor-rs --ref probe/1057-mutants-cutoff -f jobs=cargo-mutants
```

再実行した場合は、コマンドが表示する run URL の末尾の番号を `RUN_ID` に設定する。run が完了したら、その番号を指定して成果物を取得する。

```sh
gh run download "$RUN_ID" -R fraktor-io/fraktor-rs
```

この報告で参照した実測時の成果物は、次の run ID で取得できる。

```sh
gh run download 47376340054 -R fraktor-io/fraktor-rs
gh run download 47377567445 -R fraktor-io/fraktor-rs
```
