# #1007 cargo-mutants の実測

`fraktor-actor` の `CounterMatrix` で、cargo-mutants の検出結果と、手で選んだ変異を用いる既存の試験を比べた。CI に追加する価値と、1 回の実行にかかる時間を調べた。 [#1007](https://github.com/fraktor-io/fraktor-rs/issues/1007)

**オーナー裁定は「追加」。** 初回は `CounterMatrix` の `std` 単体試験を、1ジョブの `workflow_dispatch` で実行する。単体試験で36件中34件を検出し、2件はコンパイルできなかった。計測は各設定1回なので、導入はこの範囲に固定した試行とする。 [導入 issue #1016](https://github.com/fraktor-io/fraktor-rs/issues/1016)

## 変異の件数と時間

6ジョブとも `ea76dd10ac9c2d89ea731e51d62176b2a8dbc3f0` を検査した。対象ファイルは `crates/fraktor-actor/src/kernel/util/frequency_sketch/counter_matrix.rs`。Ubuntu の x86_64 ランナーで Rust と Cargo の 1.100.0、cargo-mutants の 27.1.0 を使った。ホスト向けの各ジョブで、変異なしのビルドと試験を行い、同じ引数で変異を1件ずつ検査した。 [ブランチ CI](https://github.com/fraktor-io/fraktor-rs/actions/runs/47312172726)

| 設定 | 生成 / 検査 | caught | missed | timeout | unviable | 変異なし（ビルド＋試験） | cargo-mutants 全体 | ジョブの実時間 | run |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `std`、単体試験、1ジョブ | 36 / 36 | 34 | 0 | 0 | 2 | 84.49 秒 | 754.84 秒 | 767 秒 | [std](https://github.com/fraktor-io/fraktor-rs/actions/runs/47312172726/job/144970018151) |
| 同じ設定、シャード 0/2 | 18 / 18 | 18 | 0 | 0 | 0 | 95.56 秒 | 443.23 秒 | 457 秒 | [0/2](https://github.com/fraktor-io/fraktor-rs/actions/runs/47312172726/job/144970018160) |
| 同じ設定、シャード 1/2 | 18 / 18 | 16 | 0 | 0 | 2 | 119.60 秒 | 548.51 秒 | 564 秒 | [1/2](https://github.com/fraktor-io/fraktor-rs/actions/runs/47312172726/job/144970018059) |
| `std`、単体試験＋Quint の再生 | 36 / 36 | 34 | 0 | 0 | 2 | 111.10 秒 | 1097.00 秒 | 1124 秒 | [std-mbt](https://github.com/fraktor-io/fraktor-rs/actions/runs/47312172726/job/144970018144) |
| ホストで `--no-default-features` | 36 / 36 | 34 | 0 | 0 | 2 | 107.86 秒 | 926.32 秒 | 957 秒 | [host-no-default](https://github.com/fraktor-io/fraktor-rs/actions/runs/47312172726/job/144970018240) |
| `thumbv7em-none-eabihf`、`--check` | 36 / 0 | 0 | 0 | 0 | 0 | 10.63 秒（失敗） | 11.58 秒 | 34 秒 | [thumbv7em](https://github.com/fraktor-io/fraktor-rs/actions/runs/47312172726/job/144970017774) |

`caught` は試験の失敗、`missed` は試験の成功、`timeout` は時間切れ、`unviable` は変異を入れた状態でのコンパイル失敗。検査件数には `unviable` も含む。`thumbv7em` は変異なしで失敗し、検査件数は0だった。

単体試験の1ジョブと2シャードで、36件の変異と個別の判定がすべて一致した。2シャードは最初のジョブ開始から最後の終了まで9分25秒で、1ジョブの12分47秒より3分22秒短かった。ランナー時間の合計は12分47秒から17分01秒へ4分14秒増えた。変異なしのビルドと試験の合計も84.49秒から215.16秒へ増えた。変異ごとのビルドの合計は1ジョブで666.93秒、2シャードで771.96秒だった。ジョブを増やした際の費用には、各ランナーでの準備と基準のビルドが含まれる。

1ジョブでは変異ごとの再ビルドだけで cargo-mutants の実行時間の約88%を使った。変異後の試験フェーズはコンパイルできた34件で合計2.76秒だった。Quint の再生を含めると、試験フェーズの合計は224.18秒、ジョブは18分44秒だった。比較用の6ジョブ全体では、起動から最後の終了まで18分48秒、ランナー時間の合計は65分03秒だった。

## missed の内訳

| 設定 | 試験の弱さが確認できた `missed` | 等価と確認できた `missed` | 確認結果 |
|---|---:|---:|---|
| `std`、1ジョブと2シャード | 0 | 0 | どちらもコンパイルできた34件をすべて検出した。分類する `missed` はなかった。 |
| `std`＋Quint の再生 | 0 | 0 | 同じ34件を検出した。 |
| ホストで `--no-default-features` | 0 | 0 | 同じ34件を検出した。試験用の依存が `std` を有効にした。 |

`unviable` の2件は `as u32` に続く `>>` を `<<` に変えたもの。Rust は `<<` を型引数の開始として読んだ。これはコンパイルエラーなので、両方とも試験の検出件数には含めない。 [シャード1の成果物](https://github.com/fraktor-io/fraktor-rs/actions/runs/47312172726/artifacts/15830295653)

## 手で選ぶ負の対照との照合

`rust_rejects_the_broken_counter_models` は、`.qnt` の4種類の壊れたモデルからトレースを作り、それぞれが破る状態項目の差で Rust が再生を拒むことを確かめる。通常の基準では単体試験25件が通り、Quint を使う4件は `ignored` だった。`--include-ignored` を加えた基準では、この負の対照と、`frequency_sketch_narrow_mbt`、`frequency_sketch_wide_mbt`、`frequency_sketch_model_matches_rust` を含む29件が通った。 [再生試験のソース](../../crates/fraktor-actor-kernel/src/kernel/collections/frequency_sketch/frequency_sketch_mbt_test.rs) · [再生付きジョブの成果物](https://github.com/fraktor-io/fraktor-rs/actions/runs/47312172726/artifacts/15830781243)

コンパイルできた変異34件では、正しいモデルを再生する3試験がすべて失敗した。負の対照を再生する試験は、そのうち27件で失敗した。通常の単体試験だけでも34件を検出した。以下の4つの退行と同じ変更は、自動生成の36件には含まれなかった。

| 手で選んだ退行 | 拒否を判定する差 | 自動変異との対応 |
|---|---|---|
| `noOddAdjust`。奇数カウンタの分を行の合計から引かない | `row_sizes` | 139行の `&` を `\|` または `^` にした変異は、奇数の数え方を変える。奇数の補正だけを省く変異は生成されなかった。 |
| `noSaturation`。最大値に達したカウンタも増やす | `counters` | 110行の `==` を `!=` にした変異は、最大値での加算を許し、最大値未満の加算も止める。飽和の判定だけを省く変異は生成されなかった。 |
| `staleSize`。リセット後の全体の大きさを更新しない | `updated_size` | `reset` 全体を空にした変異は、カウンタの半減も省く。`updated_size` の代入だけを省く変異は生成されなかった。 |
| `firstRowSize`。最大の行の代わりに先頭行の大きさを使う | `updated_size` | `max()` を先頭行の取得に変える変異は生成されなかった。 |

110行の比較を反転した変異では、単体試験6件が失敗した。`a_width_narrower_than_a_word_places_counters_as_the_original` も失敗しており、失敗件数から飽和の退行だけを検出したとは言えない。 [シャード0の成果物](https://github.com/fraktor-io/fraktor-rs/actions/runs/47312172726/artifacts/15830295399)

#177 は、Rust に同じ退行を手で入れた試験の結果も記録している。先頭行を使う変異は、当時の原典のケース22件と PBT 4件を通過した。JVM の値と照合する単体試験3件が落ち、Quint は `rowSizesWithinSize` の違反を出した。 [#177 の実測](issue-177-frequency-sketch.md#4-状態遷移と-quint)

表にある4つの退行の再生、手で選ぶ負の対照、Quint の不変条件検査は引き続き使う。#980 は、watcher への通知を省くと、`Terminate` の直後にモデルと Rust の `notices` が両方0になることを再現した。別の項目 `watching` の差だけでは、負の対照を拒んだと判定できない。`caught` が示すのは、その変異で試験が失敗したことまでである。 [#980 の RED](https://github.com/fraktor-io/fraktor-rs/pull/980)

## feature とターゲット

ホストでは `--no-default-features` を指定しても、試験用依存の `fraktor-testkit` が `fraktor-actor` の既定 feature を有効にした。`cargo tree -e features -i fraktor-actor` と単体試験をビルドした rustc の `--cfg 'feature="std"'` の両方で確認した。36件の判定は通常設定と一致した。ホストで `std` を無効にした試験には、`std` を引き込まない依存構成が要る。 [ホストでの成果物](https://github.com/fraktor-io/fraktor-rs/actions/runs/47312172726/artifacts/15829453566) · [Cargo の feature 解決](https://doc.rust-lang.org/cargo/reference/resolver.html#feature-resolver-version-2)

`thumbv7em-none-eabihf` では `cargo check --locked -p fraktor-actor --lib --no-default-features --target thumbv7em-none-eabihf` が6.04秒で成功した。cargo-mutants の `--check` が起動した `cargo check --tests` では、試験の依存で `std` が必要になった。変異なしの基準で `getrandom` と `serde_core` が E0463 になり、変異の検査は0件だった。この基準の失敗が probe 全体の失敗理由だった。 [CI ログ](https://github.com/fraktor-io/fraktor-rs/actions/runs/47312172726/job/144970017774) · [cargo-mutants 27.1.0 の Cargo 引数](https://github.com/sourcefrog/cargo-mutants/blob/v27.1.0/src/cargo.rs#L108-L126)

ホストの `--no-default-features` は `std` が有効な状態で試験を実行し、`thumbv7em` の変異は基準の失敗で実行に進まなかった。この2設定で、`no_std` の変異検査を実行できた件数は0だった。

## 導入する手動ジョブ

#1016 で、`fraktor-actor` の `CounterMatrix` 1ファイルに対して `std` の単体試験を実行する、非必須の `workflow_dispatch` を1ジョブで追加する。`locate` では、自動生成した10件のうち9件を試験が検出した。Quint モデルはビット位置を任意に与えるので、`locate` の計算を変えてもモデルの不変条件では検出できない。 [位置の扱い](issue-177-frequency-sketch.md#4-状態遷移と-quint)

ジョブは変異ごとの結果、差分、試験ログを成果物として保存する。新しい checkout で `--in-place` を使い、変異を1件ずつ検査する。初回は任意で実行するため、ランナー時間の合計が少ない1ジョブを既定とする。 [cargo-mutants の分割](https://mutants.rs/shards.html)

PR ごとの自動実行と、定時の全体計測は、`kernel/dispatch/mailbox` など状態を持つ別の対象で、変異の検出内訳とランナー時間を測ってから判断する。PR ごとの案は `--in-diff` で変更行に重なる変異を選ぶ。定時の全体計測は別の `schedule` 起動で扱う。 [cargo-mutants の差分指定](https://mutants.rs/in-diff.html)

#922 は必須の再生が実際に選ばれるかを照合する。#923 は、対象 ID ごとに正の再生と狙った負の対照の証拠を求める。#924 は、バグを閉じる PR とマージキューで、そのバグに対応する証拠を照合する。cargo-mutants の集計は、追加の試験を探す調査に使う。 [#922](https://github.com/fraktor-io/fraktor-rs/issues/922) · [#923](https://github.com/fraktor-io/fraktor-rs/issues/923) · [#924](https://github.com/fraktor-io/fraktor-rs/issues/924)

## 計測方法と範囲

- ホスト側は `--lib` を指定し、`kernel::util::frequency_sketch::` で試験を選んだ。`std-mbt` では Quint 0.35.0 と Rust evaluator v0.8.0 を入れ、libtest の `--include-ignored` を渡した。この絞り込みの実測値には `frequency_sketch_spec`、`frequency_sketch_property_test`、`frequency_sketch_allocation_test` が含まれない。 [#177 の試験配置](issue-177-frequency-sketch.md#1-何をどう変えたか)
- 各ジョブは新しいランナーから開始した。`CARGO_BUILD_JOBS=2` と `CARGO_INCREMENTAL=1` を設定した。ビルドの時間上限は1回480秒、試験は75秒、ジョブは40分。変異なしの時間は `outcomes.json` のフェーズ時間の合計。cargo-mutants 全体の時間は `/usr/bin/time -p` の `real`。ジョブの実時間は GitHub の `started_at` から `completed_at` までで、準備と成果物の保存も含む。
- 試行は各設定1回。同じファイルでの待ち時間とランナー時間の目安として使う。ほかのファイルや PR での時間は別途確認する。
- 下のコマンドで計測を起動できる。各ジョブの成果物から `mutants.json`、`outcomes.json`、変異の差分、試験ログを取得できる。 [probe の workflow](https://github.com/fraktor-io/fraktor-rs/blob/ea76dd10ac9c2d89ea731e51d62176b2a8dbc3f0/.github/workflows/ci.yml#L31-L143)

```sh
gh workflow run ci.yml -R fraktor-io/fraktor-rs --ref probe/1007-cargo-mutants -f jobs=mutation-probe
gh run download 47312172726 -R fraktor-io/fraktor-rs --pattern 'mutation-probe-*'
```
