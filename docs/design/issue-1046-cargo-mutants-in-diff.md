# #1046 変更行に限定した cargo-mutants の手動試行

PR で cargo-mutants を自動起動するかを判断するため、変更行に重なる変異だけを検査する手動のブランチ CI を2ケースで流した。4回の run で、どちらのケースも1ジョブ4〜7分で終わり、選んだ変異はすべて検出した。打ち切りの訓練では、未完了の件数と成果物が残ることと、変異の残ったソースを片づけの段で戻せることを確かめた。 [#1046](https://github.com/fraktor-io/fraktor-rs/issues/1046) · [#1018 の実測](issue-1018-mailbox-status-cargo-mutants.md) · [#1007 の実測](issue-1007-cargo-mutants.md)

## 推奨（オーナー裁定待ち）は「ラベルで起動する非必須ジョブを次に試す」

この段は推奨で、オーナー裁定を待っている。全 PR での自動起動はまだ入れない。次の段として、ラベルを付けた PR だけで動く非必須のジョブを試すことを勧める。試行の範囲は [#1057](https://github.com/fraktor-io/fraktor-rs/issues/1057) に切り出した。

- **時間は PR で回せる大きさだった。** 4回の run で、ジョブは3分40秒〜6分50秒だった。固定費は基準のビルドの86〜124秒で、変異1件あたりのビルドは8〜44秒だった。
- **入力は手で選んだ。** 対象ファイル、試験フィルタ、Quint 再生の有無は、ケースごとに人が決めた。PR の差分からこれらを導く方法は、まだ測っていない。フィルタなしでは、変異ごとに `fraktor-actor` の lib の試験約1010件が流れる。そのときの1件あたりの試験時間は測っていない。
- **差分は小さかった。** 2ケースの差分は5行と11行だった。今回の時間からの推定では、1ジョブで検査できるのは `MailboxStatus` 型（1件約37〜48秒）で約28〜36件、`CounterMatrix` 型（1件平均約17〜19秒）で約70件になる。cargo-mutants の持ち時間約1480秒から基準の約90〜145秒を引き、1件の時間で割った。どちらも推定で、これを超える PR では打ち切りが起きる。打ち切っても記録は残るが、未完了の変異は判定されない。

#1057 の試行でも、実行の定義は検証のブランチだけに置き、main への接続と必須化は範囲の外とする（レビュー判断）。使い捨ての作業ツリーかジョブで流し、後片付けが終わらなくても作業が残らないようにする。測るのは、差分から対象のファイル・試験・Quint の再生を選ぶ条件、実行の時間、未完了の識別。受け入れの条件は、打ち切りの後にソースが候補と一致すること。この PR は文書だけを足す。

## 2ケースの結果

4回とも、選んだ変異はすべて `caught` だった。4回目は #1053 のマージの後の main の上で測った。`missed`、`timeout`、`unviable` は0件、未完了も0件だった。

| ケース | 試験 | run | 選択 | 判定 | 未完了 | 基準（ビルド＋試験） | 変異のビルド計 | 変異の試験計 | cargo-mutants 全体 | ジョブ |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| CounterMatrix | 通常 | [1回目](https://github.com/fraktor-io/fraktor-rs/actions/runs/47347321602/job/145090320067) | 7 | 7 | 0 | 102.88＋0.10 | 134.39 | 0.71 | 238.90 | 4分14秒 |
| CounterMatrix | 通常 | [2回目](https://github.com/fraktor-io/fraktor-rs/actions/runs/47349414060/job/145097617719) | 7 | 7 | 0 | 92.03＋0.10 | 122.26 | 0.36 | 215.45 | 3分50秒 |
| CounterMatrix | 通常 | [3回目](https://github.com/fraktor-io/fraktor-rs/actions/runs/47351356979/job/145104348640) | 7 | 7 | 0 | 92.43＋0.10 | 123.00 | 0.36 | 216.60 | 3分59秒 |
| CounterMatrix | 通常 | [4回目（#1053 の後）](https://github.com/fraktor-io/fraktor-rs/actions/runs/47352650021/job/145108871354) | 7 | 7 | 0 | 85.96＋0.05 | 118.69 | 0.51 | 205.77 | 3分40秒 |
| MailboxStatus | Quint 再生付き | [1回目](https://github.com/fraktor-io/fraktor-rs/actions/runs/47347321602/job/145090319598) | 5 | 5 | 0 | 99.21＋15.23 | 125.76 | 67.14 | 308.23 | 5分35秒 |
| MailboxStatus | Quint 再生付き | [2回目](https://github.com/fraktor-io/fraktor-rs/actions/runs/47349414060/job/145097616778) | 5 | 5 | 0 | 97.57＋12.93 | 123.94 | 56.73 | 291.89 | 5分23秒 |
| MailboxStatus | Quint 再生付き | [3回目](https://github.com/fraktor-io/fraktor-rs/actions/runs/47351356979/job/145104348104) | 5 | 5 | 0 | 97.97＋14.86 | 124.81 | 66.00 | 304.65 | 5分25秒 |
| MailboxStatus | Quint 再生付き | [4回目（#1053 の後）](https://github.com/fraktor-io/fraktor-rs/actions/runs/47352650021/job/145108872159) | 5 | 5 | 0 | 123.81＋19.35 | 154.78 | 87.15 | 386.03 | 6分50秒 |

時間の単位は、ジョブの列を除いて秒。ジョブは GitHub Actions の `started_at` から `completed_at` まで。run の作成から最後のジョブの終了までは、1回目が8分48秒、2回目が5分47秒、3回目が5分35秒、4回目が14分19秒だった。4回目はジョブの開始まで7分25秒〜8分14秒待った。待ち時間はランナーの空きで大きく変わる。

同じファイル全体を検査した過去の実測と比べると、選ぶ変異と時間は次のように減った。

| ケース | ファイル全体 | 変更行だけ |
|---|---|---|
| CounterMatrix | 36件。1ジョブで cargo-mutants 754.84秒、ジョブ12分47秒（#1007） | 7件。205.77〜238.90秒、ジョブ3分40秒〜4分14秒 |
| MailboxStatus（Quint 再生付き） | 77件。3シャードで cargo-mutants 計5314.98秒、ランナー時間89分49秒（#1018） | 5件。291.89〜386.03秒、ジョブ5分23秒〜6分50秒 |

固定費は基準のビルドで、打ち切りの訓練を含むどのジョブでも86〜132秒かかった。変異のビルドは、`CounterMatrix` では1件目と3件目が約40秒、残りが約9秒だった。`MailboxStatus` では5件とも約25〜31秒だった。4回目の `MailboxStatus` は、基準・変異とも他の回より2〜3割遅かった。同じ設定でもランナーによって時間が変わる。

## 選んだ変異は差分と過去の生成物で一致した

`--in-diff` が選んだ変異を、過去のファイル全体の生成物から行で絞った結果と照らした。

- `MailboxStatus`：#1018 の77件のうち、61〜65行に重なるのは63行の5件だった。今回の5件と、名前・位置・置き換えが一致した。 [#1018 の run](https://github.com/fraktor-io/fraktor-rs/actions/runs/47330234615)
- `CounterMatrix`：#1007 の36件のうち、106〜116行に重なるのは107・108・110・113行の7件だった。今回の7件と一致した。#1007 の対象ファイルと今の main のファイルは、同じ blob `03ba835f` である。 [#1007 の run](https://github.com/fraktor-io/fraktor-rs/actions/runs/47312172726)

## 検出した試験

`MailboxStatus` の5件は、どれも Quint の再生か MBT の試験で失敗した。`is_scheduled()` が常に `false` を返す変異では、`#[ignore]` 付きの `mailbox_scheduling_mbt` と `mailbox_scheduling_mbt_rejects_each_mutant` の2件だけが失敗した。#1018 の通常試験はこの変異を見逃していた。残りの4件では、無視されない `routed_startup_mbt_test::enqueue_before_scheduling_invalidates_an_older_empty_observation` も失敗した。どの失敗も試験の判定で、時間切れではない。

`CounterMatrix` の7件は、`fast_frequency_sketch` と `frequency_sketch_value` の単体試験6件が失敗して検出した。

基準で流れた試験は、`MailboxStatus` が `kernel::dispatch::mailbox` に一致する42件（`--include-ignored` で無視は0件）、`CounterMatrix` が `kernel::util::frequency_sketch::` に一致する25件（Quint を使う4件は `ignored`）だった。

## 打ち切りの訓練

`MailboxStatus` に cargo-mutants の持ち時間を215秒とするケースを足し、打ち切りの経路を流した。 [訓練のジョブ](https://github.com/fraktor-io/fraktor-rs/actions/runs/47349414060/job/145097617353) · [成果物](https://github.com/fraktor-io/fraktor-rs/actions/runs/47349414060/artifacts/15849317417)

- 記録は残った。`summary.json` は選択5、判定1、未完了4、215.01秒、終了コード137を示した。`outcomes.json` には基準と1件目の結果が入っていた。
- 成果物は保存された。ログ、`outcomes.json`、`debug.log` がある。
- `/usr/bin/time` の `real` は215.01秒で、`timeout --signal=INT` の直後に cargo-mutants が止まった。終了コードは137で、2件目の変異のビルド中だった。
- `--in-place` のため、変異を入れたままのソースが作業ツリーに残った（`tree-after.txt` に `M crates/fraktor-actor/src/kernel/dispatch/mailbox_status.rs`）。次の節の片づけの段で、記録してから戻す。
- ジョブは失敗で終わる。打ち切りを成功に見せないためで、非必須のジョブなので問題はない。

1回目の run の集計は、判定数を `outcomes.json` の `total_mutants` から取っていた。2回目からは、`outcomes` の中の基準以外の件数で数えた。打ち切りの訓練でも `total_mutants` は1で、判定した件数と同じだった。2つの数え方は、どの run でも同じ値になった。

## 打ち切りの後の片づけ

cargo-mutants は `--in-place` で作業ツリーのソースを書き換えて検査する。途中で止めると、そのときの変異が戻されずに残る。訓練では、2件目の変異（63行の `is_scheduled()` が常に `false` を返す）が入ったまま止まった。そのまま後の段でソースを使うと、変異の入ったコードをビルドや検査に使ってしまう。

そこで、変異の段の直後に、成否を問わず動く片づけの段を置く。手順は次のとおり。

1. `git status --porcelain -- crates Cargo.lock` を `tree-after.txt` に書く。
2. 差分があれば、`git diff -- crates Cargo.lock` を `left-mutant.diff` に書く。そのあと `git checkout -- crates Cargo.lock` で戻す。
3. `git diff --exit-code -- crates Cargo.lock` で、戻ったことを確かめる。戻らなければこの段が失敗する。
4. 戻した後の `git status --porcelain` を `tree-restored.txt` に書く。

片づけの段は `if: always()` で動かす。変異の段が打ち切りで失敗しても、片づけは必ず走る。集計と成果物の保存はその後に置く。変異の段が正常に終わった場合は、変異の段の中で作業ツリーが元のままかを確かめる。差分が残っていれば、cargo-mutants の不具合として段を失敗させる。打ち切りのときのジョブの終了コードは、cargo-mutants のもの（124 か 137）のままにする。

この段を probe ブランチに足し、3ケースを流し直して確かめた。 [run 47351356979](https://github.com/fraktor-io/fraktor-rs/actions/runs/47351356979) · [打ち切りの成果物](https://github.com/fraktor-io/fraktor-rs/actions/runs/47351356979/artifacts/15850885516)

| ケース | 変異の段 | 片づけの段 | `tree-after.txt` | `tree-restored.txt` | 集計 |
|---|---|---|---|---|---|
| MailboxStatus-cutoff | 失敗（137） | 成功 | `M …/mailbox_status.rs` | 空 | 選択5、判定1、未完了4 |
| MailboxStatus | 成功 | 成功 | 空 | 空 | 選択5、判定5、未完了0 |
| CounterMatrix | 成功 | 成功 | 空 | 空 | 選択7、判定7、未完了0 |

打ち切りのケースの `left-mutant.diff` には、残っていた変異（63行を `false` に置き換えたもの）がそのまま入っていた。片づけの後の段（集計と成果物の保存）も成功した。

ローカルの作業ツリーで `--in-place` を使うと、打ち切りや Ctrl-C（訓練と同じ SIGINT）で同じことが起きうる。未コミットの変更がある作業ツリーでは使わない。使った後は `git status` で変異が残っていないかを確かめる。

## 時間切れの7件と #1053

#1018 で時間切れになった7件は、`mailbox_status.rs` の30・85・98行にある。今回の差分（61〜65行）には入らず、保留のまま。時間切れの間に実行中だった並行試験 `a_mailbox_on_std_locks_handles_every_message_from_many_senders_once` は、今回の `MailboxStatus` の全ジョブでも流れ、基準と各変異で時間内に終わった。1〜3回目は #1053 を含まない main（`6c97aa518`）の上で測った。#1053 がマージされたので、probe に main（`d5488bdb8`）を取り込み、4回目を測った。結果は同じく全件 `caught` で、並行試験も時間内に終わった。対象の2ファイルの blob は変わっていない。

## 計測方法

2つのケースとも、実際の PR が足したコードを差分として固定した。

| ケース | 元の PR | 固定した差分 | 対象 | 試験フィルタ |
|---|---|---|---|---|
| CounterMatrix | [#205](https://github.com/fraktor-io/fraktor-rs/pull/205)（base `a73c1bdf`、head `9c4b8108`） | `increment` メソッドの11行 | `crates/fraktor-actor/src/kernel/util/frequency_sketch/counter_matrix.rs` | `kernel::util::frequency_sketch::` |
| MailboxStatus | [#612](https://github.com/fraktor-io/fraktor-rs/pull/612)（base `2b4b4964`、squash でできた main の `06b3ab0c`） | `is_scheduled` を足した5行 | `crates/fraktor-actor/src/kernel/dispatch/mailbox_status.rs` | `kernel::dispatch::mailbox` |

`MailboxStatus` の差分は、#612 の `mailbox_status.rs` の差分そのもの。行番号も今の main と同じで、ファイルの blob は `06b3ab0c` から変わっていない。

`CounterMatrix` の差分は、PR の差分そのままではない。#205 は118行のファイル全体を旧パス `kernel/frequency_sketch/` に足した。全体を差分にすると36件すべてが選ばれ、ファイル指定と変わらない。そこで #205 が足した `increment` だけを取り出し、今のパスと行番号（106〜116行）に置き直した。メソッドの本文は、#205 の head と今の main でバイト単位で同じである。

ジョブは、変更行を `--in-diff` に、対象ファイルを `--file` に渡す。どちらも満たす変異だけを検査する。差分は `git apply --reverse --check` で今のソースに当たることを確かめ、対象ファイルの blob も照合した。 [cargo-mutants の差分指定](https://mutants.rs/in-diff.html)

各ジョブは Ubuntu x86_64 の4 CPU ランナー（イメージ `20261129.15.1`）で動かした。ツールは Rust と Cargo 1.100.0、cargo-mutants 27.1.0、Quint 0.35.0、Rust evaluator v0.8.0。設定は `CARGO_BUILD_JOBS=2`、`CARGO_INCREMENTAL=1`、`--in-place`、`--locked --lib --features std`、試験の上限75秒、ビルドの上限480秒。`MailboxStatus` は libtest に `--include-ignored` を渡した。

ジョブの上限は30分。開始から25分を cargo-mutants の締め切りとし、残りの5分を集計と成果物の保存に充てる。

| run | probe の SHA | 内容 |
|---|---|---|
| [47347321602](https://github.com/fraktor-io/fraktor-rs/actions/runs/47347321602) | `ce9c7081f` | 2ケース。成果物：[CounterMatrix](https://github.com/fraktor-io/fraktor-rs/actions/runs/47347321602/artifacts/15848281875) · [MailboxStatus](https://github.com/fraktor-io/fraktor-rs/actions/runs/47347321602/artifacts/15850465075) |
| [47349414060](https://github.com/fraktor-io/fraktor-rs/actions/runs/47349414060) | `d2b556ad2` | 2ケースの再走と打ち切りの訓練。判定数を `outcomes` の件数で数えた。成果物：[CounterMatrix](https://github.com/fraktor-io/fraktor-rs/actions/runs/47349414060/artifacts/15848337823) · [MailboxStatus](https://github.com/fraktor-io/fraktor-rs/actions/runs/47349414060/artifacts/15850467536) · [打ち切り](https://github.com/fraktor-io/fraktor-rs/actions/runs/47349414060/artifacts/15849317417) |
| [47351356979](https://github.com/fraktor-io/fraktor-rs/actions/runs/47351356979) | `49335d9d3` | 打ち切りの後の片づけの段を足して、3ケースを流し直した。成果物：[CounterMatrix](https://github.com/fraktor-io/fraktor-rs/actions/runs/47351356979/artifacts/15850579557) · [MailboxStatus](https://github.com/fraktor-io/fraktor-rs/actions/runs/47351356979/artifacts/15849194350) · [打ち切り](https://github.com/fraktor-io/fraktor-rs/actions/runs/47351356979/artifacts/15850885516) |
| [47352650021](https://github.com/fraktor-io/fraktor-rs/actions/runs/47352650021) | `5036428f2` | #1053 のマージの後の main を取り込み、3ケースを流し直した。成果物：[CounterMatrix](https://github.com/fraktor-io/fraktor-rs/actions/runs/47352650021/artifacts/15850834320) · [MailboxStatus](https://github.com/fraktor-io/fraktor-rs/actions/runs/47352650021/artifacts/15851183950) · [打ち切り](https://github.com/fraktor-io/fraktor-rs/actions/runs/47352650021/artifacts/15851091557) |

ジョブの定義は probe ブランチの `ci.yml` にだけ置いた。 [試行の workflow](https://github.com/fraktor-io/fraktor-rs/blob/49335d9d39cd7f77f676177a26588ce1cfb1ac38/.github/workflows/ci.yml#L520-L724)

```sh
gh workflow run ci.yml -R fraktor-io/fraktor-rs --ref probe/1046-mutants-in-diff -f jobs=cargo-mutants
gh run download 47351356979 -R fraktor-io/fraktor-rs
```
