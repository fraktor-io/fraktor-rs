# ブランチだけで CI を流す

> **現在の仕組み（`main`、2026-12-19）。** `main` のマージキューは無効である（#1244）。PR は必須チェックが緑になり、会話がすべて解決すると auto-merge（`gh pr merge --auto --squash`）で入る。この文書が書く `merge_group` の run はもう起きない。各ジョブがイベントごとにどのランナーで流れるかは、`xtask workflow-route render` がルーティング表から生成する（#1319）。重い検査は `main` で 1 時間に 1 回流れる（`ci.yml` と `lean-verify.yml` の schedule）。ただし platform のジョブ（Windows、`id-allocator`、link check の macOS の行）は 03:17 UTC の run でだけ流れる。GitHub がその schedule をまばらにしか届けない間は、`main` への 1 時間ごとの `workflow_dispatch` の run が代わりを務める（#1349）。Lean Verify は対象ごとに 1 ファイルの `tools/lean/targets/<Name>.json` を読む。
>
> **issue の番号。** `legacy-N` の形の参照は、このリポジトリを 2026-12-14 に作り直す前の tracker の issue や PR の番号である。ここでは解決しないので、ラベルとしてだけ残す。

PR はマージするために作る。検証のために PR を作らず、必要なときだけ作業ブランチに対して `.github/workflows/ci.yml` を手動で流す（`workflow_dispatch`）。

なお、修正前の RED 確認のためだけの `probe/*` ブランチは作らない（オーナー指示 2026-12-05）。状態遷移・順序・ロック・再入・並行処理に関わる修正では、同一 PR に Rust の MBT 再生と負の対照（修正前の振る舞いを表す壊した版を退ける）を入れることが必須であり（[docs/guides/testing-and-verification.md](../guides/testing-and-verification.md) §3）、状態を持たない修正は通常の回帰試験で示す。

## 流し方

```sh
gh workflow run ci.yml -R fraktor-io/fraktor-rs --ref <ブランチ> -f jobs=check
```

`jobs` には `all`（既定）・`check`・`quint`・`no-std-reentry`・`kernel-no-std`・`id-allocator`・`execution-host-link-check`・`embedded-link-check`・`fsm-timer-scan-coverage`・`condition-one-coverage`・`windows`・`cargo-mutants`・`bug-pr-mbt`・`ignored-tests` のどれかを渡す。`quint` は、仕様の検査（2 shard）・MBT・フィクスチャの検査（3 shard）・変異の検査のジョブを並べて流す。`-f runner=fraktor` を付けると、`quint` を自前のランナーで流す（既定は `ubuntu-latest`。所要の計測用、legacy-2541。`quint-parts` は常に `ubuntu-latest`、#1066）。`embedded-link-check` は、組み込みのバイナリを `-Tfraktor-ext.x` でリンクし、`library_extension!` の登録がフラッシュに置かれることを検査する。`fsm-timer-scan-coverage` は、FSM のタイマ取り消しで走査した行数を検査する。`cargo-mutants`・`bug-pr-mbt`・`ignored-tests` の3つは `jobs=all` および通常の PR / `merge_group` / `push` CI には含まれない手動専用ジョブであり、`bug-pr-mbt` では対象 PR をスペース区切りで渡す `-f pr_numbers="<PR番号>"` が必須である（空だとエラーになる）。通常の PR CI（`Main PR CI` 経由の `ci.yml`）では全通常ジョブ（`check`・`quint` とその外の OS 固有・境界ジョブ）が走る一方、`merge_group` では核（`check`・`fast-gates`・`quint-parts`・`quint`・`Fraktor CI Gate`）だけを流す。`check` を選ぶと、Rust の段の `check` と、そこから分けた fast gates の `fast-gates` の2つのジョブが並んで走る。`jobs=all` は手動専用3ジョブを除く全通常ジョブを実行し、PR だけのステップや `quint` の差分絞り込みを適用せず Quint の全段を流す点が PR の run と異なる（下の「結果の読み方」参照）。手動の起動は、デフォルトブランチの ci.yml にこの定義があるときに使える。ブランチ側の ci.yml も読まれるので、古いブランチでは先に main を取り込む。

### cargo-mutants

`jobs=cargo-mutants` を選ぶと、`CounterMatrix` 1ファイルの変異を `fraktor-actor` の `std` 単体試験で検査する。`jobs=all` を含む通常の CI からは独立した手動ジョブである。

```sh
gh workflow run ci.yml -R fraktor-io/fraktor-rs --ref <ブランチ> -f jobs=cargo-mutants
gh run download <run ID> -R fraktor-io/fraktor-rs -n cargo-mutants-counter-matrix
```

対象は `tools/kernel-source-tests` の `kernel::collections::frequency_sketch::` に一致する試験である。`-f cargo_mutants_mbt=true` を付けると、通常の試験に加えて、通常は `#[ignore]` の Quint MBT の再生と負の対照も libtest の `--include-ignored` で実行する。MBT を含める実行では Node.js と Quint をインストールし、`.github/actions/quint-evaluator` で Rust evaluator を用意してから cargo-mutants を流す。既定の `false` では通常の試験だけを実行する。

```sh
gh workflow run ci.yml -R fraktor-io/fraktor-rs --ref <ブランチ> -f jobs=cargo-mutants -f cargo_mutants_mbt=true
```

変異を流す前に、ジョブは 2 つの段を通る。

`makers ci-cargo-mutants-baseline` が同じフィルタで基準の試験を 1 度流し、通った試験の件数と秒数、`cargo mutants --list` の変異の件数を出す。あわせて、カーネルの試験の一覧を書き出す。一覧の各試験には、このフィルタで選ばれるか（`mbt=true` なら無視された試験も含む）と、その試験の関数を定義するソースの最も長い `dilated` の待ちが付く。

`makers ci-cargo-mutants-plan` は、それを `workflows_domain::cargo_mutants` で判定する。試験 0 件、`-` で始まるフィルタ、フィルタなしの MBT は拒む。通れば、変異 1 件ごとの制限時間を決める。

- 制限時間は、基準の 5 倍（cargo-mutants が自分で基準を流すときと同じ）にする。
- ただし、「選ばれた試験の最も長い待ち × `FRAKTOR_TEST_TIME_FACTOR` + 20 秒」を下回らない（`raise_wait` と `minimum_timeout`）。変異が入った試験は、待ちを使い切ってから落ちることがある。基準が測る、試験が通る経路では、その待ちは見えない。
- 選ばれない試験の待ちは数えない。このため、`kernel::collections::frequency_sketch::` に絞ったこのジョブは、`mbt=true` でも MBT の 600 秒の待ちを背負わない。

制限時間が決まったら、ジョブの時間に収まるかを `budget_fault` で判定する。

- **時間枠。** ジョブの `timeout-minutes` から、計画を立てる時点までに使った時間と、成果物のアップロードの余白 5 分を引いた値である（`test_budget_secs`）。
  - `timeout-minutes` は、`CARGO_MUTANTS_BUDGET_JOB` が名指すジョブのものを、`GITHUB_WORKFLOW_REF` が指す workflow から読む。ジョブの時間は 1 か所にしか書かない。
  - 使った時間は、ジョブの最初の段 `Record the job's start` が `CARGO_MUTANTS_JOB_STARTED` に残した時刻から測る。
  - 開始の時刻が無いとき、未来のとき、ジョブの上限より前のときは、時刻を信用できないので計画を拒む。
- **変異 1 件の費用。** 基準の秒数に、基準の段が実測した増分の再ビルドの秒数を足した値である（`mutant_cost`）。基準の段は、試験の crate のルートの更新時刻を進めてから、`cargo test --no-run` の再ビルドを計る。
- **拒む起動。** 次のどれかに当たる起動は、変異を 1 件も流す前に拒む。
  - 変異 0 件。
  - 開始の時刻を信用できない。
  - 変異 1 件の制限時間だけで時間枠を超える。
  - 最大のシャードの変異数 × 変異 1 件の費用が時間枠を超える。
- **「制限時間 × 変異数」は規則にしない。** 制限時間を使い切るのは止まった変異だけで、ふつうの変異は再ビルドと基準の試験の時間で終わるからである。

`ubuntu-latest` で、このジョブを `mbt=true` で流して実測した値は、試験 30 件、基準 29 秒、変異 36 件、計画の前に使った時間 135 秒である。再ビルドを 9 秒とすると、36 × 38 秒 = 1368 秒で、時間枠の 2400 − 135 − 300 = 1965 秒に収まるので通る。同じ条件で変異が 52 件なら 1976 秒になり、40 分を超えるので拒まれる。この境目は `tools/xtask/xtask/tests/cargo_mutants.rs` と Quint の `cp-job-fits` と `cp-job-limit` で確かめる。

判定は `tools/lean/WorkflowsPolicy.lean` で証明する。`tools/xtask/tests/workflows_policy_mbt.rs` は、`tools/xtask/specs/workflows_policy.qnt` の `cp-*` の状態を、実際の `baseline` と `plan` の段に流して再生する。

成果物には対象 SHA とツールの版、cargo-mutants の経過時間と終了コード、変異ごとの判定、差分、試験ログが入る。見逃しやタイムアウトがあればジョブは失敗し、結果は成果物から確認できる。 legacy-1016

## 結果の読み方

```sh
gh run list -R fraktor-io/fraktor-rs --workflow ci.yml --branch <ブランチ> --event workflow_dispatch -L 1 --json url,headSha,conclusion
```

run 名は `CI branch run <ブランチ> <SHA> jobs=<jobs>` になる。落ちたときは `gh run view <id> --log-failed` で、狙った試験が狙った理由で落ちたかを確かめる。

PR の run とは次の点が違う。

- 試験するのはブランチの先端である。main との試験用マージは作らない。
- PR だけのステップ（試験用マージの親の検査、公開 API の追加の一覧）は飛ばす。
- 必須チェック（Fraktor CI Gate、Quint Verify Gate、Check unresolved comments）は出さない。出すのは main-pr-ci.yml・quint-verify.yml・review-thread-resolution.yml で、どれも手動の ci.yml では動かない。手動の結果は、PR とマージキューの判定に数えない。

## 段の前と後で試験を比べる

試験を動かす段（legacy-931 の S5、S6a、S6b、S9、S10）では、段の前（main）と後（ブランチ）で試験が1つも減っていないことを、2つの一覧で確かめる（`docs/design/issue-931-crate-split.md` §9.7）。比べるのは `scripts/compare_test_runs.py` である。

### 実際に流れた試験

main の run と、上の手順で流したブランチの run を比べる。main の run は、ブランチの分かれ目（`git merge-base origin/main HEAD`）の push の run を使う。ブランチは `jobs=all` で流す。main が先へ進むと、分かれ目の push の run が取り消されることがある。そのときは main をブランチに取り込み、新しい分かれ目の push の run と比べる。

```sh
gh run list -R fraktor-io/fraktor-rs --workflow ci.yml --branch main --event push --commit "$(git merge-base origin/main HEAD)" --json databaseId
python3 scripts/compare_test_runs.py runs --before-run <main の run> --after-run <ブランチの run> [--map <対応表>]
```

- 各試験を (job, step, 試験のバイナリ, 試験の名前) で数え、結果（ok、ignored、FAILED）も持つ。バイナリは `unittests src/lib.rs [fraktor_actor]` や `tests/x_test.rs [x_test]` のように、ハッシュを除いて書く。Windows のパスも同じ名前になる。doc の試験は `doc [crate]` で、名前から行番号を除く。
- 前にあって後に無い試験は `MISSING`、前に ok で後に ok でない試験は `CHANGED` と出て、終了コードが 1 になる。後で増えた試験は `--verbose` で出る。
- 試験の出力に割り込まれた行も読む。読んだ数がバイナリごとの `test result:` の数と合わないときは `PARSE` と出て、終了コードが 1 になる。
- `cargo test --quiet` の step は名前が出ないので、step の中の ok・ignored・FAILED の数だけを比べる。
- 保存したログ（`gh run view <id> --log` の出力）は `--before-log`、`--after-log` で渡せる。

### ソースの `#[test]`

```sh
python3 scripts/compare_test_runs.py sources --before-ref "$(git merge-base origin/main HEAD)" --after-ref HEAD [--map <対応表>]
```

- 行の全体が `#[test]` の行を、その後の `fn` の名前と合わせて (ファイル, 関数) で数える。checkout はせず、`git grep` と `git show` で読む。
- `macro_rules!` の中の `#[test]` は、マクロの断片の名前（`$name`）で1つと数える。展開された試験は、実際に流れた一覧の方に出る。
- 前にあって後に無いものは `MISSING` と出て、終了コードが 1 になる。どの条件の実際の一覧にも無いソースの試験は、理由を PR に書く。

### 動かした試験の対応表

試験を別のファイルや crate に動かすと名前が変わる。前の名前を後の名前に読み替える対応表を、タブ区切りで書いて `--map` に渡す。

```text
# 種別	前の名前	後の名前
ran	unittests src/lib.rs [fraktor_actor]::adaptor::x::tests::sends	tests/x_test.rs [x_test]::sends
source	crates/fraktor-actor/src/adaptor/x_test.rs::sends	crates/fraktor-actor/tests/x_test.rs::sends
ran	unittests src/lib.rs [fraktor_actor]::adaptor::*	unittests src/lib.rs [fraktor_actor_adaptor_std]::adaptor::*
```

- `ran` は実際に流れた試験（`バイナリ::名前`）、`source` はソースの試験（`ファイル::関数`）の読み替えである。
- `*` で終わる名前は、その前の部分で始まる名前をまとめて読み替える。後の名前も `*` で終える。
- 別の job や step に移った試験は、`place` の行で、前と後の場所も書く：`place	前の job	前の step	前の名前	後の job	後の step	後の名前`（7つの欄）。`place` の行は `ran` の行より先に照らす。legacy-950 で、kernel の単体試験が `check / cargo test` から `kernel-no-std` の job に移ったときに足した。
- 1つの run が流した試験の一覧は、`python3 scripts/compare_test_runs.py list --run <id>`（保存したログは `--log`）で出る。`--select` で名前の頭を絞れる。
- 対応表は、段の PR に置く（例：`docs/design/issue-931-s6a-test-moves.tsv`）。
