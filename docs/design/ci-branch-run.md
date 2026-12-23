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

`jobs` には `all`（既定）・`check`・`quint`・`no-std-reentry`・`kernel-no-std`・`id-allocator`・`execution-host-link-check`・`windows`・`bug-pr-mbt`・`ignored-tests` のどれかを渡す。`quint` は、仕様の検査（2 shard）・MBT・フィクスチャの検査（3 shard）・変異の検査のジョブを並べて流す。`-f runner=fraktor` を付けると、`quint` を自前のランナーで流す（既定は `ubuntu-latest`。所要の計測用、legacy-2541。`quint-parts` は常に `ubuntu-latest`、#1066）。`kernel-no-std` は短い Linux 検査 5 本（`kernel-no-std`、Linux の `execution-host-link-check`、組み込みバイナリを `-Tfraktor-ext.x` でリンクして `library_extension!` の配置を確かめる `embedded-link-check`、FSM タイマ取り消しの走査行数を確かめる `fsm-timer-scan-coverage`、`condition-one-coverage`）を 1 ジョブのステップとしてまとめて流す。`execution-host-link-check` は macOS（`macos-15-intel`）分だけを流し、Linux 分は `jobs=kernel-no-std` で流す。`bug-pr-mbt` と `ignored-tests` は `jobs=all` および通常の PR / `merge_group` / `push` CI には含まれない手動専用ジョブであり、`bug-pr-mbt` では対象 PR をスペース区切りで渡す `-f pr_numbers="<PR番号>"` が必須である（空だとエラーになる）。actor-kernel 全体の変異検査は `ci.yml` から分離した `.github/workflows/cargo-mutants.yml` の手動実行で行う。通常の PR CI（`Main PR CI` 経由の `ci.yml`）では全通常ジョブ（`check`・`quint` とその外の OS 固有・境界ジョブ）が走る一方、`merge_group` では核（`check`・`fast-gates`・`quint-parts`・`quint`・`Fraktor CI Gate`）だけを流す。`check` を選ぶと、Rust の段の `check` と、そこから分けた fast gates の `fast-gates` の2つのジョブが並んで走る。`jobs=all` は手動専用の 2 ジョブを除く全通常ジョブを実行し、PR だけのステップや `quint` の差分絞り込みを適用せず Quint の全段を流す点が PR の run と異なる（下の「結果の読み方」参照）。手動の起動は、デフォルトブランチの ci.yml にこの定義があるときに使える。ブランチ側の ci.yml も読まれるので、古いブランチでは先に main を取り込む。

### cargo-mutants

actor-kernel 全体の変異検査は、`ci.yml` から分離した独立の `.github/workflows/cargo-mutants.yml` を手動で流す。`jobs=cargo-mutants` はもう無い。

製品 PR の少ない時間に手動で起動する。シャードは PR の検査（`ci.yml` の `check`・`quint-parts`・`docs-check` など）と同じ GitHub ホスト型 Linux の同時実行の枠を使う。Free 枠は同時 20 ジョブなので、`max-parallel: 8` で同時に走るシャードを 8 台に抑え、12 台分を PR に残す。`cargo-mutants` の concurrency group により、run は 1 本ずつ流れ、2 回目の起動は先の run が終わるまで待つ。64 シャードを 8 台ずつ 8 回に分けて流すので、全体はシャード 1 台の所要時間の 8 倍ほどかかる。

所要時間の目安は次のとおりである。既定の実行では変異は 10713 件あり、1 シャードは最大 168 件になる（2026-12-19 の main で `cargo mutants --list` を数えた値）。手元の Mac（16 コア）での実測は、基準の試験 1657 件が 11 秒、変異 1 件（増分ビルドと試験）がおよそ 16 秒だった。`ubuntu-latest` は 4 コアで、`CARGO_BUILD_JOBS=2` と `FRAKTOR_TEST_TIME_FACTOR=3` で流すので、変異 1 件はその数倍かかる見込みである（未計測の推測）。1 件 60 秒なら 1 シャードは約 170 分、全体は約 23 時間になる。1 シャードは 360 分で打ち切られるので、最悪でも全体は 8 回 × 360 分、つまり 48 時間で終わる。この最悪の場合を避けるため、`plan` ステップ（`workflows_domain::cargo_mutants::budget_fault`）は、最大のシャードの変異数 × 基準の試験時間が 330 分（`SHARD_TEST_SECS`。360 分から checkout・ツールの準備・初回ビルド・成果物のアップロードに 30 分を残す）を超える起動を、シャードを 1 台も起動する前に拒む。たとえば `mbt=true` に `test_filter=kernel` のような広いフィルタを付けると基準は約 10 分かかり、168 件 × 600 秒は 330 分を大きく超えるので拒まれる。この見積もりは各変異が基準の試験を 1 度流す時間だけを数え、ビルドの時間を含まないので、収まるための必要条件であって十分条件ではない。

```sh
gh workflow run cargo-mutants.yml -R fraktor-io/fraktor-rs --ref <ブランチ>
gh run download <run ID> -R fraktor-io/fraktor-rs --pattern 'cargo-mutants-shard-*'
```

既定では `fraktor-actor-kernel` の本番ソース全体を対象に、`tools/kernel-source-tests` の試験を流す。`baseline` ジョブが同じ引数で基準の試験を 1 度だけ実行し、試験の件数・実行時間・変異の件数を `plan` ステップに渡す。`plan` は、試験 0 件・変異 0 件・時間内に終わらない起動を拒み、実行時間から変異 1 件あたりの制限時間を決める。決め方は cargo-mutants が自分で基準を流すときと同じく基準の 5 倍だが、最短は「試験の中で最も長い実時間の待ち × `FRAKTOR_TEST_TIME_FACTOR` + 20 秒」にする（`workflows_domain::cargo_mutants::mutant_timeout`）。基準が測るのは試験が通る経路だけで、変異が入ると試験は `dilated` の待ちを使い切ってから落ちることがあるからである。最も長い待ちは通常の試験で 60 秒、無視された MBT の再生で 600 秒なので、この workflow の係数 3 では最短が 200 秒、`mbt=true` では 1820 秒になる。この 2 つの値は `LONGEST_TEST_WAIT_SECS` と `LONGEST_MBT_WAIT_SECS` にあり、`tools/xtask/xtask/tests/cargo_mutants.rs` がカーネルのソースの `dilated(Duration::from_secs(N))` の最大値と一致することを確かめる。`shards` マトリクスは 64 台の `ubuntu-latest` で `cargo mutants --shard i/64 --baseline=skip --timeout <制限>` を実行する。見逃しやタイムアウトがあってもシャードのジョブは成功し、終了コードを成果物の `exit-code.txt` に残す。シャードのジョブが落ちるのは、cargo-mutants がそれ以外の終了コードで終わったときと、作業ツリーに変更が残ったときである。

`aggregate` ジョブは、各シャードの成果物を `workflows_domain::cargo_mutants::shard_verdict` で 1 件ずつ確かめる。`mutants.json` の件数、`outcomes.json` の変異の件数と `total_mutants`、分類ごとの件数の和がそろい、終了コードが分類ごとの件数と合うことを求める（タイムアウトがあれば 3、なければ見逃しがあれば 2、どちらもなければ 0）。シャードごとに確かめるので、足りないシャードと多すぎるシャードは打ち消し合わない。すべての変異がビルドできなかった（unviable）シャードは、何も試験していないので `empty` と数え、全シャードがそうなら「変異 0 件」で落ちる。そのうえで、基準ジョブの結果、`shards` ジョブの結果（`needs.shards.result`。`success` 以外と値の欠落は失敗）、シャードの失敗・欠落・想定外、件数の不一致、終了コードの矛盾、変異 0 件、タイムアウト、見逃しをこの順に `fault` で判定する。判定は `tools/lean/tooling/WorkflowsPolicy.lean` で証明し、`tools/xtask/specs/workflows_policy.qnt` の `cm-*` の状態を `tools/xtask/tests/workflows_policy_mbt.rs` で再生する。再生は、トレースに載ったシャードの成果物を書き出して実際の `xtask cargo-mutants aggregate` に渡す。

`-f mbt=true` を付けると、通常の試験に加えて、通常は `#[ignore]` の Quint MBT の再生と負の対照も libtest の `--include-ignored` で実行する。`mbt=true` には `-f test_filter=...` が必須である。無視された再生をすべて流すと変異 1 件あたり 10 分ほどかかり、1 シャードの変異 168 件では 6 時間のジョブ上限に収まらないので、`baseline` がフィルタなしの `mbt=true` を拒む。`baseline` は、`-` で始まるフィルタ（Cargo がオプションとして読む）と、どの試験にも一致しないフィルタも拒む。MBT を含める実行では Node.js と Quint をインストールし、`.github/actions/quint-evaluator` で Rust evaluator を用意してから cargo-mutants を流す。既定の `false` では通常の試験だけを実行する。`-f files=...` で対象ファイルを絞れる。

```sh
gh workflow run cargo-mutants.yml -R fraktor-io/fraktor-rs --ref <ブランチ> -f mbt=true -f test_filter=<試験名の一部>
```

各シャードの成果物 `cargo-mutants-shard-<i>` には、対象 SHA とツールの版、シャード番号、終了コード、コンソール出力、`mutants.out` の変異一覧・判定・差分・試験ログが入る。`aggregate` はジョブサマリーに、シャードごとの判定（`clean`・`missed`・`timeout`・`empty`・`unaccounted`・`exit mismatch`・`failed`）と件数の表を出す。見逃しやタイムアウトがあれば `aggregate` が失敗し、どのシャードかは表と成果物から確認できる。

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
source	crates/actor/bundle/src/adaptor/x_test.rs::sends	crates/actor/bundle/tests/x_test.rs::sends
ran	unittests src/lib.rs [fraktor_actor]::adaptor::*	unittests src/lib.rs [fraktor_actor_adaptor_std]::adaptor::*
```

- `ran` は実際に流れた試験（`バイナリ::名前`）、`source` はソースの試験（`ファイル::関数`）の読み替えである。
- `*` で終わる名前は、その前の部分で始まる名前をまとめて読み替える。後の名前も `*` で終える。
- 別の job や step に移った試験は、`place` の行で、前と後の場所も書く：`place	前の job	前の step	前の名前	後の job	後の step	後の名前`（7つの欄）。`place` の行は `ran` の行より先に照らす。legacy-950 で、kernel の単体試験が `check / cargo test` から `kernel-no-std` の job に移ったときに足した。
- 1つの run が流した試験の一覧は、`python3 scripts/compare_test_runs.py list --run <id>`（保存したログは `--log`）で出る。`--select` で名前の頭を絞れる。
- 対応表は、段の PR に置く（例：`docs/design/issue-931-s6a-test-moves.tsv`）。
