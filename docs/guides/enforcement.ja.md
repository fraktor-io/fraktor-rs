# PR 前の検査

[English](enforcement.md) | 日本語

検査コマンドと各ゲートが強制する規約は、[ルールと強制手段の対応表](../../AGENTS.ja.md#ルールと強制手段の対応表)を参照する。

- 手元で流すのは軽い検査（fmt・clippy・変えたところの試験・変えた `.qnt` の `quint test` と Apalache・Lean の対象の Rust を変えたときの抽出の再生成）だけにする。`check_pr.sh --full` や Lean の証明の検査などの重い検査は、PR が Ready になってから PR の CI で流す。`main` 向けの Draft では Main PR CI・Lean Verify・Docs CI は動かない。PR を Draft で開く。Ready への昇格は landing automation か maintainer が行う。自分では `gh pr ready` を打たない（#632）。

- `bash scripts/check_pr.sh` の既定は軽い検査である（#2363）。整形、変更した crate の clippy と試験、軽いゲート、構造検査、変更した仕様の Quint Verify、変更した Lean の対象の抽出と lint を流す。ソースを変えるとその crate の単体試験（`fraktor-actor-kernel` は `tools/kernel-source-tests` を通す）、試験のファイルを変えるとその試験、仕様を変えるとそれを再生する試験が流れる。変更した crate に依存する crate はビルドしない。
- 軽い検査は最後に、省いた検査の一覧と、それぞれを流す CI のジョブとイベントを出す。省くのは CI のジョブが流す検査だけである。CI のどのジョブも流さない検査は軽い検査に残す。今は `fraktor-stream-kernel` の `thumbv7em-none-eabihf` 向けの検査がこれに当たる。表は `tools/xtask/xtask/src/light_check/ci_table.rs` にあり、その試験が全ての行をワークフローのファイルと突き合わせる。文書だけの変更では、CI は `scripts/select_pr_ci_jobs.py` の判定で fast-gates ジョブを飛ばす。そのとき軽い検査は、`check:aislop` と Python の試験を含め、変更が選ぶ fast gates をすべて流す。
- `--full` は、変更した crate とそれに依存する crate、変更に関わる軽量ゲート、Quint と Lean の対象について、PR の CI の検査をすべて流す。`--all` はワークスペース全体に対して同じことをする。この節の残りはこの 2 つの説明である。
- `.qnt` は Rust の試験が読むので Rust の検査対象に含める。Rust を変えない差分では Rust の段を省く。`tools/syn-check/` だけを変えた場合、Rust の段ではチェッカー自体の試験と各 crate の構造検査を実行する。aislop が読むファイルに差分があれば、Rust の段を省く場合も aislop を実行する。
- `scripts/select_fast_gates.py` が差分に応じて Python の試験を選ぶ。`scripts/select_check_pr_jobs.py` が `ci.yml` の `check` ジョブ以外の検査を選ぶ。必要なジョブとローカルでの実行箇所の対応は `scripts/check_workflows_check_pr.py` の `JOBS` に置く。`cargo test` は CI と同じく `scripts/mbt_test_selection.py` で包み、MBT 再生が選ばれたことを確認する。
- ローカルで省いた検査は PR の CI で対象差分に応じて実行する。`merge_group` では統合結果に対して `check`、`quint-parts`、`quint`、`Fraktor CI Gate` を実行する。パスごとの選択とランナーの割り当ては [CI のワークフロー](../../.github/workflows/ci.yml) と [Main PR CI](../../.github/workflows/main-pr-ci.yml) を参照する。
- `check_pr.sh --full` は、PR の CI と同じ検査（軽量ゲート・Rust の検査・Quint Verify・Lean Verify）を、流した機械の上でまとめて流す。Lean の段は `tools/lean/scripts/build.sh` を通り、Lean は機械全体で同時1本になる。
- 検査に必要な道具は `uv`、`jq`、`makers`（cargo-make 0.37.24）、`npm ci` で用意する Node.js の依存、`rustup target add thumbv7em-none-eabihf wasm32-unknown-unknown` で追加する Rust ターゲット（`fraktor-edge` が対象に含まれる場合は `thumbv6m-none-eabi` と `thumbv8m.main-none-eabihf` も追加する）。Pekko 原典を読む検査は `tools/pekko-source/prepare_pekko_source.sh` で `pekko/` を用意する。
