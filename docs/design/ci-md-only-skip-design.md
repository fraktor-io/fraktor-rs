# md だけを変えた PR で重い CI を流さない設計

> **現在の仕組み（`main`、2026-12-19）。** `main` のマージキューは無効である（#1244）。PR は必須チェックが緑になり、会話がすべて解決すると auto-merge（`gh pr merge --auto --squash`）で入る。この文書が書く `merge_group` の run はもう起きない。各ジョブがイベントごとにどのランナーで流れるかは、`xtask workflow-route render` がルーティング表から生成する（#1319）。重い検査は `main` で 1 時間に 1 回流れる（`ci.yml` と `lean-verify.yml` の schedule）。ただし platform のジョブ（Windows、`id-allocator`、link check の macOS の行）は 03:17 UTC の run でだけ流れる。GitHub がその schedule をまばらにしか届けない間は、`main` への 1 時間ごとの `workflow_dispatch` の run が代わりを務める（#1349）。Lean Verify は対象ごとに 1 ファイルの `tools/lean/targets/<Name>.json` を読む。
>
> **issue の番号。** `legacy-N` の形の参照は、このリポジトリを 2026-12-14 に作り直す前の tracker の issue や PR の番号である。ここでは解決しないので、ラベルとしてだけ残す。

状態：規則 A の伺いはオーナー承認済み。実装は legacy-2427 の PR 1 本で入れる。

## 1. 目的と結論

オーナーの問い（2026-12-11）は「md だけを変えた PR でも CI が無条件に回るのか。検査対象でない md なら流さない方がよいのでは」だった。

いまは md だけの PR でも次のジョブが自前ランナー（`fraktor-pr`）で流れる。`check`（約 17〜24 分）、`quint-parts`、`quint (mbt)`。GitHub 提供ランナーでは `windows`、`id-allocator`、`execution-host-link-check (macos-15-intel)` が流れる。legacy-2281 の判定ジョブ `pr-ci-jobs` が省くのは重いジョブ 6 本だけである。

調べて分かったことは 3 つある。

1. **「どの検査も読まない md」は、今の木には 1 本も無い。** `license_headers.py --check` は追跡している md を全部読み、SPDX の行があれば落ちる（2 節）。`relocate_nodes.py check` は `docs/`・`legacy-workflow/`・`ledger/`・`scripts/` の md を全部読み、移した旧 id の参照があれば落ちる。厳密に「非チェック対象の md だけの PR」を数えると、直近 50 本でも直近 300 本でも 0 本だった。README だけを変えた legacy-2258 も、SPDX の行で落ちうる検査対象の md だけの PR である（2.3 節、4 節）。
2. **md を読む検査は、Rust のビルドを要らない Python の検査がほとんどである。** 例外は syn-check の `tests/ui/legacy/**` の md で、これは `cargo test` が読む。
3. **`quint-verify.yml` と `lean-verify.yml` は、md だけの PR では既に重いジョブを流していない。** 流れるのは変更の判定と Gate だけで、どちらも GitHub 提供ランナーで 1 分未満である（4 節）。

そこで提案は「md を読む検査は流し、Rust と Quint の重いジョブは飛ばす」にする。厳密な意味の「非チェック対象の md だけの PR」は 0 本なので、そこだけを飛ばしても効果は無い。判定ジョブが md だけの PR を見分け、そのときは `check` の代わりに軽いジョブ `docs-check` を GitHub 提供ランナーで流す。`docs-check` は fast gates を全部流す。`Fraktor CI Gate` は、判定ジョブが `docs-only=true` を明示して出した `pull_request` の run に限り、`docs-check` の成功で通す。`merge_group` と `push: main` は今のまま全部流す。

## 2. md を読む検査の一覧

### 2.1 調べ方

- **静的に洗う。** `scripts/`・`ledger/tools/`・`tools/`・`.github/` から `.md`・`rglob`・`glob`・`os.walk`・`iterdir`・`ls-files` を grep した。`include_str!`・`include_bytes!`・`#[doc = include_str!]` で md を読む Rust のコードは無い（`git grep -nF '.md"' -- '*.rs'` で当たるのは syn-check の legacy_ui だけ）。
- **動的に洗う。** Python の監査フック（`sys.addaudithook` で `open` を記録する `sitecustomize.py`）を入れて、fast gates の各コマンドと `select_fast_gates.PYTHON_TESTS` の 66 本を流し、開いた md を記録した。フックが働くことは、`quint_lean_inventory.py --check` が `docs/design/quint-lean-coverage.md` を開いた記録で先に確かめた（Fail First）。
- **中身で落ちるかを確かめる。** 開くだけで判定に使わない読み手を外すため、実物の md を書き換えて検査を流し、終了コードを取った（2.3 節）。

### 2.2 読み手と読まれる md

落ち方で 3 段に分ける。

**段 1：名指しで中身を読む md**

| 読まれる md | 読む検査 | 根拠（file:line） | 流れる場所 |
|---|---|---|---|
| `docs/design/quint-lean-coverage.md` | `quint_lean_inventory.py --check`（表と実物の突き合わせ） | `scripts/quint_lean_inventory.py:15`、`scripts/check_fast_gates.sh:73` | fast gates（`check` ジョブ） |
| 同上 | `quint_lean_inventory_test.py` | `scripts/quint_lean_inventory_test.py:81` | fast gates の python |
| `docs/baseline/v2.0.0-reverification.md`、`v2.0.0-missing-unported.md`、`v2.0.0-new-docs-tests.md` | `report_ledger_1to1.py check`（台帳と 1 対 1） | `ledger/tools/report_ledger_1to1.py:66,68,70` | fast gates |
| 同上 | `report_ledger_1to1_test.py` | 監査フックの記録 | fast gates の python |
| `docs/baseline/v2.0.0-spec-port-gaps.md` | `spec_port_gaps_guard.py`（作り直しの PR だけが変えてよい）。`git diff` で見るので監査フックには出ない | `ledger/tools/spec_port_gaps_guard.py:33,92` | fast gates |
| `docs/goals/*.md`（47 本） | `goal_complete_gate_test.py`（ID と表の整合） | `ledger/tools/goal_complete_gate_test.py:1200` | fast gates の python |
| （廃止済み）旧ワークフロー facet の予算検査 | `knowledge_budget_test.py`（コミット `35d4f952acb7` で旧ワークフロー解体に伴い削除済み） | 削除前：`20d5607d3744` | （廃止済み） |
| `legacy-workflow/**/*.md`、`ledger/README.md` | `pekko_baseline.py check-refs`（過去の基準タグの残り） | `ledger/tools/pekko_baseline.py:49-57,355` | fast gates |
| `docs/pekko-differences.md`（置いてはいけない）、`docs/pekko-differences/README.md` | `check_pekko_differences.py`（ファイルの有無と名前の規則） | `scripts/check_pekko_differences.py:87,181` | fast gates |
| `tools/syn-check/tests/ui/legacy/SUMMARY.md`、`tools/syn-check/tests/ui/legacy/*/RESULTS.md` | syn-check の `legacy_ui` 試験（古ければ落ちる） | `tools/syn-check/tests/legacy_ui/main.rs:84,144`、`.github/workflows/ci.yml:287-288` | `check` の `syn-check tests`（cargo） |

**段 2：一律の走査が当たる md**

| 読まれる md | 読む検査 | 根拠（file:line） | 落ちる条件 |
|---|---|---|---|
| 追跡している md のうち `legacy-workflow/`・`tools/license-headers/`・自己除外の md 3 本（`classify_file_origin.py:83-95`）を除く全部（307 − 15 − 3 = 289 本。監査フックの記録と一致） | `license_headers.py --check --manifest` | `tools/license-headers/header_check.py:225-233`、`tools/license-headers/classify_file_origin.py:120-146` | `SPDX-License-Identifier:` の行が文法違反か、manifest の決定と違う（2.3 節で確かめた） |
| `docs/**`・`legacy-workflow/**`・`ledger/**`・`scripts/**` の md 全部（監査フックで 263 本） | `relocate_nodes.py check`（移した旧 id 8 件の参照が残っていない） | `ledger/tools/relocate_table.py:15,121,152-164`、`ledger/tools/relocate_nodes.py:264` | 旧 id の文字列がある |

**段 3：どの CI の検査も読まない md**

段 1・段 2 の外にある md である。`legacy-workflow/` は license の走査から外れるが、段 1 の `pekko_baseline check-refs` と段 2 の relocate が読む。license の自己除外の 3 本（`docs/design/issue-206-license-policy.md`、`issue-206-mit-candidates.md`、`issue-206-known-exceptions.md`）は relocate が読む。`tools/license-headers/*.md` はどの検査も読まないが、今の木には 1 本も無い。したがって、段 3 に当たる追跡中の md は 0 本である。

CI の検査ではないが、`.coderabbit.yaml:125-135` は `AGENTS.md`・`CLAUDE.md`・`docs/guides/*.md` をレビューボットの指針として読む。これは CodeRabbit 側で動くので、CI の設計とは関わらない。

### 2.3 中身で落ちるかの確かめ

| 書き換え | 検査 | 終了コード | 出力 |
|---|---|---|---|
| `docs/design/ci-pr-path-skip-design.md` の末尾に「Pekko の ActorCell.scala から転載した」を足す | `license_headers.py --check --manifest` | 0 | `errors: 0`（出どころの判定は manifest の検査に効かない） |
| `README.md` を 1 行に置き換える | 同上 | 0 | `errors: 0` |
| `README.md` に `SPDX-License-Identifier: GPL-3.0 OR bogus(` を足す | 同上 | 1 | `spdx-grammar README.md`、`manifest-mismatch README.md` |
| `docs/design/lean-pilot.md` に `SPDX-License-Identifier: bogus(` を足す | 同上 | 1 | `spdx-grammar`、`new-file-not-apache` |

license の検査は、md の中の SPDX の行だけで落ちる。README や設計書の文面を直しただけでは落ちない。それでも検査の対象であることに変わりはないので、本設計では「md を読む検査は流す」側に置く。

### 2.4 手元の fast gates との食い違い

`scripts/select_fast_gates.py:51` の ledger のゲートの入力に `docs/*` は入っていない。一方で、このゲートの中の `relocate_nodes.py check` は `docs/**` の md を全部読む。手元の `check_fast_gates.sh` は差分で選ぶので、docs の md だけを変えたときは relocate が流れない。CI は `GITHUB_ACTIONS=true` で全部流す（`scripts/select_fast_gates.py:303`）ので、CI では漏れない。本設計の `docs-check` も全部流すので、この食い違いには頼らない。直しは legacy-2428 で別に行う。

### 2.5 監査の限界

- `ledger/tools/verify_red_test.py`、`verify_green_test.py`、`verify_green_test_aislop.py`、`verify_green_test_crate.py` は cargo を呼ぶので、監査では流していない。
- `pekko_baseline.py check-ledger` と `pekko_baseline_test.py` は、手元に Pekko の原典が無く終了コード 1 で止まった（`pekko source verification failed: the Pekko source is not prepared`）。止まる前に開いた md しか記録に無い。`local_rust_pause_guard_test.py` と `check_pr_scope_test.py` も手元の環境で 1 を返した。
- 監査フックは Python の `open` だけを見る。git 経由の読み（`spec_port_gaps_guard.py`）、ファイル名だけの規則（`check_pekko_differences.py`）、Rust の読み（syn-check）は静的に洗って足した。
- この限界は 5 節の設計の結論を変えない。`docs-check` は fast gates を全部流すので、一覧に漏れた Python の読み手がいても PR で流れる。

## 3. 「md だけの PR」の定義

判定ジョブは、変更したパスが全部次の条件を満たすときだけ `docs-only=true` を出す。

- `.md` か `.png` で終わる（`.github/` の下は次の条件だけで決める）。
- `.github/` の下では、`.md`、`CODEOWNERS`、`ISSUE_TEMPLATE/` の `.md`・`.yml`・`.yaml` だけを認める。`.github/actions/` と `.github/tests/` の下は、どれも認めない。`.png` は `.github/` のどこにあっても認めない。
- `crates/` の下でない。今は md を読む crate は無いが、`include_str!` で読まれうる。
- `tools/*/tests/` の下でない。syn-check の legacy_ui のように cargo の試験が読む。
- `tools/*/src/` の下でない。上と同じ理由で、`include_str!` の対象になりうる。

`.png` は md と同じに扱う。上の除外も同じに当てる。README や設計書に載せる画像は文書の一部だが、md だけを見る規則では、画像を 1 枚足しただけの PR で全部の検査が流れるからである。広げるのは `.png` だけで、大文字の `.PNG`、`.jpg`、`.svg` などは、`website/` と `tools/doc-semantic-verify/` の外では今までどおり全部流す。この 2 つのディレクトリの下は上の条件によらず、`*.qnt` 以外のファイルを全部文書として扱う。2026-12-24 の時点で、画像を読むビルドと試験は無い。`include_bytes!` で画像を埋め込めば、5.2 節の試験が落ちる。`docs-check` では、公開衛生・license・旧 id・過去の基準の検査が UTF-8 で読めないファイルか `.png` を飛ばし、`xtask md-links` が Markdown 記法の画像の参照先を確かめる。同じ規則を `tools/xtask/xtask-domain/src/selection.rs` の `docs_path` と `scripts/detect_docs_ci_changes.py` も持つ。`security.yml` の脆弱性の走査は `.png` を除外しない。

ほかは legacy-2281 と同じくフェイルクローズにする。`pull_request`・`merge_group`・`push` 以外のイベント、`main` 以外を対象にした変更、base が無い、`git diff` が失敗した、変更が空、のどれでも `docs-only=false` を出す。判定の step が落ちたときは出力が空になり、後段は空を `false` と同じに扱う。

**Ledger data.** `ledger/nodes.yaml` is documentation as well, but by its full name alone (`DOCS_ONLY_EXACT`). No build reads the ledger data, and a pull request that changed nothing else still ran every job on the self-hosted runners. Every other file below `ledger/`, such as those of `ledger/tools/`, still runs the full set of jobs unless it is a text or an image. No ledger check is dropped. `check_fast_gates.sh --docs-only` also runs the checks that belong to `fast-gates` and `check-tools`, the two jobs that such a change skips:

- `pekko_baseline.py check-ledger`. This step also prepares the Pekko sources and the xtask binary that reads their test cases. `docs-check` has no pinned Node, so `PEKKO_SOURCE_SKIP_NPM=1` leaves out `npm ci` while the sources are prepared.
- The Python tests that read the real ledger (`LEDGER_NODES_TESTS` in `scripts/select_fast_gates_inputs.py`). `select_fast_gates_audit_test.py` fails when a test that names the ledger is missing from that table.
- The two xtask tests that read the real ledger. `fast_gates_run_test.rs` fails when a rename leaves the command without a test. Add any new Rust test that reads the real ledger to the same command.

A successful `docs-check` therefore means that every ledger check passed, and the verdict of `Fraktor CI Gate` stays as it is. The checks do not depend on whether the change contains the ledger. If they did, the diff would be read in a second place besides `pr-ci-jobs`, and a check would be lost whenever the two disagreed.

**Regular files only.** A change is documentation only if each changed path is a regular file, or absent, both before and after the change. A symbolic link or a submodule gives `docs-only=false`, whatever its name.

**Proof.** The selector of `xtask` decides with `is_docs_change` in `tools/xtask/xtask-domain/src/docs_change.rs`, and `docs_path` with the rule for paths inside it. `tools/lean/tooling/DocsChange/Proofs.lean` proves the answer of `is_docs_change` for every path and for both kinds of file. `tools/xtask/specs/boundary/docs_change_boundary.qnt` states the same rules, and when a change of several paths is documentation alone. `tools/xtask/tests/docs_change_mbt.rs` replays it on `is_docs_change` and on the selector. `scope_select_parity.rs` compares the rule for paths with the Python rule on every tracked path.

## 4. 実測

### 4.1 本数

数え方：`git log --first-parent origin/main` のコミット（squash でマージした PR）ごとに、第一親との差分のパスを取った。道具は `classify_prs.py` と `fp_classify.py`（作業ツリーの外。付録 A）。

Fail First：数える前に、分かっている PR と作ったパスに当てた。legacy-2258（`README.md`・`README.ja.md`）と legacy-2408（`docs/design/*.md`）は「md だけ」、legacy-2261（`examples/` の `.rs` を含む）と legacy-2262（`.github/ISSUE_TEMPLATE` を含む）は「md だけでない」、`tools/syn-check/tests/ui/legacy/SUMMARY.md` だけの変更も「md だけでない」と判定し、全部正しかった。「非チェック対象 md だけ」は、`tools/license-headers/x.md` だけの変更で真になり、legacy-2258 では偽になることを確かめた。`gh pr list` の API のファイル一覧とも、ファイル数が 100 に届かない PR では一致した（食い違ったのは 7 本で、どれも md だけの PR ではない）。

| 窓 | PR 数 | md だけ（3 節の定義） | うち厳密な非チェック対象 md だけ |
|---|---:|---:|---:|
| 直近 50 本（2026-12-10 17:00 〜 12-11 03:20 UTC） | 50 | 3 | 0 |
| 直近 300 本（2026-12-07 15:23 〜 12-11 03:20 UTC） | 300 | 10（上の 3 本と legacy-2353、legacy-2258、legacy-2143、legacy-2053、legacy-1983、legacy-1948、legacy-1947） | 0 |

直近 50 本はおよそ 10 時間ぶんしかないので、300 本の窓も参考に付けた。md だけの PR は 300 本中 10 本（3.3%）である。窓の端は、作業中に `origin/main` を取り直した時刻で決まる。

### 4.2 md だけの PR で流れた PR 段のジョブ分

数え方：PR のコミットごとに `pull_request` イベントの run を引き、ジョブごとに `completed_at - started_at` を足した（`pr_job_minutes.py`、`agg.py`。API の呼び出しは 1 本ずつ 3 秒あけた）。`skipped` は 0 分とした。`cancelled` は、ランナーを待っていた時間を含む疑いがあるので別の列にした。

**直近 50 本の窓（legacy-2408・legacy-2395・legacy-2379。head 7 個）**

列の意味：「回」はジョブが流れた回数。「完了（分）」は success と failure の合計、「取消（分）」は cancelled の合計。「本設計」は、本設計で PR 段から外れるかどうか。

| workflow | ジョブ | ランナー | 回 | 完了（分） | 取消（分） | 本設計 |
|---|---|---|---:|---:|---:|---|
| Main PR CI | check | 自前 | 9 | 76.7 | 24.2 | 外す |
| Main PR CI | quint (mbt) | 自前 | 8 | 21.8 | 21.7 | 外す |
| Main PR CI | quint-parts | 自前 | 9 | 1.5 | 0.3 | 外す |
| Main PR CI | windows | GitHub 提供 | 9 | 11.0 | 0.7 | 外す |
| Main PR CI | id-allocator | GitHub 提供 | 9 | 5.2 | 0.9 | 外す |
| Main PR CI | pr-ci-jobs | GitHub 提供 | 9 | 1.0 | 0.0 | 残す |
| Main PR CI | Fraktor CI Gate | GitHub 提供 | 3 | 0.1 | 0.0 | 残す |
| Security | Trivy | GitHub 提供 | 7 | 3.3 | 0.0 | 残す |
| Quint Verify | Detect Quint Changes ＋ Gate | GitHub 提供 | 9 | 2.3 | 0.1 | 残す |
| Lean Verify | Detect Lean Changes ＋ Gate | GitHub 提供 | 8 | 1.9 | 0.0 | 残す |
| Bug PR MBT | Bug PR MBT evidence | GitHub 提供 | 7 | 1.1 | 0.0 | 残す |
| Review Thread Resolution | Wait for review bots ＋ Sync PR CI | GitHub 提供 | 7 | 1.7 | 0.0 | 残す |

合計：自前ランナーは完了 100.0 分・取消 46.2 分、GitHub 提供ランナーは完了 27.6 分・取消 1.8 分だった。重い 6 本は legacy-2281 で既に飛んでいて 0 分である。

本設計で外れる分は、自前ランナーで完了 100.0 分（PR 1 本あたり約 33 分）、GitHub 提供ランナーで完了 16.2 分である。代わりに `docs-check` が GitHub 提供ランナーで run ごとに増える（所要は未測。5.3 節）。自前ランナーの分は 0 になる。

**直近 300 本の窓（md だけの 10 本。参考）**

| workflow | ジョブ | ランナー | 回 | 完了（分） | 取消（分） | 本設計 |
|---|---|---|---:|---:|---:|---|
| Main PR CI | check | 自前 | 18 | 176.0 | 60.7 | 外す |
| Main PR CI | check | GitHub 提供 | 10 | 7.0 | 0.0 | 外す |
| Main PR CI | quint (mbt) | 自前 | 16 | 58.2 | 31.5 | 外す |
| Main PR CI | quint-parts | 自前 | 18 | 2.9 | 9.1 | 外す |
| Main PR CI | 重い 6 本（six） | 自前 | 各 5 | 46.0 | 21.0 | 新しく外す（4.3 節） |
| Main PR CI | execution-host-link-check (macos-15-intel)（six） | GitHub 提供 | 5 | 32.9 | 6.9 | 新しく外す（4.3 節） |
| Main PR CI | windows | GitHub 提供 | 18 | 25.2 | 0.7 | 外す |
| Main PR CI | id-allocator | GitHub 提供 | 18 | 10.2 | 0.9 | 外す |
| ほか（判定・Gate・Trivy・Bug PR MBT・Review Thread） | | GitHub 提供 | | 34.6 | 0.1 | 残す |

合計：自前ランナーは完了 283.4 分・取消 122.3 分、GitHub 提供ランナーは完了 109.8 分・取消 8.6 分だった。six を除いても、本設計で外れるのは自前ランナーで完了 237.1 分（10 本の平均で PR 1 本あたり約 24 分）、GitHub 提供ランナーで完了 42.4 分である。

「check・GitHub 提供・10 回」は、legacy-2053・legacy-1983・legacy-1948・legacy-1947 の run で `ubuntu-latest` に載った `check` で、1 回 0.5〜0.9 分で終わっている。legacy-2043 で PR の `check` が `fraktor-pr` に移る前後の形と見られるが、原因は調べていない（推定）。

### 4.3 数の読み方

- 直近 50 本の 3 本は、legacy-2281 が入った後（2026-12-10 14:28 UTC）にマージされ、変更は `docs/` の md だけなので、重いジョブ 6 本は既に飛んでいる。
- `docs/` と最上位の md 以外の md（`tools/syn-check/README.md`、`scripts/issue-263/README.md`、`benchmarks/**/*.md` など）は、`select_pr_ci_jobs.py` の `PATH_RULES` で全 6 本を流す側に落ちる（`scripts/*` は全 6 本、`tools/syn-check/*` と `benchmarks/*` は規則が無く未知のパス）。`python3 scripts/select_pr_ci_jobs.py --event pull_request --files tools/syn-check/README.md` で 6 本とも `true` になることを確かめた。300 本の窓では legacy-2053 がこれに当たる。本設計ではこの 6 本も外れる（5.2 節）。
- 300 本の窓の six の行は、legacy-2281 より前の PR（legacy-2258 など）と legacy-2053 の分を合わせたものである。
- 4.2 節の「回」は、再実行も含めたジョブの回数である。
- force-push で消えた head の run は `pulls/N/commits` から引けないので数えていない。数は下限である。
- `cancelled` の分には、ランナーの割り当てを待った時間が入っている疑いがある（`quint-parts` は上限 5 分なのに取消の列が 9.1 分ある）。本設計の効果は「完了」の列で見る。

## 5. 設計案

### 5.1 形

```
pull_request（main 向け）
  pr-ci-jobs（ubuntu-latest、1 回約 7 秒。4.2 節の 9 回で 1.0 分）
    outputs: 既存の 6 本 + docs-only
  docs-only == 'true' のとき
    docs-check（ubuntu-latest）を流す
    check・quint-parts・quint・windows・id-allocator・重い 6 本は skipped
  それ以外（'false' か空）
    今と同じ。docs-check は skipped
Fraktor CI Gate（main-pr-ci.yml）
  pull_request かつ docs-only == 'true'：CI_RESULT と docs-check の結果が success なら通す
  それ以外：今と同じ判定（check-result、full-check、quint-specs）
merge_group・push: main：判定ジョブは流れない。出力は空なので全部流れる
```

### 5.2 判定ジョブ `pr-ci-jobs`

- `scripts/select_pr_ci_jobs.py` に `docs_only(paths) -> bool` を足し、`GITHUB_OUTPUT` に `docs-only=true|false` を書く。3 節の条件をそのまま表にする（`DOCS_ONLY_EXCLUDED = (".github/*", "crates/*", "tools/*/tests/*", "tools/*/src/*")`）。
- `docs-only=true` のとき、`select_pr_ci_jobs` は 6 本の出力を明示して全部 `false` にする。今の `PATH_RULES` だけに任せると、`docs/` と最上位以外の md（`scripts/**/*.md`、`tools/syn-check/*.md`、`benchmarks/**/*.md`）で 6 本とも `true` になるからである（4.3 節）。判定を 1 か所にまとめるため、6 本の `if:` は変えない。
- `tools/*/src/`・`tools/*/tests/` の除外では、crate の直下の README を `include_str!("../README.md")` で読む形を拾えない。そこで `select_pr_ci_jobs_test.py` に、追跡している `.rs` の `include_str!`・`include_bytes!` を全部読み、参照先を確かめる試験を 1 本足す。参照先は、マクロを書いた `.rs` の場所からの相対で解決する（引数が複数行にまたがってもよい）。コメントと文字列リテラルの中に書いたマクロの名前は、呼び出しに数えない。解決した参照先を `docs_only()` に渡し、`docs-only` の対象になる md や `.png` を埋め込んでいれば落とす。除外に当たる md（`crates/*/README.md` など）は通す。引数が文字列リテラル 1 つでない形（`concat!`・`env!`・生文字列・エスケープ入り）と、リポジトリの外に出るパスは、参照先を確かめられないので落とす。今は落ちる箇所が 0 件である（2.1 節）。この試験が落ちたら、文言に出た参照先を `docs-only` の除外に足すか、引数を文字列リテラル 1 つに直す。
- 単体試験：`docs-only` が `true` になるのは `pull_request` かつ全部が md かつ除外に当たらないときだけ、を表で確かめる。`tools/syn-check/README.md` だけのときに 6 本の出力が全部 `false` になることも確かめる。負の対照として、`tools/syn-check/tests/ui/legacy/SUMMARY.md`、`.github/ISSUE_TEMPLATE/bug_report.md`、`crates/x/README.md`、md と `.rs` の混在、`merge_group`、空の変更で `false` になることを確かめる。

### 5.3 `docs-check` ジョブ（ci.yml）

- `needs: pr-ci-jobs`、`if: ${{ !cancelled() && (github.event_name == 'pull_request' && needs.pr-ci-jobs.outputs.docs-only == 'true' || github.event_name == 'workflow_dispatch' && inputs.jobs == 'docs-check') }}`。`workflow_dispatch` の `jobs=docs-check` は、所要を測るための口である。
- `runs-on: ubuntu-latest`。自前ランナーを使わない。
- 流すステップ（`check` から写す）：
  1. `Verify PR test merge parents`（`ci.yml:98-106`）。PR でしか流れないので、ここでも流す。
  2. `setup-uv`、`setup-node` と `npm ci`、`Pekko source`、`Fast gates (python, ledger, license, hygiene)`（`bash scripts/check_fast_gates.sh --skip-aislop`。`GITHUB_ACTIONS=true` で全部のゲートと python の試験が流れる）。2 節の段 1・段 2 の読み手は、syn-check の legacy_ui を除いて全部ここに入る。legacy_ui の md は 3 節で `docs-only` から外した。
- 流さないもの：`check:aislop`（md は aislop の入力に無い。`scripts/select_fast_gates.py:64-71`。aislop は cargo clippy を呼ぶ。legacy-1847）と cargo の全ステップ。
- 入れないもの：`Ignored tests name no issue this PR closes`。この step は `scripts/check_ignored_tests.py --annotate pr` を呼ぶが、`check_pr.sh` はこの形で流さないので、`docs-check` を LOCAL の行にすると `check_workflows.py` が落ちる。md だけの PR でこの検査が落ちるのは、`#[ignore]` が名指しする issue を閉じるときだけである。merge group の `check` で同じ検査が流れる（6 節）。
- 前提：`check_fast_gates.sh:38-41` は uv を要る。`--skip-aislop` なら node_modules は要らない（`check_fast_gates.sh:43-53` は aislop を選んだときだけ見る）。`ledger/tools/verify_green_test.py` などは cargo で syn-check を組むが、`ubuntu-latest` には rustup があり、`rust-toolchain.toml` の版を入れる。ledger と license のゲートは Pekko の原典を読む（`check_fast_gates.sh:55-59`）。`scripts/check_pr_scope_test.py` は `node_modules/aislop/dist/cli.js` を流すので、`setup-node` と `npm ci` は入れる。`check` にある `rust-cache` と aislop の bootstrap の確かめは入れない。
- 所要と上限：`timeout-minutes: 30`。所要は、作業ブランチの `workflow_dispatch`（`jobs=docs-check`）でキャッシュなしの `ubuntu-latest` に流して測り、run の URL と所要を legacy-2427 の PR 本文に書く。所要が上限の 80%（24 分）を超えるなら入れない（規則 B）。`check` の中の fast gates は 410 秒だった（run 48453735898、キャッシュの効いた自前ランナー）。

ci.yml にジョブを足すと、`scripts/check_workflows_check_pr.py` の `JOBS` に行が無ければ `check_workflows.py` が落ちる。`docs-check` の行は LOCAL（check_pr.sh の fast gates で同じ検査が流れる）にする。行を足すことはオーナー承認済み。

`check_fast_gates.sh` を丸ごと流すのは、md を読む検査だけを名指しで並べると、新しい読み手が増えたときに漏れるからである。fast gates の python の試験は GitHub 提供ランナーで流れ、自前ランナーの枠を取らない。

### 5.4 飛ばすジョブの条件

- `check`、`quint-parts`：`needs: pr-ci-jobs` を足し、`if:` に `!cancelled() && needs.pr-ci-jobs.outputs.docs-only != 'true'` を足す。`!cancelled()` が要る理由は legacy-2281 と同じで、判定ジョブが skipped（`merge_group`・`push`）のとき暗黙の `success()` が偽になって黙って飛ぶのを防ぐ。比較は `!= 'true'` にして、空のときは流す。
- `quint`：`needs: quint-parts` のままにする。`quint-parts` が skipped なら `quint` も skipped になる。`workflow_triggers_test.py` の `quint` と `quint-parts` の条件を比べる試験は、`quint-parts` の条件が `quint` の条件を含み、さらに `docs-only` を見ることを確かめる形に直す。（legacy-2477 で直した：GitHub は `!cancelled()` の無いジョブを、直接の need が success でも祖先が skipped なら skipped にする。この形では merge group と push で pr-ci-jobs が skipped になり、quint が丸ごと飛んだ。`quint` の `if:` に `!cancelled() && needs.quint-parts.result == 'success'` を足し、Fraktor CI Gate は quint の最後のステップが出す `quint-ran=true` を求める）
- `windows`、`id-allocator`：同じく `needs: pr-ci-jobs` と `docs-only != 'true'` を足す。
- 重い 6 本：`if:` は今の条件のまま。`docs-only=true` のときは判定が 6 本の出力を明示して `false` にするので飛ぶ（5.2 節）。
- `check` に `needs` を足すと、`check` の開始が判定ジョブの分（実測で 1 回約 7 秒、ランナーの割り当て待ちは別）遅れる。md だけでない PR の待ちが少し延びる。これを避けたいなら `check` の最初の step で出力を見て抜ける形もあるが、そうすると `check` のジョブが自前ランナーを取ってしまう。本設計は `needs` を足す形にする。

### 5.5 `Fraktor CI Gate`（main-pr-ci.yml）

ci.yml の `workflow_call` の出力に `docs-only`（`jobs.pr-ci-jobs.outputs.docs-only`）と `docs-check-result`（`jobs.docs-check.outputs.last-step-result`、fast gates の step の結果）を足す。Gate の判定は次のとおり。

```bash
if [[ "$EVENT" == pull_request && "$DOCS_ONLY" == true ]]; then
  # docs-only は判定ジョブが明示して出したときだけ true になる
  [[ "$CI_RESULT" == success && "$DOCS_CHECK_RESULT" == success ]] || exit 1
  exit 0
fi
# ここから下は今の判定のまま（check-result、full-check、quint-specs）
```

- `DOCS_ONLY` が空・`false`・その他の値なら、今の判定に落ちる。今の判定は `check-result == success` と `full-check == true` を求めるので、`check` が飛んでいれば落ちる。判定ジョブの誤りで `check` だけが飛ぶことは無い（フェイルクローズ）。
- `merge_group` では判定ジョブが流れず `DOCS_ONLY` は空なので、今の判定のまま。
- 試験：`FraktorCiGateTests` に、(`pull_request`, `true`, docs-check success) で通る、(`pull_request`, `true`, docs-check failure・cancelled・skipped・空) で落ちる、(`merge_group`, `true`) では今の判定に落ちる、(`pull_request`, 空) で `check` が無ければ落ちる、を足す。

### 5.6 別 workflow の扱い

| workflow | 必須か | md だけの PR で今流れるもの（legacy-2258 の実測） | 本設計 |
|---|---|---|---|
| `quint-verify.yml` | `Quint Verify Gate` が必須 | `Detect Quint Changes`（0.2〜0.3 分）と Gate（0.05 分）。検証の本体は `scripts/quint_changes.py` の判定で skipped | 変えない。`paths-ignore` を付けると必須の Gate が「保留」のまま残る |
| `lean-verify.yml` | `Lean Verify Gate` が必須 | `Detect Lean Changes`（約 0.1 分）と Gate。`Lean proofs` は `tools/lean/targets/*.json` の判定で skipped | 変えない（理由は同上） |
| `review-thread-resolution.yml` | `Check unresolved comments` が必須 | `Wait for review bots`、`Sync PR CI with review threads`（合わせて約 0.3 分） | 変えない |
| `bug-pr-mbt.yml` | 必須でない | `Bug PR MBT evidence`（約 0.1 分）。PR の本文を読む | 変えない。本文は md の変更と関わらない |
| `security.yml`（Trivy） | 必須でない | 約 0.4 分 | 変えない。必須でないので `paths-ignore` も使えるが、効果が小さく、規則 A の 1 本に混ぜない |
| `requirements-trace.yml` | 必須でない | 起動しない（`paths` に md が無い） | 変えない |

## 6. 規則 D の代替確認表

md だけの PR（`docs-only=true`）で PR 段から外れる検査ごとに、代わりに流れる場所を書く。`check` はステップ単位で書く。

| 外れる検査 | PR 段での扱い | merge_group | push: main | 備考 |
|---|---|---|---|---|
| `check` / Verify PR test merge parents | `docs-check` で流す | 対象外（merge group は `Verify merge group parents` で別に見る） | 対象外 | PR でしか意味が無いので PR 段に残す |
| `check` / Ignored tests name no issue this PR closes | 流さない | 流れる（`ci.yml:140`） | 対象外 | 5.3 節。md だけの PR で落ちるのは `#[ignore]` が名指しする issue を閉じるときだけ |
| `check` / Report Quint and MBT gaps | 流さない | 流れる | 流れる | 報告だけで、落とさない |
| `check` / Fast gates | `docs-check` で流す | 流れる | 流れる | |
| `check` / check:aislop | 流さない | 流れる | 流れる | md は aislop の入力に無い |
| `check` / actor Cargo・source dependency directions | 流さない | 流れる | 流れる | md を読まない |
| `check` / execution host definers carry links | 流さない | 流れる | 流れる | md を読まない |
| `check` / kernel source tests manifest | 流さない | 流れる | 流れる | md を読まない |
| `check` / cargo test（3 本） | 流さない | 流れる | 流れる | md を読む Rust の試験は syn-check だけで、その md は `docs-only` から外した |
| `check` / cargo clippy（2 本）、cargo fmt | 流さない | 流れる | 流れる | |
| `check` / cargo check (no_std, thumbv7em)（2 本） | 流さない | 流れる | 流れる | |
| `check` / no-test-support verify | 流さない | 流れる | 流れる | |
| `check` / lock discipline trial | 流さない | 流れる | 流れる | |
| `check` / syn-check tests | 流さない | 流れる | 流れる | legacy_ui の md は `docs-only` から外した |
| `check` / No syn-check suppression comments、syn checker（base と head） | 流さない | 流れる | 流れる | `.rs` だけを見る |
| `check` / PR public API additions | 流さない | 対象外（`ci.yml:327` は PR だけ） | 対象外 | `continue-on-error: true` の報告。md だけの PR では公開 API の差分が無い |
| `check` / MBT replays are selected | 流さない | 流れる | 流れる | |
| `check` / Report candidate MBT replay selection | 流さない | 流れる | 流れる | 報告だけ |
| `quint-parts` | 流さない | 流れる | 流れる | |
| `quint (mbt)` | 流さない | 流れる（mbt は常に選ばれる） | 流れる | |
| `quint (specs)`、`quint (fixtures)` | 今も md だけの PR では流れない | md だけなら `unchanged` で流れない | 流れる | 本設計で変わらない |
| `windows` | 流さない | 対象外（今も merge group では流れない） | 流れる | md を読まない |
| `id-allocator` | 流さない | 対象外（同上） | 流れる | md を読まない |
| 重い 6 本 | 流さない（`docs/` と最上位の md だけなら legacy-2281 で既に飛んでいる。それ以外の md では新しく外れる） | 対象外（同上） | 流れる | 代わりに流れる場所は `push: main` だけ。6 本が読むのは crate と tools のソースと `mbt-replays` で、md は読まない（`docs/design/ci-pr-path-skip-design.md` 2 節） |

`windows`・`id-allocator`・重い 6 本は、md だけの PR では merge group でも流れず、`push: main` で初めて流れる。どれも md を読まないので、md だけの変更でこれらが落ちることは無いと考える（推定）。落ちたら 7 節の戻す基準に当たる。

## 7. 規則 A の伺い（経路ごとに 1 本）

- **経路**：Main PR CI の PR 段（`ci.yml` と `main-pr-ci.yml` の Gate）。legacy-2281＋legacy-2349（`pr-ci-jobs` の接続）と同じ経路の 2 本目になる。
- **承認**：本件の伺いはオーナー承認済み。
- **直前の窓の確定結果**：legacy-2281＋legacy-2349 の合算 10 グループの窓はオーナー承認済み。Fail-First は 1/1、窓の 10 グループは 10/10 全成功、後続を含めて 18/18 全成功、p50 は 118 秒から 3 秒になった。
- **本設計で減る数（見込み）**：4 節の表のとおり。md だけの PR 1 本あたり、自前ランナーで `check`・`quint-parts`・`quint (mbt)` の分（直近 50 本の窓で約 33 分、300 本の窓で約 24 分）が減る。GitHub 提供ランナーでは `windows`・`id-allocator` の分が減る。`docs/` と最上位以外の md では、重い 6 本の分も減る。代わりに `docs-check`（GitHub 提供ランナー。所要は 5.3 節）が増える。
- **戻す基準**（どれか 1 つで、`docs-only` の出力を常に `false` にする 1 行の変更で戻す）：
  1. `push: main` で、`docs-only=true` だった PR のマージに起因するジョブの失敗が 1 件でも出た。
  2. merge group で、`docs-only=true` だった PR を含むグループが、PR 段で飛ばした検査（6 節で「流さない」の行）で 1 件でも落ちた。
  3. `docs-only=true` なのに md 以外のパスを含んでいた PR が 1 本でも見つかった（判定の誤り）。
  4. `Fraktor CI Gate` が、`docs-only=true` の PR で `docs-check` の失敗を見逃して通した。
- **測る窓**：md だけの PR は全体の約 3%（300 本中 10 本）なので、merge group 10 本の窓にはほぼ入らない。そこで 2 段で測る。
  1. 接続の後の merge group 10 本と、2026-12-12 の中間確認。
  2. `docs-only=true` を出した PR 10 本で最終確認。300 本の窓（約 3.5 日で 10 本）の割合なら 3〜4 日かかる（推定）。
- **測る間の決まり**：戻す基準に 1 件でも当たれば、すぐに `docs-only` を常に `false` にして戻す。`docs-only=true` の PR が 10 本そろうまで、同じ経路に次の CI の変更を重ねない。測りと報告は運用担当が行う。

## 8. やらないこと

- `paths-ignore` を workflow に付けること。必須チェックが「保留」のまま残り、キューに入れなくなる。
- md を読む検査を名指しで並べた軽いゲートを作ること。読み手が増えたときに漏れる。
- `merge_group` と `push: main` で何かを飛ばすこと。
- `quint-verify.yml`・`lean-verify.yml`・`security.yml` の変更。前の 2 本は既に md だけの PR で軽く、`security.yml` は別の 1 本にする。

## 付録 A. 道具

作業ツリーの外（scratchpad）に置いた。実装の PR では、`docs-only` の判定は `scripts/select_pr_ci_jobs.py` に入れ、数える道具は入れない。

- `sitecustomize.py`：`MD_AUDIT_LOG` を設定したときだけ、リポジトリ内の `.md` を開いた記録を残す監査フック。
- `classify_prs.py`、`fp_classify.py`：first-parent のコミットの差分から、md だけ・非チェック対象 md だけを判定する。
- `pr_job_minutes.py`、`agg.py`：PR の run のジョブ分を、ランナーの種類（`labels` に `self-hosted` があるか）と結果ごとに足す。
