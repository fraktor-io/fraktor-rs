# Main PR CI 重ジョブ 6 本のフェイルクローズ変更パス判定設計・規則 D 代替確認表

> **現在の仕組み（`main`、2026-12-19）。** `main` のマージキューは無効である（#1244）。PR は必須チェックが緑になり、会話がすべて解決すると auto-merge（`gh pr merge --auto --squash`）で入る。この文書が書く `merge_group` の run はもう起きない。各ジョブがイベントごとにどのランナーで流れるかは、`xtask workflow-route render` がルーティング表から生成する（#1319）。重い検査は `main` で 1 時間に 1 回流れる（`ci.yml` と `lean-verify.yml` の schedule）。ただし platform のジョブ（Windows、`id-allocator`、link check の macOS の行）は 03:17 UTC の run でだけ流れる。GitHub がその schedule をまばらにしか届けない間は、`main` への 1 時間ごとの `workflow_dispatch` の run が代わりを務める（#1349）。Lean Verify は対象ごとに 1 ファイルの `tools/lean/targets/<Name>.json` を読む。
>
> **issue の番号。** `legacy-N` の形の参照は、このリポジトリを 2026-12-14 に作り直す前の tracker の issue や PR の番号である。ここでは解決しないので、ラベルとしてだけ残す。

## 1. 目的と位置づけ

本設計書は、Issue legacy-2281 の前段準備として `pull_request`（対 `main`）実行時に不要な 6 重ジョブを安全にスキップするためのフェイルクローズ変更パス判定スクリプト（`scripts/select_pr_ci_jobs.py`）、単体テスト（`scripts/select_pr_ci_jobs_test.py`）、規則 D 代替確認表、および直近 20 マージ済み PR への当て込み実測結果を記録する。

- **ワークフロー接続（規則 A 1 本目）**: `.github/workflows/ci.yml` の判定ジョブ `pr-ci-jobs` が `pull_request` のときだけ本スクリプトを流し、6 ジョブの `if:` が `false` の出力のときだけそのジョブを飛ばす。接続の形と `Fraktor CI Gate` の扱いは 6 節に書く。
- **対象 6 ジョブ**:
  1. `no-std-reentry`
  2. `kernel-no-std`
  3. `embedded-link-check`
  4. `execution-host-link-check`
  5. `fsm-timer-scan-coverage`（数える相手だった FSM のタイマーの表が無くなるので削除した、#2486。以下の表と実測は 2026-12-10 時点の 6 ジョブのまま残す）
  6. `condition-one-coverage`

## 2. 依存グラフ一次確認（`Cargo.toml`・symlink・`include_str!`・`mbt-replays`）

各ジョブが実際に読み込むクレートとファイルを、ワークスペース `Cargo.toml`、`tools/**/Cargo.toml`、`.github/workflows/ci.yml`、および `include_str!` 参照から一次確認した結果は以下の通りである。

| ジョブ | ビルド・実行対象 | 直接・推移的な依存クレート／参照ファイル |
|---|---|---|
| `no-std-reentry` | `tools/no-std-reentry-verify`（default / `--features std` / `thumbv7em`）＋`mbt_test_selection.py --job no-std-reentry` | `fraktor-actor-adaptor-std`, `fraktor-actor-kernel`, `fraktor-actor-domain`, `fraktor-actor-port`, `fraktor-actor-typed-kernel`, `tools/no-std-reentry-verify/*`, `mbt-replays/*.json`（`job == "no-std-reentry"`） |
| `kernel-no-std` | `tools/kernel-source-tests`（`test-support` / `test-support,blocking-api`）＋`mbt_test_selection.py --job kernel-no-std` | `fraktor-actor-kernel`（`src/kernel_src` シンボリックリンク）, `fraktor-actor-domain`, `fraktor-actor-port`, `tools/kernel-source-tests/*`, `tools/kernel-test-host/*`, `crates/actor/bundle/tests/*`（`include_str!`）, `mbt-replays/*.json`（`job == "kernel-no-std"`） |
| `embedded-link-check` | `tools/embedded-link-check`（`thumbv7em` リンク検証） | `fraktor-actor`, `fraktor-actor-kernel`, `fraktor-actor-domain`, `fraktor-actor-port`, `fraktor-actor-adaptor-std` / `fraktor-actor-adaptor-tokio`（フェイルクローズ対象）, `tools/embedded-link-check/*` |
| `execution-host-link-check` | `tools/execution-host-link-check`（`ubuntu-latest` / `macos-15-intel`） | `fraktor-actor-kernel`, `fraktor-actor-domain`, `fraktor-actor-port`, `tools/execution-host-link-check/*` |
| `fsm-timer-scan-coverage` | `tools/kernel-source-tests`（`-C instrument-coverage`）＋`xtask fsm-timer-scan-coverage`（`tools/xtask/xtask/src/fsm_timer_scan.rs`、`tools/xtask/fsm-timer-scan-domain`） | `fraktor-actor-kernel`, `fraktor-actor-domain`, `fraktor-actor-port`, `tools/kernel-source-tests/*`, `tools/kernel-test-host/*`, `crates/actor/bundle/tests/*`, `scripts/*` |
| `condition-one-coverage` | `tools/kernel-source-tests`（`-C instrument-coverage`）＋`scripts/condition_one_coverage.py` | `fraktor-actor-kernel`, `fraktor-actor-domain`, `fraktor-actor-port`, `tools/kernel-source-tests/*`, `tools/kernel-test-host/*`, `crates/actor/bundle/tests/*`, `scripts/*` |

**一次確認で判明した重要点**:
- `tools/no-std-reentry-verify/Cargo.toml` は `fraktor-actor-typed-kernel` へ直接依存しているため、`crates/actor-typed/kernel/**` の変更は `no-std-reentry` を必ず `true` とし、残る 5 ジョブのみを `false` とする。
- `mbt-replays/*.json` には `job == "kernel-no-std"` の登録（36 件）が含まれるため、`mbt-replays/*.json` を一律非影響とはせず、JSON 内の `job` フィールドを読み取って該当ジョブを `true` とする（読取不能・破損 JSON・`mbt-replays.json` は `kernel-no-std` と `no-std-reentry` を `true` にフェイルクローズ）。

## 3. フェイルクローズ判定仕様（`scripts/select_pr_ci_jobs.py`）

以下のいずれかに該当する場合は、無条件で 6 ジョブすべてを `true` にする。

1. `event != "pull_request"`（`merge_group`・`push`・`workflow_dispatch`・空値）または `base_ref != "main"`。
2. `--base` が空またはオールゼロ SHA（`0000...0000`）、`git diff` 失敗、または変更ファイル一覧が空。
3. 以下のグローバル影響ファイルが 1 件でも含まれる:
   `Cargo.toml`, `Cargo.lock`, `rust-toolchain`, `rust-toolchain.toml`, `.cargo/*`, `.github/*`, `scripts/*`
4. 依存表（`PATH_RULES`）に明示されていない未知のパス（未知のトップレベルファイル、未知の `crates/*`、未知の `tools/*`、絶対パス、`..` を含むパス）。

明確に非影響と証明できる変更（`docs/*`, `examples/*`, `specs/requirements/*`, `ledger/*`, `quint-verify/*`, `quint-verify.json`, `tools/lean/*`, `legacy-workflow/*`, `README*.md`, `AGENTS.md`, `CLAUDE.md`, `SECURITY.md`, `NOTICE`, `LICENSE-APACHE`, `crates/fraktor-stream-*/*`, `crates/actor-testkit/bundle/*`, `crates/actor-testkit-typed/bundle/*`, `crates/persistence*/*/*`, `crates/remote*/*/*`, `crates/cluster*/*/*`, および `job` が 6 ジョブ外の `mbt-replays/*.json`）のみで構成される場合、非影響ジョブを `false` とする。

`persistence`・`remote`・`cluster` の crate は、どの重ジョブのツールからも届かない。`scripts/select_pr_ci_jobs_crates.py` は crate を 1 つずつ名指しするので、新しい crate は規則に足すまで全ジョブを流す。`scripts/select_pr_ci_jobs_closure_test.py` は、重ジョブがビルドする各ツールの `Cargo.toml` から依存（`path`・`workspace = true`・optional・target 別・dev・build・`[patch]`・シンボリックリンク）を推移的に読み、次を確かめる。たどれない書き方（`git`、`fraktor-*` の版だけの指定など）は失敗にする。

- ツールがビルドする crate の変更は、そのツールのジョブを必ず選ぶ。
- 上の 3 系統の crate は、届いた crate の dev-dependencies まで数えても、どのツールからも届かない。

ツールがこの 3 系統に依存し始めたら、その `Cargo.toml` の変更で python ゲートが流れ、この試験が落ちる。`.qnt` の変更は、どの crate のものでも `quint-pr-checks` を選ぶ。

出力形式:
- 標準出力: 6 ジョブの `true`/`false` を含む JSON オブジェクト（1 行）。
- `GITHUB_OUTPUT`（環境変数または `--github-output` 指定時）: `<job>=true|false` の 6 行を追記。

## 4. 規則 D 代替確認表（空欄なし）

| ジョブ | PR でスキップされる条件（`false`） | 影響変更時に PR で必ず実行される根拠（`true`） | `merge_group` / `Fraktor CI Gate` / その他経路での安全性保証 |
|---|---|---|---|
| `no-std-reentry` | `pull_request`（対 `main`）かつ変更が `fraktor-actor-port` / `fraktor-actor-kernel` / `fraktor-actor-domain` / `fraktor-actor-adaptor-std` / `fraktor-actor-typed-kernel` / `tools/no-std-reentry-verify` / `job=="no-std-reentry"` の `mbt-replays` / グローバル影響パス・未知パスを一切含まない | `tools/no-std-reentry-verify/Cargo.toml` の全直接・推移依存クレートと `tools/no-std-reentry-verify/*`、グローバル設定・未知パスを `PATH_RULES` で `true` 固定。単体テストで負例を検証済み | `merge_group` では現行どおり `ci.yml` の `if` で非実行（`check`・`quint`・`Fraktor CI Gate` が必須）。マージ後は `push: main` で全ジョブが必ず実行される（`push` では判定ジョブ `pr-ci-jobs` が流れず出力が空になり、6 ジョブは `!= 'false'` で流れる。6 節） |
| `kernel-no-std` | `pull_request`（対 `main`）かつ変更が `fraktor-actor-port` / `fraktor-actor-kernel` / `fraktor-actor-domain` / `fraktor-actor/tests` / `tools/kernel-source-tests` / `tools/kernel-test-host` / `job=="kernel-no-std"` の `mbt-replays` / グローバル影響パス・未知パスを一切含まない | `tools/kernel-source-tests/Cargo.toml`、`src/kernel_src` symlink、`include_str!` 先（`crates/actor/bundle/tests/*`）、および `mbt-replays/*.json` の `job` 検査で `true` 固定。ローカル `check_pr.sh`（`select_check_pr_jobs.py`）とも整合 | `merge_group` では `check`（workspace 全 test/clippy/`no_std` check）・`quint`・`Fraktor CI Gate` が必須通過。マージ後は `push: main` で必ず全実行（判定ジョブが流れず出力が空のため。6 節）。ローカル `check_pr.sh` でも入力変更時に実行 |
| `embedded-link-check` | `pull_request`（対 `main`）かつ変更が `fraktor-actor` / `fraktor-actor-adaptor-*` / `fraktor-actor-kernel` / `fraktor-actor-domain` / `fraktor-actor-port` / `tools/embedded-link-check` / グローバル影響パス・未知パスを一切含まない | `tools/embedded-link-check/Cargo.toml` の全直接・推移依存クレート（`fraktor-actor` 含む）と `tools/embedded-link-check/*` を `true` 固定 | `merge_group` では `check` の `cargo check (no_std, thumbv7em)` と `Fraktor CI Gate` が必須通過。マージ後は `push: main` で必ず全実行。ローカル `check_pr.sh` でも入力変更時に実行 |
| `execution-host-link-check` | `pull_request`（対 `main`）かつ変更が `fraktor-actor-kernel` / `fraktor-actor-domain` / `fraktor-actor-port` / `tools/execution-host-link-check` / グローバル影響パス・未知パスを一切含まない | `tools/execution-host-link-check/**` の全サブワークスペースの依存先（`fraktor-actor-port`, `fraktor-actor-kernel`, `fraktor-actor-domain`）とツール本体を `true` 固定 | `merge_group` では `check` の `execution host definers carry links`・`no-test-support verify`・`Fraktor CI Gate` が必須通過。マージ後は `push: main` で Linux / macOS 両行が必ず全実行。ローカル `check_pr.sh` でも Linux 行を実行 |
| `fsm-timer-scan-coverage` | `pull_request`（対 `main`）かつ変更が `fraktor-actor-port` / `fraktor-actor-kernel` / `fraktor-actor-domain` / `fraktor-actor/tests` / `tools/kernel-source-tests` / `tools/kernel-test-host` / グローバル影響パス（`scripts/*` 含む）・未知パスを一切含まない | `tools/kernel-source-tests` の全依存、`crates/actor/bundle/tests/*`、`scripts/*`、および規則に当たらない `tools/xtask/*`（`fsm-timer-scan-coverage` の判定を含む）を `true` 固定 | `merge_group` では `check`・`quint`・`Fraktor CI Gate` が必須通過。マージ後は `push: main` で必ず全実行。ローカル `check_pr.sh` でも入力変更時に実行 |
| `condition-one-coverage` | `pull_request`（対 `main`）かつ変更が `fraktor-actor-port` / `fraktor-actor-kernel` / `fraktor-actor-domain` / `fraktor-actor/tests` / `tools/kernel-source-tests` / `tools/kernel-test-host` / グローバル影響パス（`scripts/*` 含む）・未知パスを一切含まない | `tools/kernel-source-tests` の全依存、`crates/actor/bundle/tests/*`、および `scripts/*`（`scripts/condition_one_coverage.py` を含む）を `true` 固定 | `merge_group` では `check`・`quint`・`Fraktor CI Gate` が必須通過。マージ後は `push: main` で必ず全実行。ローカル `check_pr.sh` でも入力変更時に実行 |

## 5. 直近 20 マージ済み PR への当て込み実測レポート

### 測定条件
- 対象: `origin/main` の直近 20 マージ済み PR（`f03e9a907`〜`f43f8fac8`、2026-12-10 時点）。
- 判定方法: 各コミットの `git diff-tree --no-commit-id --name-only -r <sha>` を `select_pr_ci_jobs("pull_request", files, read_file=...)` へ入力（`mbt-replays/*.json` は当該コミット時点の `git show <sha>:<path>` を参照）。
- 比較基準: 各 PR で最大 6 ジョブ × 20 PR = **120 ジョブ実行**。

### 実測結果一覧

| # | PR | コミット | ファイル数 | 実行 / スキップ | 実行ジョブ | 主な変更パス | 誤スキップ確認 |
|---:|---|---|---:|---:|---|---|---|
| 1 | legacy-2260 | `f03e9a907` | 80 | 6 / 0 | 全 6 本 | `crates/actor-typed/kernel`, `scripts/quint_fixtures/*`, `tools/lean` | なし（`scripts/*` フェイルクローズ） |
| 2 | legacy-2267 | `a8d9fc024` | 33 | 0 / 6 | なし | `crates/stream/kernel`, `docs`, `mbt-replays` (`quint`), `quint-verify`, `specs/requirements` | なし（Stream 仕様・文書のみ） |
| 3 | legacy-2264 | `9f985c127` | 59 | 6 / 0 | 全 6 本 | `crates/actor/bundle`, `crates/actor/kernel`, `tools/no-std-reentry-verify` | なし（kernel 変更） |
| 4 | legacy-2269 | `9b542852e` | 63 | 6 / 0 | 全 6 本 | `crates/actor/bundle`, `crates/actor/kernel`, `crates/actor/domain` | なし（kernel 変更） |
| 5 | legacy-2266 | `470039464` | 38 | 6 / 0 | 全 6 本 | `crates/actor/bundle`, `crates/actor/kernel`, `tools/lean` | なし（kernel 変更） |
| 6 | legacy-2262 | `768243e2f` | 3 | 6 / 0 | 全 6 本 | `.github/ISSUE_TEMPLATE`, `AGENTS.md`, `docs` | なし（`.github/*` フェイルクローズ） |
| 7 | legacy-2263 | `a901f27fd` | 19 | 6 / 0 | 全 6 本 | `crates/actor/bundle`, `crates/actor/adaptor-tokio`, `scripts/quint_fixtures/*` | なし（adaptor + `scripts/*`） |
| 8 | legacy-2253 | `5a003254f` | 104 | 0 / 6 | なし | `crates/fraktor-stream-*`, `ledger`, `mbt-replays` (`quint`/`check`), `specs/requirements`, `tools/lean` | なし（Stream + Lean のみ） |
| 9 | legacy-2258 | `d4d7bf3b9` | 2 | 0 / 6 | なし | `README.md`, `README.ja.md` | なし（文書のみ） |
| 10 | legacy-2261 | `d6fa2c324` | 9 | 0 / 6 | なし | `examples/*` | なし（独立例題クレートのみ） |
| 11 | legacy-2259 | `eccb632c1` | 21 | 6 / 0 | 全 6 本 | `crates/actor-typed/kernel`, `crates/actor-testkit-typed/bundle`, `scripts/quint_fixtures/*`, `tools/lean` | なし（`scripts/*` フェイルクローズ） |
| 12 | legacy-2255 | `7cd7b2d4b` | 61 | 6 / 0 | 全 6 本 | `docs/pekko-differences`, `scripts/*`, `tools/requirements-trace` | なし（`scripts/*` フェイルクローズ） |
| 13 | legacy-2256 | `971f3e77c` | 14 | 1 / 5 | `kernel-no-std` | `mbt-replays`（`kernel-no-std` + `quint`）, `quint-verify` | なし（`kernel-no-std` 登録を捕捉） |
| 14 | legacy-2245 | `a4fedb86d` | 38 | 6 / 0 | 全 6 本 | `crates/actor/kernel`, `tools/kernel-source-tests`, `tools/kernel-test-host` | なし（kernel 修正） |
| 15 | legacy-2251 | `a0d1cb36c` | 5 | 6 / 0 | 全 6 本 | `crates/actor/bundle`, `crates/actor/kernel`, `specs/requirements` | なし（kernel 変更） |
| 16 | legacy-2252 | `c5c6c65cf` | 2 | 6 / 0 | 全 6 本 | `crates/actor/bundle`, `crates/actor/kernel` | なし（kernel 変更） |
| 17 | legacy-2250 | `0c6e1e469` | 12 | 6 / 0 | 全 6 本 | `crates/actor/bundle`, `mbt-replays`, `scripts/quint_fixtures/*` | なし（actor + `scripts/*`） |
| 18 | legacy-2247 | `dfd52384a` | 24 | 6 / 0 | 全 6 本 | `crates/actor/bundle`, `mbt-replays`, `scripts/quint_fixtures/*` | なし（actor + `scripts/*`） |
| 19 | legacy-2249 | `f9791e142` | 14 | 0 / 6 | なし | `mbt-replays`（全件 `quint`）, `quint-verify` | なし（`quint` 登録のみ） |
| 20 | legacy-2248 | `f43f8fac8` | 7 | 6 / 0 | 全 6 本 | `Cargo.lock`, `examples/*` | なし（`Cargo.lock` フェイルクローズ） |

### 実測サマリと上限要因
- **総ジョブ実行数**: 120 本中 **35 本をスキップ**（実行 85 本、**削減率 29.2%**）。
- **誤スキップ**: **0 件**（特に legacy-2256 の `mbt-replays/*.json` における `job == "kernel-no-std"` を漏れなく捕捉し、`kernel-no-std` を実行対象に残した）。
- **削減率の保守的上限要因**:
  - 今回の 20 PR には kernel/actor 本体変更 PR が 10 本含まれるため、理論上のスキップ上限は最大 60/120（50%）付近である。
  - さらに legacy-2260・legacy-2259（`actor-typed`＋`scripts/quint_fixtures/*`）および legacy-2262（`.github/ISSUE_TEMPLATE/*`）は、現行のフェイルクローズ規則（`scripts/*`・`.github/*` を一律全 6 本 `true`）により安全側へ倒したため 18 本分が実行側へ計上されている。初回導入では安全性を最優先し、運用実績を積んだ後に `scripts/quint_fixtures/*` の切り出し等を別課題で検討する。

## 6. ワークフロー接続（`.github/workflows/ci.yml`）

- **判定ジョブ `pr-ci-jobs`**: `if: github.event_name == 'pull_request'`、`ubuntu-latest`（`fraktor-pr` の枠を取らない。#1319 以降、同一リポジトリの Ready PR では hosted runner の上限を待たないよう `fraktor-pr` で動く）、`timeout-minutes: 5`。checkout は `fetch-depth: 2` で、テストマージを第一親と比べる（`--base HEAD^1 --head HEAD`、`scripts/ci_quint_parts.py` と同じ取り方）。判定の step は `continue-on-error: true` で、落ちたときは出力が空になる。
- **6 ジョブの条件**: `needs: pr-ci-jobs` と `if: ${{ !cancelled() && <従来の条件> && needs.pr-ci-jobs.outputs.<job> != 'false' }}`。
  - `!cancelled()` があるので、判定ジョブが skipped（`push`・`workflow_dispatch`・`merge_group`）でも、失敗しても、6 ジョブは skipped にならない。status 関数の無い `if` には暗黙の `success()` が付き、これが偽になって黙って飛ぶので外さない。
  - 比較は `!= 'false'` にする。出力が空（判定の失敗・判定ジョブが流れないイベント）なら流す。
  - `merge_group` では従来どおり流さない（`github.event_name != 'merge_group'` を残す）。
- **`Fraktor CI Gate`**: `main-pr-ci.yml` は変えない。Gate が読むのは `needs.ci.result`・`check-result`・`full-check`・`quint-specs` だけで、6 ジョブの結果は直接読まない。再利用ワークフローの結果は、skipped のジョブを成功と数える。`merge_group` では従来から同じ 6 ジョブが skipped のまま Gate が success になっている（run 48546190723）。ジョブの失敗と `cancelled` は `needs.ci.result` を `success` 以外にし、Gate を落とす。ブランチ保護の必須チェックは `Check unresolved comments`・`Fraktor CI Gate`・`Quint Verify Gate`・`Lean Verify Gate` の 4 つで、6 ジョブは入っていない。
- **試験**: `scripts/select_pr_ci_jobs_test.py` の `CiWorkflowWiringTests` は、ci.yml の `if:` を式として評価する。暗黙の `success()` も写し、イベント × 判定の出力（`true`・`false`・空）の表で 6 ジョブが流れるかを確かめる。`FraktorCiGateTests` は Gate の `Require CI success` を取り出し、`success` で通ること、`failure`・`cancelled`・`skipped`・空で落ちることを確かめる。
- **戻す基準**: 接続後の `push: main` で、PR で飛ばしたことに起因する 6 ジョブの失敗が 1 件でも出たら、すぐにそのジョブの飛ばす条件を外す。漏れた依存パスは `PATH_RULES` と単体テストに足す。
