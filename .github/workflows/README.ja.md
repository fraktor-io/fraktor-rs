# GitHub Actions ワークフロー設計

[English](README.md) | 日本語 | [`.github/` ディレクトリ構成](../index.ja.md)

`fraktor-io/fraktor-rs` では、負荷の高いビルドや検証を `pull_request` で実行し、マージキュー（`merge_group`）では事前条件フィンガープリントの照合だけを行う構成を採っています。
Rust のビルド、モデルベーステスト（MBT）、Quint モデル検査、Lean 4 証明は `pull_request` で実行し、検証済みの決定的な事前条件アーティファクトを記録します。
マージキューに入った時点では、`ubuntu-latest` 上でフェイルクローズのフィンガープリント照合のみを実行するため、セルフホストランナーを消費せずに安全性を保ちます。

## 3 層の実行モデル

```mermaid
flowchart TD
    subgraph L1["第 1 層: pull_request (全検証とフィンガープリント記録)"]
        PR_Event["main 向け pull_request"]
        Main_PR["main-pr-ci.yml が ci.yml を呼び出し (Rust, fast-gates, Quint MBT, no_std)"]
        Docs_PR["docs-ci.yml (docs-hygiene, website-check, doc-semantic-verify)"]
        Quint_PR["quint-verify.yml (PR 7 シャードと変更スペックのフル検証)"]
        Lean_PR["lean-verify.yml (Charon, Aeneas, Lean 4 証明)"]
        Aux_PR["bug-pr-mbt.yml, requirements-trace.yml, security.yml, ledger-domain-differential.yml"]
        Record["record-precondition (同一リポジトリ PR のみ: ツリーまたは入力 SHA-256 を記録)"]

        PR_Event --> Main_PR
        PR_Event --> Docs_PR
        PR_Event --> Quint_PR
        PR_Event --> Lean_PR
        PR_Event --> Aux_PR
        Main_PR --> Record
        Docs_PR --> Record
        Quint_PR --> Record
        Lean_PR --> Record
    end

    subgraph L2["第 2 層: merge_group (ubuntu-latest のみでフェイルクローズ照合)"]
        MG_Event["merge_group checks_requested"]
        MG_Main["main-pr-ci.yml (ci.yml をスキップし親コミットと HEAD ツリーを照合)"]
        MG_Docs["docs-ci.yml (親コミットと docs-ci 入力 SHA-256 を照合)"]
        MG_Quint["quint-verify.yml (変更があれば quint 入力 SHA-256 を照合)"]
        MG_Lean["lean-verify.yml (変更があれば lean 入力 SHA-256 を照合)"]
        MG_Other["bug-pr-mbt.yml, requirements-trace.yml, merge-group-sweep.yml"]
        MG_Gates["必須ゲート: Fraktor CI Gate, Docs CI Gate, Quint Verify Gate, Lean Verify Gate, Bug PR MBT evidence"]

        MG_Event --> MG_Main
        MG_Event --> MG_Docs
        MG_Event --> MG_Quint
        MG_Event --> MG_Lean
        MG_Event --> MG_Other
        Record -. "GitHub API 経由でアーティファクト照合" .-> MG_Main
        Record -. "GitHub API 経由でアーティファクト照合" .-> MG_Docs
        Record -. "GitHub API 経由でアーティファクト照合" .-> MG_Quint
        Record -. "GitHub API 経由でアーティファクト照合" .-> MG_Lean
        MG_Main --> MG_Gates
        MG_Docs --> MG_Gates
        MG_Quint --> MG_Gates
        MG_Lean --> MG_Gates
        MG_Other --> MG_Gates
    end

    subgraph L3["第 3 層: push main と schedule (安全網、キャッシュ生成、定期監査)"]
        Push_Main["main への push"]
        CI_Main["ci.yml (Rust と Quint の安全網; main でのみ rust-cache を保存)"]
        Docs_Main["docs-ci.yml, lean-verify.yml, security.yml, line-count.yml"]
        Quint_Net["quint-net.yml (CI 失敗時に workflow_run で追跡 Issue を作成)"]
        Sched["定期監査: quint-verify (週次), lean-verify (週次), ignored-tests (日次), security (日次), requirements-trace-daily (日次), line-count (日次), spec-port-gaps (週次)"]

        MG_Gates --> Push_Main
        Push_Main --> CI_Main
        Push_Main --> Docs_Main
        CI_Main --> Quint_Net
    end
```

## 全 16 ワークフロー一覧

`.github/workflows/` 配下の全 16 ワークフローについて、各 YAML 定義から直接確認したトリガー、実行環境、役割、必須ゲートジョブ名をまとめます。

| ワークフロー | トリガー | 実行環境（ランナー） | 役割 | 必須ゲートジョブ名 |
|---|---|---|---|---|
| [`main-pr-ci.yml`](main-pr-ci.yml) (`Main PR CI`) | `pull_request`（`main`: `opened`, `synchronize`, `reopened`）、`merge_group`（`checks_requested`） | `merge-group-precondition`・`record-precondition`・`gate` は `ubuntu-latest`。`pull_request` のみ `ci.yml` を呼び出す | `main` 向け PR とマージキューの主ワークフロー。同一リポジトリ PR では `ci.yml` 実行後に `main-pr-ci` 事前条件を記録し、`merge_group` では `ci.yml` を再実行せず `HEAD^{tree}` を照合する | `Fraktor CI Gate` |
| [`ci.yml`](ci.yml) (`CI`) | `pull_request`（`branches-ignore: [main]`）、`push`（`main`、docs 系 `paths-ignore` と `!**/*.qnt`）、`workflow_call`、`workflow_dispatch` | 同一リポジトリ `pull_request` の主要・重量級 Linux ジョブは `[self-hosted, linux, ARM64, fraktor, fraktor-pr]`。フォーク PR と `push: main` は `ubuntu-latest` へフォールバック。`windows` は `windows-latest`、`execution-host-link-check` は Linux・Windows・macOS | Rust 本体、fast-gates、Quint/MBT リプレイ、`no_std`、カバレッジ、Windows、`docs-check` を実行する再利用ワークフロー。`push: main` で `Swatinem/rust-cache@v2` を保存する | 直接はなし（`main-pr-ci.yml` の `Fraktor CI Gate` が集約） |
| [`docs-ci.yml`](docs-ci.yml) (`Docs CI`) | `pull_request`（`main`: `opened`, `synchronize`, `reopened`）、`merge_group`（`checks_requested`）、`push`（`main`）、`workflow_dispatch` | 全ジョブ `ubuntu-latest` | ドキュメントの公開衛生検査、Web サイトのビルドと検証、ドキュメント意味検証を独立実行する。`merge_group` では `docs-ci` 入力ツリー SHA-256 を照合する | `Docs CI Gate` |
| [`quint-verify.yml`](quint-verify.yml) (`Quint Verify`) | `pull_request`、`merge_group`（`checks_requested`）、`schedule`（`0 18 * * 6`、週次）、`workflow_dispatch` | 変更検知・事前条件・ゲートは `ubuntu-latest`。同一リポジトリ PR のシャードと変更スペックフル検証は `[self-hosted, linux, ARM64, fraktor, fraktor-pr]`（フォーク PR は `ubuntu-latest`）。定期フル実行は `[self-hosted, linux, ARM64, fraktor]`（`max-parallel: 3`） | Apalache による `.qnt` 仕様のモデル検査を PR 7 シャードと変更スペックのフル予算で実行する。`merge_group` では `quint` 入力 SHA-256 を照合する | `Quint Verify Gate` |
| [`lean-verify.yml`](lean-verify.yml) (`Lean Verify`) | `pull_request`、`merge_group`（`checks_requested`）、`push`（`main`）、`workflow_dispatch`、`schedule`（`0 18 * * 0`、週次） | 変更検知・事前条件・ゲートは `ubuntu-latest`。`verify` は同一リポジトリ PR・`push: main`・定期実行で `[self-hosted, linux, ARM64, fraktor-lean]`（フォーク PR は `ubuntu-24.04`） | `tools/lean/targets/*.json` に基づく Charon・Aeneas 抽出、Lean 4 証明と公理検査、Rust 対応検査を実行する。`merge_group` では `lean` 入力 SHA-256 を照合する | `Lean Verify Gate` |
| [`bug-pr-mbt.yml`](bug-pr-mbt.yml) (`Bug PR MBT`) | `pull_request`（`main`: `opened`, `reopened`, `synchronize`）、`merge_group`（`checks_requested`） | `ubuntu-latest` | `bug` Issue を閉じる PR を判定し、MBT 証跡を報告（`scripts/bug_pr_mbt.py`）するとともに、シフトレフト記述を強制検証（`scripts/bug_pr_shift_left.py --enforce`）する | `Bug PR MBT evidence` |
| [`requirements-trace.yml`](requirements-trace.yml) (`Requirements trace`) | `pull_request`（`main`: `opened`, `synchronize`, `reopened`、要件・crate・ledger・replay・検証ツールにパス限定）、`merge_group`（`checks_requested`） | `ubuntu-latest` | 今回の変更が要件トレーサビリティの新たな切れ目を増やしていないかを差分で検査する | なし（`Requirements trace (changed)`、非必須） |
| [`merge-group-sweep.yml`](merge-group-sweep.yml) (`Merge Group Sweep`) | `merge_group`（`checks_requested`） | `ubuntu-latest` | 再編成やマージ済みでブランチが消えた古い `merge_group` 実行をキャンセルし（`scripts/merge_group_sweep.py`）、ランナーを解放する | なし（運用スイープ） |
| [`merge-line.yml`](merge-line.yml) (`Merge Line`) | `check_suite`（`completed`）、`workflow_run`（`Main PR CI`、`Docs CI`、`Quint Verify`、`Lean Verify`、`Bug PR MBT` の `completed`）、`push`（`main`）、`schedule`（`*/5 * * * *`） | `ubuntu-latest` | マージ待ち行列を進める（`scripts/merge_line.py`、`scripts/merge_line_github.py`）。`bug` ラベルの PR を先に、次に変更行数の多い順、その次に作成の古い順に並べる。必須チェックが失敗中または実行中の PR、未解決のレビュースレッドがある PR、コンフリクトのある PR、`merge-hold` ラベルの PR は飛ばす。`main` を含みマージ状態が clean な最初の PR に head コミットを固定した auto-merge を設定し、`main` より遅れた緑の PR を先頭から 2 件 update-branch する。マージキューに PR がある間は何もしない。リポジトリ変数 `MERGE_LINE_MODE` が `act` のときだけ GitHub App のトークンで実行し、それ以外はジョブサマリーに判断を書くだけのシャドーモード | なし（マージ待ち行列の管理） |
| [`ignored-tests.yml`](ignored-tests.yml) (`Ignored tests`) | `schedule`（`40 17 * * *`、日次）、`workflow_dispatch`、`workflow_call` | `ubuntu-latest` | `#[ignore]` の理由に閉じた Issue 番号が残っていないか検査し、ワークスペースと `tools/kernel-source-tests` の ignored テストを実行する | なし（夜間監査） |
| [`security.yml`](security.yml) (`Security`) | `push`（`main`）、`pull_request`（`opened`, `synchronize`, `reopened`）、`schedule`（`17 3 * * *`、日次）、`workflow_dispatch` | `ubuntu-latest` | Trivy でファイルシステムの脆弱性・設定不備（`HIGH,CRITICAL`）とシークレット（`UNKNOWN`〜`CRITICAL`）を単一ジョブで走査し、秘密値を含まないルール ID と件数だけを要約に出す | なし（セキュリティ検査） |
| [`quint-net.yml`](quint-net.yml) (`Quint Net`) | `workflow_run`（`CI`、`completed`、`main`） | `ubuntu-latest` | `push: main` の `CI` 実行で Quint の spec または fixture パートが失敗・キャンセルされた場合、追跡 Issue を自動起票・更新する（`scripts/quint_net_report.py`） | なし（マージ後安全網） |
| [`requirements-trace-daily.yml`](requirements-trace-daily.yml) (`Requirements trace daily`) | `schedule`（`0 1 * * *`、日次）、`workflow_dispatch` | `ubuntu-latest` | 固定した Apache Pekko 原典ベースラインに対してリポジトリ全体の要件トレーサビリティを日次検査し（`tools/requirements-trace/trace_daily.py`）、単一の追跡 Issue と集計表を更新する | なし（日次監査） |
| [`ledger-domain-differential.yml`](ledger-domain-differential.yml) (`Ledger Domain Differential`) | `pull_request`（`tools/ledger-domain/**`、`ledger/tools/**`、本ファイルにパス限定）、`workflow_dispatch` | `ubuntu-24.04` | Rust 版台帳ドメインモデルと Python 版台帳ツールの出力を 3 シード（各 20,000 ノード）で差分テストし、乖離を防ぐ | なし（パス限定検査） |
| [`spec-port-gaps.yml`](spec-port-gaps.yml) (`Spec port gaps`) | `schedule`（`0 0 * * 1`、週次）、`workflow_dispatch` | `ubuntu-latest` | 読み取り専用の `render` ジョブで `docs/baseline/v2.0.0-spec-port-gaps.md` を再生成し、`contents: write` を分離した `publish` ジョブで `chore/spec-port-gaps-refresh-<run-id>-<attempt>` ブランチを push する | なし（週次更新ブランチ生成） |
| [`line-count.yml`](line-count.yml) (`Line count`) | `push`（`main`）、`schedule`（`23 4 * * *`、日次）、`workflow_dispatch` | `ubuntu-latest` | SHA-256 検証済みの固定バイナリ `tokei`（`v12.1.2`）で `.gitignore` を尊重しつつ行数集計（`Cargo.lock`・`package-lock.json`・`uv.lock` を除外）し、Markdown 集計表を `$GITHUB_STEP_SUMMARY` に出力して `loc.json` をアーティファクトとしてアップロードする読み取り専用ワークフロー | なし（読み取り専用の可観測性） |

## 設計の詳細

### 1. フェイルクローズな `merge_group` フィンガープリント照合

`merge_group` で Rust の全ビルド、Quint モデル検査、Lean 4 証明を毎回やり直すと、ランナー消費が倍増してマージキューの処理が滞ります。
一方で、`main` が更新されたり複数の PR が合成されたりした状態で検証を省くと、未検証のコードが `main` に入る危険が生じます。

この両立のため、`merge_group` を `ubuntu-latest` 上の暗号学的フィンガープリント照合に置き換えています。

- `main-pr-ci.yml` の `ci` ジョブには `if: ${{ github.event_name != 'merge_group' }}` を指定し、`merge_group` では `ci.yml` を呼び出しません。
- 同一リポジトリの `pull_request`（`github.event.pull_request.head.repo.full_name == github.repository`）で `ci` が成功すると、`record-precondition` が `scripts/check_merge_group_precondition.py record --kind main-pr-ci` を実行し、`HEAD^{tree}` を記録したアーティファクト `main-pr-ci-precondition-pr-<number>-<head_sha>` をアップロードします。
- `merge_group` では `merge-group-precondition` が `ubuntu-latest` 上で動作し、`HEAD` が `merge_group.head_sha` と一致することと `merge_group.base_sha` が第 1 親チェーン上にあることを検証したうえで（`Verify merge group parents`）、`scripts/check_merge_group_precondition.py verify --kind main-pr-ci` を実行します。
- 照合スクリプトは Git 履歴と GitHub REST API からマージグループに含まれる PR を特定し、そのワークフローと `head_sha` の公式な成功済み `pull_request` 実行からアーティファクトを取得して、現在のツリーと完全一致するか確認します。

`docs-ci.yml`、`quint-verify.yml`、`lean-verify.yml` も同じ仕組みを使い、`scripts/merge_group_precondition_hash.py` でそれぞれの閉じた入力集合に対する決定的な SHA-256（ソート済み `<path>\0<blob_sha>\n` のハッシュ）を照合します。

- `--kind docs-ci`: `docs/`、`website/`、`tools/doc-semantic-verify/`、`*.md`、Docs CI 関連スクリプトとワークフローを対象とし、`Verify merge group parents` と閉じたシンボリックリンク検査も実施します。
- `--kind quint`: `*.qnt`、`quint-verify.json`、`quint-verify/`、`scripts/quint_*.py`、`scripts/mbt_registry.py`、事前条件スクリプト、`quint-verify.yml` を対象とします。
- `--kind lean`: `tools/lean/`、ルートの `Cargo.toml`・`Cargo.lock`・`rust-toolchain.toml`、`scripts/lean_*`、事前条件スクリプト、`lean-verify.yml`、`tools/lean/targets/*.json` に定義された `rust_paths`・`lean_paths`、さらに Git ツリーの blob から直接展開したローカル Cargo `path` 依存の推移閉包までを対象とします。

照合はすべてフェイルクローズで動作します。親コミット検証の失敗、許可されないシンボリックリンク（mode `120000`）、または GitHub API エラーは直ちに終了コード 1 で停止します。一方、候補 PR のアーティファクト照合では、`scripts/check_merge_group_precondition.py` がマージグループ内の検出済み PR をすべて検査し、欠落・対象外（フォーク PR など）・JSON 破損・ハッシュ不一致の候補を読み飛ばしながら、いずれかの同一リポジトリ PR の公式アーティファクトが現在のツリーと一致すれば通過させます。すべての候補を確認しても一致するアーティファクトが見つからない場合にのみ終了コード 1 で失敗します。同一リポジトリ PR の場合は最新 `main` へのリベースと PR CI の再実行で復旧できますが、フォーク PR はリベースして CI を再実行しても事前条件アーティファクトを記録できないため、フォーク PR のみを含むマージグループは検証に失敗し続けます。その場合はメンテナーが同一リポジトリの PR を作成またはミラーリングして復旧します。

### 2. Docs CI と Rust/Quint CI の相互分離

ドキュメントや Web サイト、意味検証ツールの変更で Rust ビルドやセルフホストランナーを消費しないよう、`docs-ci.yml` と `ci.yml` を相互に分離しています。

- **`scripts/select_pr_ci_jobs.py`（`ci.yml` 側）**: `main` 向けの `pull_request` と `merge_group` で変更ファイルを調べ、許可された Markdown、`website/`、`tools/doc-semantic-verify/` のみで構成され `*.qnt` を含まない場合に `docs-only=true` を返します。このとき 6 つの重量級ジョブ（`no-std-reentry`、`kernel-no-std`、`embedded-link-check`、`execution-host-link-check`、`fsm-timer-scan-coverage`、`condition-one-coverage`）と Rust 本体検査をすべてスキップし、`ubuntu-latest` 上の `docs-check` だけを実行します。
- **フェイルクローズな除外規則**: `.github/*`、`crates/*`、`tools/*/src/*`、`tools/*/tests/*` 配下の Markdown は、Rust のテストやビルド（`include_str!` や UI テストフィクスチャなど）が読む可能性があるため `docs-only` の対象外にしています。また、差分取得失敗、空の変更一覧、ベース SHA 欠落、未知のパスはいずれも `docs-only=false` かつ全重量級ジョブ有効へ倒れます。
- **`ci.yml` の `on.push.paths-ignore`**: `push: main` では `docs/**/*.md`、`website/**`、`tools/doc-semantic-verify/**`、およびルート直下の `README.md`・`README.ja.md`・`AGENTS.md`・`AGENTS.ja.md`・`CLAUDE.md`・`CHANGELOG.md`・`CHANGELOG.ja.md`・`SECURITY.md` を除外対象とします（`!**/*.qnt` で `.qnt` のみ再包含）。これらの除外パスだけを変更したマージは `ci.yml` を起動せず、`ci-push-main` 並列グループに入りません。一方、PR 側で `select_pr_ci_jobs.py` が `docs-only` と判定するそれ以外の Markdown パス（例: `scripts/issue-263/README.md`）は push 除外対象外であり、`ci-push-main` に入り得ます。
- **`scripts/detect_docs_ci_changes.py`（`docs-ci.yml` 側）**: `docs-hygiene`、`website-check`、`doc-semantic-verify` の要否を独立判定し、差分エラー時にはリポジトリに実在するチェックをすべて有効にします。最終段の `Docs CI Gate` は、必要なジョブが成功し不要なジョブがスキップされたことを厳密に確認します。

### 3. 直列の投機的リベーススタッキング

複数の PR が同時にマージ準備を終えたとき、1 本ずつマージして残りをリベースし直すと、毎回フル CI の待ち時間が発生します。
`merge_group` のフィンガープリント照合を使うと、次のように直列スタックで待ち時間を省けます。

1. 差分サイズが大きい順に PR を直線的に積み、すべての PR のベースを `main` に設定します（最大差分を `main` 直下に置く）。
2. スタックしたブランチを一斉に push し、全 PR の `pull_request` ワークフローを並列実行してそれぞれの事前条件アーティファクトを記録します。
3. 最下段の PR から順にマージキューへ投入します。スカッシュマージ時の `merge_group` ツリーがすでに検証済みの `HEAD^{tree}` と一致するため、数秒で通過します。
4. 上段の PR も、下段の PR を取り込んだ状態と同じツリーで検証済みのため、Rust・Quint・Lean を再実行せずに連続でマージできます。

仮に別の PR が割り込んで `main` が進んだ場合は、`merge_group` のツリーハッシュがアーティファクトと一致しなくなり、フェイルクローズで停止してリベース後の再検証を促します。

### 4. フォーク PR のセキュリティ分離と最小権限

セルフホスト ARM64 ランナーはチェックアウトしたブランチのコードを実行するため、信頼できないフォーク PR を受け入れない設計にしています。

- **セルフホストランナーのガード**: `ci.yml`、`quint-verify.yml`、`lean-verify.yml` では `github.event.pull_request.head.repo.full_name == github.repository` を満たす同一リポジトリ PR だけにセルフホストランナーを割り当て、フォーク PR は GitHub ホストの `ubuntu-latest` または `ubuntu-24.04` へフォールバックさせます。
- **事前条件アーティファクトの制限**: `record-precondition` も `head.repo.full_name == github.repository` を条件としており、フォーク PR が公式な事前条件アーティファクトを登録することはできません。
- **最小権限と `persist-credentials: false`**: ワークフロー既定の `permissions` を `contents: read` または `{}` に限定し、書き込み権限は狭いジョブだけに付与しています（`quint-net.yml` と `requirements-trace-daily.yml` の `issues: write`、`spec-port-gaps.yml` の `publish` ジョブの `contents: write`、`merge-group-sweep.yml` の `actions: write`）。`merge-line.yml` は `GITHUB_TOKEN` を読み取り専用のままにし、変更は act モードで作る GitHub App のインストールトークンだけで行います。`docs-ci.yml`、`ignored-tests.yml`、`line-count.yml`、`merge-group-sweep.yml`、`merge-line.yml`、`quint-net.yml`、`requirements-trace.yml`、`requirements-trace-daily.yml`、`security.yml`、`spec-port-gaps.yml` のチェックアウト、および `ci.yml`・`bug-pr-mbt.yml`・`quint-verify.yml` の一部ジョブでは `persist-credentials: false` を指定して `.git/config` へ認証情報を残しません。一方、`main-pr-ci.yml`（`merge-group-precondition`・`record-precondition`）、`lean-verify.yml`、`ledger-domain-differential.yml`、および `ci.yml`・`bug-pr-mbt.yml`・`quint-verify.yml` の残りのチェックアウトは `persist-credentials: false` を省略しており、ジョブ終了時のクリーンアップまで既定の認証情報を保持します。
- **コミット SHA ピン留めとバイナリダイジェスト検証**: フルコミット SHA で固定しているのは、4 つの `record-precondition` ジョブ（`main-pr-ci.yml`、`docs-ci.yml`、`quint-verify.yml`、`lean-verify.yml`）と `line-count.yml` の `actions/upload-artifact@ea165f8d...`、`security.yml` と `line-count.yml` の `actions/checkout@11d5960a...`、`security.yml` の `aquasecurity/trivy-action@ed142fd0...`、`quint-verify.yml` の `j5ik2o/ci/actions/quint-verify@e6ce0887...` です。それ以外のアーティファクト操作はメジャーバージョンタグ参照を使っており、`ci.yml` は `actions/upload-artifact@v7`、`lean-verify.yml` の `verify` ジョブは `actions/upload-artifact@v4`、`spec-port-gaps.yml` は `actions/upload-artifact@v4` と `actions/download-artifact@v4` を指定しています。また `.github/actions/quint-evaluator/action.yml` の `quint_evaluator`、`lean-verify.yml` の Aeneas・Lean リリース、`line-count.yml` の `tokei` `v12.1.2` は、固定した SHA-256 ダイジェストで検証します。

### 5. ワークフローの静的自己検証とキャッシュ衛生

ワークフロー定義の不備はマージ後や高負荷なマージキューで初めて露見しやすいため、YAML 自体を 2 本のテストで静的に検証しています。

- **`scripts/check_workflows.py`**: `scripts/check_fast_gates.sh` から毎回実行され、`.github/workflows/*.yml` に次の 6 規則を強制します。
  1. `edited`: `pull_request` の `edited` を購読するワークフローは、全ジョブの `if` で `github.event.changes.base` を確認し、ボットによる本文編集で不要な実行を起こさないこと。
  2. `bot-events`: `issue_comment`・`pull_request_review`・`pull_request_review_comment` をトリガーにするワークフローは、`concurrency.group` に PR 番号を含めること。
  3. `windows-shell`: Windows ランナー（またはマトリクスで Windows を含み得るランナー）上の複数行 `run` ステップでは、`shell: bash` を明示して PowerShell による途中失敗の見落としを防ぐこと。
  4. `skipped-needs`: 祖先がスキップされても動作するジョブ（`always()` または `cancelled()` を持つジョブ）に依存する下流ジョブにも `always()` または `cancelled()` を付け、意図しないスキップ伝播を防ぐこと。
  5. `rust-cache-save-policy`: すべての `Swatinem/rust-cache` ステップで `save-if: ${{ github.event_name == 'push' && github.ref == 'refs/heads/main' }}`（または `false`）を指定すること。
  6. `check-pr`: `ci.yml` の `check` ジョブに含まれるステップと `cargo` コマンドが、`scripts/check_pr.sh` と一致していること（CI 専用ステップは理由付きで明示登録）。
- **`scripts/workflow_triggers_test.py`**: 各ワークフローのトリガー、並列実行制御、ゲート判定式をオフラインでリプレイし、過去の不具合に対する負の対照を含めて検証します。

**キャッシュ保存方針とアーキテクチャ分離**:
GitHub Actions のキャッシュ上限はリポジトリあたり 10 GiB です。`Swatinem/rust-cache@v2` の保存を `push`（`refs/heads/main`）に限定することで、PR ごとの重複アップロードによるキャッシュ追い出しを防ぎつつ、PR やマージキューから温かいベースキャッシュを参照できます（`#230`）。
また、複数アーキテクチャやシャード間でキャッシュが混線しないよう、`ci.yml` の Quint MBT キャッシュはシャード単位（`quint-mbt-${{ matrix.shard }}`）で分離し、`lean-verify.yml` の Aeneas・Lean Layer 1・Layer 2 キャッシュは `${{ runner.arch }}` をキーに含め、`.github/actions/quint-evaluator/action.yml` は `${{ runner.os }}-${{ runner.arch }}` ごとにキャッシュと SHA-256 ダイジェストを分離しています。

## 関連ドキュメント

- [`.github/` ディレクトリ構成](../index.ja.md)（[English](../index.md)）
- [GitHub 運用ガイド](../../docs/guides/github-workflow.ja.md)（[English](../../docs/guides/github-workflow.md)）
- [PR 前検証と強制ルール](../../docs/guides/enforcement.ja.md)（[English](../../docs/guides/enforcement.md)）
- [PR CI パススキップ設計](../../docs/design/ci-pr-path-skip-design.md)
- [Markdown 専用 CI スキップ設計](../../docs/design/ci-md-only-skip-design.md)
- [形式検証必須ゲート設計](../../docs/design/formal-verification-mandatory-gate.md)
