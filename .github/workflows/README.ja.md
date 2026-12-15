# GitHub Actions ワークフロー設計

[English](README.md) | 日本語 | [`.github/` ディレクトリ構成](../index.ja.md)

`fraktor-io/fraktor-rs` では、負荷の高いビルドや検証を `pull_request` で実行し、マージキュー（`merge_group`）でも変更に応じて選んだ検査をキューのツリーに対して実行します。
Rust のビルド、モデルベーステスト（MBT）、Quint モデル検査、Lean 4 証明は `pull_request` で実行します。
マージキューの各エントリ（`main + PR1 + ... + PRn`）でも、その変更が選ぶ検査を同じ選択器で再実行します。キューは複数のエントリを並列に検証し、失敗したエントリだけを外します（#576）。

## 3 層の実行モデル

```mermaid
flowchart TD
    subgraph L1["第 1 層: pull_request (変更に応じた検証)"]
        PR_Event["main 向け pull_request"]
        Main_PR["main-pr-ci.yml が ci.yml を呼び出し (Rust, fast-gates, Quint MBT, no_std)"]
        Docs_PR["docs-ci.yml (docs-hygiene, website-check, doc-semantic-verify)"]
        Quint_PR["quint-verify.yml (PR 7 シャードと変更スペックのフル検証)"]
        Lean_PR["lean-verify.yml (Charon, Aeneas, Lean 4 証明)"]
        Aux_PR["bug-pr-mbt.yml, requirements-trace.yml, security.yml, codeql.yml, ledger-domain-differential.yml"]
        Record["record-precondition (docs-ci.yml、同一リポジトリ PR のみ: docs-ci 入力 SHA-256 を記録)"]

        PR_Event --> Main_PR
        PR_Event --> Docs_PR
        PR_Event --> Quint_PR
        PR_Event --> Lean_PR
        PR_Event --> Aux_PR
        Docs_PR --> Record
    end

    subgraph L2["第 2 層: merge_group (キューのツリーで変更に応じた検査)"]
        MG_Event["merge_group checks_requested"]
        MG_Main["main-pr-ci.yml が ci.yml を呼ぶ (base_sha..head_sha から選んだジョブ)"]
        MG_Docs["docs-ci.yml (親コミットと docs-ci 入力 SHA-256 を照合)"]
        MG_Quint["quint-verify.yml (変更スペックとそれを import するスペックの PR シャードとフル予算)"]
        MG_Lean["lean-verify.yml (変更ターゲットの Lean 証明)"]
        MG_Other["bug-pr-mbt.yml, requirements-trace.yml, merge-group-sweep.yml"]
        MG_Gates["必須ゲート: Fraktor CI Gate, Quint Verify Gate, Lean Verify Gate"]

        MG_Event --> MG_Main
        MG_Event --> MG_Docs
        MG_Event --> MG_Quint
        MG_Event --> MG_Lean
        MG_Event --> MG_Other
        Record -. "GitHub API 経由でアーティファクト照合" .-> MG_Docs
        MG_Main --> MG_Gates
        MG_Docs --> MG_Gates
        MG_Quint --> MG_Gates
        MG_Lean --> MG_Gates
        MG_Other --> MG_Gates
    end

    subgraph L3["第 3 層: push main と schedule (安全網、キャッシュ生成、定期監査)"]
        Push_Main["main への push"]
        CI_Main["ci.yml (Rust と Quint の安全網; main でのみ rust-cache を保存)"]
        Docs_Main["docs-ci.yml, lean-verify.yml, security.yml, codeql.yml, line-count.yml, scorecard.yml"]
        Quint_Net["quint-net.yml (CI 失敗時に workflow_run で追跡 Issue を作成)"]
        Sched["定期監査: quint-verify (週次), lean-verify (週次), ignored-tests (日次), security (日次), codeql (週次), requirements-trace-daily (日次), line-count (日次), scorecard (週次), spec-port-gaps (週次)"]

        MG_Gates --> Push_Main
        Push_Main --> CI_Main
        Push_Main --> Docs_Main
        CI_Main --> Quint_Net
    end
```

## 全 20 ワークフロー一覧

`.github/workflows/` 配下の全 20 ワークフローについて、各 YAML 定義から直接確認したトリガー、実行環境、役割、必須ゲートジョブ名をまとめます。

| ワークフロー | トリガー | 実行環境（ランナー） | 役割 | 必須ゲートジョブ名 |
|---|---|---|---|---|
| [`main-pr-ci.yml`](main-pr-ci.yml) (`Main PR CI`) | `pull_request`（`main`: `opened`, `synchronize`, `reopened`, `ready_for_review`）、`merge_group`（`checks_requested`） | `gate` は `pull_request` で `ubuntu-latest`、`merge_group` で `[self-hosted, linux, fraktor]`。`ci` は `ci.yml` を呼び出す | `main` 向け PR とマージキューの主ワークフロー。PR の変更、または `merge_group` の `base_sha..head_sha` に対して選んだ `ci.yml` のジョブを実行する | `Fraktor CI Gate` |
| [`ci.yml`](ci.yml) (`CI`) | `pull_request`（`branches-ignore: [main]`。`opened`, `synchronize`, `reopened`, `ready_for_review`）、`push`（`main`、docs 系 `paths-ignore` と `!**/*.qnt`）、`workflow_call`、`workflow_dispatch` | 同一リポジトリ `pull_request` の主要・重量級 Linux ジョブは `[self-hosted, linux, ARM64, fraktor, fraktor-pr]`。`quint-parts`、`quint` の `specs`・`fixtures`・`mutants` パートは `[self-hosted, linux, fraktor, fraktor-pr]`（`merge_group` では `fraktor-pr` を外す）。フォーク PR と `push: main` は `ubuntu-latest` へフォールバック。`windows` は `windows-latest`、`execution-host-link-check` は Linux・Windows・macOS | Rust 本体、fast-gates、Quint/MBT リプレイ、`no_std`、カバレッジ、Windows、`docs-check` を実行する再利用ワークフロー。`push: main` で `Swatinem/rust-cache@v2` を保存する | 直接はなし（`main-pr-ci.yml` の `Fraktor CI Gate` が集約） |
| [`docs-ci.yml`](docs-ci.yml) (`Docs CI`) | `pull_request`（`main`: `opened`, `synchronize`, `reopened`）、`merge_group`（`checks_requested`）、`push`（`main`）、`workflow_dispatch` | 全ジョブ `ubuntu-latest` | ドキュメントの公開衛生検査、Web サイトのビルドと検証、ドキュメント意味検証を独立実行する。`merge_group` では `docs-ci` 入力ツリー SHA-256 を照合する | `Docs CI Gate` |
| [`quint-verify.yml`](quint-verify.yml) (`Quint Verify`) | `pull_request`（`opened`, `synchronize`, `reopened`, `ready_for_review`）、`merge_group`（`checks_requested`）、`schedule`（`0 18 * * 6`、週次）、`workflow_dispatch` | 変更検知・ゲートは `ubuntu-latest`。同一リポジトリ PR のシャードと変更スペックフル検証は `[self-hosted, linux, fraktor, fraktor-pr]`（フォーク PR は `ubuntu-latest`）。`merge_group` のシャードと変更スペックフル検証、および定期フル実行（`max-parallel: 3`）は `[self-hosted, linux, fraktor]` | Apalache による `.qnt` 仕様のモデル検査を PR 7 シャードと変更スペックのフル予算で、`pull_request` と `merge_group` の両方で実行する | `Quint Verify Gate` |
| [`lean-verify.yml`](lean-verify.yml) (`Lean Verify`) | `pull_request`（`opened`, `synchronize`, `reopened`, `ready_for_review`）、`merge_group`（`checks_requested`）、`push`（`main`）、`workflow_dispatch`、`schedule`（`0 18 * * 0`、週次） | 変更検知・ゲートは `ubuntu-latest`。`verify` は同一リポジトリ PR・`merge_group`・`push: main`・定期実行で `[self-hosted, linux, ARM64, fraktor-lean]`（フォーク PR は `ubuntu-24.04`） | `tools/lean/targets/*.json` に基づく Charon・Aeneas 抽出、Lean 4 証明と公理検査、Rust 対応検査を、変更ターゲットについて `pull_request` と `merge_group` の両方で実行する | `Lean Verify Gate` |
| [`bug-pr-mbt.yml`](bug-pr-mbt.yml) (`Bug PR MBT`) | `pull_request`（`main`: `opened`, `reopened`, `synchronize`）、`merge_group`（`checks_requested`） | `ubuntu-latest` | `bug` Issue を閉じる PR を判定し、MBT 証跡を報告（`scripts/bug_pr_mbt.py`）するとともに、シフトレフト記述を強制検証（`scripts/bug_pr_shift_left.py --enforce`）する | `Bug PR MBT evidence` |
| [`requirements-trace.yml`](requirements-trace.yml) (`Requirements trace`) | `pull_request`（`main`: `opened`, `synchronize`, `reopened`、要件・crate・ledger・replay・検証ツールにパス限定）、`merge_group`（`checks_requested`） | `ubuntu-latest` | 今回の変更が要件トレーサビリティの新たな切れ目を増やしていないかを差分で検査する | なし（`Requirements trace (changed)`、非必須） |
| [`merge-group-sweep.yml`](merge-group-sweep.yml) (`Merge Group Sweep`) | `merge_group`（`checks_requested`） | `ubuntu-latest` | 再編成やマージ済みでブランチが消えた古い `merge_group` 実行をキャンセルし（`scripts/merge_group_sweep.py`）、ランナーを解放する | なし（運用スイープ） |
| [`merge-line.yml`](merge-line.yml) (`Merge Line`) | `check_suite`（`completed`）、`workflow_run`（`Main PR CI`、`Docs CI`、`Quint Verify`、`Lean Verify`、`Bug PR MBT` の `completed`）、`push`（`main`）、`schedule`（`*/5 * * * *`） | `ubuntu-latest` | マージ待ち行列を進める（`scripts/merge_line.py`、`scripts/merge_line_github.py`）。`bug` ラベルの PR を先に、次に変更行数の多い順、その次に作成の古い順に並べる。必須チェックが失敗中または実行中の PR（PR が最後に Ready になる前に始まった必須チェックは、Draft 実行のゲートを含めて未報告として扱う）、未解決のレビュースレッドがある PR、コンフリクトのある PR、`merge-hold` ラベルの PR は飛ばす。マージ状態が準備済みで、まだ auto-merge のない PR すべてに head コミットを固定した auto-merge を設定する。`main` より遅れた PR も対象にし（マージグループが `main` の上で試験する）、ブランチは更新しない。コンフリクトのある PR には head ごとに 1 回だけ作成者へのコメントを付ける。マージキューが失敗で外した head は新しい push まで飛ばし、その間 `queue:ejected` ラベルを付ける。同じ head で PR のチェックだけを再実行しても外したままで、新しい push だけが再び対象に戻す。ジョブサマリーには、同じファイルに触れる auto-merge 設定済みの PR の組と共有パスを載せる。リポジトリ変数 `MERGE_LINE_STAGE` が `1` のときはバージョン 1 の動作に戻り、`main` を含む準備済みの最初の PR だけに auto-merge を設定し、`main` より遅れた緑の PR を先頭から 2 件 update-branch し、マージキューに PR がある間は何もしない。リポジトリ変数 `MERGE_LINE_MODE` が `act` のときだけ GitHub App のトークンで実行し、それ以外はジョブサマリーに判断を書くだけのシャドーモード | なし（マージ待ち行列の管理） |
| [`ignored-tests.yml`](ignored-tests.yml) (`Ignored tests`) | `schedule`（`40 17 * * *`、日次）、`workflow_dispatch`、`workflow_call` | `ubuntu-latest` | `#[ignore]` の理由に閉じた Issue 番号が残っていないか検査し、ワークスペースと `tools/kernel-source-tests` の ignored テストを実行する | なし（夜間監査） |
| [`security.yml`](security.yml) (`Security`) | `push`（`main`）、`pull_request`（`opened`, `synchronize`, `reopened`）、`schedule`（`17 3 * * *`、日次）、`workflow_dispatch` | `ubuntu-latest` | Trivy でファイルシステムの脆弱性・設定不備（`HIGH,CRITICAL`）とシークレット（`UNKNOWN`〜`CRITICAL`）を単一ジョブで走査し、秘密値を含まないルール ID と件数だけを要約に出す | なし（セキュリティ検査） |
| [`codeql.yml`](codeql.yml) (`CodeQL`) | `push`（`main`）、`pull_request`（`main`: `opened`, `synchronize`, `reopened`、docs のみのパスを除外しつつ `website/docs/assets/**/*.js` は対象維持）、`schedule`（`29 5 * * 1`、週次）、`workflow_dispatch` | `ubuntu-latest` | 40 桁コミット SHA 固定のアクションで `rust`・`python`・`actions`・`javascript-typescript`（`build-mode: none`）の GitHub CodeQL 静的解析を実行し、SARIF 結果を GitHub Code Scanning へ登録する | なし（セキュリティ検査） |
| [`quint-net.yml`](quint-net.yml) (`Quint Net`) | `workflow_run`（`CI`、`completed`、`main`） | `ubuntu-latest` | `push: main` の `CI` 実行で Quint の spec または fixture パートが失敗・キャンセルされた場合、追跡 Issue を自動起票・更新する（`scripts/quint_net_report.py`） | なし（マージ後安全網） |
| [`requirements-trace-daily.yml`](requirements-trace-daily.yml) (`Requirements trace daily`) | `schedule`（`0 1 * * *`、日次）、`workflow_dispatch` | `ubuntu-latest` | 固定した Apache Pekko 原典ベースラインに対してリポジトリ全体の要件トレーサビリティを日次検査し（`tools/requirements-trace/trace_daily.py`）、単一の追跡 Issue と集計表を更新する | なし（日次監査） |
| [`ledger-domain-differential.yml`](ledger-domain-differential.yml) (`Ledger Domain Differential`) | `pull_request`（`tools/ledger-domain/**`、`ledger/tools/**`、本ファイルにパス限定）、`workflow_dispatch` | `ubuntu-24.04` | Rust 版台帳ドメインモデルと Python 版台帳ツールの出力を 3 シード（各 20,000 ノード）で差分テストし、乖離を防ぐ | なし（パス限定検査） |
| [`spec-port-gaps.yml`](spec-port-gaps.yml) (`Spec port gaps`) | `schedule`（`0 0 * * 1`、週次）、`workflow_dispatch` | `ubuntu-latest` | 読み取り専用の `render` ジョブで `docs/baseline/v2.0.0-spec-port-gaps.md` を再生成し、`contents: write` を分離した `publish` ジョブで `chore/spec-port-gaps-refresh-<run-id>-<attempt>` ブランチを push する | なし（週次更新ブランチ生成） |
| [`line-count.yml`](line-count.yml) (`Line count`) | `push`（`main`）、`schedule`（`23 4 * * *`、日次）、`workflow_dispatch` | `ubuntu-latest` | SHA-256 検証済みの固定バイナリ `tokei`（`v12.1.2`）で `.gitignore` を尊重しつつ行数集計（`Cargo.lock`・`package-lock.json`・`uv.lock` を除外）する。読み取り専用の `line-count` ジョブが Markdown 集計表を `$GITHUB_STEP_SUMMARY` に出力し、`loc.json` をアーティファクトとしてアップロードする。`main` のときだけ `publish-badges` ジョブが トークンを持たないステップで `scripts/render_loc_badges.py` により Shields.io エンドポイント JSON を作り、`loc.json` と `loc-rust.json` だけを持つ 1 コミットの orphan ブランチ `badges` を force-push する。実行中の run は取り消さず、コミットがもう `main` の先頭でない再実行は push を省く | なし（可観測性） |
| [`scorecard.yml`](scorecard.yml) (`Scorecard`) | `branch_protection_rule`、`schedule`（`41 2 * * 1`、週次）、`push`（`main`）、`workflow_dispatch` | `ubuntu-latest` | OpenSSF Scorecard（`ossf/scorecard-action` `v2.6.0`）で既定ブランチだけをサプライチェーン分析し、署名付きの結果を Scorecard API に公開する（`publish_results: true`）。`results.sarif` を保持期間 5 日のアーティファクトとしてアップロードし、GitHub のコードスキャンにも送る。ジョブは Scorecard の公開制約（`env`・`defaults` なし、`run` ステップなし、許可済みアクションのみ）を守る | なし（サプライチェーン監査） |
| [`lib-bump-version.yml`](lib-bump-version.yml) | 手動、`main` の `Cargo.toml` 変更 | `ubuntu-latest` | 有効時は手動でバージョン更新 PR を作成し、マージ後の検証に通ればタグを作成する | なし |
| [`lib-release.yml`](lib-release.yml) | `vX.Y.Z` タグの push、手動 | `ubuntu-latest` | 有効時はアーカイブと SHA-256 を検証し、OIDC で公開する。全クレートの確認後に GitHub Release と自動生成ノートを作成する | なし |

両ワークフローの `PUSH_RELEASE_TAG` は 'false' です。手動で Lib Release をタグ未指定で実行すると、パッケージ構成と公開順を確認し、オフラインテストを実行します。タグ作成、公開、OIDC 認証は行いません。公開には両方の設定変更と、タグの push で後続ワークフローを起動できる `RELEASE_TAG_TOKEN` が必要です。

### 初回リリースの前提条件

次の準備が完了し、メンテナーが初回リリースを承認するまで、両ワークフローの `PUSH_RELEASE_TAG` は `'false'` のままにします。

1. ルートの `Cargo.toml` の `[workspace.package]` に共通の `version` を設定します。Cargo メタデータで選ばれた各ライブラリは `version.workspace = true` で継承します。`[workspace.dependencies]` の内部依存のバージョンをそろえ、`Cargo.lock` を更新します。初回のバージョン更新 PR より前に、この変更をマージします。
2. 別の PR で公開対象のライブラリからのみ `publish = false` を削除します。サンプルなどの非公開パッケージは対象外です。
3. 公開対象のクレートごとに、crates.io の Trusted Publisher に GitHub リポジトリ `fraktor-io/fraktor-rs` とワークフロー `lib-release.yml` を登録します。未登録のクレートは、初回公開の方法をメンテナーと確認してください。このワークフローは OIDC 以外の認証に切り替えません。

### 有効化前に確認するリリース順序

**現行の動作。** タグ作成と公開では別々の同時実行グループを使います。公開処理が最新タグを読むのは送信ループの開始前に一度だけです。新しいタグが作成されても、次のクレートの版一覧に古い版しか見えなければ、実行中の処理が旧版のクレートを送信することがあります。送信直前に再確認しても、確認後から送信までの割り込みや参照の反映遅れは見逃します。出所とハッシュの一致だけでは公開順を証明できません。

キューは待機を開始した順に処理します。上限内でも、独立した二つの版更新が逆順に待機を始めることがあります。`v0.1.2` のタグが先に作成されると、ゲートは `v0.1.1` を拒否します。下記の照合で欠落を特定できますが、通常のゲートを通して古い版を復旧することはできません。

**有効化に必要な未実装の条件。** 次の対策が整うまで、両スイッチを無効のままにしてください。

- 確認済みの起点から `main` の第一親履歴をコミット順に調べます。最古の未処理版を特定し、後続版に進む前に、その版の PR、SHA、タグ、レジストリの受理記録を確認します。タグの一致だけでは処理完了と判断できません。
- 手動操作を含むすべてのタグ作成者と公開処理に共通の永続的な排他制御を設けます。版の選定から全対象クレートの受理、出所、ハッシュの確認が終わるまで排他を維持します。ワークフロー間で引き継ぐ際は版とコミットを固定し、書き込み権限の世代を更新します。期限切れの旧実行が再開しても書き込めないようにします。
- 書き込み権限の所在や受理状況が不明なら、追加送信と次版への進行を止めます。読み取り専用で照合し、欠番や送信結果が不明なクレートの扱いはメンテナーに判断を求めます。反映遅延中は未送信と受理済みを区別できません。記録が見つからないという理由だけで再送しないでください。

### 待機中のバージョン更新を照合する

版更新ワークフローは同じ参照の実行を `queue: max` で直列化します。待機できるのは最大 100 件です。キャンセル、上限超過、実行順の逆転、タグの push の拒否や応答不明があれば、欠落を確認してください。新しいタグが先に見えると古い版は拒否されます。タグがまだ見えない間に同じコミットが二度選ばれることもあります。候補の選択だけではタグの作成を保証できません。ワークフローは強制 push を行わず、競合するタグを上書きしません。

1. 待機中の実行が終わったら、完全なローカル履歴を使い、対象の push より前に照合済みの main の第一親上のコミットを確認します。その完全な SHA を `BASE` に設定します。最新タグを起点にすると、それ以前の欠落を見逃すおそれがあります。
2. main とリリースタグの参照を、注釈付きタグの参照先も含めて一度に読み取ります。新しいファイルに全件を保存し、取得に成功した場合だけ照合します。

```bash
snapshot=$(mktemp) &&
  git ls-remote origin refs/heads/main 'refs/tags/v*' > "$snapshot" &&
  python3 -B .github/release_queue.py --before "$BASE" < "$snapshot"
```

3. 終了値 0 は観測した版変更がすべて今回の参照と一致、1 は欠落・競合・リリース版以外の変更があり要確認、2 は照合資料が不正という意味です。エラー時は停止してください。反映が不確かなら同じ起点で参照を取り直し、各 SHA をマージ済み PR と元の push の実行履歴に照らします。一致してもタグの作成者や公開の成否までは証明できません。欠落だけで再試行を判断せず、手動実行やタグの push・削除・再作成をせずにメンテナーに調査を依頼してください。

### 公開が中断した場合

タグ作成時の push の初回実行だけがアップロードできます。認証前に、各クレート名、バージョン、SHA-256 を含むマニフェストを Actions の変更不可のアーティファクトとして保存します。名前にはタグ、コミット SHA、マニフェストの SHA-256 を含めます。これは送信予定の記録であり、レジストリが受理した証明にはなりません。

再実行と手動実行では照合だけを行います。マニフェストの SHA-256 を再計算し、GitHub の公開 API で元の push による実行と、その実行で保存した期限内のアーティファクトをそれぞれ一件に特定します。アーティファクト名はタグ、コミット SHA、再計算した SHA-256 と一致する必要があります。実行 ID、アーティファクト ID、アーティファクトの作成元の実行 ID はすべて JSON の正の整数である必要があります。

アップロードの応答とアーティファクト ID を照合するのは初回だけです。再実行時には初回のアーティファクト ID との比較も、保存したアーティファクトの内容の読み取りも行いません。Actions の実行履歴を保持し、リリースタグを削除して作り直さないでください。

公開ジョブは最長 15 分、認証は最長 2 分です。認証開始前から計測する 900 秒の制限を Cargo メタデータ取得、パッケージ作成、アップロード、照合にも適用します。404 や古いバージョン一覧から未受理とは判断できません。出所とチェックサムが一致した場合のみ確認済みとします。不一致や時間切れの場合は再送せず、メンテナーが受理状況を確認してください。未送信のクレートも自動で再開しません。

## 設計の詳細

### 1. `merge_group` での変更に応じた検査

マージキューのエントリは、`main` に先行エントリの PR と自分の PR を重ねたツリーで、どの PR の実行もこのツリーを検証していません。そこで Main PR CI、Quint Verify、Lean Verify は、`merge_group.base_sha` と `merge_group.head_sha` の差分から PR と同じ選択器で検査を選び、そのツリーで実行します（#576）。

- **Main PR CI** は `ci.yml` を呼びます。`pr-ci-jobs` が `scripts/select_pr_ci_jobs.py --event merge_group` を実行し、`main` 向け PR と同じパス規則を当てます。docs-only の変更は `docs-check` だけを実行し、それ以外の変更は `check`、`fast-gates`（GitHub Actions 上の `scripts/select_fast_gates.py` が選ぶすべての高速ゲート）、`quint-parts` と `quint`、`id-allocator`、`windows`、およびパスが選ぶ重いジョブを実行します。Quint の入力を変えないグループでは `scripts/ci_quint_parts.py` が `specs=unchanged` を返し、`Fraktor CI Gate` は理由を示して通します。
- **Quint Verify** は `merge_group.base_sha` に対して `scripts/quint_changes.py` と `scripts/quint_pr_shards.py` を実行し、PR 7 シャードと、`scripts/quint_full_frame.py` が選ぶ変更スペックとそれを import するスペックのフル予算検査を実行します。
- **Lean Verify** は `scripts/lean_verify_ci.py changes --event merge_group` で選んだターゲットを `fraktor-lean` で証明します。

3 つのワークフローは、検査を選ぶ前に、チェックアウトが `merge_group.head_sha` であることと、`merge_group.base_sha` がその第 1 親チェーン上にあることを確かめます（`ci.yml` の `check` と `docs-check`、`quint-verify.yml` と `lean-verify.yml` の `changes` ジョブの `Verify merge group parents`）。マージグループのセルフホストジョブは `fraktor` のプールを使います（[セルフホストランナーのアーキテクチャ](#6-セルフホストランナーのアーキテクチャ)を参照）。どのゲートもマージグループを PR と同じ条件で判定し、どの選択器もフェイルクローズです。ベースや差分を読めないときはすべてのジョブを選びます。`docs-ci.yml` は引き続き自分の `docs-ci` 入力ツリー SHA-256（`scripts/merge_group_precondition_hash.py`。`docs/`、`website/`、`tools/doc-semantic-verify/`、`*.md`、Docs CI のスクリプトとワークフローについて、ソート済み `<path>\0<blob_sha>\n` のハッシュ）を記録して照合します。`Docs CI Gate` は必須チェックではありません。

### 2. Docs CI と Rust/Quint CI の相互分離

ドキュメントや Web サイト、意味検証ツールの変更で Rust ビルドやセルフホストランナーを消費しないよう、`docs-ci.yml` と `ci.yml` を相互に分離しています。

- **`scripts/select_pr_ci_jobs.py`（`ci.yml` 側）**: `main` 向けの `pull_request` と `merge_group` で変更ファイルを調べ、許可された Markdown、`website/`、`tools/doc-semantic-verify/` のみで構成され `*.qnt` を含まない場合に `docs-only=true` を返します。このとき 6 つの重量級ジョブ（`no-std-reentry`、`kernel-no-std`、`embedded-link-check`、`execution-host-link-check`、`fsm-timer-scan-coverage`、`condition-one-coverage`）と Rust 本体検査をすべてスキップし、`ubuntu-latest` 上の `docs-check` だけを実行します。
- **フェイルクローズな除外規則**: `.github/*`、`crates/*`、`tools/*/src/*`、`tools/*/tests/*` 配下の Markdown は、Rust のテストやビルド（`include_str!` や UI テストフィクスチャなど）が読む可能性があるため `docs-only` の対象外にしています。また、差分取得失敗、空の変更一覧、ベース SHA 欠落、未知のパスはいずれも `docs-only=false` かつ全重量級ジョブ有効へ倒れます。
- **`ci.yml` の `on.push.paths-ignore`**: `push: main` では `docs/**/*.md`、`website/**`、`tools/doc-semantic-verify/**`、およびルート直下の `README.md`・`README.ja.md`・`AGENTS.md`・`AGENTS.ja.md`・`CLAUDE.md`・`CHANGELOG.md`・`CHANGELOG.ja.md`・`SECURITY.md` を除外対象とします（`!**/*.qnt` で `.qnt` のみ再包含）。これらの除外パスだけを変更したマージは `ci.yml` を起動せず、`ci-push-main` 並列グループに入りません。一方、PR 側で `select_pr_ci_jobs.py` が `docs-only` と判定するそれ以外の Markdown パス（例: `scripts/issue-263/README.md`）は push 除外対象外であり、`ci-push-main` に入り得ます。
- **`scripts/detect_docs_ci_changes.py`（`docs-ci.yml` 側）**: `docs-hygiene`、`website-check`、`doc-semantic-verify` の要否を独立判定し、差分エラー時にはリポジトリに実在するチェックをすべて有効にします。最終段の `Docs CI Gate` は、必要なジョブが成功し不要なジョブがスキップされたことを厳密に確認します。

### 3. マージキューエントリの並列検証

PR を積み重ねる必要はありません。各 PR を `main` に向けてキューへ投入すると、キューは最大 `max_entries_to_build` 件のエントリを、それぞれ先行エントリのツリーの上で同時に検証し、検査に失敗したエントリだけを外します。記録済みのツリーと比べないため、`main` への docs-only のマージがほかの PR を無効にすることもありません。

### 4. フォーク PR のセキュリティ分離と最小権限

セルフホストランナーはチェックアウトしたブランチのコードを実行するため、信頼できないフォーク PR を受け入れない設計にしています。

- **セルフホストランナーのガード**: `ci.yml`、`quint-verify.yml`、`lean-verify.yml` では `github.event.pull_request.head.repo.full_name == github.repository` を満たす同一リポジトリ PR だけにセルフホストランナーを割り当て、フォーク PR は GitHub ホストの `ubuntu-latest` または `ubuntu-24.04` へフォールバックさせます。
- **事前条件アーティファクトの制限**: `docs-ci.yml` の `record-precondition` も `head.repo.full_name == github.repository` を条件としており、フォーク PR が公式な事前条件アーティファクトを登録することはできません。
- **最小権限と `persist-credentials: false`**: ワークフロー既定の `permissions` を `contents: read` または `{}` に限定し、書き込み権限は狭いジョブだけに付与しています（`quint-net.yml` と `requirements-trace-daily.yml` の `issues: write`、`spec-port-gaps.yml` の `publish` ジョブと `line-count.yml` の `publish-badges` ジョブの `contents: write`（後者は `GIT_ASKPASS` ヘルパー経由で push し、トークンを URL やコマンド引数に載せない）、`merge-group-sweep.yml` の `actions: write`、`codeql.yml` の `analyze` ジョブの `actions: read` と `security-events: write`、`scorecard.yml` の `analysis` ジョブの `security-events: write` と `id-token: write`）。`merge-line.yml` は `GITHUB_TOKEN` を読み取り専用のままにし、変更は act モードで作る GitHub App のインストールトークンだけで行います。`codeql.yml`、`docs-ci.yml`、`ignored-tests.yml`、`line-count.yml`、`merge-group-sweep.yml`、`merge-line.yml`、`quint-net.yml`、`requirements-trace.yml`、`requirements-trace-daily.yml`、`scorecard.yml`、`security.yml`、`spec-port-gaps.yml` のチェックアウト、および `ci.yml`・`bug-pr-mbt.yml`・`quint-verify.yml` の一部ジョブでは `persist-credentials: false` を指定して `.git/config` へ認証情報を残しません。一方、`lean-verify.yml`、`ledger-domain-differential.yml`、および `ci.yml`・`bug-pr-mbt.yml`・`quint-verify.yml` の残りのチェックアウトは `persist-credentials: false` を省略しており、ジョブ終了時のクリーンアップまで既定の認証情報を保持します。
- **コミット SHA ピン留めとバイナリダイジェスト検証**: フルコミット SHA で固定しているのは、`docs-ci.yml` の `record-precondition` ジョブと `line-count.yml`・`scorecard.yml` の `actions/upload-artifact@ea165f8d...`、`security.yml`・`codeql.yml`・`line-count.yml`・`scorecard.yml` の `actions/checkout@11d5960a...`、`line-count.yml` の `actions/download-artifact@d3f86a10...`、`security.yml` の `aquasecurity/trivy-action@ed142fd0...`、`scorecard.yml` の `ossf/scorecard-action@23f22cd4...` と `github/codeql-action/upload-sarif@536ab0cf...`、`codeql.yml` の `github/codeql-action/{init,analyze}@536ab0cf...`、`quint-verify.yml` の `j5ik2o/ci/actions/quint-verify@e6ce0887...` です。それ以外のアーティファクト操作はメジャーバージョンタグ参照を使っており、`ci.yml` は `actions/upload-artifact@v7`、`lean-verify.yml` の `verify` ジョブは `actions/upload-artifact@v4`、`spec-port-gaps.yml` は `actions/upload-artifact@v4` と `actions/download-artifact@v4` を指定しています。また `.github/actions/quint-evaluator/action.yml` の `quint_evaluator`、`lean-verify.yml` の Aeneas・Lean リリース、`line-count.yml` の `tokei` `v12.1.2` は、固定した SHA-256 ダイジェストで検証します。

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
また、複数アーキテクチャやシャード間でキャッシュが混線しないよう、固定した `j5ik2o/ci/actions/quint-verify` は Apalache のキャッシュキーに `${{ runner.arch }}` を含め、`ci.yml` の Quint MBT キャッシュはシャード単位（`quint-mbt-${{ matrix.shard }}`）で分離し、`lean-verify.yml` の Aeneas・Lean Layer 1・Layer 2 キャッシュは `${{ runner.arch }}` をキーに含め、`.github/actions/quint-evaluator/action.yml` は `${{ runner.os }}-${{ runner.arch }}` ごとにキャッシュと SHA-256 ダイジェストを分離しています。

### 6. セルフホストランナーのアーキテクチャ

`fraktor` プールには ARM64 と X64 の枠を混在させられます（#598）。セルフホストのジョブはすべて `scripts/workflow_triggers_test.py` の `SELF_HOSTED_RUNNERS` でどちらかの側に分類します。分類のないセルフホストジョブがあるとこの試験が落ちます。

- **アーキテクチャ非依存**のジョブは `[self-hosted, linux, fraktor]`（同一リポジトリの `pull_request` では `fraktor-pr` を追加）を求めるので、どちらのアーキテクチャの枠でも動きます。対象は `quint-parts`、`quint` の `specs`・`fixtures`・`mutants` パート、`Fraktor CI Gate` のマージグループ実行、`quint-verify.yml` のセルフホストジョブです。
- **ARM64 限定**のジョブはネイティブの Rust コードをビルドして実行するため、ラベルに `ARM64` を残します。対象は `check`、`fast-gates`（Python の試験が Rust をビルドし、`check:aislop` が `cargo clippy` を走らせる）、`quint` の `mbt` パート、`no-std-reentry`、`kernel-no-std`、`execution-host-link-check` の Linux 行、`embedded-link-check`、`fsm-timer-scan-coverage`、`condition-one-coverage` です。Lean の `verify` は専用の `fraktor-lean` 枠のままです。

### 6. Draft PR は GitHub ホストの検査だけを流す

Draft PR はマージもキュー投入もできないので、その実行はセルフホストランナーをマージキューに譲ります（#640）。Draft の `pull_request` 実行は、セルフホストランナーを取るジョブをすべて飛ばします。`ci.yml` の `check`、`quint-parts`、`quint` と選択式の重量級 6 ジョブ、`quint-verify.yml` の `quint-verify-pr` と `quint-verify-full-changed`、`lean-verify.yml` の `verify` です。`fast-gates` はフォーク PR と同じく `ubuntu-latest` で流れて `cargo fmt --check` も流し、`pr-ci-jobs`、`docs-check`、`id-allocator`、`windows` も流れます。

各ゲートは流れたジョブを要求して成功し、PR が Draft なので重量級の検査を飛ばしたことを notice とステップサマリーに書きます。PR を Ready にすると（`ready_for_review`。`main-pr-ci.yml`、`ci.yml`、`quint-verify.yml`、`lean-verify.yml` が購読）、同じ head で重量級ジョブをすべて流す実行が始まります。この実行は PR の concurrency グループに入って Draft の実行を待ちます。そのゲートは重量級ジョブが終わってから報告するので、それまでは Draft 時の成功が head 上の最新の必須チェックのままです。Draft の成功は重量級の検査が流れたことを意味しません。マージラインは、PR が最後に Ready になった後に始まった必須チェックだけを数えます（#646）。Ready 後に Draft 時の実行を再実行すると `draft: true` が再生され、重量級の検査なしでゲートが成功します。現在の Draft 状態を読むようにする対応は #648 で追跡しています。どちらの場合もマージグループはすべての検査を流します。その後の `synchronize` は従来どおり重量級ジョブを流します。`merge_group` と `push: main` の実行は変わりません。`scripts/workflow_triggers_test.py` がこれらのイベントを再生します。

## 関連ドキュメント

- [`.github/` ディレクトリ構成](../index.ja.md)（[English](../index.md)）
- [GitHub 運用ガイド](../../docs/guides/github-workflow.ja.md)（[English](../../docs/guides/github-workflow.md)）
- [PR 前検証と強制ルール](../../docs/guides/enforcement.ja.md)（[English](../../docs/guides/enforcement.md)）
- [PR CI パススキップ設計](../../docs/design/ci-pr-path-skip-design.md)
- [Markdown 専用 CI スキップ設計](../../docs/design/ci-md-only-skip-design.md)
- [形式検証必須ゲート設計](../../docs/design/formal-verification-mandatory-gate.md)
