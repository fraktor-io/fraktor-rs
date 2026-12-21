# GitHub Actions ワークフロー設計

[English](README.md) | 日本語 | [`.github/` ディレクトリ構成](../index.ja.md)

`fraktor-io/fraktor-rs` では、負荷の高いビルドや検証を `pull_request` で実行し、マージキュー（`merge_group`）でも変更に応じて選んだ検査をキューのツリーに対して実行します。
Rust のビルド、モデルベーステスト（MBT）、Quint モデル検査、Lean 4 証明は `pull_request` で実行します。
`main merge queue` ruleset は workflow を変えずに有効・無効を切り替えられます。無効のときは必須チェックが PR で通ってから auto-merge で直接入ります。有効のときはマージキューの各エントリ（`main + PR1 + ... + PRn`）でも同じ必須チェックをキューのツリーで再実行し、失敗したエントリだけを外します（#576）。

## 3 層の実行モデル

```mermaid
flowchart TD
    subgraph L1["第 1 層: pull_request (変更に応じた検証)"]
        PR_Event["main 向け pull_request"]
        Main_PR["main-pr-ci.yml が ci.yml を呼び出し (Rust, fast-gates, Quint MBT, no_std)"]
        Docs_PR["docs-ci.yml (docs-hygiene, website-check, doc-semantic-verify)"]
        Lean_PR["lean-verify.yml (Charon, Aeneas, Lean 4 証明)"]
        Quint_PR["quint-verify-pr.yml (変更 .qnt の Apalache quint verify)"]
        Aux_PR["bug-pr-mbt.yml, requirements-trace.yml, security.yml, codeql.yml, codspeed.yml, ledger-domain-differential.yml"]
        Label_PR["labeler.yml (既定ブランチの設定でパスラベルを追加)"]

        PR_Event --> Main_PR
        PR_Event --> Docs_PR
        PR_Event --> Lean_PR
        PR_Event --> Quint_PR
        PR_Event --> Aux_PR
        Aux_PR -->|Security requested| Label_PR
        Hourly["schedule (37 * * * *)"] --> Label_PR
    end

    subgraph L2["第 2 層: merge_group (キューのツリーで変更に応じた検査)"]
        MG_Event["merge_group checks_requested"]
        MG_Main["main-pr-ci.yml が ci.yml を呼ぶ (base_sha..head_sha から選んだジョブ)"]
        MG_Docs["docs-ci.yml (base_sha..head_sha から選んだドキュメント検査)"]
        MG_Lean["lean-verify.yml (変更ターゲットの Lean 証明)"]
        MG_Other["bug-pr-mbt.yml, requirements-trace.yml, pr-readiness.yml, pr-readiness-tests.yml, merge-group-sweep.yml"]
        MG_Gates["必須チェック: Fraktor CI Gate, Lean Verify Gate, PR readiness"]

        MG_Event --> MG_Main
        MG_Event --> MG_Docs
        MG_Event --> MG_Lean
        MG_Event --> MG_Other
        MG_Main --> MG_Gates
        MG_Docs --> MG_DocsGate["Docs CI Gate (必須チェック対象外)"]
        MG_Lean --> MG_Gates
        MG_Other --> MG_Gates
    end

    subgraph L3["第 3 層: push main と schedule (安全網、キャッシュ生成、定期監査)"]
        Push_Main["main への push"]
        Smoke["main-smoke.yml (push ごとのビルドと fast gates; fraktor-pr)"]
        Hourly["main の毎時スケジュール (17 * * * *)"]
        CI_Main["ci.yml (毎時スケジュールで動く Rust と Quint の安全網; main でのみ rust-cache を保存)"]
        Docs_Main["docs-ci.yml, line-count.yml, scorecard.yml"]
        Quint_Net["quint-net.yml (workflow_run, workflow_dispatch)"]
        Sched["定期監査: quint-verify (週次), lean-verify (毎時、全ターゲット), lean-clean-check (週次、クリーンキャッシュ + leanchecker/con-leche/con-ron), ignored-tests (日次), bench-actor-compare (日次), fuzz (日次), security (日次), codeql (週次と日次), codspeed (日次), requirements-trace-daily (日次), line-count (日次), linux-coverage (日次), scorecard (週次), spec-port-gaps (週次)"]

        MG_Gates --> Push_Main
        Push_Main --> Smoke
        Smoke --> Heavy["heavy-dispatch.yml"]
        Heavy --> CI_Main
        Heavy --> Verify["quint-verify.yml"]
        Heavy -->|workflow_dispatch| Quint_Net
        Verify -->|workflow_run| Quint_Net
        Hourly --> CI_Main
        Push_Main --> Docs_Main
        CI_Main -->|workflow_run| Quint_Net
    end
```

## 全 39 ワークフロー一覧

`.github/workflows/` 配下の全 39 ワークフローについて、各 YAML 定義から直接確認したトリガー、実行環境、役割、必須ゲートジョブ名をまとめます。

| ワークフロー | トリガー | 実行環境（ランナー） | 役割 | 必須ゲートジョブ名 |
|---|---|---|---|---|
| [`main-pr-ci.yml`](main-pr-ci.yml) (`Main PR CI`) | `pull_request`（`main`: `opened`, `synchronize`, `reopened`, `ready_for_review`）、`merge_group`（`checks_requested`） | 両イベントで `gate` は `ubuntu-latest`、`ci` は `ci.yml` を呼び出す | `main` 向け PR とマージキューの主ワークフロー。`pull_request` ではワークスペースの nextest 実行を `check-tests-workspace`（`fail-fast: false`、2 シャード）に並列分割し、`check-tests` でシャード完了を統合検証した上で `check-lints`・`check-tools`・`fast-gates`・`quint` および変更に応じた重いジョブを実行する。非 docs-only の `merge_group` では 2 段階 fail-fast パイプライン（第 1 段階: `fast-gates` + `merge-group-preflight`、第 2 段階: 変更クレート＋推移的逆依存クレートに絞った `--fail-fast` / `strategy.fail-fast: true` のシャード実行 `merge-group-tests`。ルート・Cargo・ワークフロー・ツール・空・読取不可の差分ではフルワークスペースへ fail-closed、#2070）を実行する | `Fraktor CI Gate` |
| [`ci.yml`](ci.yml) (`CI`) | `pull_request`（`branches-ignore: [main]`。`opened`, `synchronize`, `reopened`, `ready_for_review`）、`schedule`（`17 0-2,4-23 * * *` と `17 3 * * *`、`main` で毎時）、`workflow_call`、`workflow_dispatch` | 同一リポジトリ `pull_request` のセルフホスト Linux ジョブは `[self-hosted, linux, fraktor, fraktor-pr]`、`merge_group` では `[self-hosted, linux, fraktor-mq]`。`main` の毎時の実行でも、それらのジョブは `[self-hosted, linux, fraktor, fraktor-pr]` を使う（#1217）。フォーク PR は `ubuntu-latest` へフォールバック。`id-allocator` と `quint-parts` は `ubuntu-latest` のまま。`windows` は `windows-latest`。セルフホストの Windows・macOS ランナーがないため、`main` では `windows`、`id-allocator`（qemu-user 上の armv5te）、`execution-host-link-check` の macOS 行を 03:17 UTC の日次実行（`PLATFORM_SCHEDULE`）だけで動かす、`execution-host-link-check` は Linux・macOS | Rust 本体（PR・定期・手動実行では `check-tests-workspace`・`check-tests`・`check-lints`・並列の `check-tools`・集約の `check`、`merge_group` では `merge-group-preflight`・`merge-group-tests`）、fast-gates、Quint/MBT リプレイ、`no_std`、カバレッジ、Windows、`docs-check` を実行する再利用ワークフロー。`check-tools` は `tools/xtask`、`draft-ready`、`quint-shards-domain`、`syn-check` のテストを `check-tests` と並列で実行し、ツール MBT リプレイ（`--scope tools`）を検証する（`check-tests` はプロダクト MBT リプレイ `--scope product` を検証）。`pr-ci-jobs` が出力する `run-check-tools`（`tools_check_domain` のフェイルクローズド判定、`tools/lean/ToolsCheck.lean` で証明、`tools/xtask/specs/tools_check.qnt` に対して再生）により、既存プロダクトクレートのコード変更だけ（`crates/<crate>/{src,tests,specs,benches,examples}/**`）の `pull_request` と、`merge-group-preflight` がツール検査を兼ねる `merge_group` では `check-tools` を省略し、`schedule`・`workflow_dispatch` では常に実行する（#2075、#2070）。`main` の毎時の実行で `Swatinem/rust-cache@v2` を保存する。`main` への push では重い検査を走らせない（#1217）。PR では `quint` のうち `quint (mbt n/3)` だけを流し、specs・fixtures・mutants は `main` の毎時の実行で流す。PR の `quint (mbt 2/3)` は、その PR が足したか変えた `crates/*/specs/*.qnt` だけを typecheck・`quint test`・短い `quint run`（`scripts/quint-check-specs.sh`）で確かめ、変えていなければ何も流さない。選ぶのは `tools/xtask/src/bin/quint-pr-specs.rs` で、判定（`quint_pr_specs_domain::verdict`）は `tools/lean/QuintPrSpecs.lean` で証明し、`tools/xtask/specs/quint_pr_specs.qnt` に対して再生する | 直接はなし（`main-pr-ci.yml` の `Fraktor CI Gate` が集約） |
| [`docs-ci.yml`](docs-ci.yml) (`Docs CI`) | `pull_request`（`main`: `opened`, `synchronize`, `reopened`, `ready_for_review`）、`merge_group`（`checks_requested`）、`push`（`main`）、`workflow_dispatch` | 全ジョブ `ubuntu-latest` | ドキュメントの公開衛生検査、Web サイトのビルドと検証、ドキュメント意味検証を、`pull_request` と `merge_group` では変更に応じて選んで独立実行する | `Docs CI Gate` |
| [`quint-verify.yml`](quint-verify.yml) (`Quint Verify`) | `schedule`（`23 * * * *` 毎時、`0 18 * * 6` 週次）、`workflow_dispatch` | 変更検知とゲートは、セルフホストのプールで重いジョブの後ろに並ばないよう、どのイベントでも `ubuntu-latest`（#1319、#853）。シャード、変更スペックのフル検証、時間余裕の確認は `merge_group` で `[self-hosted, linux, fraktor-mq]`、同一リポジトリ PR で `[self-hosted, linux, fraktor, fraktor-pr]`、フォーク PR で `ubuntu-latest`。定期・手動のフル実行は `[self-hosted, linux, fraktor]` | Apalache による `.qnt` 仕様のモデル検査を `main` でだけ行う。毎時（と `spec` なしの手動実行）は全スペックを PR 予算の 7 シャードで、週次（と `spec` または `all` を指定した手動実行）はフル予算で検査する。2026-12-19 のオーナー判断で `pull_request` と `merge_group` では流さず、PR 用のジョブは起動しない | なし（`Quint Verify Gate` はもう出ない） |
| [`quint-verify-pr.yml`](quint-verify-pr.yml) (`Quint Verify (Changed PR Specs)`) | `pull_request`（`main`: `opened`, `synchronize`, `reopened`, `ready_for_review`。`crates/**/specs/*.qnt`、`tools/**/specs/*.qnt`、`quint-verify/*.json`、`scripts/quint_pr_changed.py`、本ファイルにパス限定） | `ubuntu-latest` | PR で影響を受ける登録済み `.qnt` 仕様だけを対象にした軽量な Apalache モデル検査（PR 予算・120 秒カットオフ）。`scripts/quint_pr_changed.py` が PR マージコミットの `HEAD^2` を確認したうえで `HEAD^1` との差分から、登録変更・直接変更・変更されたライブラリ `.qnt` を推移的に import する仕様を選び、最大 7 シャードに均等分割して動的なタイムアウトで実行する。セルフホストランナーを使わず Draft・Ready の両方の PR で実行する | なし（変更スペック向け助言チェック） |
| [`quint-result-record.yml`](quint-result-record.yml) (`Quint Result Record`) | `workflow_run`（`Quint Verify`、`completed`、Ready の PR のみ） | `ubuntu-latest` | 同一リポジトリの PR で Quint Verify が通した spec を、`refs/heads/main` スコープの Actions キャッシュに記録する（`scripts/quint_result_record.py`）。同じ入力の後続実行はその spec を飛ばす（#597） | なし（実行後の記録係） |
| [`lean-verify.yml`](lean-verify.yml) (`Lean Verify`) | `pull_request`（`opened`, `synchronize`, `reopened`, `ready_for_review`）、`merge_group`（`checks_requested`）、`workflow_dispatch`、`schedule`（`17 * * * *`、`main` で毎時、全ターゲット。`main` への push では証明しない、#1217） | 変更検知とゲートは、セルフホストのプールで重いジョブの後ろに並ばないよう、どのイベントでも `ubuntu-latest`（#1319、#853）。`verify` は同一リポジトリ PR・`merge_group`・定期実行で `[self-hosted, linux, fraktor-lean]`（フォーク PR は `ubuntu-24.04`） | `tools/lean/targets/*.json` に基づく Charon・Aeneas 抽出、Lean 4 証明と公理検査、Rust 対応検査を、変更ターゲットについて `pull_request` と `merge_group` の両方で実行する | `Lean Verify Gate` |
| [`lean-clean-check.yml`](lean-clean-check.yml) (`Lean Clean Kernel Check`) | `schedule`（`17 19 * * 0`、週次）、`workflow_dispatch` | `ubuntu-24.04` | キャッシュ復元を無効にして `tools/lean/.lake/build` を空から全ターゲット再ビルドし、`tools/lean/lean-toolchain` に同梱される Apache-2.0 の `leanchecker --from-export`・独立検証済み Lean 4 カーネル `con-leche --verified`・`con-ron --verified` によるターゲット別再検証および全モジュール公理監査を行う（`scripts/lean_clean_check.py`）（#1998） | なし（週次健全性監査） |
| [`bug-pr-mbt.yml`](bug-pr-mbt.yml) (`Bug PR MBT`) | `pull_request`（`main`: `opened`, `reopened`, `synchronize`）、`merge_group`（`checks_requested`） | `ubuntu-latest` | `bug` Issue を閉じる PR を判定し、MBT 証跡を報告（`scripts/bug_pr_mbt.py`）するとともに、シフトレフト記述を強制検証（`scripts/bug_pr_shift_left.py --enforce`）する | `Bug PR MBT evidence` |
| [`requirements-trace.yml`](requirements-trace.yml) (`Requirements trace`) | `pull_request`（`main`: `opened`, `synchronize`, `reopened`, `ready_for_review`、Ready のみ、要件・crate・ledger・replay・検証ツールにパス限定）、`merge_group`（`checks_requested`） | `ubuntu-latest` | 今回の変更が要件トレーサビリティの新たな切れ目を増やしていないかを差分で検査する | なし（`Requirements trace (changed)`、非必須） |
| [`merge-group-sweep.yml`](merge-group-sweep.yml) (`Merge Group Sweep`) | `merge_group`（`checks_requested`） | `ubuntu-latest` | 再編成やマージ済みでブランチが消えた古い `merge_group` 実行をキャンセルし（`scripts/merge_group_sweep.py`）、ランナーを解放する | なし（運用スイープ） |
| [`pr-review-signal.yml`](pr-review-signal.yml)（`PR Review Signal`） | main 宛ての PR（opened、reopened、synchronize、ready_for_review、closed）、全ブランチ宛てのレビューの提出・却下とレビューコメントの作成・削除 | `ubuntu-latest` | トークン権限、チェックアウト、シークレット、成果物を使わず、固定の echo コマンドだけを実行する。同じ PR の新しい通知は前の実行をキャンセルする。 | なし |
| [draft-ready.yml](draft-ready.yml) | ワークフローとチェック一式の完了、定期実行、手動実行 | ubuntu-latest | main のコードで Draft 解除の条件を確認する。 | なし |
| [`ci-success.yml`](ci-success.yml) (`CI Success`) | `workflow_run`（`Main PR CI`、`Lean Verify`、`PR readiness tests`、`PR Review Signal`、`completed`） | `ubuntu-latest` | `main` の tarball からチェックアウトなしで `pr-readiness` をビルドし、SHA-256 検証後に GitHub App `6226862`（`MERGE_LINE_APP_ID`）だけで `CI Success` を発行する（#1269）。開いている PR の head に加えて有効な `main` マージキュー（`merge_group`）コミットも評価し（#2082）、PR 側の準備完了（非 Draft・コンフリクトなし・未解決レビュースレッド 0 件。`headCommit` が生成済みの `merge_group` コミットでは古い `pullRequest.mergeable == UNKNOWN` でブロックせず、`CONFLICTING` は引き続き失敗とし PR head は `pending` のまま維持する、#2085）と、`Main PR CI`（`Fraktor CI Gate` と有効なコアジョブ形）・`Lean Verify`（`merge_group` では `Lean Verify Gate`、`pull_request` では PR ごとのタグ）・`PR readiness tests`（`merge_group` では `readiness-tests`、`pull_request` では PR ごとのタグ）のすべてが成功したときだけ `success` を発行する | `CI Success`（status context、App `6226862`） |
| [pr-readiness.yml](pr-readiness.yml) | `PR Review Signal` の完了（`workflow_run`）、main への push、5分ごと、`merge_group`（`checks_requested`） | ubuntu-latest | ベース変更時に即時起動せず、5分ごとの全件照合でmainへの変更とmainからの変更を反映する。読取専用ジョブでmainからビルドし、`reconcile` ジョブは main宛ての開いている PR を SHA ごとに集計して `PR readiness` を発行する。`merge_group` では `merge-group` ジョブが `merge_group.head_ref` が指すキューの PR を読み、`merge_group.head_sha` に `PR readiness` を発行する。複数ページの全解決は入替を識別できないためerrorとする。発行後の再取得に失敗したら今回の成功を可能な範囲で訂正する。 | `PR readiness`（status context） |
| [pr-readiness-tests.yml](pr-readiness-tests.yml) | Ready の PR（`ready_for_review` を含む）、マージグループ、main更新 | ubuntu-latest | パスによる除外なしでRust CLIの回帰試験とQuintトレースを実行する。 | なし |
| [claude-review.yml](claude-review.yml) | 同一リポジトリから main 宛ての PR の作成とレビュー準備完了（`crates/**/*.rs`・`specs/quint/**/*.qnt`・`tools/lean/**/*.lean`・`tools/xtask/**/*.rs`・`tools/syn-check/**/*.rs`・`.github/workflows/*.yml`・`Cargo.toml` の変更に限る）。コメント・`pull_request_target`・`workflow_run` のイベントでは起動しないので、キーを持つジョブが他の作者のコードに対するイベントで動くことはない。push（`synchronize`）ではレビューしない。 | ubuntu-latest | `anthropics/claude-code-action` による助言レビュー。必須チェックにも `merge_group` にも入れない。ジョブは 3 つある。`gate`（読み取り専用）は main の tarball から `xtask` をビルドし、PR のコードをチェックアウトする前に `xtask claude-review gate` を実行する。判定は `claude_review_domain::decide` が行い、`tools/lean/ClaudeReview.lean` で証明し、`tools/xtask/specs/claude_review_gate.qnt` に対してリプレイする。`gate` は `CLAUDE_API_KEY_1` から `CLAUDE_API_KEY_3` のそれぞれについて、登録の有無、接頭辞 `sk-ant-api` との一致、空白（スペース・タブ・復帰・改行）の有無を示す 3 つの真偽値を受け取る。`fromJSON` で制御文字のリテラルを復元する。試す順番を `gate` の出力 `order` と `key_1` から `key_3` に書き（登録済みのキーを 60 秒ごとに 1 つずつ回す。Lean で証明し、`tools/xtask/specs/claude_review_keys.qnt` に対してリプレイする）、どれも登録がなければスキップする。ほかに、フォーク、対象外の変更、コメントの 1 行目に `<!-- claude-review sha=... -->` が付いた head をスキップする。`review` は読み取り専用トークンで `gate` の SHA を認証情報なしでチェックアウトし、ダイジェストを確かめた `xtask claude-review prepare` を実行する。これはチェックアウトの `.git` 以外にあるシンボリックリンクをすべて消してから、比較 diff を新しい通常ファイル `claude-review.diff` に書く。そのため、この書き込みもモデルのファイル操作も、PR が追跡するリンクをたどらない。試行は最大 3 回で 1 回ずつ別のステップになり、キー `gate` が順番の N 番目に置いたキーを、リテラル名 `secrets.CLAUDE_API_KEY_1` から `secrets.CLAUDE_API_KEY_3` へ静的に対応させたもの（動的な `secrets[...]` はすべてのシークレットをランナーに渡すので、`check-workflows` が拒む） を受け取るのはそのステップだけである。試行の合間に、ダイジェストを確かめた `xtask claude-review next` が判断し、セッションが認証・レート制限・課金のエラーで終わったときだけ次のキーに進み（SDK が再試行したレート制限は数えない）、それ以外の失敗では止まり、実行が終わる理由をジョブのサマリーに書く。失敗時の通知とジョブ要約には、エラー、取得元、形式、診断の固定コードを記す（`claude_review_diagnosis.qnt`）。`prefix_match` と `prefix_mismatch` から個人用、サービスアカウント用、従来型、未知の形式は判別できない。`authentication_rejected` と `billing_rejected` は拒否を示す。失効や残高ゼロは断定できない。各試行は Claude を実行する。条件は `--max-turns 8`・`--max-budget-usd 5`・`--permission-mode default` で、`Bash`、編集、Web アクセス、`.git/**`・`/proc/**`・ランナーの一時ディレクトリの読み取りを禁止する。`post`（`pull-requests: write`）は `xtask` のダイジェストを確かめてから `xtask claude-review post` を実行し、トークンに見える文字列を伏せ、HTML コメントを無害化したうえで 成功時の要約にだけ head SHA のマーカーを付ける。失敗で終了した場合は、終了理由、許可リストにある最後のエラーコード、観測に基づく定型の診断区分を、マーカーのないコメント 1 件に記載する。最後のエラーが不明または未対応なら、エラーと診断はともに `unknown` と表示する。再試行中は投稿しない。全ステップにタイムアウトと `continue-on-error` があるので、レビューが失敗してもチェックは緑のままで、`draft-ready` はスキップされた 3 つのチェック名を任意とみなす。ただし、ジョブの準備段階の失敗やランナーの喪失では、再実行するまで失敗したチェックが残りうる。`draft-ready` の GitHub App による昇格ではレビューされない（アクションがボットの実行者を拒否するため）。モデルはリポジトリ変数 `CLAUDE_REVIEW_MODEL` で変える（既定は `claude-opus-5-5`）。`gate`（`claude_review_domain::model_choice`。`tools/lean/ClaudeReview.lean` で証明）は、英数字・`.`・`-`・`_`・`:` だけからなる 100 文字以内で `-` で始まらない名前だけを受け付け、それ以外ではレビューをスキップする。`xtask check-workflows` は、トップレベルのキーの集合（ワークフロー全体の `env`・`defaults`・`run-name`・`concurrency` は置かない）を含め、プロンプトの文言を除くワークフローのすべてのキーと値を固定する。YAML のコメントと `claude_args` の行内の空白は比較しない。ほかのワークフローは、大文字小文字を問わず `CLAUDE_API_KEY_*` を参照できない。すべてのワークフローで、`xtask check-workflows` は `secrets.NAME` や `secrets['NAME']` のように名前を直接指定する参照だけを認める。計算した名前、ワイルドカード、シークレット全体の参照、`toJSON` の引数内での参照（入れ子を含む）は拒否する。判定は `ClaudeReview.literal_read_iff` で証明し、`claude_review_secret_reads.qnt` のトレースを実際の CLI で再生する。 | なし |
| [`merge-line.yml`](merge-line.yml) (`Merge Line`) | `check_suite`（`completed`）、`workflow_run`（`Main PR CI`、`Docs CI`、`Quint Verify`、`Lean Verify`、`Bug PR MBT` の `completed`）、`schedule`（`*/5 * * * *`） | `ubuntu-latest` | マージ待ち行列を進める（`scripts/merge_line.py`、`scripts/merge_line_github.py`）。`bug` ラベルの PR を先に、次に変更行数の多い順、その次に作成の古い順に並べる。必須チェックが失敗中または実行中の PR（PR が最後に Ready になる前に始まった必須チェックは、Draft 実行のゲートを含めて未報告として扱う）、未解決のレビュースレッドがある PR、コンフリクトのある PR、`merge-hold` ラベルの PR は飛ばす。マージ状態が準備済みで、まだ auto-merge のない PR すべてに head コミットを固定した auto-merge を設定する。`main` より遅れた PR も対象にし（マージグループが `main` の上で試験する）、ブランチは更新しない。コンフリクトのある PR には head ごとに 1 回だけ作成者へのコメントを付ける。マージキューが失敗で外した head は新しい push まで飛ばし、その間 `queue:ejected` ラベルを付ける。同じ head で PR のチェックだけを再実行しても外したままで、新しい push だけが再び対象に戻す。ジョブサマリーには、同じファイルに触れる auto-merge 設定済みの PR の組と共有パスを載せる。リポジトリ変数 `MERGE_LINE_STAGE` が `1` のときはバージョン 1 の動作に戻り、`main` を含む準備済みの最初の PR だけに auto-merge を設定し、`main` より遅れた緑の PR を先頭から 2 件 update-branch し、マージキューに PR がある間は何もしない。リポジトリ変数 `MERGE_LINE_MODE` が `act` のときだけ GitHub App のトークンで実行し、それ以外はジョブサマリーに判断を書くだけのシャドーモード | なし（マージ待ち行列の管理） |
| [`mq-concurrency.yml`](mq-concurrency.yml) (`Merge Queue Concurrency`) | `schedule`（`*/5 * * * *`）、`workflow_dispatch` | `ubuntu-latest` | オンラインの `fraktor-mq` セルフホストランナー数から、有効な `main merge queue` ruleset（`target == "branch"` かつ `conditions.ref_name` が `~DEFAULT_BRANCH` / `refs/heads/main` のみを対象とすることを検証）の `max_entries_to_build` と `max_entries_to_merge` を `xtask mq-concurrency`（`mq_concurrency_domain`、`tools/lean/MqConcurrency.lean` で証明、`tools/xtask/specs/mq_concurrency.qnt` に対して再生、#2104）で自動調整する。非対称ヒステリシスにより、ランナー減少時は初回観測で即時スケールダウン、増加時は `schedule` 実行が `scale_up_threshold` 回連続したときだけ `+1` ずつ緩やかにスケールアップ（手動の `workflow_dispatch` ではスケールアップ連続回数を進めず、安全のための即時スケールダウンのみ許可）し、定常時は無操作、PUT 直前の再取得による競合編集検知、`ScaleUp` PUT 前の連続回数リセット、ruleset の無関係なフィールドの厳密保持を行う。フェイルクローズドなモード正規化（空・`shadow`・`act`）のうえで既存の `MERGE_LINE_APP_ID` / `MERGE_LINE_APP_PRIVATE_KEY` を再利用し、権限をモード別に最小化（shadow モードは読み取り専用の `administration: read` + `actions: read` のみで検証済み差分プレビューを出力しつつ `MQ_CONCURRENCY_UP_STREAK` は意図的に永続化せず、未付与時は通知して正常終了。正規化モードが `act` のときだけ `administration: write` + `actions: write` + `env.INPUT_PERMISSION-ACTIONS-VARIABLES` 経由の `actions_variables: write` を要求）する | なし（マージキュー同時実行数チューナー） |
| [`ignored-tests.yml`](ignored-tests.yml) (`Ignored tests`) | `schedule`（`40 17 * * *`、日次）、`workflow_dispatch`、`workflow_call` | `ubuntu-latest` | `#[ignore]` の理由に閉じた Issue 番号が残っていないか検査し、ワークスペースと `tools/kernel-source-tests` の ignored テストを実行する | なし（夜間監査） |
| [`cargo-mutants.yml`](cargo-mutants.yml) (`Cargo Mutants`) | `workflow_dispatch`（任意の `mbt`・`files`・`test_filter` 入力）。製品 PR の少ない時間に手動で起動する | `ubuntu-latest`。同時に走るシャードは 8 台まで（`max-parallel: 8`）なので、Free 枠で同時に動く GitHub ホスト型 Linux ジョブ 20 台のうち 12 台が `check`・`quint-parts`・`docs-check` などの PR の検査に残る。`cargo-mutants` の concurrency group により、2 回目の起動は先の run が終わるまで待つ | `fraktor-actor-kernel` の本番ソース全体を対象とする手動の変異検査。`baseline` は `tools/kernel-source-tests` の基準試験を 1 度だけ流す。`-` で始まる `test_filter`、どの試験にも一致しないフィルタ、フィルタなしの `mbt=true` を拒み、変異の件数を数える。続く `plan` ステップが、最大のシャードが各変異で基準の試験を流すだけでも 330 分に収まらない起動を拒み（`workflows_domain::cargo_mutants::budget_fault`）、変異 1 件ごとの制限時間を実測した試験時間から決める（`mutant_timeout`）。制限時間は、試験の中で最も長い実時間の待ち × `FRAKTOR_TEST_TIME_FACTOR` + 20 秒（200 秒、`mbt=true` では 1820 秒）を下回らない。64 シャードのうち同時に走るのは 8 台なので、全体はシャード 1 台の約 8 倍、最悪で 8 × 360 分かかる。`mbt=true` では Node.js・`npm ci`・固定した quint evaluator を用意し、フィルタで選んだ無視された Quint MBT 再生も含める。64 台の `shards` は `makers` 経由で `cargo mutants --shard i/64 --baseline=skip` を実行し、見逃しやタイムアウトはジョブを落とさずに記録する。`aggregate` は各シャードの成果物を `shard_verdict` で 1 件ずつ確かめ、shards ジョブの結果と合わせて `fault`（`tools/lean/WorkflowsPolicy.lean` で証明し、`tools/xtask/specs/workflows_policy.qnt` で再生）で判定する | なし（手動実行） |
| [`fuzz.yml`](fuzz.yml) (`Fuzz`) | `schedule`（`13 19 * * *`、日次）、`workflow_dispatch` | `ubuntu-latest`（マトリクス、ターゲットごとに 1 ジョブ） | `fuzz/Cargo.toml` の `[[bin]]` を `cargo metadata` で列挙するので、ターゲットを足してもワークフローは変えなくてよい。独立ワークスペース `fuzz/` の `cargo-fuzz` ターゲットを、固定した nightly と `cargo-fuzz` `0.13.2` でそれぞれ 15 分実行し、失敗したターゲットのクラッシュ入力を保持期間 14 日のアーティファクトとしてアップロードする（[`fuzz/README.ja.md`](../../fuzz/README.ja.md)） | なし（夜間ファジング。`pull_request`・`merge_group`・`push` では走らない） |
| [`security.yml`](security.yml) (`Security`) | `pull_request`（`opened`, `synchronize`, `reopened`）、`schedule`（`17 3 * * *`、日次。`main` への push では走査しない、#1217）、`workflow_dispatch` | `ubuntu-latest` | Trivy でファイルシステムの脆弱性・設定不備（`HIGH,CRITICAL`）とシークレット（`UNKNOWN`〜`CRITICAL`）を単一ジョブで走査し、秘密値を含まないルール ID と件数だけを要約に出す。別の `cargo-audit` ジョブ（`contents: read`、15 分）は、SHA-256 検証済みの `cargo-audit` `v0.23.0` バイナリで `scripts/check_cargo_audit.py` を実行し、追跡中のすべての `Cargo.lock` を監査する。RustSec の脆弱性や読めないレポートがあれば失敗し、メンテナンス終了・yank 済みのクレートは失敗させずにジョブ要約へ一覧表示する | なし（セキュリティ検査） |
| [`codspeed.yml`](codspeed.yml) (`CodSpeed`) | `pull_request`（`main`: `opened`, `synchronize`, `reopened`。`crates/**`、`benchmarks/codspeed/**`、`Cargo.toml`、`rust-toolchain.toml`、自身へのパスフィルタ付き）、`schedule`（`43 4 * * *`、`main` で日次。`main` への push では実行しない、#1217）、`workflow_dispatch` | `ubuntu-latest`（同一リポジトリ PR のみ。フォーク PR ではジョブを起動しない） | `benchmarks/codspeed` を `cargo codspeed build` でビルドし、CodSpeed の CPU シミュレーションで実行する（`CodSpeedHQ/action`、OIDC でアップロード）。CodSpeed は、日次の実行が記録する `main` のベースラインとの差分を PR に報告する。定期実行と手動実行は、実行ごとに別の同時実行グループを使う | なし（性能レポート） |
| [`bench-actor-compare.yml`](bench-actor-compare.yml) (`Actor Compare Benchmarks`) | `schedule`（`19 18 * * *`、日次）、`workflow_dispatch` | `ubuntu-latest` | `benchmarks/actor-compare` を `--locked -- --test` で実行してコンパイルや実行時の劣化を検知し、`benchmarks/actor-compare/Cargo.lock` を `cargo deny` と `deny.toml` で検査する | なし（定期スモーク検査） |
| [`codeql.yml`](codeql.yml) (`CodeQL`) | `main` への `pull_request`（`opened`、`synchronize`、`reopened`、`ready_for_review`）、週次と日次の `schedule`（`29 5 * * 1`、`11 6 * * *`。`main` への push では解析しない、#1217）、`workflow_dispatch` | `ubuntu-latest` | 対象パスに変更がない PR ではワークフローも言語選択ジョブも起動しない。Draft PR では全ジョブをスキップし、対象パスを変更したレビュー可能な PR では `dorny/paths-filter` で変更対象の言語を選ぶ。CodeQL 設定変更時と PR 以外では Rust、Python、Actions、JavaScript/TypeScript の全 4 言語を解析する。 | なし（セキュリティ検査） |
| [`heavy-dispatch.yml`](heavy-dispatch.yml) (`Heavy Dispatch`) | `workflow_run`（`Main Smoke`、`completed`、`main`）、`schedule`（`41 * * * *`、予備） | `ubuntu-latest` | `main` の毎時の重い実行を起動する（#1349）。GitHub はこのリポジトリの cron を遅れて、まれにしか届けないため、push の Main Smoke が完了するたびに `xtask heavy-due`（判定は `workflows-domain` の `heavy.rs`）に問い合わせる。毎時の実行がまだない場合、または前回の開始から 55 分が経ち、実行中のものがなく、`main` が進んだか前回が失敗した場合に起動する。起動するときは `main` で `lean-verify.yml`、`quint-verify.yml`（`spec` なし。全 spec を 7 シャードで検査する毎時のジョブが動く）、最後に `ci.yml`（`hourly=true`）を dispatch する。`heavy-due` は `ci.yml` の実行だけを読むため、その前で失敗した dispatch は次のラウンドがやり直す。ルーティング表は、`inputs.hourly` が立ち、ref が `main` で、GitHub Actions 自身が起動した dispatch だけを `fraktor-pr` プールへ送るため、人や branch からの dispatch は GitHub のランナーに残る。すべての実行は `queue: max` の付いた 1 つの concurrency グループを共有し、1 ラウンド（decide、dispatch、settle）は前のラウンドの終了を待つ。GitHub は dispatch を受け付けてから実行を一覧に出すため、`settle` は `heavy-due` が dispatch した実行を読めるまでグループを保持する。数秒差で始まった 2 つのラウンドが起動する実行は 1 つになる。`check-workflows` がトリガー、グループ、権限、手順を固定する | なし |
| [`main-smoke.yml`](main-smoke.yml) (`Main Smoke`) | `push`（`main`） | `[self-hosted, linux, fraktor, fraktor-pr]`（`SMOKE_RUNNER`） | `main` への push ごとの軽い検査（#1217）。`build` は PR CI の check-inventory と同じテストのビルド `cargo test --locked --workspace --no-run` を（`cargo build --all-targets` は `test = false` のライブラリもベンチとしてビルドしてリンクに失敗する、#1344）、`fast-gates` は `ci.yml` の `fast-gates` と同じ手順を実行する。push ごとに `main-smoke-<sha>` のグループに入り、キャンセルされない。`check-workflows` がこの 2 ジョブと `fraktor-pr` プールを固定し、ホステッドランナーを許さない | なし |
| [`quint-net.yml`](quint-net.yml) (`Quint Net`) | `workflow_run`（`main` の `CI` と `Quint Verify`）、Heavy Dispatch からの `workflow_dispatch` | `ubuntu-latest` | Quint の失敗と確認済みのタイムアウトを報告する。Bot の実行が終わっても `workflow_run` が届かないことがあるため、Heavy Dispatch が各実行の URL を直接渡す。読み取り専用ジョブが最長 180 分待ち、`xtask quint-net` で初回の実行結果を確認する。両経路で起票キューを共有し、同じ試行・検査項目・理由の重複報告を防ぐ。手動実行には引き続き `workflow_run` を使う。 | なし |
| [`requirements-trace-daily.yml`](requirements-trace-daily.yml) (`Requirements trace daily`) | `schedule`（`0 1 * * *`、日次）、`workflow_dispatch` | `ubuntu-latest` | 固定した Apache Pekko 原典ベースラインに対してリポジトリ全体の要件トレーサビリティを日次検査し（`tools/requirements-trace/trace_daily.py`）、単一の追跡 Issue を更新しつつ、各領域の詳細 Markdown 表を `requirements-trace-tables` アーティファクト（保持期間 14 日）としてアップロードし、サイズ上限つきの概況表だけを `$GITHUB_STEP_SUMMARY` へ書き出す | なし（日次監査） |
| [`ledger-domain-differential.yml`](ledger-domain-differential.yml) (`Ledger Domain Differential`) | `pull_request`（Ready のみ、`ready_for_review` を含む、`tools/ledger-domain/**`、`ledger/tools/**`、本ファイルにパス限定）、`workflow_dispatch` | `ubuntu-24.04` | Rust 版台帳ドメインモデルと Python 版台帳ツールの出力を 3 シード（各 20,000 ノード）で差分テストし、乖離を防ぐ | なし（パス限定検査） |
| [`spec-port-gaps.yml`](spec-port-gaps.yml) (`Spec port gaps`) | `schedule`（`0 0 * * 1`、週次）、`workflow_dispatch` | `ubuntu-latest` | 読み取り専用の `render` ジョブで `docs/baseline/v2.0.0-spec-port-gaps.md` を再生成し、`contents: write` を分離した `publish` ジョブで `chore/spec-port-gaps-refresh-<run-id>-<attempt>` ブランチを push する | なし（週次更新ブランチ生成） |
| [`linux-coverage.yml`](linux-coverage.yml) (`Linux line coverage`) | `schedule`（`30 3 * * *`、日次）、`workflow_dispatch`。`coverage` ジョブは `main` ブランチでのみ実行 | `ubuntu-24.04`（`coverage`）、`ubuntu-latest`（`publish-badge`） | `tools/xtask` の `coverage` バイナリ（ELF build ID ごとの照合）でワークスペースの単体テストと統合テストから Rust の行カバレッジを測定し、HTML・LCOV・診断アーティファクトを 14 日間保存する。全体および crate ごとのカバー行数・実行可能行数・カバレッジ率、未カバー行の多いファイル一覧、実行メタデータ（コミット・テスト選択・所要時間・ランナー資源・コスト基準）、対象範囲・除外条件・省略 crate の説明、失敗時の診断、およびアーティファクトへのリンクを `$GITHUB_STEP_SUMMARY` に出力する。さらに `tools/xtask` の Rust バイナリ `coverage-badge` が検証済みの `llvm.info` から Shields.io エンドポイント JSON `coverage.json` を作り、Markdown 表を `$GITHUB_STEP_SUMMARY` に出力する。LCOV の形式不正や不整合、`LF == 0` のときはバッジを書かずに非ゼロで終了する。`main` の `schedule` と `workflow_dispatch` の実行に限り、`publish-badge` ジョブが `coverage.json` を 1 コミットの orphan ブランチ `badges` に push し、他のファイル（`loc.json`、`loc-rust.json`）は残す。実行中の run は取り消さない | なし（可観測性） |
| [`sonarqube-cloud.yml`](sonarqube-cloud.yml) (`SonarQube Cloud`) | `main` への push、毎日 02:47 UTC、または `main` での手動実行 | `ubuntu-latest` | Rust の本番コードの品質と重複を検査する。他のブランチやタグでは通知を出して解析をスキップする。`main` で `SONAR_TOKEN` が未設定の場合、自動実行では解析をスキップし、手動実行では失敗する。 | なし |
| [`line-count.yml`](line-count.yml) (`Line count`) | `push`（`main`）、`schedule`（`23 4 * * *`、日次）、`workflow_dispatch` | `ubuntu-latest` | SHA-256 検証済みの固定バイナリ `tokei`（`v12.1.2`）で `.gitignore` を尊重しつつ行数集計（`Cargo.lock`・`package-lock.json`・`uv.lock` を除外）する。読み取り専用の `line-count` ジョブが Markdown 集計表を `$GITHUB_STEP_SUMMARY` に出力し、`loc.json` をアーティファクトとしてアップロードする。`main` のときだけ `publish-badges` ジョブが トークンを持たないステップで `tools/xtask` の `loc-badges` バイナリにより Shields.io エンドポイント JSON を作り（`loc-rust.json` は Rust のプロダクトコード、つまり testkit crate とテストモジュールを除く `crates/*/src/**` だけを数える）、全体・Rust プロダクトコード・除外区分の内訳を `$GITHUB_STEP_SUMMARY` に追記して、それらを 1 コミットの orphan ブランチ `badges` に push し、他のファイル（`linux-coverage.yml` の `coverage.json`）は残す。実行中の run は取り消さず、コミットがもう `main` の先頭でない再実行は push を省く | なし（可観測性） |
| [`scorecard.yml`](scorecard.yml) (`Scorecard`) | `branch_protection_rule`、`schedule`（`41 2 * * 1`、週次）、`push`（`main`）、`workflow_dispatch` | `ubuntu-latest` | OpenSSF Scorecard（`ossf/scorecard-action` `v2.6.0`）で既定ブランチだけをサプライチェーン分析し、署名付きの結果を Scorecard API に公開する（`publish_results: true`）。`results.sarif` を保持期間 5 日のアーティファクトとしてアップロードし、GitHub のコードスキャンにも送る。ジョブは Scorecard の公開制約（`env`・`defaults` なし、`run` ステップなし、許可済みアクションのみ）を守る | なし（サプライチェーン監査） |
| [`labeler.yml`](labeler.yml) (`Labeler`) | `Security` の `workflow_run`（`requested`、Ready の PR のみ）と毎時37分の `schedule` | `ubuntu-latest` | 既定ブランチの実行時 SHA にある [`../labeler.yml`](../labeler.yml) と各 PR の変更パスを照合し、不足ラベルだけを追加 | なし（必須ではないラベル付け） |
| [`lib-bump-version.yml`](lib-bump-version.yml) (`Lib Bump Version`) | `push`（`main`、パス `Cargo.toml`・`Cargo.lock`）、`workflow_dispatch`（`version`、既定 `true` の `draft`） | `ubuntu-latest` | `PUSH_RELEASE_TAG: 'false'` を既定で固定し、R5 切替まで本番リリースタグの作成を無効化する。手動実行では `.github/release-gate.py` で目標 SemVer を検証し、オフラインのパッケージ検査とリリース試験を実行したうえで `Cargo.toml`・`Cargo.lock` をロックステップ更新し、`GIT_ASKPASS` 経由で `release/vX.Y.Z` を push してリハーサル用 Draft（または Ready）PR を作成する。`main` への `push` では `PUSH_RELEASE_TAG` が `'false'` の間は安全にスキップし、有効化後は `.github/release-gate.py check --mode tag` で squash マージを検証してから `RELEASE_TAG_TOKEN` でタグを push する。`main` への `push` ごとに `github.sha` 固有の concurrency group を持ち `cancel-in-progress: false` とする | なし（リリース準備） |
| [`lib-release.yml`](lib-release.yml) (`Lib Release`) | `push`（`tags: ['v*.*.*']`）、`workflow_dispatch`（任意の `tag`。空ならオフラインリハーサル） | `ubuntu-latest` | `PUSH_RELEASE_TAG: 'false'` を既定で固定する。非特権の `package` ジョブ（`contents: read`・`pull-requests: read`。パッケージ衛生検査・`.github/tests`・トポロジカル順計画・`xtask --bin release inventory` を実行し、本番モードでは `.github/release-gate.py check --mode release` 検証・`.crate` 生成・ビルド前 SHA-256 マニフェスト封緘を実施）と、OIDC 隔離ジョブ `publish`（`id-token: write`、`--no-verify` による `crates-io.py publish-loop` の直前に SHA-256 マニフェスト照合を必須化し、終了時に一時 OIDC トークンを失効）を物理分離する。`0.x` 向け非ブロッキングの `cargo-semver-checks`（`v0.52.0`、SHA-256 検証済み、`--default-features` と `--only-explicit-features` の両系統）、読み取り専用の `confirm` ジョブによる sparse index チェックサム確認、確認後の `github-release` 作成（`release-manifest.json` 添付）、および確認後ドキュメント配備フック `docs-deploy` を備える | なし（リリースパイプライン） |

## 設計の詳細

### 1. `merge_group` での変更に応じた検査

`main merge queue` ruleset が有効なとき、マージキューのエントリは `main` に先行エントリの PR と自分の PR を重ねたツリーで、どの PR の実行もこのツリーを検証していません。そこで Main PR CI、Lean Verify、Docs CI は、`merge_group.base_sha` と `merge_group.head_sha` の差分から PR と同じ選択器で検査を選び、そのツリーで実行します（#576、#637）。`pr-readiness.yml` は必須チェック `PR readiness` をグループの head に発行します。ruleset が無効なときは同じ必須チェックを `pull_request`（`ready_for_review` とその後の push）で実行し、`pr-readiness.yml` は PR の head に `PR readiness` を発行します。

- **Main PR CI** は `ci.yml` を呼びます。`pr-ci-jobs` が `scripts/select_pr_ci_jobs.py --event merge_group` を実行し、`main` 向け PR と同じパス規則を当てます。docs-only の変更は `docs-check` だけを実行し、それ以外の変更は `check`、`fast-gates`（GitHub Actions 上の `scripts/select_fast_gates.py` が選ぶすべての高速ゲート）、`id-allocator`、`windows`、およびパスが選ぶ重いジョブを実行します。`quint-parts` と `quint` は merge group ではスキップします（#959）。PR は enqueue 前に MBT の部を実行し、`main` の毎時の実行が Quint の全 part を実行します。
- **Lean Verify** は `scripts/lean_verify_ci.py changes --event merge_group` で選んだターゲットを `fraktor-lean` で証明します。
- **PR readiness** は `pr-readiness.yml` の `merge-group` ジョブを `merge_group` で実行します。`main` からビルドしたバイナリを検証し、`merge_group.head_ref` が指すキューの PR を読んで、`PR readiness`（success・failure・error）を `merge_group.head_sha` に発行します。GitHub Merge Queue はコンフリクトのない `merge_group` コミットをすでに生成しており、先行バッチのマージ後もキュー内の PR の `pullRequest.mergeable` を再計算しないため、`merge_group` の head では `mergeable == UNKNOWN` をブロッカーにせず、PR の head でのみ `pending` を維持します（`CONFLICTING`、未解決レビュースレッド、複数ページや不完全な証跡は引き続き厳格に検証します、#2085）。初回ジョブは、一時的な不整合や複数ページ分割で判定が `pending` の間は 5 秒おきに最大 4 回読み直し、それでも `pending` なら `error` を発行します。判定が `error` のときと、最後の読み取りでも `pending` のときは、ジョブを失敗させます。この判断は `pr_readiness_domain::decision::review_verdict` と `pr_readiness_domain::merge_group::after_read` が持ち、`tools/lean/PrReadiness.lean` で証明し、`tools/xtask/specs/pr_readiness_merge_group.qnt` に対して再生します。その後の `reconcile` 実行（`PR Review Signal` からの `workflow_run`、`main` への `push`、5 分ごとの `schedule` — いずれも同じ `main` ビルドの検証済みバイナリを使用）も `main` のマージキュー上のアクティブなエントリを読み、キュー内の PR のレビュー・コンフリクト・証跡完全性が変わったら各グループの head の `PR readiness` を更新します（#1811、#2085）。`reconcile` ジョブは `merge_group` ではスキップし、PR の head には従来どおり `workflow_run`・`push`・`schedule` の実行から発行します。
- **Docs CI** の `detect-doc-changes` は、PR では `HEAD^1..HEAD`、マージグループでは `merge_group.base_sha` から `HEAD` までの差分を調べます。グループの最後のコミットより前の変更も検査対象になります（#637）。
- **Quint Verify** は `main` だけで、毎時・週次の schedule または手動実行で流れます。`pull_request` や `merge_group` では流しません。

merge group のツリーを検査する各ワークフローは `Verify merge group parents` を実行します。チェックアウトした `HEAD` が `merge_group.head_sha` と一致し、第 1 親をたどって `merge_group.base_sha` に到達できなければ失敗します。CI はマージグループのセルフホストジョブに `fraktor-mq` を使います（[セルフホストランナーのアーキテクチャ](#6-セルフホストランナーのアーキテクチャ)を参照）。

- **Main PR CI** の `pr-ci-jobs` は親の検証より先に検査対象を選びます。ベースがない場合や取得または差分の読み取りに失敗した場合は、`docs-only=false` として重いジョブを 6 つとも有効にします。その後、`check` または `docs-check` が親を検証します。
- **Lean Verify** は `changes` で先に親を検証します。ベースの取得や差分の読み取りに失敗すると、`changes` と `Lean Verify Gate` が失敗します。Lean の `base_commit` は、ベースが空の場合や取得に失敗した場合に処理を打ち切ります。
- **Docs CI** は `detect-doc-changes` で先に親を検証します。検証後に差分を読めない場合は、公開衛生検査を有効にし、Web サイト検査と意味検証はそれぞれのスクリプトがある場合に有効にします。
- **PR readiness** はチェックアウトを必要としません。`trusted-build` ジョブが `main` からビルドし、`merge-group` ジョブがイベント payload と GitHub API から PR を読んでから status を発行します。

### 2. Docs CI と Rust/Quint CI の相互分離

ドキュメントや Web サイト、意味検証ツールの変更で Rust ビルドやセルフホストランナーを消費しないよう、`docs-ci.yml` と `ci.yml` を相互に分離しています。

- **`scripts/select_pr_ci_jobs.py`（`ci.yml` 側）**: `main` 向けの `pull_request` と `merge_group` で変更ファイルを調べ、許可された Markdown、`website/`、`tools/doc-semantic-verify/` のみで構成され `*.qnt` を含まない場合に `docs-only=true` を返します。このとき 6 つの重量級ジョブ（`no-std-reentry`、`kernel-no-std`、`embedded-link-check`、`execution-host-link-check`、`fsm-timer-scan-coverage`、`condition-one-coverage`）と Rust 本体検査をすべてスキップし、`ubuntu-latest` 上の `docs-check` だけを実行します。
- **フェイルクローズな除外規則**: `.github/*`、`crates/*`、`tools/*/src/*`、`tools/*/tests/*` 配下の Markdown は、Rust のテストやビルド（`include_str!` や UI テストフィクスチャなど）が読む可能性があるため `docs-only` の対象外にしています。また、差分取得失敗、空の変更一覧、ベース SHA 欠落、未知のパスはいずれも `docs-only=false` かつ全重量級ジョブ有効へ倒れます。
- **`ci.yml` の毎時の重い検査**: `ci.yml` には `push` トリガーがない。`main` で毎時 17 分の実行を GitHub に要求し（`schedule`、`check-workflows` が `HEAVY_SCHEDULE` と `PLATFORM_SCHEDULE` として固定。03:17 UTC に要求した実行だけが `windows`、`id-allocator`、macOS のリンク検査も動かす）、`main` への push では `main-smoke.yml` だけが動く。GitHub は定期実行を遅らせたり落としたりすることがあるため、cron は頻度を要求するだけで保証はしない。届いた実行はそれぞれ `main` の 1 時点を検査する。ホステッドランナーのジョブ 23 個は、`main` への push ごとに重い検査を実行していた旧構成のもの。push ごとに約 31 分、23 ジョブを使い、すべての push で実行すると、15 時間の観測区間の 21%（最後の 5 時間では 33%）で Free プランの同時 20 ジョブを超える見込みだった（#1217）。同一リポジトリの PR をセルフホストランナーへ送るジョブは、毎時の実行でも `[self-hosted, linux, fraktor, fraktor-pr]` を使うため、ホステッドランナーの上限を待たない。各実行は専用のグループに入り、キャンセルされない。GitHub はこのリポジトリの cron を数時間に一度しか届けず、届かないこともあるため、`heavy-dispatch.yml` が Main Smoke の完了ごとに `xtask heavy-due` で判定し、必要なら毎時の実行を起動する。dispatch された実行は `hourly=true` を持ち、schedule と同じルートを通る（#1349）。
- **`scripts/detect_docs_ci_changes.py`（`docs-ci.yml` 側）** は `docs-hygiene`、`website-check`、`doc-semantic-verify` の要否を個別に判定します。検出が成功すると、選んだジョブだけを `ubuntu-latest` で実行します。キャンセルされない限り、`Docs CI Gate` は検出と選択したジョブがすべて成功し、ほかの検査がすべてスキップされたことを確認します。このゲートは必須チェックではありません。

### 3. マージキューエントリの並列検証

PR を積み重ねる必要はありません。各 PR を `main` に向けてキューへ投入すると、キューは最大 `max_entries_to_build` 件のエントリを、それぞれ先行エントリのツリーの上で同時に検証し、検査に失敗したエントリだけを外します。

### 4. フォーク PR のセキュリティ分離と最小権限

セルフホストランナーはチェックアウトしたブランチのコードを実行するため、信頼できないフォーク PR を受け入れない設計にしています。

- **セルフホストランナーのガード**: `ci.yml`、`quint-verify.yml`、`lean-verify.yml` では `github.event.pull_request.head.repo.full_name == github.repository` を満たす同一リポジトリ PR だけにセルフホストランナーを割り当て、フォーク PR は GitHub ホストの `ubuntu-latest` または `ubuntu-24.04` へフォールバックさせます。この 3 つのワークフローでセルフホストランナーを取りうるジョブは、`runs-on` を `tools/xtask/workflows-domain/src/routing.rs` のルーティング表から得ます（#1319）。プルリクエストがセルフホストのプールに乗るのは、Ready で同一リポジトリのときだけです。ジョブの式は `cargo run --manifest-path tools/xtask/Cargo.toml -p xtask -- workflow-route render <kind>` で出力でき、`check-workflows` はそれ以外の文字列を拒否します。ルーティングの性質は `tools/lean/WorkflowsPolicy.lean` で証明し、`tools/xtask/specs/workflow_routing.qnt` に対して再生しています。
- **最小権限と `persist-credentials: false`**: ワークフロー既定の `permissions` を `contents: read` または `{}` に限定し、書き込み権限は狭いジョブだけに付与しています（`quint-net.yml` と `requirements-trace-daily.yml` の `issues: write`、`spec-port-gaps.yml` の `publish` ジョブ、`line-count.yml` の `publish-badges` ジョブ、`linux-coverage.yml` の `publish-badge` ジョブの `contents: write`（バッジのジョブは `GIT_ASKPASS` ヘルパー経由で push してトークンを URL やコマンド引数に載せず、`--force-with-lease` で他の発行元によるブランチの移動を検出したら `badges` のコミットを作り直して再試行する）、`merge-group-sweep.yml` の `actions: write`、`codeql.yml` の `analyze` ジョブの `actions: read` と `security-events: write`、`labeler.yml` の `label` ジョブの `pull-requests: write`、`claude-review.yml` の `post` ジョブの `pull-requests: write`、`scorecard.yml` の `analysis` ジョブの `security-events: write` と `id-token: write`、`codspeed.yml` の `benchmarks` ジョブの `id-token: write`（CodSpeed への OIDC アップロード））。`merge-line.yml` は `GITHUB_TOKEN` を読み取り専用のままにし、変更は act モードで作る GitHub App のインストールトークンだけで行います。`bench-actor-compare.yml`、`codeql.yml`、`codspeed.yml`、`docs-ci.yml`、`fuzz.yml`、`ignored-tests.yml`、`line-count.yml`、`merge-group-sweep.yml`、`merge-line.yml`、`quint-net.yml`、`requirements-trace.yml`、`requirements-trace-daily.yml`、`scorecard.yml`、`security.yml`、`spec-port-gaps.yml`、`claude-review.yml` のチェックアウト、および `ci.yml`・`bug-pr-mbt.yml`・`quint-verify.yml` の一部ジョブでは `persist-credentials: false` を指定して `.git/config` へ認証情報を残しません。一方、`lean-verify.yml`、`ledger-domain-differential.yml`、および `ci.yml`・`bug-pr-mbt.yml`・`quint-verify.yml` の残りのチェックアウトは `persist-credentials: false` を省略しており、ジョブ終了時のクリーンアップまで既定の認証情報を保持します。
- **コミット SHA ピン留めとバイナリダイジェスト検証**: フルコミット SHA で固定しているのは、`fuzz.yml`・`line-count.yml`・`linux-coverage.yml`・`scorecard.yml` の `actions/upload-artifact@ea165f8d...`、`bench-actor-compare.yml`・`security.yml`・`codeql.yml`・`codspeed.yml`・`line-count.yml`・`scorecard.yml` の `actions/checkout@11d5960a...`、`claude-review.yml` の `actions/checkout@d23441a4...`・`anthropics/claude-code-action@bbf0250c...`（`v1`）・`actions/upload-artifact@ea165f8d...`・`actions/download-artifact@d3f86a10...`（固定したアクションも実行時に Bun のパッケージと Claude Code `2.1.345` を取得する）、`codspeed.yml` の `CodSpeedHQ/action@ca909ca8...`、`bench-actor-compare.yml`・`codspeed.yml` の `Swatinem/rust-cache@d1527c8f...`、`line-count.yml` と `linux-coverage.yml` の `actions/download-artifact@d3f86a10...`、`security.yml` の `aquasecurity/trivy-action@ed142fd0...`、`scorecard.yml` の `ossf/scorecard-action@23f22cd4...` と `github/codeql-action/upload-sarif@536ab0cf...`、`codeql.yml` の `github/codeql-action/{init,analyze}@536ab0cf...`、`labeler.yml` の `actions/github-script@3a2844b7...`（`v9.0.0`）、`quint-verify.yml` の `j5ik2o/ci/actions/quint-verify@e6ce0887...` です。それ以外のアーティファクト操作はメジャーバージョンタグ参照を使っており、`ci.yml` は `actions/upload-artifact@v7`、`lean-verify.yml` の `verify` ジョブは `actions/upload-artifact@v4`、`spec-port-gaps.yml` は `actions/upload-artifact@v4` と `actions/download-artifact@v4` を指定しています。また `.github/actions/quint-evaluator/action.yml` の `quint_evaluator`、`lean-verify.yml` の Aeneas・Lean リリース、`line-count.yml` の `tokei` `v12.1.2`、`security.yml` の `cargo-audit` `v0.23.0`、`lib-release.yml` の `cargo-semver-checks` `v0.52.0` は、固定した SHA-256 ダイジェストで検証します。
- **PR のラベル付け**。PR の作成・更新・再開で `Security` の実行要求が届くと、`Labeler` は関連する PR 番号が一つだけで、base ブランチと head のリポジトリ ID・ブランチ・SHA が一致する場合に限り、その PR を処理します。設定は既定ブランチの `context.sha` から取得します。PR のコードや設定、実行成果物は読み込まず、変更パスをデータとして扱います。
- **ラベルの再同期**。マージ競合や CI スキップで `Security` が起動しない場合があります。再実行では `requested` が届かず、フォークでは関連番号が空の場合もあります。毎時37分に既定ブランチで全オープン PR を個別に再照合します。スケジュールが遅延・欠落した場合は次回の実行で補います。どちらの経路でも追加直前に PR が開いていて head と base が変わっていないことを確認し、`issues.addLabels` で不足分だけを追加します。既存ラベルは削除せず、手動で外したラベルも条件に合えば再び付きます。

### 5. ワークフローの静的自己検証とキャッシュ衛生

ワークフロー定義の不備はマージ後や高負荷なマージキューで初めて露見しやすいため、YAML 自体を 2 本のテストで静的に検証しています。

- **`scripts/check_workflows.py`**: `scripts/check_fast_gates.sh` から毎回実行され、`.github/workflows/*.yml` に次の 7 規則を強制します。
  1. `edited`: `pull_request` の `edited` を購読するワークフローは、全ジョブの `if` で `github.event.changes.base` を確認し、ボットによる本文編集で不要な実行を起こさないこと。
  2. `bot-events`: `issue_comment`・`pull_request_review`・`pull_request_review_comment` をトリガーにするワークフローは、`concurrency.group` に PR 番号を含めること。
  3. `windows-shell`: Windows ランナー（またはマトリクスで Windows を含み得るランナー）上の複数行 `run` ステップでは、`shell: bash` を明示して PowerShell による途中失敗の見落としを防ぐこと。
  4. `skipped-needs`: 祖先がスキップされても動作するジョブ（`always()` または `cancelled()` を持つジョブ）に依存する下流ジョブにも `always()` または `cancelled()` を付け、意図しないスキップ伝播を防ぐこと。
  5. `rust-cache-save-policy`: すべての `Swatinem/rust-cache` ステップで `save-if: ${{ github.event_name == 'push' && github.ref == 'refs/heads/main' }}`（または `false`）を指定すること。
  6. `check-pr`: `ci.yml` の `check` ジョブに含まれるステップと `cargo` コマンドが、`scripts/check_pr.sh` と一致していること（CI 専用ステップは理由付きで明示登録）。
  7. `pull-request-target-checkout`: `pull_request_target` で起動するワークフローのステップは `actions/checkout` を使わないこと。この実行は書き込みトークンとベースリポジトリのシークレットを持つため、PR の head をチェックアウトするとそれらを PR のコードに渡してしまう（`#501`）。
- **`scripts/workflow_triggers_test.py`**: 各ワークフローのトリガー、並列実行制御、ゲート判定式をオフラインでリプレイし、過去の不具合に対する負の対照を含めて検証します。

**キャッシュ保存方針とアーキテクチャ分離**:
GitHub Actions のキャッシュ上限はリポジトリあたり 10 GiB です。`Swatinem/rust-cache@v2` の保存を `push`（`refs/heads/main`）に限定することで、PR ごとの重複アップロードによるキャッシュ追い出しを防ぎつつ、PR やマージキューから温かいベースキャッシュを参照できます（`#230`）。
また、複数アーキテクチャやシャード間でキャッシュが混線しないよう、固定した `j5ik2o/ci/actions/quint-verify` は Apalache のキャッシュキーに `${{ runner.arch }}` を含め、`ci.yml` の Quint MBT キャッシュはシャード単位（`quint-mbt-${{ matrix.shard }}`）で分離し、`lean-verify.yml` の Aeneas・Lean Layer 1・Layer 2 キャッシュは `${{ runner.arch }}` をキーに含め、`.github/actions/quint-evaluator/action.yml` は `${{ runner.os }}-${{ runner.arch }}` ごとにキャッシュと SHA-256 ダイジェストを分離しています。

セルフホストランナーでは、`lean-verify.yml` の `Lean proofs` ジョブはまずランナーのホストが読み取り専用で `/opt/lean-layer1/<key>` に置く Lean Layer 1 を探します。キー（アーキテクチャ、Aeneas の固定値、`lean-toolchain` と `lake-manifest.json` から作る）と中身のダイジェストがどちらも一致したときだけそれを使い、そうでなければこれまでどおり Layer 1 のキャッシュを復元します（#1336）。

`lean-verify.yml` の `Lean proofs` ジョブは `LEAN_NUM_THREADS` を cgroup の CPU 割り当ての整数部に合わせ、割り当てがなければ設定しません（#1336）。

### 6. セルフホストランナーのアーキテクチャ

マージキュー専用の高速ランナーだけに `fraktor-mq` を付け、切り替え前に全台がオンラインであることを確認します。CI がこのラベルを要求するのは `merge_group` のときだけです。既存の `fraktor` と `fraktor-pr` は維持するため、リベース前の PR も引き続き実行できます。

`fraktor` と `fraktor-lean` のプールには ARM64 と X64 の枠を混在させられます（#598、#845）。セルフホストのジョブはすべて `scripts/workflow_triggers_test.py` の `SELF_HOSTED_RUNNERS` でどちらかの側に分類します。分類のないセルフホストジョブがあるとこの試験が落ちます。

- **アーキテクチャ非依存**のジョブは CPU ラベルを指定せず（`[self-hosted, linux, fraktor]`、同一リポジトリの `pull_request` では `fraktor-pr` を追加、Lean の `verify` は `[self-hosted, linux, fraktor-lean]`）、どちらのアーキテクチャの枠でも動きます。`ci.yml`・`main-pr-ci.yml`・`quint-verify.yml`・`lean-verify.yml` のすべてのセルフホストジョブが対象です。
- **ARM64 限定**のジョブは現在ありません。将来 ARM64 実機が必須となるジョブを追加する場合のみ `ARM64` ラベルを残します。

### 6. Draft から Ready に切り替えたときの検査

Draft ではセルフホストランナーを使うジョブを省き、マージキューの実行枠を確保します（#640）。CodeRabbit は GitHub Actions の外で Draft をレビューするため、Ready にする前に指摘に対応できます（#1107）。

Draft では `pr-ci-jobs` が検査を選び、同じジョブ内で `pr-readiness-domain` と `xtask-domain` のテストと、`pr_readiness` の CLI テストをすべて実行します。コード変更では `fast-gates`、`id-allocator`、`windows` を、ドキュメントだけの変更では `docs-check` を実行します。どちらでも公開情報と Markdown リンクを検査するため、Docs CI は Draft の間だけ重複する検査を省きます。Docs CI Gate、Lean と Quint の変更検出とゲート、Bug PR MBT、レビュー通知と `PR readiness` の更新は引き続き動きます。

`ready_for_review` とその後の `synchronize` では、同じヘッドに対して必要な重い検査を実行します。Docs CI は通常の選択に戻り、PR readiness tests は独立したジョブで実行します。要件の追跡と台帳の比較は対象パスの変更時に実行します。Labeler と Quint Result Record は、起点となる実行のタイトルが ` Ready` で終わるときにランナーを使います。Labeler の定期実行でも Draft は対象外です。Draft 時にゲートが成功しても、Ready 時の検査が完了したとは限りません。

マージラインは、PR を最後に Ready にした後に始まった必須チェックだけを数えます（#646）。Draft 時の実行をやり直すと、元のイベントの `draft: true` が引き継がれます（#648）。Main PR CI、Lean Verify、Quint Verify は、再実行を成功と判定する前に、PR が現在も Draft かどうかを確認します。

## 関連ドキュメント

- [`.github/` ディレクトリ構成](../index.ja.md)
- [GitHub 運用ガイド](../../docs/guides/github-workflow.ja.md)
- [PR 前検証と強制ルール](../../docs/guides/enforcement.ja.md)
- [PR CI パススキップ設計](../../docs/design/ci-pr-path-skip-design.md)
- [Markdown 専用 CI スキップ設計](../../docs/design/ci-md-only-skip-design.md)
- [形式検証必須ゲート設計](../../docs/design/formal-verification-mandatory-gate.md)

### PR readiness の制約

`PR readiness` は `main` の必須チェックです。`pull_request` の実行では、同じ head SHA を共有する main 宛ての開いている PR を一括集計するため、1 件の阻害要因や情報不足が他の PR の表示にも影響します。merge group では、`pr-readiness.yml` が `merge_group.head_ref` のキューの PR の readiness を `merge_group.head_sha` に発行します。それより前のキューのエントリは、それぞれの PR head の context を持ちます。Merge Line はレビューの状態を独立に読み取り、Draft Ready も独自のゲート一覧を確認するので、この context の説明文には依存しません。

101 スレッド以上では、複数ページの読取中に未解決のスレッドが入れ替わると、繰り返し取得しても見落とすことがあります。全件解決に見えても複数ページなら error を維持します。解決してもスレッドの総数は減らず、push だけでは復帰しません。対象 PR の全件を 1 ページで確認できる場合、SHA を共有する PR の構成が変わる場合、または将来一貫した取得が保証される場合に復帰できます。それまではスレッドと必須検査を直接確認してください。訂正が拒否された場合は次の正常な走査まで古い成功が残り得ます。

実行サマリーでは観測結果と発行確認を分けます。読取専用ジョブが main のコミットを固定してビルドし、発行ジョブはそのジョブのダイジェストと照合してから起動します。レビュー通知元の成果物は使いません。

発行前に、それまでの最大読取量に相当する再読分と、成功・応答未確認の全件を訂正する時間と回数を確保します。REST はページごとに取得します。状態の書き込みはタイムアウト 3 秒、予算 4 秒です。読取はタイムアウト 12 秒で、タイムアウトした読取だけを 1 秒後と 2 秒後に最大 2 回まで繰り返します。各試行はそれぞれの予算で許可するので、再試行が訂正用に確保した分を使うことはありません。通常処理の上限は 160 回・400 秒、訂正込みでは 200 回・480 秒です。予算に入らない発行は未送信と表示し、次の走査で再判定します。再読量が増えて予算を超える場合は読取を止めて訂正を試みます。障害やランナー停止時の配信は保証できません。

発行ジョブだけの再実行では、同じ実行の生成ジョブが出力した成果物 ID・生成時の試行番号・main SHA・ダイジェストを使います。ビルド失敗、出力欠落、成果物の期限切れ、検証失敗の場合は全ジョブの再実行が必要です。全ジョブの再実行では main SHA を再取得し、成果物を新たに生成します。別の実行の成果物は使いません。
