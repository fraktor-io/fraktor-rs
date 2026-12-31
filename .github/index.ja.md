# `.github` ディレクトリ構成

[English](index.md) | 日本語

`.github/` ディレクトリには、`fraktor-io/fraktor-rs` の GitHub Actions ワークフロー、Issue テンプレート、複合アクション、リリース自動化スクリプトを置いています。
マージキューの事前条件として、CI はチェックアウトしたコミットが `merge_group.head_sha` と一致し、第 1 親をたどって `merge_group.base_sha` に到達できることを確認します。この 2 つのコミットの差分から検査を選び、マージグループのツリーで実行します。
リリースゲートと公開スクリプトは、ルートの `cargo metadata` から公開対象の全クレートを取得します。`crates/` 配下のライブラリを対象とし、サンプルとツールは除きます。公開を有効にする前でも、オフラインで依存順序とバージョンの一致を検証できます。

ワークフローの一覧、全体構成図、設計の詳細は [GitHub Actions ワークフロー設計](workflows/README.ja.md) を参照してください。

## ディレクトリとファイル一覧

| パス | 種別 | 役割 |
|---|---|---|
| [`workflows/`](workflows/README.ja.md) | ディレクトリ | PR CI、マージキュー事前条件検証、Docs CI、Quint・Lean 形式検証、セキュリティスキャン（Trivy と `cargo-audit`）、OpenSSF Scorecard 分析、PR・Issue のパスラベル付け、CodSpeed ベンチマーク、[Linux の行カバレッジ測定](workflows/linux-coverage.yml)（`main` ブランチで手動実行）、可観測性、定期監査、ロックステップ版リリース自動化（`vX.Y.Z` タグの push と GitHub Release の作成を行う [`lib-bump-version.yml`](workflows/lib-bump-version.yml) と [`lib-release.yml`](workflows/lib-release.yml)、およびナイトリーのプレリリースを作る [`nightly-release.yml`](workflows/nightly-release.yml)。crates.io への公開は `lib-release.yml` が Trusted Publishing で行う）を扱う 45 本のワークフロー定義。詳細は [workflows/README.ja.md](workflows/README.ja.md) を参照。 |
| [`actions/quint-evaluator/`](actions/quint-evaluator/action.yml) | ディレクトリ | Linux `X64`・`ARM64` 向けに固定バージョンの `quint_evaluator` バイナリをキャッシュ・取得する複合アクション。アーカイブと実行ファイルの両方を SHA-256 で照合する。 |
| [`ISSUE_TEMPLATE/`](ISSUE_TEMPLATE/) | ディレクトリ | Issue 作成用のテンプレート（`bug_report.md`、`enhancement_request.md`）と `config.yml`（`blank_issues_enabled: false`）。 |
| [`tests/`](tests/) | ディレクトリ | リリース用スクリプトとワークフロー契約のオフライン単体テスト・回帰テスト。`release_test_support.py`、`test_crates_io.py`、`test_crates_io_hardening.py`、`test_crates_io_token.py`、`test_release_gate.py`、`test_release_standalone_locks.py`、`test_release_workflow_shape.py` を置く。 |
| [`CODEOWNERS`](CODEOWNERS) | 設定 | リポジトリ全体のデフォルトコードオーナー規則（`* @j5ik2o`）。プルリクエストがレビュー準備完了になったとき（ドラフト状態の間は対象外）に `@j5ik2o` へレビューを依頼する。 |
| [`crates-io.py`](crates-io.py) | スクリプト | 公開対象の全クレートを依存順に crates.io へ公開し、SHA-256 検証と再試行を行う CLI。 |
| [`crates_io_decide.py`](crates_io_decide.py) | モジュール | `crates-io.py` の純粋な判定ロジック。SemVer 検証、トポロジカル公開順序の計算、再試行対象の HTTP ステータス判定、フェイルクローズ停止（`Stop`）を担う。 |
| [`crates_io_files.py`](crates_io_files.py) | モジュール | `crates-io.py` 向けの安全なファイル入出力（`O_NOFOLLOW` によるシンボリックリンク拒否）、マニフェスト記録、Cargo・Git サブプロセス呼び出しを提供する。 |
| [`crates_io_http.py`](crates_io_http.py) | モジュール | `crates-io.py` 向けの HTTPS クライアント。応答サイズの上限、再試行、全体の期限を扱う。 |
| [`crates_io_token.py`](crates_io_token.py) | モジュール | `crates-io.py` 向けの Trusted Publishing トークン。OIDC トークンの交換、crates.io トークンのマスクと取り直し、残ったトークンの失効を担う。 |
| [`index.md`](index.md) / [`index.ja.md`](index.ja.md) | ドキュメント | `.github/` ディレクトリの概要（英語・日本語）。GitHub 上でリポジトリ直下の `README.md` を上書きしないよう、`README.md` ではなく `index.md` としている。 |
| [`labeler.yml`](labeler.yml) | 設定 | 変更パスとラベルの対応を YAML の JSON 互換形式で定義する。[`workflows/labeler.yml`](workflows/labeler.yml)（PR 用）と [`workflows/issue-labeler.yml`](workflows/issue-labeler.yml)（Issue 用）がこのファイルを `main` から共有して読み、既存や同時追加のラベルを保ったまま不足分だけを追加する。 |
| [`release-gate.py`](release-gate.py) | スクリプト | タグ付けや公開の前に、公開対象の全クレートのバージョンが一致することを確認する CLI。バージョン更新では、`update-lockfiles` がルートの `Cargo.lock` と、公開対象のクレートを記録している独立ワークスペースの `Cargo.lock` を書き換え、`verify-bump` がそれ以外の変更を拒否する。`tag-candidates` は、push に含まれるコミットのうちルートの `Cargo.toml` を変更するものを、タグの検証のために列挙する。 |
| [`release_gate_manifest.py`](release_gate_manifest.py) | モジュール | `release-gate.py` 向けの `Cargo.toml`・`Cargo.lock` 解析、バージョン更新の対象となるロックファイルの検出と書き換え、ロックファイル差分の検証、ワークスペースメタデータ検査を担う。 |
| [`release_workspace.py`](release_workspace.py) | モジュール | Cargo のメタデータからリリースとパッケージ検査の対象を選び、`release-gate.py` 向けに Git のリビジョンのファイルと Cargo のメタデータ、push に含まれるコミットを読む。 |
| [`scorecard.yml`](scorecard.yml) | 設定 | OpenSSF Scorecard v5.7.0 の Maintainer Annotations。メンテナが 1 人の間は `Code-Review` 検査を `not-applicable` として注記する。 |

## Issue テンプレート

`ISSUE_TEMPLATE/config.yml` で自由形式の Issue 作成を無効にしており、次の 2 種類のテンプレートから選びます。

- [`ISSUE_TEMPLATE/bug_report.md`](ISSUE_TEMPLATE/bug_report.md): `bug` ラベルを付与し、発生契機、再現手順、期待動作と実際の動作、影響範囲、受け入れ条件、検証コマンドを記録する。
- [`ISSUE_TEMPLATE/enhancement_request.md`](ISSUE_TEMPLATE/enhancement_request.md): `enhancement` ラベルを付与し、契機、動機、受け入れ条件、対象外の範囲、検証コマンド、クリーンルーム制約を記録する。

## 関連ドキュメントと検証スクリプト

- [GitHub Actions ワークフロー設計](workflows/README.ja.md): 3 層の実行モデル、ワークフロー一覧表、設計解説。
- [GitHub 運用ガイド](../docs/guides/github-workflow.ja.md): Issue、PR、レビュースレッド、マージキューの共通ルール。
- [PR 前検証と強制ルール](../docs/guides/enforcement.ja.md): CI の fast gates と同等のローカル検証手順。
- [`scripts/check_workflows.py`](../scripts/check_workflows.py): トリガー、並列実行制御、Windows シェル指定、`needs` のスキップ伝播、`rust-cache` 保存方針、`check_pr.sh` との整合を検査する静的リンター。
- [`scripts/detect_docs_ci_changes.py`](../scripts/detect_docs_ci_changes.py) は変更ファイルに応じて Docs CI のジョブを選びます。
- [`scripts/check_fast_gates.sh`](../scripts/check_fast_gates.sh) と [`scripts/check_pr.sh`](../scripts/check_pr.sh): ローカル検証スクリプト。`check_pr.sh` は既定で軽い検査を、`--full` で CI の検査を流す。
