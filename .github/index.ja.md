# `.github` ディレクトリ構成

[English](index.md) | 日本語

`.github/` ディレクトリには、`fraktor-io/fraktor-rs` の GitHub Actions ワークフロー、Issue テンプレート、複合アクション、リリース自動化スクリプトを置いています。
プルリクエストの検証は `pull_request` イベントで Rust・Quint・Lean 4・ドキュメントの全検査を実行し、`merge_group` では `ubuntu-latest` 上で事前条件フィンガープリントのフェイルクローズ照合のみを行います。
リリースゲートと公開スクリプトは、ルートの `cargo metadata` から公開対象の全クレートを取得します。`crates/` 配下のライブラリを対象とし、サンプルとツールは除きます。公開を有効にする前でも、オフラインで依存順序とバージョンの一致を検証できます。

全 24 ワークフローの一覧、全体構成図、設計の詳細は [GitHub Actions ワークフロー設計](workflows/README.ja.md) を参照してください。

## ディレクトリとファイル一覧

| パス | 種別 | 役割 |
|---|---|---|
| [`workflows/`](workflows/README.ja.md) | ディレクトリ | PR CI、マージキュー事前条件検証、Docs CI、Quint・Lean 形式検証、セキュリティスキャン（Trivy と `cargo-audit`）、OpenSSF Scorecard 分析、PR のパスラベル付け、CodSpeed ベンチマーク、[Linux の行カバレッジ測定](workflows/linux-coverage.yml)（`main` ブランチで手動実行）、可観測性、定期監査、リリースを扱う 24 本のワークフロー定義。詳細は [workflows/README.ja.md](workflows/README.ja.md) を参照。 |
| [`actions/quint-evaluator/`](actions/quint-evaluator/action.yml) | ディレクトリ | Linux `X64`・`ARM64` 向けに固定バージョンの `quint_evaluator` バイナリをキャッシュ・取得する複合アクション。アーカイブと実行ファイルの両方を SHA-256 で照合する。 |
| [`ISSUE_TEMPLATE/`](ISSUE_TEMPLATE/) | ディレクトリ | Issue 作成用のテンプレート（`bug_report.md`、`enhancement_request.md`）と `config.yml`（`blank_issues_enabled: false`）。 |
| [`tests/`](tests/) | ディレクトリ | リリース用スクリプトのオフライン単体テストと回帰テスト。`release_test_support.py`、`test_crates_io.py`、`test_crates_io_hardening.py`、`test_release_gate.py` を置く。 |
| [`CODEOWNERS`](CODEOWNERS) | 設定 | リポジトリ全体のデフォルトコードオーナー規則（`* @j5ik2o`）。プルリクエストがレビュー準備完了になったとき（ドラフト状態の間は対象外）に `@j5ik2o` へレビューを依頼する。 |
| [`check-release-candidate.sh`](check-release-candidate.sh) | スクリプト | タグ作成時と公開前に、マージ済み PR の差分とリモートタグを取得し、リリース条件を検証する。 |
| [`release.yml`](release.yml) | 設定 | GitHub が生成するリリースノートを PR のラベルで分類する。 |
| [`crates-io.py`](crates-io.py) | スクリプト | 公開対象の全クレートを依存順に crates.io へ公開し、SHA-256 検証と再試行を行う CLI。 |
| [`crates_io_decide.py`](crates_io_decide.py) | モジュール | `crates-io.py` の純粋な判定ロジック。SemVer 検証、トポロジカル公開順序の計算、再試行対象の HTTP ステータス判定、フェイルクローズ停止（`Stop`）を担う。 |
| [`crates_io_files.py`](crates_io_files.py) | モジュール | `crates-io.py` 向けの安全なファイル入出力（`O_NOFOLLOW` によるシンボリックリンク拒否）、マニフェスト記録、Cargo・Git サブプロセス呼び出しを提供する。 |
| [`index.md`](index.md) / [`index.ja.md`](index.ja.md) | ドキュメント | `.github/` ディレクトリの概要（英語・日本語）。GitHub 上でリポジトリ直下の `README.md` を上書きしないよう、`README.md` ではなく `index.md` としている。 |
| [`labeler.yml`](labeler.yml) | 設定 | 変更パスとラベルの対応を YAML の JSON 互換形式で定義する。[`workflows/labeler.yml`](workflows/labeler.yml) はベースコミットの設定を読み、該当するラベルだけを追加する。同時に手動で付けたラベルも残る。 |
| [`release-gate.py`](release-gate.py) | スクリプト | タグ付けや公開の前に、公開対象の全クレートのバージョンが一致することを確認する CLI。 |
| [`release_gate_manifest.py`](release_gate_manifest.py) | モジュール | `release-gate.py` 向けの `Cargo.toml`・`Cargo.lock` 解析、ロックファイル差分の検証、ワークスペースメタデータ検査を担う。 |
| [`release_workspace.py`](release_workspace.py) | モジュール | Cargo のメタデータからリリースとパッケージ検査の対象を選ぶ。 |

## Issue テンプレート

`ISSUE_TEMPLATE/config.yml` で自由形式の Issue 作成を無効にしており、次の 2 種類のテンプレートから選びます。

- [`ISSUE_TEMPLATE/bug_report.md`](ISSUE_TEMPLATE/bug_report.md): `bug` ラベルを付与し、発生契機、再現手順、期待動作と実際の動作、影響範囲、受け入れ条件、検証コマンドを記録する。
- [`ISSUE_TEMPLATE/enhancement_request.md`](ISSUE_TEMPLATE/enhancement_request.md): `enhancement` ラベルを付与し、契機、動機、受け入れ条件、対象外の範囲、検証コマンド、クリーンルーム制約を記録する。

## 関連ドキュメントと検証スクリプト

- [GitHub Actions ワークフロー設計](workflows/README.ja.md)（[English](workflows/README.md)）: 3 層の実行モデル、24 ワークフロー一覧表、5 つの設計解説。
- [GitHub 運用ガイド](../docs/guides/github-workflow.ja.md)（[English](../docs/guides/github-workflow.md)）: Issue、PR、レビュースレッド、マージキューの共通ルール。
- [PR 前検証と強制ルール](../docs/guides/enforcement.ja.md)（[English](../docs/guides/enforcement.md)）: CI の fast gates と同等のローカル検証手順。
- [`scripts/check_workflows.py`](../scripts/check_workflows.py): トリガー、並列実行制御、Windows シェル指定、`needs` のスキップ伝播、`rust-cache` 保存方針、`check_pr.sh` との整合を検査する静的リンター。
- [`scripts/check_merge_group_precondition.py`](../scripts/check_merge_group_precondition.py): `main-pr-ci`、`docs-ci`、`quint`、`lean` の `merge_group` 事前条件アーティファクトを記録・照合するスクリプト。
- [`scripts/check_fast_gates.sh`](../scripts/check_fast_gates.sh) と [`scripts/check_pr.sh`](../scripts/check_pr.sh): CI ゲートに対応するローカル検証スクリプト。
