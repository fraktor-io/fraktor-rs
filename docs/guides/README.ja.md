# 開発ガイド（`docs/guides/`）

[English](README.md) | 日本語

`fraktor-rs` の開発では [AGENTS.md](../../AGENTS.md)（[日本語](../../AGENTS.ja.md)）の規約に従う。手順と検査の詳細は次のガイドを参照する。

## ガイド一覧

| ファイル | 内容 |
|---|---|
| [coding-rules.md](coding-rules.md)（[日本語](coding-rules.ja.md)） | Rust 構造規約（`tools/syn-check`）、Port & Adaptor 境界、衛生規則、リッチドメインモデル・ドメインプリミティブ、GPL / OpenJDK 禁止基準 |
| [porting-rules.md](porting-rules.md)（[日本語](porting-rules.ja.md)） | Pekko v2.0.0 移植の作法、台帳・ゴール運用、所有権モデル、Spec 移植基準、等価性レビューの 4 観点 |
| [porting-and-design.md](porting-and-design.md) | Pekko v2.0.0 移植原則、互換性と拡張（`extends Pekko`）、失敗・`null` の型の写し方、Java/Scala 固有ケースの除外基準、レシーバの形、モジュール設計、着手前の洗い出し、`docs/pekko-differences/` の運用、GPL 系のコードと依存を入れない基準 |
| [testing-and-verification.md](testing-and-verification.md) | 原典 Spec 移植時の `#[ignore]` 運用、台帳の数え方、Quint・MBT の 1:1 規則と合格基準、バグのシフトレフト、ライセンスヘッダーと帰属の確認 |
| [lean-aeneas.md](lean-aeneas.md) | Lean 4 / Aeneas の対象範囲、Quint をマスターとする定理作成手順、抽出・証明の書き方、計算時間の上限とローカル実行時の資源保護 |
| [github-workflow.md](github-workflow.md) | Issue テンプレート・ラベル・マイルストーン、PR の言語と作成作法、レビュー対応とスレッド解決、CI・ブランチ CI・API 制限、マージキューと auto-merge、ローカル検査と作業環境の衛生 |
| [enforcement.md](enforcement.md) | PR 前の検査の対象範囲、実行経路、必要な道具 |

## 開発ガイドの更新

規約が決まったら、関係する既存ガイドを更新する。実行するコマンドや判断が必要な範囲を具体的に書く。レビュー指針には、旧パスを残すためだけの再エクスポートのように避けるコードと、所有権・借用や `port`・`kernel`・`kernel-domain`・`adaptor` の境界のように守る構造を書く。

古い説明は現行の規約に置き換える。パスの移動一覧や変更履歴は Git で確認し、文書には設計判断とその理由を残す。

## チェッカーと設計判断

- ゲートと運用の正本は [AGENTS.ja.md のルールと強制手段の対応表](../../AGENTS.ja.md#ルールと強制手段の対応表)（[English](../../AGENTS.md#rule-to-enforcement-mapping)）。
- Rust 構造規約・チェッカー定義の正本：[tools/syn-check/README.md](../../tools/syn-check/README.md)・[coding-rules.md](coding-rules.md)（[日本語](coding-rules.ja.md)）
- 移植規約の要約：[porting-rules.md](porting-rules.md)（[日本語](porting-rules.ja.md)）
- 設計判断の記録：[docs/decisions/pekko-semantics-first.md](../decisions/pekko-semantics-first.md)・[docs/decisions/scala-java-to-rust-correspondence.md](../decisions/scala-java-to-rust-correspondence.md)
- Pekko v2.0.0 との差の一覧：[docs/pekko-differences/README.md](../pekko-differences/README.md)
- バグのシフトレフト分類と検査：[docs/design/bug-shift-left.md](../design/bug-shift-left.md)
- 形式検証の未然防止件数（N/M）仕様：[docs/design/formal-verification-catches.md](../design/formal-verification-catches.md)
- Lean 検証の試行と構成：[docs/design/lean-pilot.md](../design/lean-pilot.md)
- MBT / Quint 登録形式：[docs/design/issue-1341-registry-split.md](../design/issue-1341-registry-split.md)
- 公開 API の検証根拠と台帳：[公開 API の検証カバレッジ](../verification/public-api-coverage.md)
