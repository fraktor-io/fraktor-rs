# fraktor-rs ドキュメント

[English](index.md) | 日本語

`fraktor-rs` は Apache Pekko v2.0.0 のクリーンルーム Rust 移植です。クラシックアクターと型付きアクター、リアクティブストリーム、Artery によるリモート通信、永続化のインターフェースを紹介します。

## Common ドキュメント

プロジェクト全体の方針、クレート構成、互換性ポリシーはこちらから確認できます。

- [概要](common/overview.ja.md) — 主な目標（`no_std` 前提、Apache Pekko v2.0.0 互換、Quint・MBT・Lean 4 検証）とワークスペースのクレート構成。
- [アーキテクチャ](common/architecture.ja.md) — 層別クレート設計（`*-port`・`*-domain`・`*-kernel`・`*-adaptor-*`・公開ファサード）、依存方向、`no_std` 境界。
- [Pekko との違い](common/pekko-differences.ja.md) — 互換性の方針、Rust と `no_std` に由来する適応、差異の管理方法。
- [用語集](common/glossary.ja.md) — アクター・ストリーム・リモート・永続化に関する基本用語。

## ユーザードキュメント

- [はじめに](user/getting-started.ja.md) — 依存関係の追加と最初の型付きアクター実行手順。
- [ガイド](user/guides.ja.md) — アダプター選択、リクエスト・レスポンス、スーパービジョン、タイマー、スタッシュ、テスト、ストリーム、`no_std` の実装手順。
- [fraktor-rs を安全に使う](user/security.ja.md) — リモート通信の既定値、`TlsEnginePort` の境界、ファジング対象のパーサー、サイズ上限、脆弱性の報告。
- [コンセプト](user/concepts.ja.md) — 型付きアクター、スーパービジョン階層、Port & Adaptor 境界、リアクティブストリーム、形式検証の設計。
- [サンプル](user/examples.ja.md) — `fraktor-examples` の実行可能サンプルと統合テスト一覧。
- [API リファレンス](user/api-reference.ja.md) — ワークスペースクレート構成、インポート規約、rustdoc 生成手順。

## 開発者向けドキュメント

- [fraktor-rs へのコントリビューション](dev/contributing.ja.md)
- [開発環境セットアップ](dev/development-setup.ja.md)
- [テストと検証](dev/testing-and-verification.ja.md)
- [ドキュメント方針](dev/documentation-policy.ja.md)

## リポジトリ

ソースコード、Issue、リリース履歴は [GitHub](https://github.com/fraktor-io/fraktor-rs) で確認できます。
