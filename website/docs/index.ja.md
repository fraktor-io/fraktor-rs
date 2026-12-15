# fraktor-rs ドキュメント

[English](index.md) | 日本語

`fraktor-rs` は Apache Pekko v2.0.0 のクリーンルーム Rust 移植です。本サイトは `fraktor-rs` の公開バイリンガルドキュメントを提供します。

## Common ドキュメント

プロジェクト全体の方針、クレート構成、互換性ポリシーはこちらから確認できます。

- [概要](common/overview.ja.md) — 主な目標（`no_std` 前提、Apache Pekko v2.0.0 互換、Quint・MBT・Lean 4 検証）とワークスペースのクレート構成。
- [アーキテクチャ](common/architecture.ja.md) — 層別クレート設計（`*-port`・`*-domain`・`*-kernel`・`*-adaptor-*`・公開ファサード）、依存方向、`no_std` 境界。
- [Pekko との違い](common/pekko-differences.ja.md) — 互換性の方針、Rust と `no_std` に由来する適応、差異の管理方法。
- [用語集](common/glossary.ja.md) — アクター・ストリーム・リモート共通の基本用語。

## サイトの現在地

本サイトでは Common ドキュメント層、英語・日本語のルーティング、および分離・リンクの自動検証を提供しています。User・Dev の各ドキュメント層は今後のマイルストーンで順次追加します。

## リポジトリ

ソースコード、Issue、リリース履歴は [GitHub](https://github.com/fraktor-io/fraktor-rs) で確認できます。
