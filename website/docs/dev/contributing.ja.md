# fraktor-rs へのコントリビューション

[English](contributing.md) | 日本語

## 作業を始める前に

作業を始める前に、対応する issue を探します。なければ[GitHub での開発手順](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/github-workflow.ja.md)に従い、テンプレートを使って issue を作ります。複数の機能にまたがる場合は、[着手前の確認事項](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/porting-and-design.ja.md)を参考に、個別に検証できる単位に分けます。

## クリーンルーム開発とライセンス方針

Apache Pekko v2.0.0 の公開仕様と振る舞いを基に移植します。OpenJDK や GPL 系の実装は参照できません。資料を読む前や依存関係を追加する前に、[参照できる資料とライセンスの条件](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/porting-and-design.ja.md)を確認してください。

## アーキテクチャとコーディング規約

変更するクレートの役割を[アーキテクチャ](../common/architecture.ja.md)で確認します。モジュールの分け方や依存の向き、テストの配置は、[Rust コーディング規約](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/coding-rules.ja.md)に従います。

## コミットと Pull Request

[変更に応じた検査](testing-and-verification.ja.md)を実行し、英語の Conventional Commits 形式でコミットします。Draft PR の本文も英語で書き、完了する issue には `Closes #N`、一部だけを扱う場合は `Part of #N` を付けます。

## コードレビューへの対応

指摘を確認し、修正が必要なら検証してプッシュしてから返信します。[レビューへの対応手順](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/github-workflow.ja.md)で、修正した場合と説明だけで済む場合の返信形式を確認してからスレッドを解決します。

## 関連ガイド

- [開発環境セットアップ](development-setup.ja.md)
- [テストと検証](testing-and-verification.ja.md)
- [ドキュメント方針](documentation-policy.ja.md)
