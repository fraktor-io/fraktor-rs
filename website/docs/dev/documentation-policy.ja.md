# ドキュメント方針

[English](documentation-policy.md) | 日本語

## 決定事項の記録

設計が決まったら、現行の仕様書やガイドの該当箇所を更新し、採用理由を 2〜3 行で添えます。独立した追記専用のアーキテクチャ決定記録（ADR）やその索引は作りません。過去の経緯は Git の履歴と Pull Request で確認できます。

## 公開する範囲

`website/docs/` のうち、トップページ、`common/`（共通）、`user/`（ユーザー向け）、`dev/`（開発者向け）、`assets/` だけを `website/scripts/build_site.py` がビルド用にコピーします。リポジトリ直下の `docs/` はサイトの対象外です。

[規約や検証記録の保存先](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/README.ja.md)は、リポジトリの `docs/` で確認できます。詳しい手順が必要な箇所から該当ガイドにリンクします。

議論中のメモは `website/docs/wip/` に置き、内容を仕様書やガイドに反映したら削除します。メモはコピー対象外で、`website/zensical.toml` でも `exclude_docs = "wip/**"` を指定します。

## 英語版と日本語版の更新

- 英語ページを `<name>.md`、日本語ページを `<name>.ja.md` として配置します。
- 各ページの先頭に GitHub ネイティブな相対リンクで言語切替リンクを置きます。
  - 英語ページ: `English | [日本語](<name>.ja.md)`
  - 日本語ページ: `[English](<name>.md) | 日本語`
- リンクは同じ言語の中で張ります。日本語ページは `foo.ja.md` があればそちらへ張り、英語ページは `*.ja.md` へ張りません。例外は、自分の対訳ページへの言語切替リンクだけです。`cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- md-links` が、リポジトリで追跡しているすべての Markdown について、この規則と、相対リンクが追跡中のファイルを指すことを検査します。
- ステージング時に `website/scripts/markdown_links.py` が `.md` および `.ja.md` の相対リンクを自動書き換えし、英語版を `/`、日本語版を `/ja/` に公開します。ステージング後に両言語のリンク先を確認します。
- 新しいページを追加したら、`website/zensical.toml` の `nav` に英語エントリを追加し、`website/scripts/build_site.py` の `JA_NAV_LABELS` に日本語ラベルを登録します。

[クレートの状況一覧](../common/crate-status-matrix.ja.md)は、`makers crate-status-matrix` が両言語とも生成します。ページを直接編集せず、数値を更新するときはこのコマンドを実行します。

## 公開前の確認

個人の作業パスや非公開の識別子を記載しないでください。`scripts/check_public_hygiene.py` で追跡対象のファイルを検査します。

[開発環境セットアップ](development-setup.ja.md)の手順で両言語をビルドし、`verify_site.py` を実行します。`nav` にないページ、公開対象外のパス、内部リンク切れ、Cloudflare Pages の上限（20,000 ファイル、各 25 MiB）を確認できます。別途生成した API ドキュメントを `--with-api` で組み込んだ場合は、検査時に `--check-api` も指定します。

## 関連ガイド

- [fraktor-rs へのコントリビューション](contributing.ja.md)
- [開発環境セットアップ](development-setup.ja.md)
- [テストと検証](testing-and-verification.ja.md)
