# テストと検証

[English](testing-and-verification.md) | 日本語

## PR を作る前に

ドキュメントだけを変更した場合は、リポジトリのルートで `bash scripts/check_fast_gates.sh` を実行します。サイトの変更には[英日両版のビルドと検査](development-setup.ja.md)も必要です。

Rust や形式仕様の変更では、[PR 前の検査](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/enforcement.ja.md)で、手元で実行する検査と CI に任せる検査を確認します。

## Rust テスト規約

まず Pekko の仕様をテストに移植し、実装前に失敗を確認します。実時間を待つテストの時間倍率や、失敗するケースの扱いは[試験と検証のガイド](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/testing-and-verification.ja.md)を参照してください。

## Quint・MBT・Lean 4

状態遷移を変更するときは、Quint の仕様を更新し、Rust の実行経路でトレースを再生します。[Quint と MBT のガイド](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/testing-and-verification.ja.md)に従って、誤った振る舞いを検出できることも確認します。純粋な判定ロジックの証明には [Lean 4 と Aeneas のガイド](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/lean-aeneas.ja.md)を使います。

## 夜間のファジング

Fuzz ワークフローは毎晩または手動で `fuzz/` の `cargo-fuzz` ターゲットを実行します。クラッシュ時には原因となった入力をアップロードします。[ファジングガイド](https://github.com/fraktor-io/fraktor-rs/blob/main/fuzz/README.ja.md)に従って入力を最小化し、回帰テストを追加します。

## バグのシフトレフト分析

バグを解消する PR では、どの段階で検出できたかをバグごとに記載します。[シフトレフトの手順](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/testing-and-verification.ja.md)に従って、追加した検査や追加しなかった理由を PR 本文に書きます。

## 関連ガイド

- [fraktor-rs へのコントリビューション](contributing.ja.md)
- [開発環境セットアップ](development-setup.ja.md)
- [ドキュメント方針](documentation-policy.ja.md)
