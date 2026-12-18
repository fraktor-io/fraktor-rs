# fraktor-rs へのコントリビューション

[English](contributing.md) | 日本語

## 作業を始める前に

コードを書く前に既存の GitHub Issue と作業を紐づけるか、新しい Issue を作成します。リポジトリのテンプレートにある見出し名と順序をそのまま使用してください。

- 不具合報告: `.github/ISSUE_TEMPLATE/bug_report.md`
- 機能追加・テスト・設計・ドキュメント: `.github/ISSUE_TEMPLATE/enhancement_request.md`

該当する内容がない欄には `(none)` と記入します。テンプレートには `bug` または `enhancement` が設定されています。必要に応じて `test`、`ci`、`architecture`、`documentation` などのラベルを付けます。不具合には重大度ラベル、すべての Issue にはマイルストーンが必要です。トリアージ権限がない場合は、不足しているラベルとマイルストーンの設定をメンテナーに依頼してください。

8 ストーリーポイント、変更ファイル約 30 件、変更行数約 1,500 行のいずれかを超える場合は、機能ごとに Issue を分けます。各 Pull Request は一時的な互換コードを使わず、単独で検査に通るようにします。

## クリーンルーム開発とライセンス方針

`fraktor-rs` は Apache Pekko v2.0.0 のクリーンルーム Rust 移植です。すべてのコントリビューションで次を厳守します。

- Apache Pekko v2.0.0 の公開仕様と挙動、Rust 標準ライブラリ、および依存クレートの公開 API ドキュメントのみを根拠とします。
- OpenJDK や GPL・LGPL・AGPL 系のコードを読んだり、コピーしたり、依存したり、逐語翻訳したりしないでください。
- Cargo 依存は `deny.toml` で許可された 6 種の SPDX ライセンス（`Apache-2.0`、`MIT`、`BSD-2-Clause`、`BSD-3-Clause`、`Unicode-3.0`、`MPL-2.0`）を満たすものだけを追加します。GPL・LGPL・AGPL 単独ライセンスの依存は禁止されており、`python3 scripts/check_cargo_deny_licenses.py` で拒否されます。
- `crates/**/*.rs` に追加するすべての新規ファイルに `Apache-2.0` の SPDX ヘッダーを付与します。`fraktor-rs` のソースヘッダーに `MIT` を含む式を書かず、既存の upstream 帰属ヘッダーも削除しません。

## アーキテクチャとコーディング規約

クレート層間の境界を厳守します。

- `*-domain` クレート（`fraktor-actor-kernel-domain`、`fraktor-actor-typed-domain`、`fraktor-remote-kernel-domain`、`fraktor-stream-kernel-domain`、`fraktor-persistence-domain`）は `no_std` を維持し、純粋なドメインロジックを配置します。`fraktor-actor-kernel-domain` は外部クレート依存を持ちません。
- `port` クレートはランタイム抽象を定義し、`no_std` を維持します。
- `kernel` クレートは `port` と `kernel-domain` に依存し、`no_std` を維持します。非テストコードで `adaptor` クレートや `std` を参照せず、`alloc::sync::{Arc, Weak}` の代わりに `crate::kernel::sync::{Arc, Weak}` を使用します。
- `adaptor` クレートは `port` に依存し、`std`・Tokio・圧縮などの統合を提供します。`parking_lot` は追加しません。

`tools/syn-check` が以下の構造規約を機械検査します。コメントで検査を抑制することはできません。

- `type-per-file`: 1 ファイルあたりの公開 `struct`・`enum`・`trait` は最大 1 つにします。
- `mod-file`: `mod.rs` を作成せず、`foo.rs` と `foo/` ディレクトリで階層を表現します。
- `package-cohesion` は 1 ディレクトリのリーフモジュールを 20 個まで、同じファイル名接頭辞を持つリーフを 5 個までに制限します。既存の超過が減ったら `tools/syn-check/cohesion.lock` の該当行を縮小または削除します。上限の追加や引き上げは禁止です。
- `module-wiring`: 再エクスポートは直接の親モジュールから葉モジュールへの `mod x; pub use x::X;` のみ許可します。ワークスペース内の型は定義元のクレートパスからインポートします。
- `use-placement`: すべての `use` 文と本体なし `mod` 宣言はファイルまたはモジュールの先頭に置きます。
- `tests-location`: 単体テストは兄弟ファイル `<module>_test.rs` に置き、`#[cfg(test)] #[path = "<module>_test.rs"] mod tests;` で接続します。プロダクションクレートにテスト専用ロジック・feature・公開 API を追加しません。
- `port-adaptor-boundary` と `cfg-std-forbid`: `kernel` から `std` を排除し、`adaptor` を具象カーネル API 型から分離します。
- `ambiguous-suffix`: 型・モジュール・ファイル名に `Manager`、`Util`、`Facade`、`Service`、`Runtime`、`Engine` の接尾辞を使いません。
- `rustdoc`: `///` と `//!` のドキュメントコメントは英語で書き、コードフェンスに `ignore` を付けません。
- `tell-self-sender`: `tell` や `send_message` では受信者自身を送信者に指定しません。受信者がデッドレター宛先の場合と、テスト、ベンチマーク、サンプルの各ファイルは対象外です。
- `lock-callback`: ロックを保持したまま外部オブジェクトを drop したり、コールバックを実行したりしません。検査ではトレイトオブジェクト経由のコールバックや、暗黙の drop の多くを検出できません。ロック中の `self.handler.on_event()` などの呼び出しや、`clear()` に伴う値の破棄は手動で確認してください。

## コミットと Pull Request

コミットメッセージ、Pull Request のタイトル・本文・コメント・レビュー返信はすべて英語で書きます。

- コミットは Conventional Commits 形式（`type(scope): subject`、例: `feat(actor): ...`、`docs(website): ...`）にします。
- AI 署名や `Co-Authored-By` トレーラーは含めません。
- Issue を完了する場合は Pull Request 本文に `Closes #<N>`、一部だけを扱う場合は `Part of #<N>` と記載します。
- Draft PR を作成します。Draft Ready（`draft-ready.yml`）がレビューに進めるか判定します。Merge Line はドラフト、競合や未解決のスレッドがある PR、必須チェックが失敗または未完了の PR、`merge-hold` ラベル付きの PR を対象外とします。
- プッシュ前にローカルゲートを実行します。コマンドの詳細は [テストと検証](testing-and-verification.ja.md) を参照してください。

## コードレビューへの対応

レビュー指摘は「修正 → ローカル検証 → プッシュ → 返信してスレッド解決」の順序で対応します。

- コードやドキュメントを変更したスレッドでは、返信の先頭に修正キーワード（`Fixed`、`Resolved`、`Addressed`、`Updated`、`Implemented`、`Applied`）を置き、第 1 文にプッシュ済みコミット SHA を記載します。
- 変更不要または別 Issue へ送る場合は、説明キーワード（`Acknowledged`、`Confirmed`、`Verified`、`Explained`、`Kept as-is`、`No change`、`Out of scope`、`Deferred`）で始め、対応を延期する場合は後続 Issue の番号を明記します。
- `python3 scripts/check_thread_fix_commits.py --repo fraktor-io/fraktor-rs --pr <N>` は、解決済みスレッドで修正を報告した返信のコミット参照を検査します。説明のみの返信は対象外です。返信の書式は手動で確認し、特に `Deferred` で始める返信には後続 Issue の番号があることを確かめてください。

## 関連ガイド

- [開発環境セットアップ](development-setup.ja.md)
- [テストと検証](testing-and-verification.ja.md)
- [ドキュメント方針](documentation-policy.ja.md)
