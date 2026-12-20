# 実行時 MBT トレース証跡の記録・検証基盤 (#1982)

[English](./issue-1982-runtime-mbt-evidence.md) | 日本語

- 関連 Issue: #1982
- MBT 定義・ゲート仕様: [MBT 定義基準とゲート設計](./mbt-definition-and-gate.ja.md)

## 1. 背景と目的

従来の `tools/xtask/xtask/src/trace_read.rs` は、`mbt-replays/*.json` に登録されたテストが Quint トレースを実際に読み込んで再生しているかを `syn` による静的 AST 解析だけで証明しようとしていました。しかし、生の AST 上で `rustc` の名前解決・マクロ展開・`cfg` 評価・ヘルパー経由の呼び出しを再現し続けると、Rust 構文の境界ケースが際限なく発生します。

CI ではすでに `mbt-replays/*.json` に登録されたすべての `fixture` および `quint-connect` MBT テストを `cargo test` で実行しています。テスト実行時にトレース再生の証跡を記録し、`cargo test` 後に登録と 1:1 突合する方式へ移行することで、名前解決やマクロ展開を `rustc` 自身に委ねられます。

## 2. 証跡 JSONL 形式と競合しないディレクトリ出力規約

環境変数で有効化された場合、MBT テストハーネスは次の JSONL 証跡を出力します。

- `FRAKTOR_MBT_EVIDENCE_DIR`: 並列テスト実行（`cargo test` / `cargo nextest`）での推奨設定です。各プロセスが `O_CREAT | O_EXCL`（`create_new(true)`）で一意なファイル `evidence-<pid>-<nanos>-<seq>.jsonl` を作成するため、プロセス間の追記競合が発生しません。
- `FRAKTOR_MBT_EVIDENCE_PATH`: 逐次実行やローカル検証向けの単一 `.jsonl` ファイルパスです。

各 JSONL 行は次のフィールドを持ちます。

| フィールド | 型 | 必須 | 説明 |
|---|---|---|---|
| `package` | `string` | `package` と `manifest` の排他必須 | `mbt-replays/*.json` に対応する Cargo パッケージ名 |
| `manifest` | `string` | `package` と `manifest` の排他必須 | `mbt-replays/*.json` に対応する正規化済み POSIX 相対 `Cargo.toml` パス |
| `target` | `string` | 必須 | `mbt-replays/*.json` に対応する Cargo テストターゲット名 |
| `test` | `string` | 必須 | `mbt-replays/*.json` に対応するテスト関数名 |
| `spec` | `string` | 必須 | 正規化済み POSIX 相対 `.qnt` パス |
| `steps_replayed` | `u64` | 必須 | 実際に再生された Quint トレースのステップ数（合格には `>= 1` が必須） |
| `mode` | `string` | 任意 | `"fixture"` または `"quint-connect"` |
| `role` | `string` | 任意 | `"positive"` または `"negative"` |

## 3. 純粋判定ロジック（`tools/xtask/specs/mbt_evidence.qnt`）

`mbt-evidence verify <root> --evidence <path-or-dir> <registration.json>...` は、各登録を次の優先順位でフェイルクローズ判定します。

1. `malformed_input`: 証跡入力に破損した JSONL 行やスキーマ違反が 1 行でも含まれる場合、すべてのレコードを信用せず即座に失敗します。
2. `missing_record`: 登録の `(package|manifest, target, test)` に対応する実行時証跡が見つからない場合。
3. `conflicting_spec`: 同一の登録識別子に対して複数の異なる `spec` パスが記録された場合。
4. `spec_mismatch`: 記録された `spec` パスが登録の期待する `spec` と一致しない場合。
5. `zero_steps`: 一致したレコードに `steps_replayed == 0` が含まれる場合（ステップを再生しないスタブテストを検出）。
6. `ok`: すべての登録が `steps_replayed >= 1` の正当な証跡で網羅されている場合。

## 4. 3 段階ロールアウト計画

1. **Stage 1（基盤導入 — 本 PR）**: 独立バイナリ `mbt-evidence`（`tools/xtask/xtask/src/bin/mbt-evidence/`）、Quint 仕様（`tools/xtask/specs/mbt_evidence.qnt`）、フィクスチャ／ミュータント生成設定（`quint-fixtures/mbt_evidence.json`）、および実バイナリを駆動する正常系／異常系 MBT リプレイ（`tools/xtask/tests/mbt_evidence_mbt.rs`）を追加し、スタブテスト（0 ステップ、誤った spec、未記録、破損入力）が確実に拒否されることを証明します。
2. **Stage 2（ハーネス組み込みと CI 収集）**: 各クレートおよび `tools/xtask` の共有 MBT ヘルパー（`quint_connect` ドライバおよびフィクスチャローダー）に `FRAKTOR_MBT_EVIDENCE_DIR` への証跡出力を組み込み、プロダクションクレートの振る舞いを変えずに CI で証跡を収集します。
3. **Stage 3（検証切り替えと静的 AST 解析の廃止）**: `scripts/public_api_verif_evidence.py` の呼び出し先を `xtask trace-read` から `mbt-evidence verify` に切り替え、`tools/xtask/xtask/src/trace_read*` の静的 `syn` エミュレーションを廃止して凍結中の AST 拡張 Issue（`#1426`〜`#1435`, `#1828`〜`#1913`）をクローズします。
