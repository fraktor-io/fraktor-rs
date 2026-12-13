# mod-file: 旧 UI テストとの対応

旧 `mod-file-lint` の UI テストを、新チェッカーのルール `mod-file` で判定した結果である。
期待は旧 lint の `<ケース>.stderr` から読む。`.stderr` が無いか空のケースはクリーンが期待である。
このファイルは `SYN_CHECK_BLESS=1 cargo test --test legacy_ui` が生成する。手で編集しない。

| ケース | 旧 lint の期待 | 新チェッカーの結果 | 判定 | 備考 |
|---|---|---|---|---|
| `allowed_override.rs` | クリーン | 違反 1 件（`auxiliary/suppressed/mod.rs:1`） | 差異あり（意図どおり） | 差異の理由: #1044 で抑制の仕組みを消した。旧 lint の許可（`#[allow]` 属性と許可コメント）は写さないので、旧 lint が許可していた箇所も違反になる |
| `forbidden_directory.rs` | 違反 1 件（`auxiliary/legacy/mod.rs:1`） | 違反 1 件（`auxiliary/legacy/mod.rs:1`） | 一致 |  |

一致 1 件、差異あり（意図どおり） 1 件、不一致 0 件。
