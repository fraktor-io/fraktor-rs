# Pekko v2.0.0 との差の一覧

[English](README.md) | 日本語

原典 Apache Pekko v2.0.0（[移植の基準](../baseline/README.ja.md)）から fraktor がずれている点を、1件1ファイル（`docs/pekko-differences/<issue>-<slug>.yaml` または `<issue>.yaml`）に記録するディレクトリである。

この一覧の決まりは4つである。

- 一覧に無いずれは入れない。
- 一時的なずれは2段で数える。ケースの数はケース単位で、差を観測するケースと `#[ignore]` の残るケースだけを移植済みのケースに数えない。ノードの green はノード単位で、差を観測するケースか `#[ignore]` の残るケースが1件でもあるノードと、試す機能そのものに一時的なずれのあるノードは green にしない（オーナー決定、2026-12-06。#1243 の裁定「別ノードのずれはそのノードのずれに当たらない」と合う）。内部の作りの違いは[`docs/pekko-differences/` の運用](../guides/porting-and-design.ja.md#8-docspekko-differences-の運用)を参照する。
- 一時的なずれはほかの移植より先に戻す。
- PR で新しいずれを入れるときは、issue を立ててこの一覧に足してから。

（前の3つはオーナー決定、2026-11-28。2つ目は 2026-12-06 に2段の形に直した。）

## 形式と運用

並行 PR の競合を防ぐため、単一の `docs/pekko-differences.md` は置かない（#1827）。現在残っている一時的なずれ（`status: open`）と現行の環境の違い等（`status: —`）のみを、1差異につき1つの YAML ファイル（ファイル名は `[a-z0-9][a-z0-9-]*\.yaml`、例: `1511.yaml`・`336-no-std-catcher.yaml`）としてこのディレクトリ直下に置く。

```yaml
category: Temporary (to be brought back to upstream)
topic: 差異の話題
pekko_source: '`Actor.scala:123`'
current_behavior: fraktor の今の振る舞い
issue: '#1234'
resolution_plan: 戻す段・入る PR
status: open
```

- 必須キーは `category`・`topic`・`pekko_source`・`current_behavior`・`issue`・`resolution_plan`・`status` の7つ（すべて文字列）。`pekko_source` と `resolution_plan` のみ空文字列を許す。
- 一時的なずれの `category` は `Temporary` で始める（古いエントリは `一時的`）。そのエントリは、`status` を `open`、`issue` を `#N` 形式にする。
- 任意のキーが1つある。公開 API を通しては誰にも観測できない現行の差に、`api_visible: false` を付ける。このキーの無い現行の差は、見えるものとして数える。迷うときは付けない。ほかの値は取れず、一時的なずれには付けられない。
- エントリの "production code" は、`crates/` のコードのうち試験と例を除いたものを指す。
- 一時的なずれを解消した PR では `status: closed` を残さず、該当 YAML ファイルを削除する（解消履歴は Git に任せる）。`status: closed` で始まるファイルが残っている場合は `xtask pekko-differences` がエラーで落とす。

## 検証と一覧の表示

台帳との整合・形式検査:

```sh
cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- pekko-differences
```

全件を Markdown の表として標準出力へ描画（順序は issue 番号とファイル名で決定的）:

```sh
cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- pekko-differences --render
```
