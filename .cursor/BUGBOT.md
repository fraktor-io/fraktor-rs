# Bugbot のレビュー規則

レビューの言語は日本語にする。規約の正本は `AGENTS.md` と `docs/guides/` にある。

## GPL 系のコードと依存

基準は `docs/guides/porting-and-design.md` の 9 節。

- GPL・LGPL・AGPL のコード（OpenJDK の GPLv2 + Classpath Exception を含む）を写した、または Java から行の並び・変数名・分岐の形を保ったまま Rust に移した兆しを、「出どころを調べる候補」として指摘する。断定はせず、書き手に Pekko v2.0.0 の `file:line` か公開 API の文書で出どころを示すよう求める。
- 兆しは次の 4 つ。
  1. Pekko v2.0.0 に無い JDK のクラス名・メソッド名・内部のフィールド名を、そのまま型名・関数名・フィールド名に使っている。
  2. Pekko に無い JDK の実装の注釈を訳したような言い回しがある。
  3. `@author` の行、Oracle や Sun Microsystems の著作権の行、GPL や Classpath Exception の文言がある。
  4. 出典として JDK のソースのファイル（`.java` のパスや URL）を指す注釈がある。
- Pekko v2.0.0 が呼んでいる JDK の公開 API の名前は、原典の `file:line` が示されていれば指摘しない。
- 依存を足す差分と、既存の依存の版を上げる差分では、`Cargo.lock` と `package-lock.json` で新しく入る版（間接依存を含む）のうち、GPL・LGPL・AGPL でしか使えないもの（`OR` で許容されるライセンスを選べない式）を指摘する。
- `MIT OR Apache-2.0 OR LGPL-2.1-or-later` のように許容ライセンスを選べる式と、改変しない MPL-2.0 の依存は指摘しない。`patches/`（patch-package）や Cargo の `[patch]` で手を入れる MPL-2.0 の依存は指摘する。
