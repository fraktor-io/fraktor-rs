# tests-location（旧 tests-location-lint、`separate_tests`）

旧 lint には UI テストが同梱されていなかった。照合できる正解が無いので、旧 `lib.rs` を 1 行ずつ読んで、
違反の種類と例外をすべて合成フィクスチャ（`tests/ui/synthetic/tests-location/`）で覆った。
フィクスチャと期待値は旧 `lib.rs` の読解に基づくもので、旧 lint を実際に走らせた結果ではない。
各テストのコメントに、覆っている旧関数と分岐を書いた。

旧 lint は HIR を使わず、ファイルのテキストを読み直して文字列で探していた。このポートも、syn の構文木を使わずに
同じテキスト走査で書いた（`find_*` 関数は旧実装と同じ処理）。

## 旧 lint から写したもの

- ファイルの振り分け（`is_tests_path`）。ファイル名が `tests.rs`、`*_test.rs`、`*_tests.rs` のどれか、
  またはパスのどこかに `tests` という名前の要素があればテストファイル。それ以外は本番ファイル
- 本番ファイルの検査（`analyze_source_file`）は 3 種類
  - `find_inline_test_modules`: `mod tests` の後に空白（改行を含む）を挟んで `{` があれば違反。
    可視性と属性は見ないので、`pub mod tests {` も入れ子の `mod tests {` も違反。報告位置は `mod`
  - `find_cfg_test_items`: 旧実装は文字列 `#[cfg(test)]` との完全一致を探していた。#958 で、
    試験のビルドかどうかで有無が変わる cfg すべてに広げた（次節「#958 で変えたもの」）。
    一致したら、次の例外に当てはまらない限り違反。報告位置は `#`
    - `is_sibling_test_module_hook`: 直後の属性が、空白を除いて `path="` で始まり `_test.rs"` で終わる。
      その後ろに、可視性を挟んでもよい `mod tests;` が続く
    - `is_tests_module_declaration`: 直後が、可視性を挟んでもよい `mod tests` で、その次の文字が `;`、`{`、
      空白のどれか。`#[path]` なしの `#[cfg(test)] mod tests;` もここで通る。`mod tests {` を通すのは、
      `find_inline_test_modules` との二重報告を避けるため
    - 可視性の剥がし方（`strip_visibility_prefix`）は `pub` と空白、または `pub(` から最初の `)` まで
  - `find_direct_test_attributes`: すべての `#[...]` について、属性名（`(` か空白の前まで）が `test` か、
    `::test` で終われば違反。報告位置は `#`。一致しなかった属性の本体は読み飛ばす。閉じ括弧が見つからなければ、
    そこで走査を打ち切る
- テストファイルの検査（`analyze_tests_file`）は `find_inner_cfg_test_attributes` だけ。`#![...]` の本体が、
  空白を除いて `cfg(test)` と一致すれば違反。テストファイルのインライン `mod tests {}`、`#[cfg(test)]`、
  `#[test]` は検査しない
- 属性の閉じ括弧の探し方（`find_attribute_end`）。`[` と `]` の深さだけを数え、文字列やコメントは区別しない
- 報告位置は、旧 lint が span を作っていた範囲の先頭。列は行頭からの文字数で数える（rustc と同じ）
- パスの述語は検査時に与えられた相対パス（`file.path()`）に対して評価する

## #958 で変えたもの

オーナーの裁定（2026-12-04）: 製品のコードに、`#[cfg(test)]` で試験専用のコードや、試験のときだけ製品の処理を
迂回するコードを入れてはいけない。kernel に限らず、port、adaptor、testkit を含む製品のコード全体に当てる。

- **cfg の判定。** 属性の本体を syn で `cfg(..)` として読み、述語を `all`、`any`、`not` と設定の名前
  （`test`、`unix`、`feature = "std"` など）の式にする（`src/rules/tests_location/cfg_predicate.rs`）。
  ほかの名前の真偽をどう選んでも、`test` が真のときと偽のときで値が変わりうるなら違反にする。
  `all(test, ..)` は試験のときだけ、`not(test)` は試験でないときだけ、`any(test, feature = "x")` は試験と
  その feature のビルドでコードを置くので、どれも違反になる。`any(test, not(test))` のように値が変わらない式と、
  `feature = "test"` は違反にならない。`cfg( test )` や複数行の書き方も同じに扱う。真偽の定数（`cfg(true)`、`cfg(false)`）は定数として解く。引数を述語として読むのは `all`、`any`、`not` だけで、未知の関数形式（`version("1.42")` など）は 1 つの設定として扱う。述語として読めない cfg は、`test` を含むなら違反にし、
  試験のビルドでしか成り立たないとはみなさない（読めない形を見逃さない）
- **内部属性。** 本番ファイルの `#![cfg(..)]` も、同じ判定で違反にする。ファイルごと試験専用になるので、
  宣言の例外は当てない
- **別のファイルを指す宣言の例外。** cfg が試験のビルドでしか成り立たないとき（`all(test, ..)` など）に限り、
  次の宣言は試験のファイルを読むだけなので通す。`not(test)` や `any(test, ..)` の下の宣言は、試験でないビルドに
  試験のファイルを組み込むので違反にする。
  `is_sibling_test_module_hook`、`is_tests_module_declaration`（旧実装と同じ）と、`mod <名前>_test;`
  （可視性を挟んでよい。MBT の `mod <名前>_mbt_test;` もここで通る）。`mod helper;` のように名前が
  `_test` で終わらない宣言、本体のある `mod x_test {}`、`#[cfg(not(test))] mod ..;` は違反
- **crate の根の `extern crate std;`。** no_std の crate の試験をホストで組み立てる宣言だけを、構文木で確かめて通す。
  std をつなぐだけで実行の処理を持たず、製品の実行の経路を変えない（オーナーが認めたのは、試験をホストの上で
  組み立てることである）。条件は次のすべて
  - ファイルが、lib か bin のターゲットのソースである。`cargo metadata --format-version 1 --no-deps --offline` が返す
    `packages[].targets[].src_path` で決める（`src/cargo_targets.rs`）。Cargo の判定（明示した path、自動検出、
    `autolib`・`autobins`、同じ名前の明示した bin が自動検出の候補を隠すこと、`.` で始まるファイルを列挙しないこと）を
    syn-check で推し量らない。一覧は workspace ごとに 1 回だけ取り、ファイルの間で使い回す。一覧が取れないとき
    （`Cargo.toml` が無い、`cargo metadata` が失敗する）は、推測に戻らず、宣言の位置に理由つきの違反を出し、宣言も通さない。
    対照の crate の根は、試験のコメントに `cargo metadata` の一覧を残した
  - 根の直下の項目で、`extern crate std;` と書かれている（別名も可視性も無い）。関数やインラインのモジュールの
    中の宣言は、宣言そのものに cfg が付いていても通さない
  - 属性は、試験のビルドでしか成り立たない cfg の 1 つだけである。cfg の前や後の別の属性、doc コメントも許さない
- **抑制できない。** #958 でこのルールを抑制できなくし、#1044 で抑制の仕組みそのものを消した。`allow(tests-location)` と
  `allow-file(tests-location)` も、ほかの `syn-check:` のコメントと同じにルール `suppression` の違反になり、何も抑制しない。
  新しく足した抑制コメントを抜け道にしないため
- テキスト走査の癖は残した。属性の本体を読むのは `#[` と `#![` の位置ごとなので、コメントや文字列の中の
  `#[cfg(test)]` も、旧実装と同じに拾う
- `cfg_attr(test, ..)` と `cfg!(test)` は対象外にした。今の main に、試験で有無が変わる `cfg_attr` は
  lint の設定（`cfg_attr(not(test), allow(dead_code))` など）しか無い。扱いは別の issue で決める

## 写せなかったもの、変えたもの

- **ファイルを選ぶ条件が違う。** 旧 lint は `check_item` が最初に呼ばれた時点で、そのファイルを検査していた。
  したがって、rustc がコンパイルしたファイルのうち、cfg 展開後にアイテムが 1 つ以上残るものだけが対象だった。
  たとえば、テストのビルドでないときの `#![cfg(test)]` 付きテストファイルは中身ごと消えるので、旧 lint はこれを見ない。
  新チェッカーは、見つけた `.rs` ファイルをビルド構成に関係なくすべて検査する。判定の中身は変えていない
- 違反メッセージは日本語にした。旧 lint の英語の本文、help、日本語の note の内容を 1 文にまとめた
- 判定はテキストだけで行うので、syn がパースできないファイルも検査する（旧 lint もテキストで判定していた）

## 例外規定と抑制

- 例外は `is_sibling_test_module_hook` と `is_tests_module_declaration`（旧実装のまま）と、#958 で足した
  `mod <名前>_test;` の 3 つ。どれも別のファイルを指す宣言である
- 抑制の手段は無い（#1044）。`syn-check:` のコメントは、それ自体が違反になり、何も抑制しない。ルールは `#[allow]` 属性も読まない
- 旧 lint の `#[allow(separate_tests)]` は、`emit_span_lint` を `check_item` の中から呼んでいたので、
  lint レベルは報告位置ではなく、そのファイルで最初に訪問したアイテム（とその祖先）から決まっていたはずである。
  これはコードから読み取った推測で、旧 lint を走らせて確かめてはいない。新チェッカーは写さない

## 既知の限界

- テキスト走査の癖をそのまま持つ（次節）。マクロが生成するテストは見えない（旧 lint も見ていなかった）

## 要判断

- **旧実装の癖: テキスト走査のため、コメント、doc コメント、文字列リテラルの中も拾う。** 例として、
  doc コメントのコード例に書いた `#[test]`、`// mod tests { }`、`"#[cfg(test)]"` は違反になる。
  syn で書き直せば、構文上の属性と `mod` 宣言だけを見られるので、旧 lint の意図に合い、偽陽性も消える。
  ただし結果が変わるので、書き直さずに旧実装と同じ判定にした（合成テスト
  `text_scan_matches_inside_comments_and_strings` が今の挙動を固定している）
- **旧実装の癖: 例外の判定が字面に依存する。** 次の形は、意図としては hook と同じでも違反になる。
  `#[cfg(test)]` と `#[path]` の間に別の属性がある形、`mod tests ;`（空白入り）、`#[cfg(test)] #[allow(..)] mod tests {}`
  （cfg(test) と inline module の二重報告）。旧実装のまま写した。旧実装が素通りさせていた `#[cfg( test )]` と
  複合 cfg は、#958 で違反にした。複合 cfg の hook（`#[cfg(all(test, unix))] #[path = ".._test.rs"] mod tests;`）は
  今も通り、module-wiring の旧 UI `sibling_test_hook_compound_cfg_ok.rs` とも合う
- **旧実装の癖: `#[path]` なしの `#[cfg(test)] mod tests;` を通す。** sibling `*_test.rs` の規約からは外れる形
  （`tests.rs` か `tests/` を読む）だが、旧実装は `is_tests_module_declaration` で通していた。旧実装のまま写した
- **本番ファイルの `#![cfg(test)]`。** 旧実装はどの検出にもかけなかった。#958 で違反にした
- **ng で sibling `*_test.rs` の規約を使うかどうか。** fraktor-rs の移植テストは `crates/<crate>/tests/` に、
  ノード 1 件をファイル 1 件として置く。`is_tests_path` は `tests` ディレクトリを含むパスをテストファイルとみなすので、
  述語を変えなくてもそのまま当てはまる。合成テスト `ng_crate_layout_needs_no_other_predicate` で確かめたので、
  ルールは layout を見ていない。一方、`crates/<crate>/src/**` の中の単体テストを sibling `*_test.rs` に置くか、
  `tests/` に一本化してインラインのテストも sibling hook も禁じるかは決まっていない。決まった時点で、
  hook の例外（`is_sibling_test_module_hook`）を ng でも残すかを見直す
- **ng で `tests` ディレクトリの判定が広すぎないか。** `crates/<crate>/src/tests/` のような本番ソース内のディレクトリも
  テストファイル扱いになる（旧実装と同じ）
