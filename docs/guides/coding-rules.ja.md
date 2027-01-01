# Rust コーディング規約

[English](coding-rules.md) | 日本語

Rust のコードやテストを計画、移植、作成、実装、修正、またはレビューする場合は、次の Pekko 移植コーディングルールに従ってください。

前半は、`tools/syn-check` と CI のゲートで機械判定されるルールです。ゲートで落とされてから直すのではなく、書く時点で守ってください。ルールの正はチェッカーの定義と `tools/syn-check/README.md`、ゲートの一覧は [AGENTS.ja.md](../../AGENTS.ja.md)で、ここに書くのは事前提示用の要約です。食い違いがあればチェッカー側に合わせてこちらを直します。「暫定」と書いた箇所は、チェッカー側で人間の判断を待っている点です（`tools/syn-check/README.md` の「要判断」）。決まれば変わりえます。後半は、レビューと試験で確かめる決まりです。

## ファイルと型の配置

- **`type-per-file`**：1ファイルに置く `pub` の struct / enum / trait は1つだけ。type alias、union、`pub(crate)` などの限定公開は数えない。cfg で切り替える同名の型は1つと数える。テスト側のファイル（`tests/` 配下、`*_test.rs`）は対象外
- **`mod-file`**：`mod.rs` は作らない。モジュールは `foo.rs` と `foo/` ディレクトリの階層で表す
- **`module-wiring`**：再エクスポート（可視性を付けた `use`）は、末端モジュール（子モジュールを持たないモジュール）の直属の親だけが、`pub use child::Type;` の形で行う。`self` / `super` / `crate` を経由した再エクスポート、`as` での付け替え、子モジュールを介さない再エクスポートは書かない。直属の子でないもの（ほかのクレート、`core`、`std`、孫モジュール）からの再エクスポートも書かない。末端モジュールは可視性なしの `mod foo;` で宣言する。`#[path]` と `include!` でモジュールを結線しない。例外は `#[cfg(test)] #[path = "<module>_test.rs"] mod tests;` だけ。名前やパスや crate を名指しした例外は無い（`prelude` という名前のモジュールも対象。#1045）。親子関係の無い再エクスポートは、便利さを理由にしても書かない。crate の中のコードと試験は、型を定義の元の crate のパス（`fraktor_actor_kernel::kernel::…`、`fraktor_actor_port::…` など）で名指しする。再エクスポートが要りそうなときは、書かずに報告して止まる
- **`module-examples`**：`crates/<crate>/examples/` に example を置かない（暫定。実行可能なサンプルはトップレベルの `examples/` クレートに置く）

## 記述の配置

- **`use-placement`**：`use` と、本体を持たない `mod` 宣言は、ファイルまたはモジュールの冒頭にまとめる。関数やブロックの中に `use` を書かない。テスト、ベンチ、example のファイルは対象外である（`tests/`、`benches/`、`examples/` の下と、`tests.rs`、`*_test.rs`、`*_tests.rs`。ただし `tests/ui/` の下は対象）。それ以外のファイルでは、`#[cfg(test)]` の付いた宣言やモジュールの中も対象になる
- **`tests-location`**：通常の `src/foo.rs` の単体テストは同階層の `src/foo_test.rs` に置き、本体ファイルには `#[cfg(test)] #[path = "<module>_test.rs"] mod tests;`（プラットフォームや feature で絞る場合は `#[cfg(all(test, <predicate>))] #[path = "<module>_test.rs"] mod tests;`）を書く。名前付きの `#[cfg(test)] mod <name>_test;` 宣言はクレートルート（`src/lib.rs`・`src/main.rs`）、`mod.rs`、または `src/foo/` ディレクトリ配置に限る（通常の `src/foo.rs` に `mod foo_test;` を書くと `src/foo/foo_test.rs` を探してしまうため）。これらの宣言も `mod` 宣言なので、ファイル末尾ではなく冒頭の `use` / `mod` のまとまりに置く（末尾に置くと `use-placement` に違反する）。本体ファイルに `mod tests { }`、`#[cfg(test)]` のアイテム、`#[test]` を書かない。テストファイルに `#![cfg(test)]` を書かない（移植テストは対象クレートの `tests/` に置く）
- **試験専用の処理の禁止**（オーナーの裁定、2026-12-04）：kernel、port、adaptor、testkit を含む製品のコードに、試験のときだけ有効になる処理や、試験のときだけ製品の処理を迂回する処理を置かない。`#[cfg(test)]` だけでなく、`all(test, …)`、`any(test, …)`、`not(test)` のように `test` の真偽で有無が変わる cfg と、本番ファイルの `#![cfg(…)]` も同じに扱う。本番ファイルでオーナー承認済みとして許すのは次の 3 形だけである。(1) 同階層の試験ファイルを指す `#[cfg(test)] #[path = "<module>_test.rs"] mod tests;` またはプラットフォーム・feature 条件付きの `#[cfg(all(test, <predicate>))] #[path = "<module>_test.rs"] mod tests;`、(2) クレートルート（`src/lib.rs`・`src/main.rs`）・`mod.rs`・`src/foo/` ディレクトリ配置での名前付き `#[cfg(test)] mod <name>_test;` 宣言、(3) `no_std` クレートのルート（`src/lib.rs` または `src/main.rs`）に置く、改名なし・他のコードなしの単一 `#[cfg(test)] extern crate std;`。試験の差し替えや観測の口は、試験ファイルの中か、本番の port 越しに作る。抑制コメントで通さない。今のチェッカーが文字列の完全一致しか見ないことを理由に、条件を別の書き方にしてすり抜けない（#958）

## 境界（Port & Adaptor）

- **crate の構成**（#931、設計は `docs/design/issue-931-crate-split.md`）：`fraktor-actor-port`（`no_std`）、`fraktor-actor-domain`（`no_std`、依存なし）、`fraktor-actor-kernel`（`no_std`、port と kernel-domain に依存）、`fraktor-actor-adaptor-std` と `fraktor-actor-adaptor-tokio`（どちらも port に依存）、合成の根になるバンドルの `fraktor-actor` で構成する
- **Port & Adaptor の原則**：kernel は adaptor を知らない（doc のリンクを含めて `crate::adaptor`、`fraktor_actor::adaptor` を名指ししない。`xtask src-hygiene`）。adaptor は port だけを知り、kernel を知らず、kernel を駆動しない。実行、待ち、終了の進行、完了と期限の判断は kernel が持ち、待つ手段と実時間の時計だけを port から借りる。入力の adaptor も、入力の port から入る
- **`port-adaptor-boundary`**：adaptor（`src/adaptor.rs` と `src/adaptor/**`、adaptor の crate）の公開 struct のフィールドに、kernel の具象 API（名前が `Api` で終わる型）を持たせない。kernel の型を、同名の struct の `inner` フィールドで包むこともしない。kernel 側か port の crate に port（trait）を定義し、adaptor はその trait に依存する（適用範囲は暫定）
- **`cfg-std-forbid`**：kernel の本体（`src/kernel.rs` と `src/kernel/**` の非テスト）に `#[cfg(feature = "std")]`、`use std::...`、`use alloc::sync::{Arc, Weak}` を書かない。`core` か `alloc` と `crate::kernel::sync::{Arc, Weak}` を使うか、std に依存するコードを adaptor に移す。kernel と port は `no_std` で、`thumbv7em-none-eabihf` で組める状態を保つ。試験は std に依存してよい

## 製品コードの衛生（`xtask src-hygiene`）

- ワークスペースクレートの `src/` の非テストのコードに、`let _ =`、レビューの経過の語句（`re-review`、`design of #`、`item <N>`、`再レビュー`、`項目<N>`）、素の `#[allow(dead_code)]` / `#[allow(unused_imports)]`、`#[cfg_attr(..., allow(dead_code|unused_imports))]` を書かない。一時的な未使用は `#[expect(..., reason = "...")]` にする
- 末尾の `.ok();` で `Result` を捨てない。試験でも同じ（`clippy::unused_result_ok`）。エラーを扱うか、必ず成功する呼び出しなら `expect(...)` を使う。わざと無視するときは `drop(result)` と書く。`Copy` の `Result` では `dropping_copy_types` がこれを拒むので、`match result { Ok(_) | Err(_) => {} }` と書く
- レビューの経過は、コードのコメントではなく、設計文書か PR に書く

## 命名と文書

- **`ambiguous-suffix`**：Manager / Util / Facade / Service / Runtime / Engine で終わる名前を付けない。型、関数、変数、引数、フィールド、モジュール、ファイル名のすべてが対象。テスト側のファイルは対象外
- **`rustdoc`**：doc コメント（`///` と `//!`）は英語で書く。コードフェンスに `ignore` を付けない

## 設計原則（レビューで判定）

- **`rich-domain-model`**：ドメイン型（struct / enum）は、Scala や Java のクラスと同じように、データと振る舞いを持つオブジェクトとして設計する。フィールドだけの入れ物にして、ロジックを外の関数やサービス側に置く貧血モデルにしない。関数とデータをバラバラにしないこと。Rust にはメソッド（`impl`）があるので、振る舞いは型の `impl` に持たせるのが原則で、ドメイン型を受け取って中身を操作する自由関数の集まりにしない。検証可能な形で言うと次の 2 点。(1) 生成時の検証を型の `impl` に持つ：不変条件のある型は `new` / `parse` / `from_*` が検証して作り、呼び出し側で場当たりに検証しない。(2) その型のデータだけを読んで判断・変換するロジックは、外の自由関数ではなくその型の `impl` に置く。公開フィールドの単なるデータ袋と、型の振る舞いの外への漏れは、レビューの差し戻し理由になる。純粋なデータ運搬が役割の型（設定の読み込み結果、FFI 境界の形など）は理由があれば例外にできるが、kernel のドメイン型は原則どおりとする
- **`domain-primitive`**：ドメインの概念を表す値は、基本型（文字列や数値）のまま受け渡しせず、生成の時点で不変条件を確認する専用の型（ドメインプリミティブ）にする。これは必須の決まりである。例外は狭く、特別な扱いが必要なく、範囲・長さ・書式の確認も不要で、ほかの属性とも関係しない、本当に単純な属性だけである。通常の性能は、基本型のままにする理由にはならない。理由は 3 つある。ドメインモデルはドメインの知識に依存し、基本型はコンピュータの知識であるため、ドメインの概念を基本型で表すことは依存先の取り違えであること。不変条件と知識を伴う計算を一か所へ集められること。同じ基本型では意味の違う値を区別できず起きる取り違えを防げること。生の基本型のままドメインの値を受け渡している箇所は、レビューで指摘する

## 命名（レビューで判定）

- **`product-surface-naming`**：製品表面（型、モジュール、ファイル、公開 API、設定キー）には移植元の名前を使わない。原典テストのデータ文字列、台帳のノード ID、原典の対応を示すドキュメントコメントは例外とする

## 試験・形式検証・ライセンス

- 試験の作り物の秘密（パスワード、トークン、鍵、資格情報つきの URL、Basic 認証、base64 の値）を、文字のまま置かない。試験の実行時に部品をつないで作り、値も高いエントロピーにしない
- 試験を別のファイルや crate へ動かすときは、ソースの `#[test]` の一覧と、実際に選ばれて流れた試験の一覧の両方で、前と後で 1 つも減っていないことを確かめる（`scripts/compare_test_runs.py`、`docs/design/ci-branch-run.md`）。cfg で黙って消えた試験は、ソースの一覧では見つからない
- 状態、順序、再試行、ロック、再入、並行に関わる修正や移植は、直す前に Quint（`crates/*/specs/*.qnt`）で仕様と不変条件を書く。既存の `.qnt` があれば、今回の失敗の経路に届くことを確かめて足す。`.qnt` と Rust の MBT の再生は 1 対 1 にする
- Quint が通ったことだけを合格の根拠にしない。各不変条件が壊した版で反例を出すこと、各 action が 1 回以上起きること、状態と action と本番の関数の対応表、検査の大きさ（上限と除外）を示す
- MBT・Quint の登録は 1 件 1 ファイルで足す（`ledger/mbt-targets/<対象 ID>.json`・`mbt-replays/<再生 ID>.json`・`quint-verify/<.qnt の名前>.json`）。まとめたファイル（`ledger/mbt-targets.json`・`mbt-replays.json`・`quint-verify.json`）は #1417 で消した。戻すと fast gates の `python3 scripts/mbt_registry.py check` が落ちる。形は `docs/design/issue-1341-registry-split.md`
- 負の対照（修正前の振る舞いを表す変異）は、変異ごとに、最初に食い違う action と、その差を名指して照合する。「どこかで失敗した」だけでは退けたとみなさない（#980 の形）。修正前の実装で再生が落ちることも確かめる
- 新しい `crates/**/*.rs` には、`Apache-2.0` の SPDX ヘッダーを付ける（`python3 tools/license-headers/license_headers.py --apply --kind pekko --source <原典のパス> <path>`。自作のファイルは、`docs/design/original-apache.tsv` に行を足して `--kind original-apache <path>`）。`MIT` を含む式は書かない。Pekko から来たか迷うファイルは Pekko 由来の側に倒し、本文に原典のパスを書く。根拠の無いファイルに Lightbend の表示を新しく付けると、`check_changed_origins.py` が落とす（`unproven-notice`、#4168）。確かめは `python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv`
- **クリーンルームと GPL / OpenJDK 禁止**：GPL・LGPL・AGPL のコード（OpenJDK の GPLv2 + Classpath Exception を含む）を写さず、Java から行の並び・変数名・分岐の形を保ったまま Rust に移さない。実装する担当は JDK や GPL 系の実装のソースを読まない。根拠は Pekko v2.0.0 の公開の振る舞いと Spec、Rust の標準ライブラリと依存 crate の公開 API の文書、および `docs/guides/porting-and-design.ja.md` 9 節の例外が対象の crate に許す資料に限る。Pekko v2.0.0 に無い JDK のクラス名・メソッド名・内部のフィールド名、`@author`・Oracle や Sun Microsystems の著作権の行・GPL や Classpath Exception の文言、JDK のソースのファイルを指す出典の注釈は、レビューで「出どころを調べる候補」として指摘する。GPL 系でしか使えない依存（`OR` で許容ライセンスを選べない式）は足さない（`docs/guides/porting-and-design.md` 9 節、`deny.toml` の許可ライセンス：`Apache-2.0`、`MIT`、`BSD-2-Clause`、`BSD-3-Clause`、`Unicode-3.0`、`MPL-2.0`）
- 生成物の一覧を PR で作り直さない（#1416）。`docs/design/issue-206-file-origin.tsv` に行を足さない（`check_changed_origins.py` が落とす）。`docs/baseline/v2.0.0-spec-port-gaps.md` は定時の作り直しの PR だけが変える（`ledger/tools/spec_port_gaps_guard.py` が落とす）。未記載の一覧は `report_ledger_1to1.py list-undocumented` で見るだけで、ファイルに置かない。形は `docs/design/issue-1416-origin-check.md`
- ファイルを消すコマンドは、`set -euo pipefail` の下で、`T=$(mktemp -d)` で作った場所の中の絶対パスだけに使う（`rm -rf "${T:?}/..."`）。重い検査を並べるときは、同時に 4 本までにする

## 抑制コメント

チェッカーに抑制の手段は無い（#1044）。`syn-check:` で始まるコメントは、規則も理由も問わず、ルール `suppression` の違反になり、何も抑制しない。ルールを守れない箇所があれば、コードを直すか、規則・場所・理由を添えて報告する。
