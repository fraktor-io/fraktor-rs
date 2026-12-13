//! Synthetic cases for `tests-location`.
//!
//! The old `tests-location-lint` shipped no UI tests. These fixtures are
//! written from a line-by-line reading of its `lib.rs`; each test names the
//! old function and branch it covers.

use std::{path::Path, process::Command};

use serde_json::Value;

const FIXTURES: &str = "tests/ui/synthetic/tests-location";

const INLINE_MODULE: &str = "inline-module";
const CFG_TEST_ITEM: &str = "cfg-test-item";
const TEST_ATTRIBUTE: &str = "test-attribute";
const INNER_CFG_TEST: &str = "inner-cfg-test";
const SUPPRESSION: &str = "suppression";
const CRATE_ROOTS_UNKNOWN: &str = "crate-roots-unknown";

type Finding = (usize, usize, &'static str);

/// The line, column, and kind of each violation in `fixture`.
///
/// The fixtures live under this crate's `tests` directory, and `is_tests_path`
/// treats any path with a `tests` component as a test file. So the checker is
/// started inside the fixture directory and given a path relative to it.
/// Both layouts must agree, since the rule does not look at the layout.
fn findings(fixture: &str) -> Vec<Finding> {
  let ng = run(fixture, "ng");
  assert_eq!(ng, run(fixture, "legacy"), "{fixture}: layouts disagree");
  ng
}

fn run(fixture: &str, layout: &str) -> Vec<Finding> {
  let report = check(fixture, layout);
  assert_eq!(report["parse_failures"], Value::Array(Vec::new()));
  report["violations"]
    .as_array()
    .expect("violations")
    .iter()
    .map(|violation| {
      let message = violation["message"].as_str().expect("message");
      let kind = match violation["rule"].as_str() {
        | Some("tests-location") => kind(message),
        | Some("suppression") => SUPPRESSION,
        | rule => panic!("unexpected rule {rule:?}: {message}"),
      };
      (as_usize(&violation["line"]), as_usize(&violation["column"]), kind)
    })
    .collect()
}

fn check(fixture: &str, layout: &str) -> Value {
  let output = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join(FIXTURES))
    .args(["--layout", layout, "--rules", "tests-location", "--format"])
    .args(["json", fixture])
    .output()
    .expect("start syn-check");
  assert!(matches!(output.status.code(), Some(0 | 1)), "{fixture}: {}", String::from_utf8_lossy(&output.stderr));
  serde_json::from_slice(&output.stdout).expect("JSON report")
}

fn as_usize(value: &Value) -> usize {
  usize::try_from(value.as_u64().expect("number")).expect("fits in usize")
}

fn kind(message: &str) -> &'static str {
  [
    ("`mod tests { ... }`", INLINE_MODULE),
    ("本番モジュールに", CFG_TEST_ITEM),
    ("テスト関数は", TEST_ATTRIBUTE),
    ("テストファイル内で", INNER_CFG_TEST),
    ("crate の根を", CRATE_ROOTS_UNKNOWN),
  ]
  .into_iter()
  .find(|(prefix, _)| message.starts_with(prefix))
  .map(|(_, kind)| kind)
  .unwrap_or_else(|| panic!("unknown message: {message}"))
}

// find_inline_test_modules: `mod tests` の後の空白（改行を含む）を飛ばして `{` があれば一致。
// 可視性と cfg 属性は見ないので、範囲の先頭は `mod` になる。`mod tests;` と、
// `tests` の後に識別子が続く `mod tests_util` と `mod testsuite` は一致しない。
#[test]
fn find_inline_test_modules_reports_mod_tests_with_a_body() {
  assert_eq!(
    findings("src/inline_module.rs"),
    vec![(3, 1, INLINE_MODULE), (7, 12, INLINE_MODULE), (13, 5, INLINE_MODULE),]
  );
}

// find_cfg_test_items の push 分岐: hook でも tests モジュールの宣言でもない `#[cfg(test)]` は、
// 付いている先（use、関数、フィールド、メソッド、別名のモジュール）を問わず違反。
// 最後の `#[cfg(test)] #[allow] mod tests {}` は、宣言の判定が直後の `#[allow]` で外れるので、
// cfg(test) と inline module の二重報告になる（旧実装のまま）。
#[test]
fn find_cfg_test_items_reports_every_other_cfg_test() {
  assert_eq!(
    findings("src/cfg_test_items.rs"),
    vec![
      (3, 1, CFG_TEST_ITEM),
      (6, 1, CFG_TEST_ITEM),
      (10, 5, CFG_TEST_ITEM),
      (15, 5, CFG_TEST_ITEM),
      (19, 1, CFG_TEST_ITEM),
      (22, 1, CFG_TEST_ITEM),
      (24, 1, INLINE_MODULE),
    ]
  );
}

// is_sibling_test_module_hook が真になる形（空白の有無、`pub`、`pub(crate)`、`pub(in ...)`、
// パスにディレクトリを含む `*_test.rs`）と、is_tests_module_declaration が真になる形
// （`#[path]` なしの `mod tests;`、`pub(super)`、`#[path]` が `#[cfg(test)]` より前）は違反にならない。
// 末尾の `#[cfg(test)] mod tests {}` は宣言の判定で cfg(test) 側が飛ばされ、inline module だけが残る。
#[test]
fn sibling_hooks_and_tests_module_declarations_are_exempt() {
  assert_eq!(findings("src/hook.rs"), vec![(28, 1, INLINE_MODULE)]);
}

// is_sibling_test_module_hook が偽になる形: パスが `_tests.rs` で終わる、モジュール名が tests でない、
// `mod tests ;`（`mod tests;` の前方一致に失敗）、`#[path]` が cfg(test) の直後でない、
// `mod tests_util;`。どれも is_tests_module_declaration も偽なので cfg(test) として報告される。
#[test]
fn hooks_that_do_not_match_exactly_are_cfg_test_items() {
  assert_eq!(
    findings("src/hook_mismatch.rs"),
    vec![
      (2, 1, CFG_TEST_ITEM),
      (6, 1, CFG_TEST_ITEM),
      (10, 1, CFG_TEST_ITEM),
      (14, 1, CFG_TEST_ITEM),
      (19, 1, CFG_TEST_ITEM),
    ]
  );
}

// 試験のビルドかどうかで有無が変わる cfg は、複合の形でも別の書き方でも違反（#958）。
// `all(test, ..)` の順序違い、`any(test, ..)`、`not(test)`、`not(not(test))`、`cfg( test )`、
// 複数行の `all(..)`、`any(not(test), not(unix))` が当たる。test で有無が変わらない
// `all(unix, not(..))`、`any(test, not(test))`、`feature = "test"` と、`cfg_attr(test, ..)` は違反にならない。
// 真偽の定数は定数として解くので、`all(test, true)` と `any(test, false)` は違反、`any(test, true)` は違反にならない。
// 述語として読めない cfg は、test を含めば違反（`all(test, a::b)`）、含まなければ違反にならない。
// 未知の関数形式（`version("1.42")`）は 1 つの設定なので、常に成り立つ `any(test, not(test), version(..))` は
// 違反にならず、`all(test, version(..))` は違反になる。
#[test]
fn compound_cfg_that_depends_on_test_is_a_cfg_test_item() {
  assert_eq!(
    findings("src/composite_cfg.rs"),
    vec![
      (2, 1, CFG_TEST_ITEM),
      (5, 1, CFG_TEST_ITEM),
      (8, 1, CFG_TEST_ITEM),
      (11, 1, CFG_TEST_ITEM),
      (14, 1, CFG_TEST_ITEM),
      (17, 1, CFG_TEST_ITEM),
      (20, 1, CFG_TEST_ITEM),
      (26, 1, CFG_TEST_ITEM),
      (43, 1, CFG_TEST_ITEM),
      (49, 1, CFG_TEST_ITEM),
      (53, 1, CFG_TEST_ITEM),
      (63, 1, CFG_TEST_ITEM),
    ]
  );
}

// #958 の executor_value.rs の 3 か所の形: 製品の実行コードの中の `#[cfg(all(test, feature = "std"))]` が、
// 式の文（`if`）と呼び出しの文に付く。どれも違反になり、末尾の hook は通る。
#[test]
fn product_code_that_calls_a_test_recorder_is_a_cfg_test_item() {
  assert_eq!(
    findings("src/executor_record.rs"),
    vec![(6, 9, CFG_TEST_ITEM), (16, 17, CFG_TEST_ITEM), (22, 9, CFG_TEST_ITEM)]
  );
}

// 別のファイルを指す試験モジュールの宣言は、cfg が複合でも通る。MBT の `mod <name>_mbt_test;`、
// `mod <name>_test;`（可視性つきも）、複合 cfg の hook、`#[path]` なしの `mod tests;`。
#[test]
fn declarations_of_test_files_are_exempt_under_any_cfg() {
  assert_eq!(findings("src/test_file_declarations.rs"), Vec::<Finding>::new());
}

// 試験のファイルを指さない宣言は違反: 名前が `_test` で終わらない `mod helper;`、
// 本体のある `mod recorder_test {}`、試験のビルドでだけ外す `#[cfg(not(test))] mod ..;`、
// 試験のビルドでだけ足す `#[cfg(any(test, ..))] mod ..;`。試験のファイルを指していても、
// 試験でないビルドに組み込む cfg（`not(test)`、`any(test, ..)`）の宣言は違反。
#[test]
fn declarations_of_other_modules_are_cfg_test_items() {
  assert_eq!(
    findings("src/test_file_declaration_mismatch.rs"),
    vec![
      (2, 1, CFG_TEST_ITEM),
      (5, 1, CFG_TEST_ITEM),
      (8, 1, CFG_TEST_ITEM),
      (11, 1, CFG_TEST_ITEM),
      (15, 1, CFG_TEST_ITEM),
      (18, 1, CFG_TEST_ITEM),
      (21, 1, CFG_TEST_ITEM),
    ]
  );
}

// crate の根の直下の `extern crate std;` は、試験のビルドでしか成り立たない cfg だけが付いていれば、no_std の
// crate の試験をホストで組み立てる宣言として通る（6 行と 9 行）。std をつなぐだけで、製品の実行の経路を変えないため。
// 根は、Cargo が lib と bin のターゲットにするパスで決める（Cargo.toml の path と、自動検出）。
// 次は違反: `not(test)` と `any(test, ..)`、別名（`as host`）、ほかの crate、cfg の後や前に別の属性
// （doc コメントを含む）が付く形、`use` の項目、実行の処理を持つ `mod` と関数の中の同じ宣言、宣言そのものに
// cfg が付いて関数やインラインのモジュールの中にある形。
//
// 対照の crate の根は、`cargo metadata --offline --no-deps` のターゲットの一覧で確かめた（2026-12-04）。
// - crates/root（自動検出が有効）：lib `src/lib.rs`、bin `src/explicit.rs`（path で明示）、
//   bin `src/bin/tool.rs`、bin `src/bin/other/main.rs`
// - crates/noauto（`autolib = false`、`autobins = false`）：bin `src/entry.rs` だけ
// - crates/samename（`[[bin]] name = "tool"`、`path = "src/explicit.rs"`）：bin `src/explicit.rs` だけ。
//   同じ名前の `src/bin/tool.rs` と、隠しファイルの `src/bin/.helper.rs` は列挙されない
// - crates/broken（`edition = "1999"`）：`cargo metadata` が失敗する
#[test]
fn extern_crate_std_for_tests_is_allowed_only_directly_in_a_crate_root() {
  assert_eq!(
    findings("crates/root/src/lib.rs"),
    vec![
      (13, 1, CFG_TEST_ITEM),
      (16, 1, CFG_TEST_ITEM),
      (19, 1, CFG_TEST_ITEM),
      (22, 1, CFG_TEST_ITEM),
      (25, 1, CFG_TEST_ITEM),
      (29, 1, CFG_TEST_ITEM),
      (32, 1, CFG_TEST_ITEM),
      (39, 1, CFG_TEST_ITEM),
      (46, 5, CFG_TEST_ITEM),
      (51, 5, CFG_TEST_ITEM),
      (57, 1, CFG_TEST_ITEM),
      (61, 1, CFG_TEST_ITEM),
    ]
  );
}

// 根でないファイル: 根でないモジュール、根と同じ名前のサブディレクトリの `lib.rs` と `main.rs`。
#[test]
fn extern_crate_std_for_tests_outside_a_crate_root_is_a_cfg_test_item() {
  for fixture in ["crates/root/src/kernel.rs", "crates/root/src/sub/lib.rs", "crates/root/src/sub/main.rs"] {
    assert_eq!(findings(fixture), vec![(2, 1, CFG_TEST_ITEM)], "{fixture}");
  }
}

// `[[bin]]` の path で明示した根。
#[test]
fn extern_crate_std_for_tests_in_a_bin_root_named_by_the_manifest_is_allowed() {
  assert_eq!(findings("crates/root/src/explicit.rs"), Vec::<Finding>::new());
}

// Cargo が自動検出する bin の根（`src/bin/<名前>.rs` と `src/bin/<名前>/main.rs`）。
#[test]
fn extern_crate_std_for_tests_in_an_auto_discovered_bin_root_is_allowed() {
  for fixture in ["crates/root/src/bin/tool.rs", "crates/root/src/bin/other/main.rs"] {
    assert_eq!(findings(fixture), Vec::<Finding>::new(), "{fixture}");
  }
}

// 自動検出を無効にした crate では、`src/lib.rs`、`src/main.rs`、`src/bin/` の下は普通のモジュールで、
// 同じ宣言は違反になる。根は `[[bin]]` が指す `src/entry.rs` だけ。
#[test]
fn without_auto_discovery_lib_and_main_are_ordinary_modules() {
  for fixture in ["crates/noauto/src/lib.rs", "crates/noauto/src/main.rs", "crates/noauto/src/bin/tool.rs"] {
    assert_eq!(findings(fixture), vec![(2, 1, CFG_TEST_ITEM)], "{fixture}");
  }
}

#[test]
fn without_auto_discovery_the_explicit_bin_is_the_root() {
  assert_eq!(findings("crates/noauto/src/entry.rs"), Vec::<Finding>::new());
}

// 明示した bin と同じ名前の自動検出の候補は、Cargo のターゲットにならない。明示した根では通る。
#[test]
fn an_explicit_bin_shadows_the_bin_of_the_same_name() {
  assert_eq!(findings("crates/samename/src/explicit.rs"), Vec::<Finding>::new());
}

#[test]
fn a_bin_candidate_of_the_same_name_as_an_explicit_bin_is_not_a_root() {
  assert_eq!(findings("crates/samename/src/bin/tool.rs"), vec![(2, 1, CFG_TEST_ITEM)]);
}

// Cargo は名前が `.` で始まるファイルを bin として列挙しない。
#[test]
fn a_hidden_file_under_src_bin_is_not_a_root() {
  assert_eq!(findings("crates/samename/src/bin/.helper.rs"), vec![(2, 1, CFG_TEST_ITEM)]);
}

// ターゲットの一覧が取れないときは、推測に戻らず、取れなかったことを違反として報告する。宣言も通さない。
#[test]
fn a_target_list_that_cannot_be_read_is_reported() {
  assert_eq!(findings("crates/broken/src/lib.rs"), vec![(2, 1, CRATE_ROOTS_UNKNOWN), (2, 1, CFG_TEST_ITEM)]);
}

// 本番ファイルの内部属性 `#![cfg(..)]` も、test で有無が変わるなら違反。ファイルごと試験専用になるので、
// 宣言の例外は当てない。
#[test]
fn inner_cfg_in_a_production_file_is_a_cfg_test_item() {
  assert_eq!(findings("src/inner_cfg.rs"), vec![(2, 1, CFG_TEST_ITEM)]);
}

// find_direct_test_attributes: 属性名（`(` か空白の前まで）が `test` か `::test` で終われば一致。
// `test_case`、`rstest`、`should_panic`、`testing`、`my::test_util` は一致しない。
#[test]
fn find_direct_test_attributes_reports_test_and_path_test() {
  assert_eq!(
    findings("src/direct_attribute.rs"),
    vec![
      (3, 1, TEST_ATTRIBUTE),
      (6, 1, TEST_ATTRIBUTE),
      (9, 1, TEST_ATTRIBUTE),
      (12, 1, TEST_ATTRIBUTE),
      (15, 1, TEST_ATTRIBUTE),
    ]
  );
}

// 旧実装の癖: テキスト走査なので doc コメント、通常コメント、文字列の中も拾う。
// 文字列の中の `#[cfg(test)] mod tests {` は、宣言の判定で cfg(test) 側が飛ばされる。
// find_direct_test_attributes は一致しなかった属性の本体を飛ばすので、
// `#[doc = "#[test]"]` の中の `#[test]` は拾わない。
#[test]
fn text_scan_matches_inside_comments_and_strings() {
  assert_eq!(
    findings("src/text_scan.rs"),
    vec![(4, 5, TEST_ATTRIBUTE), (8, 4, INLINE_MODULE), (9, 4, CFG_TEST_ITEM), (10, 37, INLINE_MODULE),]
  );
}

// find_direct_test_attributes の break 分岐: find_attribute_end が閉じ括弧を見つけられないと、
// その後ろの属性は見ない。
#[test]
fn unclosed_attribute_stops_the_test_attribute_scan() {
  assert_eq!(findings("src/unbalanced.rs"), Vec::<Finding>::new());
}

// span_for_range の先頭: 列は行頭からの文字数で数える（マルチバイト文字を 1 と数える）。
#[test]
fn report_position_is_the_start_of_the_matched_range() {
  assert_eq!(findings("src/column.rs"), vec![(2, 15, TEST_ATTRIBUTE)]);
}

// is_tests_path が偽になる名前: `test.rs`、`tests_util.rs`、`tests` と一致しないディレクトリ。
#[test]
fn near_miss_test_paths_are_production_files() {
  for fixture in ["src/test.rs", "src/tests_util.rs", "src/my_tests/helper.rs"] {
    assert_eq!(findings(fixture), vec![(2, 1, TEST_ATTRIBUTE)], "{fixture}");
  }
}

// is_tests_path が真になる 4 通り（`tests.rs`、`*_test.rs`、`*_tests.rs`、`tests` ディレクトリ）では、
// analyze_tests_file の find_inner_cfg_test_attributes だけが働く。
#[test]
fn every_test_path_form_reports_inner_cfg_test() {
  for fixture in ["src/tests.rs", "src/hook_tests.rs", "src/tests/helper.rs", "tests/integration.rs"] {
    assert_eq!(findings(fixture), vec![(1, 1, INNER_CFG_TEST)], "{fixture}");
  }
}

// analyze_tests_file: 空白を除いて `cfg(test)` に一致する内部属性だけが違反。
// `all(test, ..)`、`not(test)`、`allow` は違反にならない。インラインの `mod tests {}`、
// `#[cfg(test)]` のアイテム、`#[test]` はテストファイルでは検査しない。
#[test]
fn find_inner_cfg_test_attributes_in_a_test_file() {
  assert_eq!(findings("src/hook_test.rs"), vec![(2, 1, INNER_CFG_TEST), (3, 1, INNER_CFG_TEST)]);
  assert_eq!(findings("src/clean_test.rs"), Vec::<Finding>::new());
}

// fraktor-rs の配置: `crates/<crate>/tests/<node>.rs` は `tests` ディレクトリなのでテストファイル、
// `crates/<crate>/src/**` は本番ファイル。述語を変えずにそのまま当てはまる。
#[test]
fn ng_crate_layout_needs_no_other_predicate() {
  assert_eq!(findings("crates/node/tests/actor_cell.rs"), vec![(2, 1, INNER_CFG_TEST)]);
  assert_eq!(findings("crates/node/src/actor_cell.rs"), vec![(8, 1, INLINE_MODULE), (9, 5, TEST_ATTRIBUTE)]);
}

// ホストで流す試験のハーネス（`crates/<crate>/tests/`）は試験のファイルなので、
// 複合の cfg も `not(test)` も違反にならない。
#[test]
fn host_test_harness_is_a_test_file() {
  assert_eq!(findings("crates/node/tests/host_harness.rs"), Vec::<Finding>::new());
}

// kernel の試験用の実行ホスト: `kernel.rs` の `#[cfg(test)] mod tests;` は宣言なので通り、
// `kernel/tests.rs` と `kernel/tests/std_execution_host.rs` は試験のファイルなので cfg の形を問わない。
#[test]
fn kernel_test_host_is_declared_as_a_test_module() {
  for fixture in [
    "crates/node/src/kernel.rs",
    "crates/node/src/kernel/tests.rs",
    "crates/node/src/kernel/tests/std_execution_host.rs",
  ] {
    assert_eq!(findings(fixture), Vec::<Finding>::new(), "{fixture}");
  }
}

// tests-location は抑制できない（#958）。抑制コメントは違反になり、何も抑制しない（#1044）。
// 次の要素の中の報告も消えない。
#[test]
fn allow_comment_does_not_suppress() {
  assert_eq!(
    findings("src/suppressed.rs"),
    vec![
      (1, 1, SUPPRESSION),
      (2, 1, CFG_TEST_ITEM),
      (4, 1, INLINE_MODULE),
      (5, 5, CFG_TEST_ITEM),
      (8, 5, TEST_ATTRIBUTE),
      (12, 1, TEST_ATTRIBUTE),
    ]
  );
  let report = check("src/suppressed.rs", "ng");
  assert!(report["suppressions"].is_null());
}

#[test]
fn allow_file_comment_does_not_suppress() {
  assert_eq!(
    findings("src/suppressed_file.rs"),
    vec![(1, 1, SUPPRESSION), (2, 1, INLINE_MODULE), (3, 5, TEST_ATTRIBUTE)]
  );
}

// 新しく足した抑制コメントは抜け道にならない。複合 cfg の呼び出しの前の `allow(tests-location)` も、
// ほかのルールと並べた `allow(tests-location, module-wiring)` も違反になり、何も抑制しない。
#[test]
fn new_allow_comment_is_not_a_way_around() {
  assert_eq!(
    findings("src/suppressed_compound.rs"),
    vec![(3, 5, SUPPRESSION), (4, 5, CFG_TEST_ITEM), (8, 1, SUPPRESSION), (9, 1, CFG_TEST_ITEM)]
  );
}

// ルールは `#[allow]` 属性を読まない。旧 lint 名を書いても抑制にならない。
#[test]
fn allow_attribute_does_not_suppress() {
  assert_eq!(findings("src/allow_attribute.rs"), vec![(2, 1, TEST_ATTRIBUTE)]);
}
