//! Cases for `cfg-std-forbid` that the old UI fixtures do not cover, and the
//! scope in the ng layout.

use std::{
  env, fs,
  path::{Path, PathBuf},
  process::Command,
  sync::atomic::{AtomicUsize, Ordering},
};

use serde_json::Value;
use syn_check::{layout::Layout, options::Options};

const ROOT: &str = "tests/ui/synthetic/cfg-std-forbid";

fn temp_case(name: &str, files: &[(&str, &str)]) -> PathBuf {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root =
    env::temp_dir().join(format!("cfg-std-{name}-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
  for (path, content) in files {
    let file = root.join(path);
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(file, content).unwrap();
  }
  root
}

fn run_case(root: &Path, target: &str) -> (Value, bool) {
  let output = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .current_dir(root)
    .args(["--format", "json", "--rules", "cfg-std-forbid", target])
    .output()
    .unwrap();
  let report: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|_| panic!("{output:?}"));
  (report, output.status.success())
}

fn reported(report: &Value) -> Vec<String> {
  let mut paths: Vec<String> = report["violations"]
    .as_array()
    .unwrap()
    .iter()
    .map(|finding| finding["path"].as_str().unwrap().replace('\\', "/"))
    .collect();
  paths.sort();
  paths
}

fn assert_case(root: &Path, target: &str, expected: &[&str], label: &str) {
  let (report, success) = run_case(root, target);
  fs::remove_dir_all(root).unwrap();
  assert_eq!(report["summary"]["parse_failures"], 0, "{label}: {report}");
  assert_eq!(success, expected.is_empty(), "{label}: {report}");
  assert_eq!(reported(&report), expected, "{label}");
}

fn violations(layout: Layout, fixture: &str) -> Vec<(usize, String)> {
  let options = Options { layout, rules: Some(vec!["cfg-std-forbid".to_string()]) };
  let report = syn_check::run(&[PathBuf::from(ROOT).join(fixture)], &options).expect("run the checker");
  assert!(report.parse_failures.is_empty(), "{:?}", report.parse_failures);
  report
    .violations
    .into_iter()
    .filter(|violation| violation.rule == "cfg-std-forbid")
    .map(|violation| (violation.position.line, violation.message))
    .collect()
}

fn lines(layout: Layout, fixture: &str) -> Vec<usize> {
  violations(layout, fixture).into_iter().map(|(line, _)| line).collect()
}

const LEGACY_CORE: &str = "legacy/modules/actor-core/src";

#[test]
fn legacy_branches_follow_the_old_lint() {
  // 3〜6: `std` を名前、先頭 `::`、別名、途中のセグメントに持つ use。
  // 8: any(test, ..) は cfg(test) の例外にならない。21: フィールドの属性。
  // 26: 関数本体の cfg 属性と use（同じ行）。
  // 36: cfg(test) の impl メソッドはアイテムではないので、本体の use は例外にならない。
  // `use` 以外の位置の `std::` パス（29、30 行）は旧 lint と同じく見ない。
  assert_eq!(lines(Layout::Legacy, &format!("{LEGACY_CORE}/branches.rs")), vec![3, 4, 5, 6, 8, 21, 26, 26, 36]);
}

#[test]
fn messages_name_what_was_found() {
  let found = violations(Layout::Legacy, &format!("{LEGACY_CORE}/branches.rs"));
  assert!(found[0].1.starts_with("`use std::...` の使用が検出されました"));
  assert!(found[4].1.starts_with("`#[cfg(feature = \"std\")]` の使用が検出されました"));
}

#[test]
fn legacy_scope_comes_from_the_crate_root_lint_level() {
  assert_eq!(lines(Layout::Legacy, &format!("{LEGACY_CORE}/clock/system.rs")), vec![1]);
  assert_eq!(lines(Layout::Legacy, "legacy/modules/actor-adaptor-std/src/runtime.rs"), Vec::<usize>::new());
}

#[test]
fn legacy_scope_comes_from_the_file_lint_level() {
  assert_eq!(lines(Layout::Legacy, "legacy/standalone/warn_level.rs"), vec![3]);
  assert_eq!(lines(Layout::Legacy, "legacy/standalone/forbid_level.rs"), vec![2]);
  // 外側属性の `#[deny]` はアイテムのレベルで、ファイルの適用範囲は決めない。
  assert_eq!(lines(Layout::Legacy, "legacy/standalone/outer_deny.rs"), Vec::<usize>::new());
}

#[test]
fn a_cfg_test_file_attribute_exempts_the_file() {
  assert_eq!(lines(Layout::Legacy, "legacy/standalone/cfg_test_file.rs"), Vec::<usize>::new());
}

#[test]
fn files_declared_under_cfg_test_are_exempt() {
  for fixture in ["tests.rs", "clock/tests.rs", "clock/tests/nested.rs"] {
    assert_eq!(lines(Layout::Legacy, &format!("{LEGACY_CORE}/{fixture}")), Vec::<usize>::new(), "{fixture}");
  }
}

#[test]
fn ng_kernel_sources_are_checked() {
  assert_eq!(lines(Layout::Ng, "crates/actor/src/kernel.rs"), vec![4]);
  let found = violations(Layout::Ng, "crates/actor/src/kernel/clock.rs");
  assert_eq!(found.len(), 1);
  assert_eq!(found[0].0, 4);
  assert!(found[0].1.contains("adaptor モジュール"), "{}", found[0].1);
}

#[test]
fn ng_kernel_tests_declared_under_cfg_test_are_exempt() {
  assert_eq!(lines(Layout::Ng, "crates/actor/src/kernel/clock/tests.rs"), Vec::<usize>::new());
}

#[test]
fn ng_a_comment_suppresses_nothing() {
  assert_eq!(lines(Layout::Ng, "crates/actor/src/kernel/suppressed.rs"), vec![4, 6, 9]);
}

#[test]
fn ng_code_outside_the_kernel_is_not_checked() {
  for fixture in ["crates/actor/src/lib.rs", "crates/actor/src/adaptor/std_clock.rs", "crates/actor/src/kernel_util.rs"]
  {
    assert_eq!(lines(Layout::Ng, fixture), Vec::<usize>::new(), "{fixture}");
  }
}

#[test]
fn ng_does_not_need_a_lint_level() {
  assert_eq!(lines(Layout::Ng, "legacy/standalone/warn_level.rs"), Vec::<usize>::new());
}

#[test]
fn ng_sibling_test_hook_files_are_exempt() {
  // `#[cfg(test)] #[path = "timer_test.rs"] mod tests;` で宣言されたテストファイルは対象外。
  assert_eq!(lines(Layout::Ng, "crates/actor/src/kernel/timer_test.rs"), Vec::<usize>::new());
  // cfg(test) の無い `#[path]` 宣言は例外にならない。
  assert_eq!(lines(Layout::Ng, "crates/actor/src/kernel/ungated_test.rs"), vec![1]);
}

// `#[cfg(test)] #[path = "timer_test.rs"] mod tests;` で読むテストファイルは、mod.rs
// と同じに、宣言した子の モジュールを同じディレクトリから読む。そこで宣言した MBT の
// `timer_mbt_test.rs` と補助の `timer_support.rs` も 試験のビルドでだけ組み込まれるので対象外（#
// 995、#985 の lock_release_test.rs の誤検出）。
#[test]
fn ng_modules_declared_by_a_sibling_test_hook_file_are_exempt() {
  for fixture in ["crates/actor/src/kernel/timer_mbt_test.rs", "crates/actor/src/kernel/timer_support.rs"] {
    assert_eq!(lines(Layout::Ng, fixture), Vec::<usize>::new(), "{fixture}");
  }
}

// cfg(test) の無い `#[path]` 宣言で読むファイルの子と、どこからも宣言されていない `*_test.rs`
// は例外にならない。 名前が `_test.rs` で終わるだけでは試験のファイルとみなさない。
#[test]
fn ng_modules_not_declared_under_cfg_test_are_checked() {
  assert_eq!(lines(Layout::Ng, "crates/actor/src/kernel/ungated_child_test.rs"), vec![1]);
  assert_eq!(lines(Layout::Ng, "crates/actor/src/kernel/orphan_test.rs"), vec![1]);
}

#[test]
fn ng_forbids_direct_alloc_sync_arc_in_kernel_except_sync_rs() {
  let found = violations(Layout::Ng, "crates/actor/src/kernel/bad_arc.rs");
  assert_eq!(found.iter().map(|(line, _)| *line).collect::<Vec<_>>(), vec![3, 4]);
  assert!(found[0].1.contains("crate::kernel::sync::{Arc, Weak}"), "{}", found[0].1);
  assert_eq!(lines(Layout::Ng, "crates/actor/src/kernel/sync.rs"), Vec::<usize>::new());
}

// 本番の `cfg_attr(true, path = "../type.rs")` と、試験専用ファイルの `mod r#type;` が同じ
// `kernel/type.rs` を読むとき、本番の宣言を取り落とさない（#1808）。
#[test]
fn ng_a_cfg_attr_path_overlapping_a_test_declaration_keeps_the_check() {
  let root = temp_case(
    "cfg-attr-overlap",
    &[
      ("crates/pkg/src/lib.rs", "pub mod kernel;\n"),
      ("crates/pkg/src/kernel.rs", "mod a;\nmod t;\n"),
      ("crates/pkg/src/kernel/a.rs", "mod p;\n"),
      ("crates/pkg/src/kernel/a/p.rs", "#[cfg_attr(true, path = \"../type.rs\")]\nmod foo;\n"),
      ("crates/pkg/src/kernel/t.rs", "#[cfg(test)]\n#[path = \"t_test.rs\"]\nmod tests;\n"),
      ("crates/pkg/src/kernel/t_test.rs", "mod r#type;\n"),
      ("crates/pkg/src/kernel/type.rs", "use std::time::Duration;\n"),
    ],
  );
  assert_case(&root, "crates/pkg", &["crates/pkg/src/kernel/type.rs"], "cfg-attr-overlap");
}

// `Cargo.toml` のルート指定と不正 TOML を Cargo と一致させ、読取不能時は免除しない（#1808）。
#[test]
fn ng_cargo_manifest_roots_and_invalid_manifest_keep_the_check() {
  let pkg = "[package]\nname = \"pkg\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[workspace]\n";
  let bin = "#[path = \"kernel/shared.rs\"]\nmod p;\nfn main() {}\n";
  let lib = "pub mod kernel;\n";
  let cases = [
    ("quoted-bin", format!("{pkg}[[bin]]\nname = \"t\"\n\"path\" = \"src/tool.rs\"\n"), Some(("crates/pkg/src/tool.rs", bin)), lib),
    ("hash-bin", format!("{pkg}[[bin]]\nname = \"t\"\npath = \"src/tool#1.rs\" # c\n"), Some(("crates/pkg/src/tool#1.rs", bin)), lib),
    ("inline-bin", format!("bin = [{{ name = \"t\", path = \"src/tool.rs\" }}]\n{pkg}"), Some(("crates/pkg/src/tool.rs", bin)), lib),
    ("dotted-lib", format!("lib.path = \"src/custom.rs\"\n{pkg}"), Some(("crates/pkg/src/custom.rs", "pub mod kernel;\n#[path = \"kernel/shared.rs\"]\nmod p;\n")), ""),
    ("custom-build", "[package]\nname = \"pkg\"\nversion = \"0.1.0\"\nedition = \"2021\"\nbuild = \"custom_build.rs\"\n\n[workspace]\n".to_string(), Some(("crates/pkg/custom_build.rs", "#[path = \"src/kernel/shared.rs\"]\nmod p;\nfn main() {}\n")), lib),
    ("invalid-toml", "not valid toml = = =\n".to_string(), None, lib),
  ];
  for (label, manifest, extra, lib_src) in cases {
    let mut files = vec![
      ("crates/pkg/Cargo.toml", manifest.as_str()),
      ("crates/pkg/src/kernel.rs", "mod t;\n"),
      ("crates/pkg/src/kernel/t.rs", "#[cfg(test)]\n#[path = \"t_test.rs\"]\nmod tests;\n"),
      ("crates/pkg/src/kernel/t_test.rs", "#[path = \"shared.rs\"]\nmod shared;\n"),
      ("crates/pkg/src/kernel/shared.rs", "use std::time::Duration;\n"),
    ];
    if !lib_src.is_empty() {
      files.push(("crates/pkg/src/lib.rs", lib_src));
    }
    files.extend(extra);
    assert_case(&temp_case(label, &files), "crates/pkg", &["crates/pkg/src/kernel/shared.rs"], label);
  }
}

// マクロ再定義・修飾・`#[macro_use]`・glob・`core` 別名・式/impl/trait マクロ・入れ子 `cfg_attr` は免除しない（#1808）。
#[test]
fn ng_macros_imports_and_nested_cfg_attr_keep_the_check() {
  let k = "pub mod kernel;\n";
  let dk = "mod defs;\npub mod kernel;\n";
  let ev = "#[macro_export]\nmacro_rules! vec { () => { #[path = \"secret.rs\"] mod s; }; }\n";
  let dv = "macro_rules! vec { () => { #[path = \"secret.rs\"] mod s; }; }\n";
  let av = format!("{dv}{k}");
  let cases: [(&str, &str, &str, &str); 14] = [
    ("redef-vec", k, "", "macro_rules! vec { () => { #[path = \"secret.rs\"] mod s; }; }\nvec!();\n"),
    ("redef-println", k, "", "macro_rules! println { () => { #[path = \"secret.rs\"] mod s; }; }\nprintln!();\n"),
    (
      "redef-wrap",
      k,
      "",
      "macro_rules! vec { () => { #[path = \"secret.rs\"] mod sp; }; }\nmacro_rules! wrap { () => { vec!(); }; }\nwrap!();\n#[cfg(test)]\n#[path = \"secret.rs\"]\nmod st;\n",
    ),
    (
      "qual-self",
      k,
      "",
      "macro_rules! vec { () => { #[path = \"secret.rs\"] mod s; }; }\nuse vec as mv;\nself::mv!();\n",
    ),
    ("qual-crate", dk, ev, "crate::vec!();\n"),
    ("ancestor-vec", &av, "", "vec!();\n"),
    ("nested-qual", dk, ev, "macro_rules! w { () => { crate::vec!(); }; }\nw!();\n"),
    ("macro-use", "#[macro_use]\nmod defs;\npub mod kernel;\n", dv, "vec!();\n"),
    ("glob-use", dk, ev, "use crate::*;\nvec!();\n"),
    ("core-alias", dk, ev, "use crate as core;\ncore::vec!();\n"),
    ("tail-expr", k, "", "macro_rules! d { () => { { #[path = \"secret.rs\"] mod s; } }; }\npub fn f() { d!() }\n"),
    (
      "impl-mac",
      k,
      "",
      "macro_rules! d { () => { pub fn f() { #[path = \"secret.rs\"] mod s; } }; }\nstruct S;\nimpl S { d!(); }\n",
    ),
    (
      "trait-mac",
      k,
      "",
      "macro_rules! d { () => { fn f() { #[path = \"secret.rs\"] mod s; } }; }\ntrait T { d!(); }\n",
    ),
    ("nested-cfg-attr", k, "", "#[cfg_attr(not(any()), cfg_attr(not(any()), custom_attr))]\npub fn f() {}\n"),
  ];
  for (label, lib_src, defs_src, body) in cases {
    let mut files = vec![
      ("crates/pkg/src/lib.rs", lib_src),
      ("crates/pkg/src/kernel.rs", "mod a;\nmod t;\n"),
      ("crates/pkg/src/kernel/a.rs", body),
      ("crates/pkg/src/kernel/t.rs", "#[cfg(test)]\n#[path = \"t_test.rs\"]\nmod tests;\n"),
      ("crates/pkg/src/kernel/t_test.rs", "#[path = \"secret.rs\"]\nmod secret;\n"),
      ("crates/pkg/src/kernel/secret.rs", "use std::time::Duration;\n"),
    ];
    if !defs_src.is_empty() {
      files.push(("crates/pkg/src/defs.rs", defs_src));
    }
    assert_case(&temp_case(label, &files), "crates/pkg", &["crates/pkg/src/kernel/secret.rs"], label);
  }
}

// 同じ親ファイルが本番で名前指定（`mod host;`）、試験で `#[path]` 指定（`#[cfg(test)] #[path =
// "kernel/host.rs"]`） の両方で読まれるとき、
// 宣言順によらず本番の子だけ検査し試験専用の子は免除する（#1808）。
#[test]
fn ng_same_parent_by_name_and_by_path_keeps_children_distinct_in_both_orders() {
  for (label, kernel_src) in [
    ("prod-then-test", "mod host;\n#[cfg(test)]\n#[path = \"kernel/host.rs\"]\nmod host_test;\n"),
    ("test-then-prod", "#[cfg(test)]\n#[path = \"kernel/host.rs\"]\nmod host_test;\nmod host;\n"),
  ] {
    let root = temp_case(
      label,
      &[
        ("crates/pkg/src/lib.rs", "pub mod kernel;\n"),
        ("crates/pkg/src/kernel.rs", kernel_src),
        ("crates/pkg/src/kernel/host.rs", "mod child;\n"),
        ("crates/pkg/src/kernel/host/child.rs", "use std::time::Duration;\n"),
        ("crates/pkg/src/kernel/child.rs", "use std::time::Duration;\n"),
      ],
    );
    assert_case(&root, "crates/pkg", &["crates/pkg/src/kernel/host/child.rs"], label);
  }
}

// 兄弟ファイルの `#[path = "b/leaf.rs"]` が本番で読むファイルは、`b.rs` 側やインライン
// `#[cfg(test)] mod b { mod leaf; }`
// に試験宣言があっても宣言順によらず検査し、両方試験専用なら免除する（#1851）。
#[test]
fn ng_sibling_file_path_declarations_and_inline_variants_follow_production_reachability() {
  let prod_a = "#[path = \"b/leaf.rs\"]\nmod leaf;\n";
  let test_a = "#[cfg(test)]\n#[path = \"b/leaf.rs\"]\nmod leaf;\n";
  let test_b = Some("#[cfg(test)]\nmod leaf;\n");
  for (label, kernel_src, a_src, b_src, expect_flagged) in [
    ("1851-sibling-prod-normal", "mod a;\nmod b;\n", prod_a, test_b, true),
    ("1851-sibling-prod-reverse", "mod b;\nmod a;\n", prod_a, test_b, true),
    ("1851-inline-prod-normal", "mod a;\n#[cfg(test)]\nmod b { mod leaf; }\n", prod_a, None, true),
    ("1851-inline-prod-reverse", "#[cfg(test)]\nmod b { mod leaf; }\nmod a;\n", prod_a, None, true),
    ("1851-sibling-test-normal", "mod a;\nmod b;\n", test_a, test_b, false),
    ("1851-sibling-test-reverse", "mod b;\nmod a;\n", test_a, test_b, false),
    ("1851-inline-test-normal", "mod a;\n#[cfg(test)]\nmod b { mod leaf; }\n", test_a, None, false),
    ("1851-inline-test-reverse", "#[cfg(test)]\nmod b { mod leaf; }\nmod a;\n", test_a, None, false),
  ] {
    let mut files = vec![
      ("crates/pkg/src/lib.rs", "pub mod kernel;\n"),
      ("crates/pkg/src/kernel.rs", kernel_src),
      ("crates/pkg/src/kernel/a.rs", a_src),
      ("crates/pkg/src/kernel/b/leaf.rs", "use std::time::Duration;\n"),
    ];
    if let Some(b_content) = b_src {
      files.push(("crates/pkg/src/kernel/b.rs", b_content));
    }
    let exp: &[&str] = if expect_flagged { &["crates/pkg/src/kernel/b/leaf.rs"] } else { &[] };
    assert_case(&temp_case(label, &files), "crates/pkg", exp, label);
  }
}

// 読取不能親・無関係 `broken.rs` 対照・symlink `..` 解決の回帰（#1808）。
#[cfg(unix)]
#[test]
fn ng_unreadable_parent_and_symlink_dotdot_keep_the_check() {
  use std::os::unix::fs::{PermissionsExt, symlink};
  let t = ("crates/pkg/src/kernel/t.rs", "#[cfg(test)]\n#[path = \"t_test.rs\"]\nmod tests;\n");
  let tt = ("crates/pkg/src/kernel/t_test.rs", "#[path = \"shared.rs\"]\nmod shared;\n");
  let sh = ("crates/pkg/src/kernel/shared.rs", "use std::time::Duration;\n");

  let root = temp_case(
    "unreadable-parent",
    &[
      ("crates/pkg/src/lib.rs", "pub mod kernel;\n"),
      ("crates/pkg/src/kernel.rs", "mod a;\nmod t;\n"),
      ("crates/pkg/src/kernel/a.rs", "#[path = \"shared.rs\"]\nmod shared;\n"),
      t,
      tt,
      sh,
    ],
  );
  let parent_file = root.join("crates/pkg/src/kernel/a.rs");
  fs::set_permissions(&parent_file, fs::Permissions::from_mode(0o000)).unwrap();
  let (report, success) = run_case(&root, "crates/pkg/src/kernel/shared.rs");
  fs::set_permissions(&parent_file, fs::Permissions::from_mode(0o644)).unwrap();
  fs::remove_dir_all(&root).unwrap();
  assert!(!success, "{report}");
  assert_eq!(reported(&report), vec!["crates/pkg/src/kernel/shared.rs"]);

  let root = temp_case(
    "unrelated-broken-control",
    &[
      ("crates/pkg/src/lib.rs", "pub mod kernel;\n"),
      ("crates/pkg/src/kernel.rs", "mod t;\n"),
      t,
      ("crates/pkg/src/kernel/t_test.rs", "#[path = \"helper.rs\"]\nmod helper;\n"),
      ("crates/pkg/src/kernel/helper.rs", "use std::time::Duration;\n"),
      ("crates/pkg/src/kernel/other/broken.rs", "mod ??? ;\n"),
    ],
  );
  assert_case(&root, "crates/pkg/src/kernel/helper.rs", &[], "unrelated-broken-control");

  let root = temp_case(
    "symlink-dotdot",
    &[
      ("crates/pkg/src/lib.rs", "pub mod kernel;\n#[path = \"link/../shared.rs\"]\nmod shared_prod;\n"),
      ("crates/pkg/src/kernel.rs", "mod t;\n"),
      t,
      tt,
      sh,
    ],
  );
  fs::create_dir_all(root.join("crates/pkg/src/kernel/sub")).unwrap();
  symlink("kernel/sub", root.join("crates/pkg/src/link")).unwrap();
  assert_case(&root, "crates/pkg", &["crates/pkg/src/kernel/shared.rs"], "symlink-dotdot");
}

#[test]
fn ng_nested_src_checks_outer_crate_root_declarations() {
  for (label, outer_lib, expect_flagged) in [
    (
      "nested-src-outer-prod",
      "#[path = \"kernel/src/lib.rs\"]\nmod inner;\n#[path = \"kernel/src/shared.rs\"]\nmod prod;\n",
      true,
    ),
    ("nested-src-no-outer-prod", "#[path = \"kernel/src/lib.rs\"]\nmod inner;\n", false),
  ] {
    let root = temp_case(
      label,
      &[
        ("crates/pkg/src/lib.rs", outer_lib),
        ("crates/pkg/src/kernel/src/lib.rs", "#[cfg(test)]\nmod shared;\n"),
        ("crates/pkg/src/kernel/src/shared.rs", "use std::time::Duration;\n"),
      ],
    );
    let exp: &[&str] = if expect_flagged { &["crates/pkg/src/kernel/src/shared.rs"] } else { &[] };
    assert_case(&root, "crates/pkg", exp, label);
  }
}

#[test]
fn ng_library_extension_keeps_test_exemption_while_unknown_item_macro_fails_closed() {
  for (label, body, expect_flagged) in [
    (
      "library-extension-unqualified",
      "use fraktor_actor_kernel::{kernel::sync::Arc, library_extension};\n\
       library_extension!(pub SYSTEM_MATERIALIZER => SystemMaterializerId);\n",
      false,
    ),
    ("unknown-item-macro", "unknown_item_macro!(pub SYSTEM_MATERIALIZER => SystemMaterializerId);\n", true),
    (
      "raw-ident-local-redefinition",
      "macro_rules! r#library_extension { () => { mod secret; }; }\n\
       library_extension!();\n",
      true,
    ),
  ] {
    let root = temp_case(
      label,
      &[
        ("crates/pkg/src/lib.rs", "pub mod kernel;\n"),
        ("crates/pkg/src/kernel.rs", "mod a;\nmod t;\n"),
        ("crates/pkg/src/kernel/a.rs", body),
        ("crates/pkg/src/kernel/t.rs", "#[cfg(test)]\n#[path = \"t_test.rs\"]\nmod tests;\n"),
        ("crates/pkg/src/kernel/t_test.rs", "use std::time::Duration;\n"),
      ],
    );
    let exp: &[&str] = if expect_flagged { &["crates/pkg/src/kernel/t_test.rs"] } else { &[] };
    assert_case(&root, "crates/pkg", exp, label);
  }
}
