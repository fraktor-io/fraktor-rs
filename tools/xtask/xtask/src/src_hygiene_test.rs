// SPDX-License-Identifier: Apache-2.0
#[cfg(unix)]
use std::os::unix::fs::symlink;
use std::{fs, path::Path};

use tempfile::tempdir;

use super::*;

fn rules_by_line(text: &str) -> Vec<(usize, &'static str)> {
  check_source("demo.rs", text, false).into_iter().map(|v| (v.line, v.rule)).collect()
}

#[test]
fn flags_english_and_japanese_review_words() {
  let text = [
    "// Clean technical comment.",
    "/// Added after the design re-review.",
    "// Mirrors the spec (design of #234, section 3.2).",
    "// Matches item 441 of the audit.",
    "//! Re-Review in mixed case.",
    "// subitem 12 and items 3 are other words.",
    "// 再レビューで追加した注記",
    "// syn-check: allow(ambiguous-suffix) -- 項目919",
    "// 項目 472 の確認メモ",
  ]
  .join("\n");
  assert_eq!(rules_by_line(&text), vec![
    (2, REVIEW_COMMENT_RULE),
    (3, REVIEW_COMMENT_RULE),
    (4, REVIEW_COMMENT_RULE),
    (5, REVIEW_COMMENT_RULE),
    (7, REVIEW_COMMENT_RULE),
    (8, REVIEW_COMMENT_RULE),
    (9, REVIEW_COMMENT_RULE),
  ]);
}

#[test]
fn flags_anonymous_bindings_and_allows_named_forms() {
  let text = [
    "fn f(_unused: &str) {",
    "  let _guard = lock.lock();",
    "  let _ignored = compute();",
    "  match fallible() { Ok(()) | Err(_) => {} }",
    "  drop(value);",
    "  let _ = discard();",
    "  let _: usize = typed_discard();",
    "  let _=tight();",
    "}",
  ]
  .join("\n");
  assert_eq!(rules_by_line(&text), vec![(6, LET_UNDERSCORE_RULE), (7, LET_UNDERSCORE_RULE), (8, LET_UNDERSCORE_RULE),]);
  assert_eq!(rules_by_line("/// let _ = x;"), vec![(1, LET_UNDERSCORE_RULE)]);

  let formatted = format_violation(&check_source("demo.rs", "  let _ = discard();\n", false)[0]);
  assert!(formatted.contains("use `drop(..)`, or `match .. { Ok(_) | Err(_) => {} }`"), "{formatted}");
  assert!(formatted.contains("A trailing `.ok();` fails `clippy::unused_result_ok`"), "{formatted}");
}

#[test]
fn flags_plain_allow_and_all_cfg_attr_allows() {
  let text = [
    r#"#[expect(dead_code, reason = "kept for diagnostics")]"#,
    r#"#[expect(unused_imports, reason = "wired later")]"#,
    "#[allow(clippy::too_many_arguments)]",
    "#[allow(dead_code)]",
    "#[allow(unused_imports)]",
    "#[allow(clippy::foo, dead_code)]",
  ]
  .join("\n");
  assert_eq!(rules_by_line(&text), vec![
    (4, ALLOW_DEAD_OR_UNUSED_RULE),
    (5, ALLOW_DEAD_OR_UNUSED_RULE),
    (6, ALLOW_DEAD_OR_UNUSED_RULE),
  ]);

  let multiline_cfg = [
    "#[cfg_attr(",
    "  not(test),",
    "  allow(",
    "    dead_code",
    "  )",
    ")]",
    "fn c() {}",
    "#[cfg_attr(not(test), allow(dead_code))] #[cfg_attr(not(test), allow(unused_imports))]",
    "fn d() {}",
  ]
  .join("\n");
  assert_eq!(rules_by_line(&multiline_cfg), vec![
    (1, CFG_ATTR_ALLOW_RULE),
    (8, CFG_ATTR_ALLOW_RULE),
    (8, CFG_ATTR_ALLOW_RULE),
  ]);
}

#[test]
fn flags_multiline_reason_strings_comments_and_non_ascii_escapes() {
  let multiline =
    ["#[allow(", "  dead_code,", ")]", "fn a() {}", "#[allow(dead_code)] #[allow(unused_imports)]", "fn b() {}"]
      .join("\n");
  assert_eq!(rules_by_line(&multiline), vec![
    (1, ALLOW_DEAD_OR_UNUSED_RULE),
    (5, ALLOW_DEAD_OR_UNUSED_RULE),
    (5, ALLOW_DEAD_OR_UNUSED_RULE),
  ]);

  let reasons = [
    r#"#[allow(dead_code, reason = "called by Foo::bar() later")]"#,
    "fn a() {}",
    r##"#[allow(dead_code, reason = r#"calls Foo::bar() and [idx]"#)]"##,
    "fn b() {}",
    r#"#[cfg_attr(not(test), allow(dead_code, reason = "foo()"))]"#,
    "fn c() {}",
    r#"#[allow(clippy::too_many_arguments, reason = "mentions dead_code in string")]"#,
    "fn d() {}",
  ]
  .join("\n");
  assert_eq!(rules_by_line(&reasons), vec![
    (1, ALLOW_DEAD_OR_UNUSED_RULE),
    (3, ALLOW_DEAD_OR_UNUSED_RULE),
    (5, CFG_ATTR_ALLOW_RULE),
  ]);

  let comments = [
    "#[allow(",
    "    dead_code, // closes foo] and bar)",
    ")]",
    "fn a() {}",
    "#[allow(unused_imports /* ) ] */)]",
    "fn b() {}",
    "#[allow(clippy::foo /* dead_code */)]",
    "fn c() {}",
    "#[cfg_attr(not(test), allow(dead_code /* ] */))]",
    "fn d() {}",
  ]
  .join("\n");
  assert_eq!(rules_by_line(&comments), vec![
    (1, ALLOW_DEAD_OR_UNUSED_RULE),
    (5, ALLOW_DEAD_OR_UNUSED_RULE),
    (9, CFG_ATTR_ALLOW_RULE),
  ]);

  let strings = [
    r##"const PLAIN: &str = "#[allow(dead_code)]";"##,
    r###"const RAW: &str = r#"#[allow(unused_imports)]"#;"###,
    r##"const CFG: &str = "#[cfg_attr(not(test), allow(dead_code))]";"##,
    "const QUOTE: char = '\"';",
    "const BRACKET: char = '[';",
    "fn f<'a>(x: &'a str) -> &'a str { x }",
    "#[allow(dead_code)]",
    "fn real() {}",
    "// mentions #[allow(dead_code)] and an unbalanced \" quote",
    "/* it's #[allow(unused_imports)] */",
    "#[allow(unused_imports)]",
    "use real::Import;",
  ]
  .join("\n");
  assert_eq!(rules_by_line(&strings), vec![(7, ALLOW_DEAD_OR_UNUSED_RULE), (11, ALLOW_DEAD_OR_UNUSED_RULE)]);

  // Non-ASCII byte right after `'\` must not panic on UTF-8 boundary slicing.
  assert_eq!(rules_by_line("const X: &str = \"ok\";\nfn f() { let c = '\\é'; }\n"), vec![]);

  let formatted = format_violation(&check_source("demo.rs", "#[allow(dead_code)]\n", false)[0]);
  assert!(formatted.contains("hint:"));
  assert!(formatted.contains("#[expect(dead_code"));
}

#[test]
fn flags_kernel_naming_adaptor_including_grouped_imports_and_kernel_tests() {
  let text =
    "use crate::adaptor::UnwindCatcher;\n/// [`x`](crate::adaptor::Y)\nlet a = fraktor_actor::adaptor::Z;\nuse crate::adaptors;\n";
  let kernel: Vec<_> =
    check_source("crates/a/src/kernel/executor/x.rs", text, false).into_iter().map(|v| (v.line, v.rule)).collect();
  assert_eq!(kernel, vec![(1, KERNEL_ADAPTOR_RULE), (2, KERNEL_ADAPTOR_RULE), (3, KERNEL_ADAPTOR_RULE)]);
  assert_eq!(check_source("crates/a/src/kernel.rs", text, false).len(), 3);
  assert!(check_source("crates/a/src/adaptor/x.rs", text, false).is_empty());
  assert!(check_source("crates/a/src/lib.rs", text, false).is_empty());

  let test_text =
    "use crate::adaptor::ChannelBoundary;\nuse crate::{\n  adaptor::UnwindCatcher,\n};\nlet _ = 1;\n#[allow(dead_code)]\n";
  for path in ["crates/a/src/kernel/x_test.rs", "crates/a/src/kernel/tests.rs", "crates/a/src/kernel/tests/y.rs"] {
    let found: Vec<_> = check_source(path, test_text, true).into_iter().map(|v| (v.line, v.rule)).collect();
    assert_eq!(found, vec![(1, KERNEL_ADAPTOR_RULE), (3, KERNEL_ADAPTOR_RULE)], "{path}");
  }
  assert!(check_source("crates/a/src/adaptor/x_test.rs", test_text, true).is_empty());

  let one_line =
    "use crate::{adaptor::ChannelBoundary};\nuse fraktor_actor::{kernel::X, adaptor::Y};\nuse crate::adaptors;\n";
  let found: Vec<_> =
    check_source("crates/a/src/kernel/x_test.rs", one_line, true).into_iter().map(|v| (v.line, v.rule)).collect();
  assert_eq!(found, vec![(1, KERNEL_ADAPTOR_RULE), (2, KERNEL_ADAPTOR_RULE)]);
}

#[test]
fn classifies_test_files() {
  for path in ["tests.rs", "foo_test.rs", "foo_tests.rs", "tests/spec.rs", "x/tests/y.rs"] {
    assert!(is_test_file(Path::new(path)), "{path}");
  }
  for path in ["test_kit.rs", "tests_support.rs", "lib.rs"] {
    assert!(!is_test_file(Path::new(path)), "{path}");
  }
}

#[cfg(unix)]
#[test]
fn handles_file_directory_and_dangling_symlinks_under_src() {
  let tmp = tempdir().unwrap();
  let root = tmp.path();
  fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = [\"crates/demo\"]\nresolver = \"2\"\n").unwrap();
  let src = root.join("crates/demo/src");
  let external = root.join("shared");
  fs::create_dir_all(&src).unwrap();
  fs::create_dir_all(&external).unwrap();
  fs::write(
    root.join("crates/demo/Cargo.toml"),
    "[package]\nname = \"demo\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
  )
  .unwrap();
  fs::write(src.join("lib.rs"), "pub fn ok() {}\n").unwrap();
  fs::write(external.join("bad.rs"), "pub fn f() { let _ = 1; }\n").unwrap();
  // Directory symlink must not be traversed; file symlink must be checked.
  symlink(&external, src.join("linked_dir")).unwrap();
  symlink(&src, src.join("loop")).unwrap();
  symlink(external.join("bad.rs"), src.join("shared.rs")).unwrap();

  let canonical = fs::canonicalize(root).unwrap();
  let targets = discover_targets(&canonical).unwrap();
  let names: Vec<_> = targets.iter().map(|t| t.path.file_name().unwrap().to_str().unwrap()).collect();
  assert_eq!(names, vec!["lib.rs", "shared.rs"]);
  let shared = targets.iter().find(|t| t.path.ends_with("shared.rs")).unwrap();
  let violations =
    check_source("crates/demo/src/shared.rs", &fs::read_to_string(&shared.path).unwrap(), shared.test_file);
  assert_eq!(violations.len(), 1);
  assert_eq!(violations[0].rule, LET_UNDERSCORE_RULE);

  // Dangling symlink must fail rather than being silently skipped.
  symlink(external.join("missing.rs"), src.join("broken.rs")).unwrap();
  let err = discover_targets(&canonical).unwrap_err();
  assert!(err.contains("broken.rs"), "{err}");
}
