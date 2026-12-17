use std::{ops::Range, path::Path, rc::Rc};

use syn::{AttrStyle, Item, ItemExternCrate, Visibility};

use crate::{
  ast, cargo_targets, check_context::CheckContext, position::Position, remediation::Remediation, rule::Rule,
  sink::Sink, source_file::SourceFile, workspace::Workspace,
};

mod cfg_predicate;

use cfg_predicate::CfgPredicate;

/// Requires tests to live in sibling `*_test.rs` files. Ported from the old
/// `tests-location-lint` (`separate_tests`).
///
/// The old lint scanned the source text, not the syntax tree, and so does
/// this port: a match inside a comment or a string literal counts too.
///
/// A production file holds no code that only the tests build, and no code
/// that the tests build without: any `cfg` whose predicate depends on `test`
/// is a violation, except on the declaration of a module whose file is a
/// test file. The rule cannot be suppressed (#958).
pub(crate) struct TestsLocation;

const INLINE_TEST_MODULE: &str = "`mod tests { ... }` は兄弟ファイル `<module>_test.rs` に置いてください。テストモジュールを `<module>_test.rs` へ丸ごと移し、親ファイルには `#[cfg(test)] #[path = \"<module>_test.rs\"] mod tests;` だけを残してください";
const CFG_TEST_ITEM: &str = "本番モジュールに、試験のビルドかどうかで有無が変わるコード（`#[cfg(test)]`、`all(test, ..)`、`any(test, ..)`、`not(test)` などの cfg）は置けません。試験専用のコードは `<module>_test.rs` へ移し、親ファイルに `#[cfg(test)] #[path = \"<module>_test.rs\"] mod tests;` を宣言してください。試験のときだけ製品の処理を差し替えるのではなく、試験も製品と同じ経路を通してください。構造体のメソッドなら、テストファイル側で `impl 型名 { ... }` を定義し `use super::*;` で型やフィールドに触ってください";
const DIRECT_TEST_ATTRIBUTE: &str = "テスト関数は専用の `<module>_test.rs` に移してください。依存するヘルパーも一緒に移し、親ファイルに `#[cfg(test)] #[path = \"<module>_test.rs\"] mod tests;` を宣言してください";
const CRATE_ROOTS_UNKNOWN: &str = "crate の根を `cargo metadata` で確かめられないので、試験用の `extern crate std;` を通せません。`Cargo.toml` を直してください。";
const INNER_CFG_TEST: &str = "テストファイル内で `#![cfg(test)]` は使えません。この属性を削除し、親ファイルに `#[cfg(test)] #[path = \"<module>_test.rs\"] mod tests;` を宣言してテストモジュールを有効化してください";

const INLINE_TEST_MODULE_HELP: &str = "Move the inline `mod tests { ... }` body into a sibling `<module>_test.rs` file and leave only `#[cfg(test)] #[path = \"<module>_test.rs\"] mod tests;` in the parent file.";
const CFG_TEST_ITEM_HELP: &str = "Move test-only items into `<module>_test.rs` (using `use super::*;` and `impl Type { ... }` in the test file when needed), keep production code free of `cfg(test)` branches, and declare `#[cfg(test)] #[path = \"<module>_test.rs\"] mod tests;` in the parent.";
const CFG_NON_TEST_BRANCH_HELP: &str = "Remove `not(test)` / `any(test, ...)` conditional compilation from production code so tests exercise the exact same production code path; move any test-only code into `<module>_test.rs` without suppression comments.";
const DIRECT_TEST_ATTRIBUTE_HELP: &str = "Move `#[test]` functions and their helpers into `<module>_test.rs` and declare `#[cfg(test)] #[path = \"<module>_test.rs\"] mod tests;` in the parent file.";
const CRATE_ROOTS_UNKNOWN_HELP: &str = "Fix the crate's `Cargo.toml` so `cargo metadata` can resolve the crate root before placing `#[cfg(test)] extern crate std;`.";
const INNER_CFG_TEST_HELP: &str = "Remove `#![cfg(test)]` from the test file and gate it from the parent file with `#[cfg(test)] #[path = \"<module>_test.rs\"] mod tests;`.";

impl Rule for TestsLocation {
  fn id(&self) -> &'static str {
    "tests-location"
  }

  fn help(&self) -> &'static str {
    "Move tests and test-only items into a sibling `<module>_test.rs` file, declare only `#[cfg(test)] #[path = \"<module>_test.rs\"] mod tests;` in the parent file, and keep production paths identical in tests without suppression comments."
  }

  fn check(&self, file: &SourceFile, cx: &CheckContext<'_>, sink: &mut Sink) {
    let source = file.text();
    if is_tests_path(file.path()) {
      report_all(sink, source, find_inner_cfg_test_attributes(source), INNER_CFG_TEST, INNER_CFG_TEST_HELP);
      return;
    }
    report_all(sink, source, find_inline_test_modules(source), INLINE_TEST_MODULE, INLINE_TEST_MODULE_HELP);
    let std_links = std_links_for_tests(file, cx.workspace, sink);
    for (range, requires_test) in find_cfg_test_items(source, &std_links) {
      let help = if requires_test { CFG_TEST_ITEM_HELP } else { CFG_NON_TEST_BRANCH_HELP };
      sink.report_with_help(position_of(source, range.start), CFG_TEST_ITEM, Remediation::from_non_empty(help));
    }
    report_all(sink, source, find_direct_test_attributes(source), DIRECT_TEST_ATTRIBUTE, DIRECT_TEST_ATTRIBUTE_HELP);
  }
}

fn report_all(sink: &mut Sink, source: &str, ranges: Vec<Range<usize>>, message: &str, help: &'static str) {
  for range in ranges {
    sink.report_with_help(position_of(source, range.start), message, Remediation::from_non_empty(help));
  }
}

/// The 1-based line and character column of the byte offset `offset`.
fn position_of(source: &str, offset: usize) -> Position {
  let before = &source[..offset];
  let line_start = before.rfind('\n').map_or(0, |newline| newline + 1);
  Position::new(before.matches('\n').count() + 1, before[line_start..].chars().count() + 1)
}

fn is_tests_path(path: &Path) -> bool {
  if let Some(file_name) = path.file_name().and_then(|name| name.to_str())
    && (file_name == "tests.rs" || file_name.ends_with("_test.rs") || file_name.ends_with("_tests.rs"))
  {
    return true;
  }
  path.components().any(|component| component.as_os_str() == "tests")
}

fn find_inline_test_modules(src: &str) -> Vec<Range<usize>> {
  const PATTERN: &str = "mod tests";
  let mut matches = Vec::new();
  let mut cursor = 0;

  while let Some(offset) = src[cursor..].find(PATTERN) {
    let absolute = cursor + offset;
    let after = &src[absolute + PATTERN.len()..];
    let skipped = leading_whitespace_len(after);
    if after[skipped..].starts_with('{') {
      matches.push(absolute..absolute + PATTERN.len() + skipped + 1);
    }
    cursor = absolute + PATTERN.len();
  }

  matches
}

/// Every `cfg` attribute whose predicate depends on `test`, except, under a
/// predicate that holds only in tests, on the declaration of a module whose
/// file is a test file, and at `std_links` (see `std_links_for_tests`). An
/// inner `#![cfg(..)]` in a production file is never such a declaration.
fn find_cfg_test_items(src: &str, std_links: &[Position]) -> Vec<(Range<usize>, bool)> {
  let mut matches = Vec::new();
  let mut cursor = 0;

  while let Some(offset) = src[cursor..].find('#') {
    let absolute = cursor + offset;
    let rest = &src[absolute + 1..];
    let inner = rest.starts_with('!');
    let open = if inner { 2 } else { 1 };
    cursor = absolute + 1;
    if !rest[open - 1..].starts_with('[') {
      continue;
    }
    let body_start = absolute + 1 + open;
    let Some(closing) = find_attribute_end(&src[body_start..]) else {
      continue;
    };
    let attribute_end = body_start + closing + 1;
    let Some(cfg) = CfgPredicate::of_attribute_body(&src[body_start..attribute_end - 1]) else {
      continue;
    };
    if !cfg.depends_on_test() {
      continue;
    }
    // A declaration under `not(test)` or `any(test, ..)` would build the test
    // file into a build that does not run the tests.
    if std_links.contains(&position_of(src, absolute)) {
      continue;
    }
    let requires_test = cfg.requires_test();
    if !inner && requires_test && declares_test_file(&src[attribute_end..]) {
      continue;
    }
    matches.push((absolute..attribute_end, requires_test));
  }

  matches
}

/// Where the `cfg` of each `extern crate std;` that builds the tests of a
/// `no_std` crate on the host starts.
///
/// Only an item directly in the source file of a lib or bin target counts,
/// as `cargo metadata` lists the targets of the workspace. It is written
/// `extern crate std;` with no rename and no visibility, and its only
/// attribute is a `cfg` that holds only in tests. It links the standard
/// library and holds no code, so no product path changes. The same
/// declaration inside a function or a module, in another file of the same
/// name, or with another attribute or doc comment does not count.
///
/// When the target list cannot be read, nothing counts and each candidate
/// is reported with the reason, so the check fails instead of guessing.
fn std_links_for_tests(file: &SourceFile, workspace: &Workspace, sink: &mut Sink) -> Vec<Position> {
  let Some(syntax) = file.ast() else {
    return Vec::new();
  };
  let candidates: Vec<Position> = syntax
    .items
    .iter()
    .filter_map(|item| match item {
      | Item::ExternCrate(item) if links_std_for_tests(item) => Some(ast::start(&item.attrs[0])),
      | _ => None,
    })
    .collect();
  if candidates.is_empty() {
    return candidates;
  }
  let targets = match cargo_targets::crate_dir(file.path()) {
    | Some(crate_dir) => workspace.cargo_targets(&crate_dir),
    | None => Rc::new(Err("`Cargo.toml` が見つかりません".to_string())),
  };
  match &*targets {
    | Ok(targets) if targets.has_root(file.path()) => candidates,
    | Ok(_) => Vec::new(),
    | Err(error) => {
      for at in candidates {
        sink.report_with_help(
          at,
          format!("{CRATE_ROOTS_UNKNOWN}{error}"),
          Remediation::from_non_empty(CRATE_ROOTS_UNKNOWN_HELP),
        );
      }
      Vec::new()
    },
  }
}

fn links_std_for_tests(item: &ItemExternCrate) -> bool {
  let [attr] = item.attrs.as_slice() else {
    return false;
  };
  item.ident == "std"
    && item.rename.is_none()
    && matches!(item.vis, Visibility::Inherited)
    && matches!(attr.style, AttrStyle::Outer)
    && CfgPredicate::of_cfg(&attr.meta).is_some_and(|cfg| cfg.requires_test())
}

/// Whether the text after a `cfg` attribute declares a module whose file is
/// a test file: `#[path = "<module>_test.rs"] mod tests;`, `mod tests;`, or
/// `mod <name>_test;`. An inline `mod tests { ... }` also passes here,
/// because `find_inline_test_modules` already reports it.
fn declares_test_file(after_cfg: &str) -> bool {
  let after = &after_cfg[leading_whitespace_len(after_cfg)..];
  is_sibling_test_module_hook(after) || is_tests_module_declaration(after) || is_test_file_module_declaration(after)
}

/// `mod <name>_test;`, which reads the test file `<name>_test.rs`. A
/// model-based test is declared this way.
fn is_test_file_module_declaration(after_cfg: &str) -> bool {
  let Some(rest) = strip_visibility_prefix(after_cfg).strip_prefix("mod") else {
    return false;
  };
  let name_start = leading_whitespace_len(rest);
  if name_start == 0 {
    return false;
  }
  let Some((name, _)) = rest[name_start..].split_once(';') else {
    return false;
  };
  name.ends_with("_test") && name.chars().all(|c| c.is_alphanumeric() || c == '_')
}

fn is_tests_module_declaration(after_cfg_test: &str) -> bool {
  let after = strip_visibility_prefix(after_cfg_test);
  let Some(rest) = after.strip_prefix("mod tests") else {
    return false;
  };

  match rest.chars().next() {
    | Some(';') | Some('{') => true,
    | Some(c) => c.is_whitespace(),
    | None => false,
  }
}

fn strip_visibility_prefix(text: &str) -> &str {
  let text = text.trim_start();
  let Some(rest) = text.strip_prefix("pub") else {
    return text;
  };

  match rest.chars().next() {
    | Some(c) if c.is_whitespace() => rest.trim_start(),
    | Some('(') => {
      let Some(closing) = rest.find(')') else {
        return text;
      };
      rest[closing + 1..].trim_start()
    },
    | _ => text,
  }
}

fn is_sibling_test_module_hook(after_cfg_test: &str) -> bool {
  let after = after_cfg_test.trim_start();
  if !after.starts_with("#[") {
    return false;
  }

  let Some(closing) = find_attribute_end(&after[2..]) else {
    return false;
  };

  let attr_body = &after[2..2 + closing];
  let normalized: String = attr_body.chars().filter(|c| !c.is_whitespace()).collect();
  if !normalized.starts_with("path=\"") || !normalized.ends_with("_test.rs\"") {
    return false;
  }

  let attr_end = 2 + closing + 1;
  let after_path = after[attr_end..].trim_start();
  let after_module = strip_visibility_prefix(after_path);
  after_module.starts_with("mod tests;")
}

fn find_direct_test_attributes(src: &str) -> Vec<Range<usize>> {
  let mut matches = Vec::new();
  let mut cursor = 0;

  while let Some(start) = src[cursor..].find("#[") {
    let absolute = cursor + start;
    let remaining = &src[absolute + 2..];
    let Some(closing) = find_attribute_end(remaining) else {
      break;
    };
    let attr_body = &remaining[..closing];
    let attr_name = attr_body.trim().split(|c: char| c == '(' || c.is_whitespace()).next().unwrap_or("");

    if attr_name.ends_with("::test") || attr_name == "test" {
      matches.push(absolute..absolute + 2 + closing + 1);
    }

    cursor = absolute + 2 + closing + 1;
  }

  matches
}

/// The byte offset of the `]` that closes an attribute whose body starts at
/// the beginning of `segment`.
fn find_attribute_end(segment: &str) -> Option<usize> {
  let mut depth = 0usize;
  for (idx, ch) in segment.char_indices() {
    match ch {
      | '[' => depth += 1,
      | ']' => {
        if depth == 0 {
          return Some(idx);
        }
        depth -= 1;
      },
      | _ => {},
    }
  }
  None
}

fn find_inner_cfg_test_attributes(src: &str) -> Vec<Range<usize>> {
  let mut matches = Vec::new();
  let mut cursor = 0;

  while let Some(start) = src[cursor..].find("#![") {
    let absolute = cursor + start;
    let remaining = &src[absolute + 3..];
    let Some(closing) = find_attribute_end(remaining) else {
      break;
    };
    let attr_body = &remaining[..closing];
    let normalized: String = attr_body.chars().filter(|c| !c.is_whitespace()).collect();
    if normalized == "cfg(test)" {
      matches.push(absolute..absolute + 3 + closing + 1);
    }
    cursor = absolute + 3 + closing + 1;
  }

  matches
}

fn leading_whitespace_len(text: &str) -> usize {
  text.chars().take_while(|c| c.is_whitespace()).map(char::len_utf8).sum()
}
