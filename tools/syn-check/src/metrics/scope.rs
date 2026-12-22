// SPDX-License-Identifier: Apache-2.0

//! Path and attribute classification for crate names and `prod`/`test` scope.

use std::path::Path;

use syn::{Attribute, Meta};

use crate::{ast, cargo_targets, paths, pub_api};

/// Whether code belongs to production sources or test/example/benchmark sources.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Scope {
  Prod,
  Test,
}

impl Scope {
  /// Stable string label used in JSON and Prometheus output.
  pub const fn as_str(self) -> &'static str {
    match self {
      | Self::Prod => "prod",
      | Self::Test => "test",
    }
  }
}

/// Classifies a file path as `Scope::Test` or `Scope::Prod`.
///
/// Files named `tests.rs`, `*_test.rs`, `*_tests.rs`, or located under
/// `tests/`, `examples/`, or `benches/` are classified as `Scope::Test`.
pub fn file_scope(path: &Path, file_attrs: &[Attribute]) -> Scope {
  if is_test_path(path) || has_cfg_test(file_attrs) { Scope::Test } else { Scope::Prod }
}

/// Whether `path` itself belongs to test, example, or benchmark code.
pub fn is_test_path(path: &Path) -> bool {
  if paths::is_test_file_name(path) || paths::is_bench_or_example(path) {
    return true;
  }
  path.components().any(|component| component.as_os_str() == "tests")
}

/// Infers a stable crate name from `path`.
///
/// Prefers `[package].name` from the nearest enclosing `Cargo.toml` when on
/// disk, then falls back to path-component heuristics for in-memory snippets.
pub fn crate_name_for_path(path: &Path) -> String {
  if let Some(crate_dir) = cargo_targets::crate_dir(path)
    && !crate_dir.as_os_str().is_empty()
    && path.strip_prefix(&crate_dir).is_ok_and(|rel| !rel.components().any(|c| c.as_os_str() == "crates"))
    && let Some(name) = pub_api::read_package_name(&crate_dir)
  {
    return name;
  }
  let components: Vec<&str> = path.components().filter_map(|c| c.as_os_str().to_str()).collect();
  if let Some(name) = last_segment_after(&components, "crates") {
    return name.to_string();
  }
  if let Some(name) = last_segment_after(&components, "tools") {
    return name.to_string();
  }
  if components.contains(&"examples") {
    return "examples".to_string();
  }
  if components.contains(&"scripts") {
    return "scripts".to_string();
  }
  "root".to_string()
}

fn last_segment_after<'a>(components: &[&'a str], anchor: &str) -> Option<&'a str> {
  components.windows(2).rev().find(|window| window[0] == anchor).map(|window| window[1])
}

/// Whether `attrs` contains a `#[cfg(...)]` guard that requires `test`.
pub fn has_cfg_test(attrs: &[Attribute]) -> bool {
  attrs.iter().any(attr_is_cfg_test)
}

/// Whether `attrs` contains a `#[test]` or `#[*::test]` attribute.
pub fn has_test_attr(attrs: &[Attribute]) -> bool {
  attrs.iter().any(|attr| attr.path().segments.last().is_some_and(|seg| seg.ident == "test"))
}

fn attr_is_cfg_test(attr: &Attribute) -> bool {
  if !attr.path().is_ident("cfg") {
    return false;
  }
  let Meta::List(list) = &attr.meta else {
    return false;
  };
  ast::meta_arguments(list).iter().any(meta_requires_test)
}

fn meta_requires_test(meta: &Meta) -> bool {
  match meta {
    | Meta::Path(path) => path.is_ident("test"),
    | Meta::List(list) if list.path.is_ident("all") => ast::meta_arguments(list).iter().any(meta_requires_test),
    | Meta::List(list) if list.path.is_ident("any") => {
      let args = ast::meta_arguments(list);
      !args.is_empty() && args.iter().all(meta_requires_test)
    },
    | _ => false,
  }
}
