//! Path predicates shared by more than one rule.

use std::path::Path;

use crate::{cargo_targets, workspace::Workspace};

/// Whether the old `type-per-file` and `ambiguous-suffix` lints skipped the file.
///
/// They skipped build output and test code: anything under `target`, anything
/// under a `tests` directory, and `tests.rs`, `*_test.rs`, `*_tests.rs`. A
/// `tests` directory directly followed by `ui` does not count, so that the
/// lints still ran on their own UI fixtures.
pub(crate) fn is_test_or_build_output(path: &Path) -> bool {
  if path.extension().is_none_or(|extension| extension != "rs") {
    return true;
  }

  if path.components().any(|component| component.as_os_str() == "target") {
    return true;
  }

  is_under_tests_dir(path) || is_test_file_name(path)
}

/// Whether the file name marks a test file: `tests.rs`, `*_test.rs`, `*_tests.rs`.
pub(crate) fn is_test_file_name(path: &Path) -> bool {
  path
    .file_name()
    .and_then(|name| name.to_str())
    .is_some_and(|name| name == "tests.rs" || name.ends_with("_test.rs") || name.ends_with("_tests.rs"))
}

/// Whether a `benches` or `examples` directory is on the path.
pub(crate) fn is_bench_or_example(path: &Path) -> bool {
  path.components().any(|component| {
    let name = component.as_os_str();
    name == "benches" || name == "examples"
  })
}

/// Whether a `tests` directory is on the path.
///
/// A `tests` directory directly followed by `ui` does not count, so that the
/// rules still run on their own UI fixtures.
pub(crate) fn is_under_tests_dir(path: &Path) -> bool {
  let mut components = path.components().peekable();
  while let Some(component) = components.next() {
    if component.as_os_str() == "tests" && components.peek().is_none_or(|next| next.as_os_str() != "ui") {
      return true;
    }
  }
  false
}

/// Whether `path` is `<crate>/src/<module>.rs` or under `<crate>/src/<module>/`
/// for a crate under `crates/` (at any directory depth).
///
/// In fraktor-rs a crate keeps its platform-independent code in the `kernel`
/// module and its std implementation in the `adaptor` module.
pub(crate) fn is_ng_module_source(path: &Path, module: &str, workspace: &Workspace) -> bool {
  if let Some(crate_dir) = cargo_targets::crate_dir(path)
    && let Ok(targets) = workspace.cargo_targets(&crate_dir).as_ref()
    && let Some(pkg) = targets.package_for_path(path)
  {
    let canon = workspace.canonical_key(path);
    if let Ok(rel) = canon.strip_prefix(&pkg.dir) {
      if targets.is_product_crate_dir(&pkg.dir) {
        return is_src_module_rel(rel, module);
      }
      let standalone_fixture = pkg.dir == targets.workspace_root && !targets.workspace_root.join("crates").is_dir();
      if !standalone_fixture && !rel.components().any(|c| c.as_os_str() == "crates") {
        return false;
      }
    }
  }

  let components: Vec<&str> = path.components().filter_map(|component| component.as_os_str().to_str()).collect();
  let Some(crates_idx) = components.iter().rposition(|&c| c == "crates") else {
    return false;
  };
  let after_crates = &components[crates_idx + 1..];
  let Some(src_offset) = after_crates.iter().position(|&c| c == "src") else {
    return false;
  };
  if src_offset == 0 {
    return false;
  }
  let after_src = &after_crates[src_offset + 1..];
  let file = format!("{module}.rs");
  match after_src {
    | [single] => *single == file,
    | [first, ..] => *first == module,
    | [] => false,
  }
}

fn is_src_module_rel(rel: &Path, module: &str) -> bool {
  let components: Vec<&str> = rel.components().filter_map(|c| c.as_os_str().to_str()).collect();
  let file = format!("{module}.rs");
  match components.as_slice() {
    | ["src", single] => *single == file,
    | ["src", first, ..] => *first == module,
    | _ => false,
  }
}

/// Whether the file is production code of a crate: below a `crates` and a `src` directory, no test file, and no
/// build output.
pub(crate) fn is_production_crate_source(path: &Path) -> bool {
  is_crate_source(path) && !is_test_or_build_output(path) && !has_tests_dir(path)
}

/// Whether the path has a `src` directory somewhere below a `crates` directory.
fn is_crate_source(path: &Path) -> bool {
  let mut components = path.components().map(|component| component.as_os_str());
  components.any(|name| name == "crates") && components.any(|name| name == "src")
}

/// Whether the directory `inner` directly below `outer` is on the path.
pub(crate) fn has_dirs(path: &Path, [outer, inner]: [&str; 2]) -> bool {
  let names = path.components().map(|component| component.as_os_str());
  names.clone().zip(names.skip(1)).any(|(first, second)| first == outer && second == inner)
}

/// Whether a `tests` directory is on the path. Unlike `is_under_tests_dir`, `tests/ui` counts:
/// its fixtures are not production debt.
fn has_tests_dir(path: &Path) -> bool {
  path.components().any(|component| component.as_os_str() == "tests")
}
