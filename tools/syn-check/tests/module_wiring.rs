//! Cases for `module-wiring` that the old UI fixtures do not cover. The old
//! fixtures are single files with inline modules; these split the module
//! tree across files.

use std::{
  env, fs,
  io::ErrorKind,
  path::{Path, PathBuf},
  process,
};

use syn_check::{layout::Layout, options::Options, report::Report};

const FIXTURES: &str = "tests/ui/synthetic/module-wiring";

fn run(root: &Path, layout: Layout) -> Report {
  let options = Options { layout, rules: Some(vec!["module-wiring".to_string()]) };
  let report = syn_check::run(&[root.to_path_buf()], &options).expect("run the checker");
  assert!(report.parse_failures.is_empty(), "{:?}", report.parse_failures);
  report
}

/// The violations as (path under `base`, line).
fn locations(report: &Report, base: &Path) -> Vec<(String, usize)> {
  report
    .violations
    .iter()
    .filter(|violation| violation.rule == "module-wiring")
    .map(|violation| {
      let path = violation.path.strip_prefix(base).unwrap_or(&violation.path);
      (path.to_string_lossy().replace('\\', "/"), violation.position.line)
    })
    .collect()
}

fn violations(fixture: &str) -> Vec<(String, usize)> {
  let base = Path::new(FIXTURES);
  locations(&run(&base.join(fixture), Layout::Ng), base)
}

fn expected(locations: &[(&str, usize)]) -> Vec<(String, usize)> {
  locations.iter().map(|(path, line)| (path.to_string(), *line)).collect()
}

#[test]
fn leafness_of_file_modules_comes_from_their_files() {
  assert_eq!(
    violations("file_tree"),
    expected(&[
      // `branch.rs` は非 mod-rs なので、`pub mod exposed;` は `branch/exposed.rs` を指す。
      ("file_tree/src/branch.rs", 2),
      ("file_tree/src/lib.rs", 4),
      ("file_tree/src/lib.rs", 6),
    ])
  );
}

#[test]
fn modules_declared_through_inline_modules_resolve_their_children() {
  assert_eq!(
    violations("inline_chain"),
    expected(&[("inline_chain/src/lib.rs", 6), ("inline_chain/src/outer/middle.rs", 1),])
  );
}

#[test]
fn undeclared_files_are_crate_roots() {
  assert_eq!(
    sorted(violations("crate_roots")),
    expected(&[
      // prelude という名前のクレートのルートも、ほかのルートと同じに判定する。
      ("crate_roots/src/bin/prelude.rs", 5),
      // prelude という名前の末端モジュールも、`mod` だけで宣言する。
      ("crate_roots/src/lib.rs", 1),
      // prelude という名前のモジュールの中でも、子でないものは再エクスポートできない。
      ("crate_roots/src/prelude.rs", 1),
      // クレートのルートの子は同じディレクトリに置かれる。
      ("crate_roots/tests/it.rs", 1),
    ])
  );
}

#[test]
fn test_only_child_modules_do_not_make_a_branch() {
  assert_eq!(violations("test_hook"), expected(&[("test_hook/src/lib.rs", 4)]));
}

#[test]
fn every_leaf_of_a_use_tree_is_checked() {
  assert_eq!(
    violations("use_forms.rs"),
    expected(&[
      ("use_forms.rs", 13),
      ("use_forms.rs", 15),
      ("use_forms.rs", 16),
      ("use_forms.rs", 17),
      ("use_forms.rs", 18),
      ("use_forms.rs", 22),
    ])
  );
}

#[test]
fn modules_in_function_bodies_belong_to_the_enclosing_module() {
  assert_eq!(violations("body_items.rs"), expected(&[("body_items.rs", 9), ("body_items.rs", 12)]));
}

#[test]
fn include_is_found_by_the_old_text_scan() {
  assert_eq!(
    violations("include.rs"),
    expected(&[
      // 外側と内側のモジュールが同じ位置を見つけるが、1 件にまとめる。
      ("include.rs", 3),
      // 旧 lint と同じく、文字列リテラルの中も拾う。
      ("include.rs", 13),
    ])
  );
}

#[test]
fn path_attributes_are_reported() {
  assert_eq!(violations("path_attrs.rs"), expected(&[("path_attrs.rs", 2), ("path_attrs.rs", 4)]));
}

#[test]
fn sibling_test_hook_needs_cfg_test_on_the_line_before() {
  assert_eq!(violations("hook_with_comment.rs"), expected(&[("hook_with_comment.rs", 3)]));
  assert_eq!(violations("hook_any_cfg.rs"), expected(&[("hook_any_cfg.rs", 2)]));
}

#[test]
fn a_module_without_a_file_is_not_judged() {
  assert_eq!(violations("missing_file.rs"), expected(&[]));
}

#[test]
fn allow_suppresses_nothing_inside_the_next_module() {
  let report = run(&Path::new(FIXTURES).join("suppression/allow_inline_module.rs"), Layout::Ng);
  assert_eq!(
    locations(&report, Path::new(FIXTURES)),
    expected(&[("suppression/allow_inline_module.rs", 3), ("suppression/allow_inline_module.rs", 6)])
  );
}

#[test]
fn allow_file_suppresses_nothing() {
  let report = run(&Path::new(FIXTURES).join("suppression/allow_file.rs"), Layout::Ng);
  assert_eq!(
    locations(&report, Path::new(FIXTURES)),
    expected(&[("suppression/allow_file.rs", 2), ("suppression/allow_file.rs", 4)])
  );
}

#[test]
fn the_layout_does_not_change_the_result() {
  let base = Path::new(FIXTURES);
  for fixture in ["file_tree", "crate_roots", "use_forms.rs"] {
    assert_eq!(
      locations(&run(&base.join(fixture), Layout::Legacy), base),
      locations(&run(&base.join(fixture), Layout::Ng), base),
      "{fixture}"
    );
  }
}

struct TempDir {
  path: PathBuf,
}

impl TempDir {
  fn new(prefix: &str) -> Self {
    Self::new_in(&env::temp_dir(), prefix)
  }

  fn new_in(base: &Path, prefix: &str) -> Self {
    Self { path: reserve_temp_dir_in(base, prefix) }
  }

  fn path(&self) -> &Path {
    &self.path
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.path));
  }
}

fn reserve_temp_dir_in(base: &Path, prefix: &str) -> PathBuf {
  let pid = process::id();
  let mut attempt = 0_u32;
  loop {
    let dir = base.join(format!("{prefix}-{pid}-{attempt}"));
    match fs::create_dir(&dir) {
      | Ok(()) => return dir,
      | Err(error) if error.kind() == ErrorKind::AlreadyExists => attempt += 1,
      | Err(error) => panic!("create temporary directory {}: {error}", dir.display()),
    }
  }
}

/// A tree with `mod.rs` files. The repository forbids `mod.rs`, so the tree
/// is written to a temporary directory instead of being committed.
#[test]
fn mod_rs_files_resolve_their_children_in_their_own_directory() {
  let root = TempDir::new("syn-check-module-wiring-mod-rs");
  let files = [
    ("src/lib.rs", "mod legacy;\npub mod dup;\n\npub use legacy::Legacy;\n"),
    ("src/legacy/mod.rs", "mod part;\npub mod open;\n\npub use part::Legacy;\n"),
    ("src/legacy/part.rs", "pub struct Legacy;\n"),
    ("src/legacy/open.rs", "pub struct Open;\n"),
    // `dup.rs` と `dup/mod.rs` が両方あるので、rustc はどちらも選ばない。
    ("src/dup.rs", "pub struct Dup;\n"),
    ("src/dup/mod.rs", "pub struct Dup;\n"),
  ];
  for (path, text) in files {
    let path: PathBuf = root.path().join(path);
    fs::create_dir_all(path.parent().expect("has a directory")).expect("create a directory");
    fs::write(path, text).expect("write a fixture");
  }
  let report = run(root.path(), Layout::Ng);
  assert_eq!(locations(&report, root.path()), expected(&[("src/legacy/mod.rs", 2), ("src/lib.rs", 4)]));
}

#[test]
fn temp_dir_allocates_fresh_name_without_touching_existing_dir() {
  let sandbox = TempDir::new("syn-check-module-wiring-collision");
  let prefix = "syn-check-module-wiring-mod-rs";
  let existing = sandbox.path().join(format!("{prefix}-{}-0", process::id()));
  fs::create_dir(&existing).expect("create pre-existing dir");
  let sentinel = existing.join("sentinel.txt");
  fs::write(&sentinel, "keep").expect("write sentinel");

  let allocated_path = {
    let allocated = TempDir::new_in(sandbox.path(), prefix);
    assert_ne!(allocated.path(), existing);
    assert!(allocated.path().is_dir());
    assert_eq!(fs::read_to_string(&sentinel).expect("read sentinel"), "keep");
    allocated.path().to_path_buf()
  };

  assert!(!allocated_path.exists());
  assert!(existing.is_dir());
  assert_eq!(fs::read_to_string(&sentinel).expect("sentinel survives drop"), "keep");
}

fn sorted(mut locations: Vec<(String, usize)>) -> Vec<(String, usize)> {
  locations.sort();
  locations
}

/// Only the direct parent of a leaf module may re-export from it. Nothing
/// that is not a child passes: another crate, under its own name, a new name,
/// a glob, a leading `::` or a narrower visibility, nor anything inside a
/// module named `prelude`.
#[test]
fn a_reexport_from_another_crate_fails_in_every_form() {
  assert_eq!(
    violations("cross_crate.rs"),
    expected(&[
      ("cross_crate.rs", 6),
      ("cross_crate.rs", 7),
      ("cross_crate.rs", 8),
      ("cross_crate.rs", 9),
      ("cross_crate.rs", 10),
      ("cross_crate.rs", 11),
      ("cross_crate.rs", 12),
      ("cross_crate.rs", 12),
      ("cross_crate.rs", 14),
      ("cross_crate.rs", 15),
    ])
  );
}

/// The re-exports the checker let through by a list until #1045, with the
/// manifests that met every condition of that list. Each of them fails.
#[test]
fn the_reexports_of_the_removed_list_fail() {
  let lines = |file: &str, lines: &[usize]| -> Vec<(String, usize)> {
    lines.iter().map(|line| (format!("former_allowlist/crates/{file}"), *line)).collect()
  };
  let mut expected: Vec<(String, usize)> = [
    lines("fraktor-actor-kernel/src/kernel.rs", &[1]),
    lines("fraktor-actor-kernel/src/kernel/actor.rs", &[1, 2]),
    lines("fraktor-actor-kernel/src/kernel/dispatch.rs", &[1]),
    lines("fraktor-actor-kernel/src/kernel/io/dns.rs", &[1, 2, 3, 4, 5, 6, 7, 8]),
    lines("fraktor-actor-kernel/src/kernel/scheduler.rs", &[3, 5]),
    lines("fraktor-actor-kernel/src/kernel/supervision.rs", &[1, 2]),
    lines("fraktor-actor-kernel/src/kernel/sync.rs", &[1, 2]),
    lines("fraktor-actor/src/adaptor.rs", &[1, 1, 2, 2, 4, 5, 6, 7, 8, 9]),
    lines("fraktor-actor/src/adaptor.rs", &[11, 12, 13, 14, 15, 16, 17, 18, 19, 20]),
    lines("fraktor-actor/src/lib.rs", &[1, 2]),
  ]
  .concat();
  expected.sort();
  assert_eq!(sorted(violations("former_allowlist")), expected);
}
