// SPDX-License-Identifier: Apache-2.0
use std::{collections::BTreeSet, path::PathBuf, process::Command};

use tempfile::{tempdir, TempDir};

use super::*;

const LEDGER: &str = "\
nodes:
- id: actor-tests/ASpec.scala
  kind: test
  pekko: {module: actor-tests}
  status: green
  cases: {passing: 3}
  rust: {crate: fraktor-actor}
- id: actor-tests/BSpec.scala
  kind: test
  pekko: {module: actor-tests}
  status: unported
  cases: {passing: null}
  rust: {crate: null}
- id: actor-tests/Base.scala
  kind: fixture
  pekko: {module: actor-tests}
  status: green
retired:
- id: actor-tests/OldSpec.scala
  kind: test
  pekko: {module: actor-tests}
  status: green
  cases: {passing: 100}
";
const LEAN_TARGET: &str = r#"{
  "rust_paths": ["crates/actor/domain/src/uid.rs"],
  "src_dir": "product",
  "lean_paths": ["tools/lean/product/Uid.lean"]
}"#;
const TOOLING_TARGET: &str = r#"{
  "rust_paths": ["tools/x/src/lib.rs"],
  "src_dir": "tooling",
  "lean_paths": ["tools/lean/tooling/X.lean"]
}"#;
const EXAMPLES: &str = r#"
[[example]]
name = "hello"
path = "examples/actor/classic/hello.rs"
"#;

fn put(root: &Path, path: &str, text: &str) {
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, text).unwrap();
}

fn workspace() -> TempDir {
  let dir = tempdir().unwrap();
  let root = dir.path();
  assert!(Command::new("git").args(["init", "--quiet"]).current_dir(root).status().unwrap().success());
  for (role, package) in [("bundle", "fraktor-actor"), ("domain", "fraktor-actor-domain")] {
    put(root, &format!("crates/actor/{role}/Cargo.toml"), &format!("[package]\nname = \"{package}\"\n"));
  }
  put(root, "crates/actor/domain/specs/interface/uid_contract.qnt", "// spec-kind: interface\nmodule uid {}\n");
  put(root, "crates/actor/domain/specs/impl/uid_impl.qnt", "// spec-kind: impl\nmodule uid_impl {}\n");
  put(root, "ledger/nodes.yaml", LEDGER);
  put(root, "tools/lean/targets/Uid.json", LEAN_TARGET);
  put(root, "tools/lean/product/Uid.lean", "");
  put(root, "tools/lean/targets/X.json", TOOLING_TARGET);
  put(root, "tools/lean/tooling/X.lean", "");
  put(root, "examples/Cargo.toml", EXAMPLES);
  dir
}

#[test]
fn the_sources_of_a_workspace_add_up() {
  let dir = workspace();
  let matrix = Matrix::new(sources::read(dir.path(), &tree_at(dir.path()).unwrap()).unwrap());
  let [actor] = &matrix.groups[..] else { panic!("{matrix:?}") };
  assert_eq!(actor.roles, BTreeSet::from(["bundle".to_owned(), "domain".to_owned()]));
  assert_eq!((actor.evidence.suites.green, actor.evidence.suites.unported, actor.evidence.passing), (1, 1, 3));
  assert_eq!((actor.evidence.interfaces, actor.evidence.specs), (1, 2));
  assert_eq!(actor.evidence.lean_targets, BTreeSet::from(["Uid".to_owned()]));
  assert_eq!(actor.evidence.examples, 1);
  assert_eq!(actor.evidence, matrix.total);
}

#[test]
fn ignored_files_do_not_count() {
  let dir = workspace();
  let before = generate(dir.path()).unwrap();
  put(dir.path(), ".gitignore", "target/\n");
  put(dir.path(), "crates/actor/domain/target/copy.qnt", "// spec-kind: interface\nmodule copy {}\n");
  assert_eq!(generate(dir.path()).unwrap(), before);
}

#[test]
fn check_passes_right_after_write_and_write_is_stable() {
  let dir = workspace();
  write(dir.path()).unwrap();
  check(dir.path()).unwrap();
  let read = || PAGES.map(|(path, _)| fs::read_to_string(dir.path().join(path)).unwrap());
  let first = read();
  write(dir.path()).unwrap();
  assert_eq!(read(), first);
}

#[test]
fn check_names_the_first_changed_line_and_the_command_that_repairs_it() {
  let dir = workspace();
  write(dir.path()).unwrap();
  let path = PAGES[0].0;
  let page = fs::read_to_string(dir.path().join(path)).unwrap();
  put(dir.path(), path, &page.replacen("# Crate status matrix", "# Edited", 1));
  assert_eq!(
    check(dir.path()).unwrap_err(),
    format!(
      "{path}:1: out of date\n  committed: `# Edited`\n  generated: `# Crate status matrix`\ncrate-status-matrix: run `makers \
       crate-status-matrix` and commit the pages"
    )
  );
}

#[test]
fn check_reports_a_missing_page_and_a_cut_page() {
  let dir = workspace();
  write(dir.path()).unwrap();
  let [(english, _), (japanese, _)] = PAGES;
  fs::remove_file(dir.path().join(english)).unwrap();
  let page = fs::read_to_string(dir.path().join(japanese)).unwrap();
  put(dir.path(), japanese, page.trim_end_matches('\n'));
  let error = check(dir.path()).unwrap_err();
  assert!(error.starts_with(&format!("{english}: ")), "{error}");
  assert!(error.contains(&format!("{japanese}:{}: out of date", page.lines().count() + 1)), "{error}");
  assert!(error.contains("committed: end of file"), "{error}");
}

#[test]
fn check_fails_when_a_source_changed_after_write() {
  let dir = workspace();
  write(dir.path()).unwrap();
  put(dir.path(), "ledger/nodes.yaml", &LEDGER.replace("status: unported", "status: red"));
  let error = check(dir.path()).unwrap_err();
  for (path, _) in PAGES {
    assert!(error.contains(&format!("{path}:")), "{error}");
  }
}

#[test]
fn an_unknown_state_in_the_ledger_is_an_error() {
  let dir = workspace();
  put(dir.path(), "ledger/nodes.yaml", &LEDGER.replace("status: unported", "status: maybe"));
  let error = generate(dir.path()).unwrap_err();
  assert!(error.starts_with("ledger/nodes.yaml: "), "{error}");
}

#[test]
fn only_one_known_mode_is_accepted() {
  for args in [&[][..], &["--dry-run"], &["--write", "--check"]] {
    let args: Vec<_> = args.iter().map(|arg| (*arg).to_owned()).collect();
    assert_eq!(execute(&args).unwrap_err(), USAGE);
  }
}

/// The committed page is not compared here: every change to the ledger or to a spec changes it.
#[test]
fn every_group_of_this_repository_has_a_row_and_the_rows_add_up() {
  let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let files = tree_at(&root).unwrap();
  let matrix = Matrix::new(sources::read(&root, &files).unwrap());
  let listed: BTreeSet<_> = matrix.groups.iter().map(|group| group.name.as_str()).collect();
  let present: BTreeSet<_> =
    files.iter().filter_map(|path| Some(path.strip_prefix("crates/")?.split_once('/')?.0)).collect();
  assert_eq!(listed, present);

  let rows = || matrix.groups.iter().map(|group| &group.evidence).chain([&matrix.unassigned]);
  let total = &matrix.total;
  assert_eq!(rows().map(|row| row.suites.green).sum::<u32>(), total.suites.green);
  assert_eq!(rows().map(|row| row.suites.coverage().counted).sum::<u32>(), total.suites.coverage().counted);
  assert_eq!(rows().map(|row| row.passing).sum::<u32>(), total.passing);
  assert_eq!(rows().map(|row| row.specs).sum::<u32>(), total.specs);
  assert_eq!(rows().map(|row| row.examples).sum::<u32>(), total.examples);
  assert_eq!(rows().flat_map(|row| row.lean_targets.clone()).collect::<BTreeSet<_>>(), total.lean_targets);
  assert!(total.suites.green > 0 && total.specs > 0 && total.examples > 0 && !total.lean_targets.is_empty());
}
