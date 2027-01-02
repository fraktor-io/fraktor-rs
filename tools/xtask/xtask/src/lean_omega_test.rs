// SPDX-License-Identifier: Apache-2.0
use std::{fs, path::Path};

use tempfile::{tempdir, TempDir};

use super::*;

const DEMO: &str = "tools/lean/Demo/Proofs.lean";

fn lines(text: &str) -> Vec<usize> {
  check_source(DEMO, text, None).into_iter().map(|violation| violation.line).collect()
}

fn write(root: &Path, name: &str, text: &str) {
  let file = root.join(name);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, text).unwrap();
}

fn tree(files: &[(&str, &str)]) -> TempDir {
  let dir = tempdir().unwrap();
  for (name, text) in files {
    write(dir.path(), name, text);
  }
  dir
}

fn run_in(root: &Path, args: &[&str]) -> Result<bool, String> {
  let root = root.to_str().unwrap();
  run(&["--root", root].iter().chain(args).map(|arg| (*arg).to_owned()).collect::<Vec<_>>())
}

fn checked_files(root: &Path, paths: &[&str]) -> Vec<String> {
  let paths: Vec<String> = paths.iter().map(|path| (*path).to_owned()).collect();
  let files = discover_lean_files(root, &paths).unwrap();
  files.iter().map(|file| relative_name(root, file).unwrap()).collect()
}

#[test]
fn a_new_omega_is_reported_with_its_line_and_the_fix() {
  let proof = "theorem timeout_bound (n : Nat) (h : n < 10) : n <= 10 := by\n  omega\n";
  let violations = check_source("tools/lean/product/AskPipeTimeout/Proofs.lean", proof, None);
  let [violation] = violations.as_slice() else { panic!("{violations:?}") };
  assert_eq!(
    violation.format(),
    "tools/lean/product/AskPipeTimeout/Proofs.lean:2: [lean-omega] `omega` count 1 exceeds baseline 0\n  fix: Do not \
     use `omega`; use `scalar_tac` or `agrind` first, or explicit structural/decidable tactics (`decide`, `simp`, \
     `Nat.lt_of_lt_of_le`, `Int.le_trans`). See docs/guides/lean-aeneas.md."
  );
}

#[test]
fn comments_and_literals_do_not_count() {
  for text in [
    "-- omega",
    "/- omega -/",
    "/- /- omega -/ omega -/",
    "/-- omega -/",
    "/- omega",
    "def note : String := \"omega\"",
    r#""a \" omega""#,
    "\"omega",
    "r#\"omega \" omega\"#",
    "r\"omega",
  ] {
    assert_eq!(lines(text), [0usize; 0], "{text:?}");
  }
}

#[test]
fn code_after_a_comment_or_a_literal_counts() {
  for text in [
    "omega -- omega",
    "/- /- omega -/ omega -/ omega",
    "\"omega\" omega",
    r#""\"" omega"#,
    "r#\"omega\"# omega",
    r"'\'' omega",
    "'\"' omega",
  ] {
    assert_eq!(lines(text), [1], "{text:?}");
  }
}

/// A wrong literal here would hide the quote that opens `'a'` and join `a'omega` to one name.
#[test]
fn a_backslash_before_a_line_break_is_no_character_literal() {
  assert_eq!(lines("'\\\n'a'omega"), [2]);
}

#[test]
fn holes_of_an_interpolated_string_are_code() {
  assert_eq!(lines("s!\"omega {by\n omega} omega\""), [2]);
  assert_eq!(lines("s!\"{\"omega\"}\""), [0usize; 0]);
  assert_eq!(lines("\"{omega}\""), [0usize; 0]);
}

#[test]
fn only_the_bare_name_counts() {
  for text in
    ["omega_foo", "my_omega", "omegas", "omega'", "omega!", "omega₁", "Foo.omega", "omega.x", "`omega", "«omega»"]
  {
    assert_eq!(lines(text), [0usize; 0], "{text:?}");
  }
  for text in ["⟨by omega⟩", "·omega", ".omega", "∀omega", "1omega", "(omega)", "omega;simp"] {
    assert_eq!(lines(text), [1], "{text:?}");
  }
}

#[test]
fn the_baseline_allows_the_first_occurrences_and_reports_the_rest() {
  let text = "omega\nomega\n\nomega\n";
  assert_eq!(check_source(DEMO, text, Some(3)), []);
  assert_eq!(check_source(DEMO, text, Some(4)), []);
  let over: Vec<_> = check_source(DEMO, text, Some(1)).into_iter().map(|v| (v.line, v.count, v.allowed)).collect();
  assert_eq!(over, [(2, 3, 1), (4, 3, 1)]);
}

#[test]
fn growth_over_the_baseline_fails_the_run() {
  let dir = tree(&[(DEMO, "by omega\n"), (DEFAULT_BASELINE, r#"{"files": {"tools/lean/Demo/Proofs.lean": 1}}"#)]);
  assert_eq!(run_in(dir.path(), &[]), Ok(true));
  write(dir.path(), DEMO, "by omega\nby omega\n");
  assert_eq!(run_in(dir.path(), &[]), Ok(false));

  let other = dir.path().join("other.json");
  fs::write(&other, r#"{"files": {"tools/lean/Demo/Proofs.lean": 2}}"#).unwrap();
  assert_eq!(run_in(dir.path(), &["--baseline", other.to_str().unwrap()]), Ok(true));
}

#[test]
fn a_missing_baseline_allows_nothing() {
  let dir = tree(&[(DEMO, "by omega\n")]);
  assert_eq!(run_in(dir.path(), &[]), Ok(false));
}

#[test]
fn a_malformed_baseline_is_an_error() {
  for baseline in ["{", r#"{"files": []}"#, r#"{"files": {"a": null}}"#, r#"{"files": {"a": -1}}"#] {
    let dir = tree(&[(DEMO, ""), (DEFAULT_BASELINE, baseline)]);
    let err = run_in(dir.path(), &[]).unwrap_err();
    assert!(err.starts_with("invalid baseline "), "{baseline}: {err}");
  }
}

#[test]
fn a_line_ends_at_every_kind_of_newline() {
  let dir = tree(&[(DEMO, "-- a\romega\r\nomega\n")]);
  let report = inspect(dir.path(), None, &[]).unwrap();
  assert_eq!(report.violations.iter().map(|v| v.line).collect::<Vec<_>>(), [2, 3]);
}

#[test]
fn discovery_reads_lean_files_below_tools_lean_except_build_directories() {
  let dir = tree(&[
    ("tools/lean/b/B.lean", ""),
    ("tools/lean/A.lean", ""),
    ("tools/lean/notes.txt", ""),
    ("tools/lean/.lake/Dep.lean", ""),
    ("tools/lean/b/.aeneas/Gen.lean", ""),
    ("other/C.lean", ""),
  ]);
  assert_eq!(checked_files(dir.path(), &[]), ["tools/lean/A.lean", "tools/lean/b/B.lean"]);
}

#[test]
fn explicit_paths_replace_the_default_and_count_once() {
  let dir = tree(&[("x/A.lean", ""), ("x/sub/B.lean", ""), ("x/readme.md", ""), ("x/.lake/C.lean", "")]);
  let paths = ["x", "./x//A.lean", "x/readme.md", "x/.lake/C.lean"];
  assert_eq!(checked_files(dir.path(), &paths), ["x/.lake/C.lean", "x/A.lean", "x/sub/B.lean"]);
  assert_eq!(checked_files(dir.path(), &["x/.lake"]), [""; 0]);
}

#[test]
fn every_missing_path_is_named() {
  let dir = tree(&[(DEMO, "")]);
  let err = run_in(dir.path(), &[DEMO, "no/a.lean", "no/b"]).unwrap_err();
  assert!(err.contains("no/a.lean, ") && err.ends_with("no/b"), "{err}");
}

#[test]
fn a_file_outside_the_root_is_an_error() {
  let (root, other) = (tree(&[(DEMO, "")]), tree(&[("A.lean", "")]));
  let outside = other.path().join("A.lean");
  let err = run_in(root.path(), &[outside.to_str().unwrap()]).unwrap_err();
  assert!(err.contains(" is outside "), "{err}");
}

#[test]
fn unknown_options_and_missing_values_are_errors() {
  for (args, message) in [
    (["--all"].as_slice(), "unknown option `--all`"),
    (&["--root"], "--root requires a value"),
    (&["a.lean", "--baseline"], "--baseline requires a value"),
  ] {
    let args: Vec<String> = args.iter().map(|arg| (*arg).to_owned()).collect();
    assert_eq!(parse_args(&args), Err(format!("{message}\n{USAGE}")));
  }
}

#[test]
fn the_proofs_of_this_repository_stay_within_the_baseline() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let report = inspect(&root, None, &[]).unwrap();
  assert_eq!(report.violations, []);
  assert!(report.checked > 1000, "only {} files", report.checked);
}
