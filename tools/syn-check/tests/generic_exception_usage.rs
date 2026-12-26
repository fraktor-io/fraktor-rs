// SPDX-License-Identifier: Apache-2.0
//! `generic-exception-usage` warns on generic exceptions and caps them per file by a lock (#3040).
use std::{
  env, fs,
  path::PathBuf,
  process::{self, Command, Output},
  sync::atomic::{AtomicUsize, Ordering},
};

use serde_json::Value;

const LOCK: &str = "tools/syn-check/generic-exception.lock";
const SOURCE: &str = "crates/x/src/a.rs";
const TAG: &str = "const A: &str = \"IllegalStateException\";\n";
const TAG_MESSAGE: &str =
  "the string tag `IllegalStateException` stands for a typed error; return a domain error (#3040)";
const SUMMARY: &str = "sites under crates/ still use a generic IllegalArgumentException or IllegalStateException (#3040); the string tags of crates/actor/testkit/src/event_filter/cause_hierarchy.rs are exempt";

/// Runs the real binary on `scan` in a checkout with the given files.
fn run(files: &[(&str, &str)], scan: &str, format: &str, github_actions: bool) -> Output {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root: PathBuf =
    env::temp_dir().join(format!("generic-exception-{}-{}", process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
  for (path, text) in files {
    let file = root.join(path);
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(file, text).unwrap();
  }
  let output = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .current_dir(&root)
    .env("GITHUB_ACTIONS", if github_actions { "true" } else { "false" })
    .args(["--rules", "generic-exception-usage", "--format", format, scan])
    .output()
    .unwrap();
  fs::remove_dir_all(root).unwrap();
  output
}

fn stderr(output: &Output) -> String {
  String::from_utf8(output.stderr.clone()).unwrap()
}

fn findings(output: &Output, kind: &str) -> Vec<(String, u64, String)> {
  let report: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|error| panic!("{error}: {output:?}"));
  let text = |finding: &Value, key: &str| finding[key].as_str().unwrap().to_string();
  let found = report[kind].as_array().unwrap();
  found.iter().map(|f| (text(f, "path"), f["line"].as_u64().unwrap(), text(f, "message"))).collect()
}

/// The line and the first quoted name of each site in `source`.
fn sites(path: &str, source: &str) -> Vec<(u64, String)> {
  let output = run(&[(path, source)], ".", "json", false);
  let found = findings(&output, "warnings");
  found.into_iter().map(|(_, line, message)| (line, message.split('`').nth(1).unwrap().to_string())).collect()
}

fn site(line: u64, name: &str) -> (u64, String) {
  (line, name.to_string())
}

/// The violations of a checkout with `lock` and one source file. Asserts the exit status that belongs to them.
fn violations(lock: &str, source: &str) -> Vec<(String, u64, String)> {
  let output = run(&[(LOCK, lock), (SOURCE, source)], ".", "json", false);
  let found = findings(&output, "violations");
  assert_eq!(output.status.code(), Some(i32::from(!found.is_empty())), "{output:?}");
  found
}

fn violation(path: &str, line: u64, message: &str) -> Vec<(String, u64, String)> {
  vec![(path.to_string(), line, message.to_string())]
}

#[test]
fn string_tags_are_found_by_their_prefix() {
  let source = r##"const A: &str = "IllegalArgumentException";
fn f() {
  g("IllegalStateException: closed");
  g(r#"IllegalStateException"#);
  g("an IllegalStateException");
  g("illegalStateException");
  g("IllegalStateError");
}
"##;
  assert_eq!(
    sites(SOURCE, source),
    [site(1, "IllegalArgumentException"), site(3, "IllegalStateException"), site(4, "IllegalStateException")]
  );
}

#[test]
fn constructors_are_found_in_every_spelling() {
  let source = "fn f() {
  IllegalArgumentException::new(a);
  IllegalStateException::terminating();
  crate::error::IllegalStateException::new(a);
  r.map_err(IllegalStateException::new);
  <IllegalStateException>::new(a);
  IllegalStateException { cause };
  error::IllegalArgumentException { cause };
  IllegalStateException(a);
}
";
  assert_eq!(
    sites(SOURCE, source),
    [
      site(2, "IllegalArgumentException::new"),
      site(3, "IllegalStateException::terminating"),
      site(4, "IllegalStateException::new"),
      site(5, "IllegalStateException::new"),
      site(6, "IllegalStateException::new"),
      site(7, "IllegalStateException { .. }"),
      site(8, "IllegalArgumentException { .. }"),
      site(9, "IllegalStateException"),
    ]
  );
}

#[test]
fn macro_bodies_are_searched() {
  let source = "fn f() {
  panic!(\"IllegalStateException: a\");
  vec![Some(error::IllegalArgumentException::new(a))];
  println!(\"no IllegalStateException\");
}
";
  assert_eq!(sites(SOURCE, source), [site(2, "IllegalStateException"), site(3, "IllegalArgumentException::new")]);
}

#[test]
fn types_imports_and_attributes_are_not_sites() {
  let source = "use error::IllegalStateException;
#[doc = \"IllegalStateException\"]
#[expect(dead_code, reason = \"IllegalStateException\")]
pub struct Holder(IllegalStateException);
impl From<IllegalStateException> for Holder {}
fn f() -> Result<(), IllegalArgumentException> { type_name::<IllegalStateException>() }
";
  assert_eq!(sites(SOURCE, source), []);
}

#[test]
fn test_code_and_paths_outside_crate_sources_are_ignored() {
  let source = format!("#[cfg(test)]\n{TAG}#[cfg(test)]\nmod m {{\n  {TAG}}}\n{TAG}");
  assert_eq!(sites(SOURCE, &source), [site(7, "IllegalStateException")]);
  assert_eq!(sites(SOURCE, &format!("#![cfg(test)]\n{TAG}")), []);
  for path in [
    "crates/x/src/a_test.rs",
    "crates/x/src/a_tests.rs",
    "crates/x/src/tests.rs",
    "crates/x/src/tests/a.rs",
    "crates/x/tests/a.rs",
    "examples/src/a.rs",
  ] {
    assert_eq!(sites(path, TAG), [], "{path}");
  }
}

#[test]
fn only_the_string_tags_of_the_cause_hierarchy_are_exempt() {
  let source = format!("{TAG}fn f() {{ IllegalStateException::new(a); }}\n");
  let exempt = "crates/actor/testkit/src/event_filter/cause_hierarchy.rs";
  assert_eq!(sites(exempt, &source), [site(2, "IllegalStateException::new")]);
  assert_eq!(sites("crates/x/src/event_filter/cause_hierarchy.rs", &source).len(), 2);
}

#[test]
fn a_matching_lock_passes_and_still_prints_each_site() {
  let files = [(LOCK, "# comment\n\ncrates/x/src/a.rs 1\n"), (SOURCE, TAG)];
  let summary = format!("warning[generic-exception-usage]: 1 {SUMMARY}\n");
  let item = format!("warning[generic-exception-usage]: {SOURCE}:1: {TAG_MESSAGE}\n");

  let local = run(&files, ".", "text", false);
  assert_eq!(local.status.code(), Some(0), "{local:?}");
  assert_eq!(stderr(&local), format!("{summary}{item}"));

  let ci = run(&files, ".", "text", true);
  assert_eq!(ci.status.code(), Some(0), "{ci:?}");
  assert_eq!(
    stderr(&ci),
    format!(
      "{summary}::warning title=generic-exception-usage::1 {SUMMARY}\n{item}::warning file={SOURCE},line=1,title=generic-exception-usage::{TAG_MESSAGE}\n"
    )
  );
}

#[test]
fn a_file_without_a_row_fails() {
  let message = format!("1 generic exception sites, but the file has no row in `{LOCK}` (#3040)");
  assert_eq!(violations("crates/x/src/b.rs 1\n", TAG).len(), 2);
  assert_eq!(violations("# no rows\n", TAG), violation(SOURCE, 1, &message));

  let without_lock = run(&[(SOURCE, TAG)], ".", "json", false);
  assert_eq!(without_lock.status.code(), Some(1));
  assert_eq!(findings(&without_lock, "violations"), violation(SOURCE, 1, &message));
}

#[test]
fn more_sites_than_the_cap_fail() {
  let message = format!("2 generic exception sites exceed the cap 1 in `{LOCK}` (#3040)");
  assert_eq!(violations("crates/x/src/a.rs 1\n", &TAG.repeat(2)), violation(SOURCE, 1, &message));
}

#[test]
fn a_row_above_the_number_of_sites_fails_until_it_is_lowered_or_deleted() {
  let lower = "`crates/x/src/a.rs` has only 1 generic exception sites left; lower its cap 2 to 1 (#3040)";
  assert_eq!(violations("# comment\ncrates/x/src/a.rs 2\n", TAG), violation(LOCK, 2, lower));

  let delete = "`crates/x/src/a.rs` has no generic exception site left; delete its row with the cap 2 (#3040)";
  assert_eq!(violations("crates/x/src/a.rs 2\n", "struct A;\n"), violation(LOCK, 1, delete));

  let gone = "`crates/x/src/gone.rs` has no generic exception site left; delete its row with the cap 1 (#3040)";
  assert_eq!(violations("crates/x/src/gone.rs 1\n", "struct A;\n"), violation(LOCK, 1, gone));
}

#[test]
fn a_run_on_part_of_the_checkout_does_not_judge_the_other_files() {
  let files = [(LOCK, "crates/x/src/a.rs 1\ncrates/y/src/a.rs 1\n"), (SOURCE, TAG), ("crates/y/src/a.rs", TAG)];
  let output = run(&files, "crates/x", "json", false);
  assert_eq!(output.status.code(), Some(0), "{output:?}");
  assert_eq!(findings(&output, "warnings").len(), 1);
}

#[test]
fn a_total_above_the_lock_of_the_checker_fails() {
  let rows = include_str!("../generic-exception.lock").lines().filter(|line| !line.starts_with('#'));
  let base: usize = rows.map(|row| row.rsplit(' ').next().unwrap().parse::<usize>().unwrap()).sum();
  let total = base + 1;
  assert_eq!(
    violations(&format!("crates/x/src/a.rs {total}\n"), &TAG.repeat(total)),
    violation(LOCK, 1, &format!("the lock allows {total} sites, but the lock of the checker allows {base} (#3040)"))
  );
  if base > 0 {
    assert_eq!(violations(&format!("crates/x/src/a.rs {base}\n"), &TAG.repeat(base)), []);
  }
}

#[test]
fn an_empty_lock_asks_for_its_deletion() {
  let id = "empty-generic-exception-lock";
  let message = "the lock has no rows left; delete it and the warn-first path of `generic-exception-usage` (#3040)";
  let output = run(&[(LOCK, "# no rows\n"), (SOURCE, "struct A;\n")], ".", "text", true);
  assert_eq!(output.status.code(), Some(0), "{output:?}");
  assert_eq!(
    stderr(&output),
    format!(
      "warning[{id}]: 1 lock has no rows left (#3040)\n::warning title={id}::1 lock has no rows left (#3040)\nwarning[{id}]: {LOCK}:1: {message}\n::warning file={LOCK},line=1,title={id}::{message}\n"
    )
  );

  let deleted = run(&[(SOURCE, "struct A;\n")], ".", "text", true);
  assert_eq!(deleted.status.code(), Some(0), "{deleted:?}");
  assert_eq!(stderr(&deleted), "");
}

#[test]
fn a_malformed_lock_stops_the_run() {
  for (lock, why) in [
    ("crates/x/src/a.rs\n", "line 1: expected `<path> <count>`"),
    ("crates/x/src/a.rs one\n", "line 1: the count is not a number"),
    ("# b\ncrates/x/src/b.rs 1\ncrates/x/src/a.rs 1\n", "line 3: the paths must be sorted and unique"),
    ("crates/x/src/a.rs 1\ncrates/x/src/a.rs 1\n", "line 2: the paths must be sorted and unique"),
  ] {
    let output = run(&[(LOCK, lock), (SOURCE, TAG)], ".", "text", false);
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert!(stderr(&output).ends_with(&format!("{LOCK}: {why}\n")), "{output:?}");
  }
}
