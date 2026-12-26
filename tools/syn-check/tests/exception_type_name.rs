// SPDX-License-Identifier: Apache-2.0
//! `exception-type-name` warns on `*Exception` type definitions without failing the run (#3038).
use std::{
  env, fs, process,
  process::{Command, Output},
  sync::atomic::{AtomicUsize, Ordering},
};

use serde_json::Value;

const FOO: &str = "`FooException` (struct) has a Scala-style name; rename to FooError (#3038)";

/// Runs the real binary on one file at `path` holding `source`.
fn check(path: &str, source: &str, format: &str, github_actions: bool) -> Output {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root =
    env::temp_dir().join(format!("exception-type-name-{}-{}", process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, source).unwrap();
  let output = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .current_dir(&root)
    .env("GITHUB_ACTIONS", if github_actions { "true" } else { "false" })
    .args(["--rules", "exception-type-name", "--format", format, "."])
    .output()
    .unwrap();
  fs::remove_dir_all(root).unwrap();
  output
}

fn stderr(output: &Output) -> String {
  String::from_utf8(output.stderr.clone()).unwrap()
}

/// The line and message of each warning. Asserts that the run stays clean and exits with 0.
fn warnings(path: &str, source: &str) -> Vec<(u64, String)> {
  let output = check(path, source, "json", false);
  assert_eq!(output.status.code(), Some(0), "{output:?}");
  let report: Value = serde_json::from_slice(&output.stdout).unwrap();
  assert_eq!(report["clean"], true);
  assert_eq!(report["summary"]["files_checked"], 1);
  assert_eq!(report["summary"]["violations"], 0);
  let found = report["warnings"].as_array().unwrap();
  found.iter().map(|w| (w["line"].as_u64().unwrap(), w["message"].as_str().unwrap().to_string())).collect()
}

#[test]
fn structs_enums_and_aliases_are_warned_with_the_new_name() {
  let source =
    "/// Doc.\n#[derive(Debug)]\npub struct FooException;\nenum BarException {}\npub(crate) type BazException = u8;\n";
  assert_eq!(
    warnings("crates/actor/kernel/src/a.rs", source),
    [
      (3, FOO.to_string()),
      (4, "`BarException` (enum) has a Scala-style name; rename to BarError (#3038)".to_string()),
      (5, "`BazException` (type alias) has a Scala-style name; rename to BazError (#3038)".to_string()),
    ]
  );
}

#[test]
fn types_in_modules_and_function_bodies_are_warned() {
  let source = "mod inner {\n  struct FooException;\n}\nfn f() {\n  struct FooException;\n}\n";
  assert_eq!(warnings("crates/x/src/a.rs", source), [(2, FOO.to_string()), (5, FOO.to_string())]);
}

#[test]
fn error_names_and_other_items_are_not_warned() {
  let source = "pub struct FooError;\nstruct ExceptionTable;\ntrait FooException {}\nuse a::BarException;\n";
  assert_eq!(warnings("crates/x/src/a.rs", source), []);
  let text = check("crates/x/src/a.rs", source, "text", true);
  assert_eq!(text.status.code(), Some(0));
  assert_eq!(stderr(&text), "");
}

#[test]
fn test_code_and_paths_outside_crate_sources_are_ignored() {
  let cfg_test = "#[cfg(test)]\nstruct FooException;\n#[cfg(test)]\nmod m {\n  enum BarException {}\n}\n#[cfg(unix)]\nstruct FooException;\n";
  assert_eq!(warnings("crates/x/src/a.rs", cfg_test), [(8, FOO.to_string())]);
  for path in [
    "crates/x/src/a_test.rs",
    "crates/x/src/tests.rs",
    "crates/x/tests/a.rs",
    "crates/x/src/tests/a.rs",
    "crates/x/src/tests/ui/example.rs",
    "crates/x/benches/a.rs",
    "examples/src/a.rs",
  ] {
    assert_eq!(warnings(path, "struct FooException;\n"), [], "{path}");
  }
}

#[test]
fn stderr_lists_the_debt_and_annotates_only_in_github_actions() {
  let count = "1 type definitions under crates/ still end in `Exception` (#3038)";
  let summary = format!("warning[exception-type-name]: {count}\n");
  let item = format!("warning[exception-type-name]: crates/x/src/a.rs:1: {FOO}\n");

  let local = check("crates/x/src/a.rs", "pub struct FooException;\n", "text", false);
  assert_eq!(local.status.code(), Some(0), "{local:?}");
  assert_eq!(stderr(&local), format!("{summary}{item}"));
  let stdout = String::from_utf8(local.stdout).unwrap();
  assert!(stdout.contains("warnings by rule: exception-type-name=1\n"), "{stdout}");

  let ci = check("crates/x/src/a.rs", "pub struct FooException;\n", "text", true);
  assert_eq!(ci.status.code(), Some(0), "{ci:?}");
  assert_eq!(
    stderr(&ci),
    format!(
      "{summary}::warning title=exception-type-name::{count}\n{item}::warning file=crates/x/src/a.rs,line=1,title=exception-type-name::{FOO}\n"
    )
  );
}

#[test]
fn annotation_escapes_the_file_property_and_keeps_the_readable_path() {
  let dir = "a%2C,b:c\r\nd/crates/x/src";
  let output = check(&format!("{dir}/a.rs"), "pub struct FooException;\n", "text", true);
  assert_eq!(output.status.code(), Some(0), "{output:?}");
  let text = stderr(&output);
  assert!(text.contains(&format!("warning[exception-type-name]: {dir}/a.rs:1: {FOO}\n")), "{text}");
  let annotation =
    format!("\n::warning file=a%252C%2Cb%3Ac%0D%0Ad/crates/x/src/a.rs,line=1,title=exception-type-name::{FOO}\n");
  assert!(text.contains(&annotation), "{text}");
}
