// SPDX-License-Identifier: Apache-2.0
//! `exception-type-name` rejects `*Exception` type definitions in production code (#3038).
use std::{
  env, fs, process,
  process::{Command, Output},
  sync::atomic::{AtomicUsize, Ordering},
};

use serde_json::Value;

const FOO: &str = "`FooException` (struct) has a Scala-style name; rename to FooError (#3038)";

/// Runs the real binary on one file at `path` holding `source`.
fn check(path: &str, source: &str, format: &str) -> Output {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root =
    env::temp_dir().join(format!("exception-type-name-{}-{}", process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, source).unwrap();
  let output = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .current_dir(&root)
    .args(["--rules", "exception-type-name", "--format", format, "."])
    .output()
    .unwrap();
  fs::remove_dir_all(root).unwrap();
  output
}

/// The line and message of each violation. Asserts that the run fails exactly when there is one, and never warns.
fn violations(path: &str, source: &str) -> Vec<(u64, String)> {
  let output = check(path, source, "json");
  let report: Value = serde_json::from_slice(&output.stdout).unwrap();
  let found = report["violations"].as_array().unwrap();
  assert_eq!(output.status.code(), Some(i32::from(!found.is_empty())), "{output:?}");
  assert_eq!(report["clean"], found.is_empty());
  assert_eq!(report["summary"]["files_checked"], 1);
  assert_eq!(report["warnings"], Value::Array(Vec::new()));
  found.iter().map(|w| (w["line"].as_u64().unwrap(), w["message"].as_str().unwrap().to_string())).collect()
}

#[test]
fn structs_enums_and_aliases_are_rejected_with_the_new_name() {
  let source =
    "/// Doc.\n#[derive(Debug)]\npub struct FooException;\nenum BarException {}\npub(crate) type BazException = u8;\n";
  assert_eq!(
    violations("crates/actor/kernel/src/a.rs", source),
    [
      (3, FOO.to_string()),
      (4, "`BarException` (enum) has a Scala-style name; rename to BarError (#3038)".to_string()),
      (5, "`BazException` (type alias) has a Scala-style name; rename to BazError (#3038)".to_string()),
    ]
  );
}

#[test]
fn types_in_modules_and_function_bodies_are_rejected() {
  let source = "mod inner {\n  struct FooException;\n}\nfn f() {\n  struct FooException;\n}\n";
  assert_eq!(violations("crates/x/src/a.rs", source), [(2, FOO.to_string()), (5, FOO.to_string())]);
}

#[test]
fn error_names_and_other_items_are_accepted() {
  let source = "pub struct FooError;\nstruct ExceptionTable;\ntrait FooException {}\nuse a::BarException;\n";
  assert_eq!(violations("crates/x/src/a.rs", source), []);
}

#[test]
fn test_code_and_paths_outside_crate_sources_are_ignored() {
  let cfg_test = "#[cfg(test)]\nstruct FooException;\n#[cfg(test)]\nmod m {\n  enum BarException {}\n}\n#[cfg(unix)]\nstruct FooException;\n";
  assert_eq!(violations("crates/x/src/a.rs", cfg_test), [(8, FOO.to_string())]);
  for path in [
    "crates/x/src/a_test.rs",
    "crates/x/src/tests.rs",
    "crates/x/tests/a.rs",
    "crates/x/src/tests/a.rs",
    "crates/x/src/tests/ui/example.rs",
    "crates/x/benches/a.rs",
    "examples/src/a.rs",
  ] {
    assert_eq!(violations(path, "struct FooException;\n"), [], "{path}");
  }
}

#[test]
fn a_new_exception_type_fails_the_run_and_its_rename_passes() {
  let rejected = check("crates/x/src/a.rs", "pub struct FooException;\n", "text");
  assert_eq!(rejected.status.code(), Some(1), "{rejected:?}");
  let stdout = String::from_utf8(rejected.stdout).unwrap();
  assert!(stdout.contains(&format!("crates/x/src/a.rs:1:12: exception-type-name: {FOO}\n")), "{stdout}");
  assert!(stdout.contains("1 files, 1 violations, 0 warnings,"), "{stdout}");

  let renamed = check("crates/x/src/a.rs", "pub struct FooError;\n", "text");
  assert_eq!(renamed.status.code(), Some(0), "{renamed:?}");
}
