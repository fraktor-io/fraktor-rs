// SPDX-License-Identifier: Apache-2.0
//! `generic-exception-usage` rejects generic exceptions in production code (#3040).
use std::{
  env, fs,
  path::PathBuf,
  process::{self, Command, Output},
  sync::atomic::{AtomicUsize, Ordering},
};

use serde_json::Value;

const SOURCE: &str = "crates/x/src/a.rs";
const TAG: &str = "const A: &str = \"IllegalStateException\";\n";
const TAG_MESSAGE: &str =
  "the string tag `IllegalStateException` stands for a typed error; return a domain error (#3040)";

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

/// The violations of the run. The rule never warns.
fn findings(output: &Output) -> Vec<(String, u64, String)> {
  let report: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|error| panic!("{error}: {output:?}"));
  let text = |finding: &Value, key: &str| finding[key].as_str().unwrap().to_string();
  assert_eq!(report["warnings"], Value::Array(Vec::new()), "{output:?}");
  let found = report["violations"].as_array().unwrap();
  found.iter().map(|f| (text(f, "path"), f["line"].as_u64().unwrap(), text(f, "message"))).collect()
}

/// The line and the first quoted name of each site in `source`.
fn sites(path: &str, source: &str) -> Vec<(u64, String)> {
  let output = run(&[(path, source)], ".", "json", false);
  let found = findings(&output);
  assert_eq!(output.status.code(), Some(i32::from(!found.is_empty())), "{output:?}");
  found.into_iter().map(|(_, line, message)| (line, message.split('`').nth(1).unwrap().to_string())).collect()
}

fn site(line: u64, name: &str) -> (u64, String) {
  (line, name.to_string())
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
fn constructors_of_the_renamed_state_error_are_found_outside_the_stream_crates() {
  let source = "fn f() {
  IllegalStateError::new(a);
  vec![error::IllegalStateError::new(a)];
}
";
  let expected = [site(2, "IllegalStateError::new"), site(3, "IllegalStateError::new")];
  assert_eq!(sites("crates/actor/kernel/src/a.rs", source), expected);
  assert_eq!(sites("crates/x/src/stream/a.rs", source), expected);
  assert_eq!(sites("crates/stream/kernel/src/a.rs", source), []);
  let exception = "fn f() { IllegalStateException::new(a); }\n";
  assert_eq!(sites("crates/stream/kernel/src/a.rs", exception), [site(1, "IllegalStateException::new")]);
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
  for exempt in [
    "crates/actor/testkit/src/event_filter/cause_hierarchy.rs",
    "crates/actor-testkit/bundle/src/event_filter/cause_hierarchy.rs",
  ] {
    assert_eq!(sites(exempt, &source), [site(2, "IllegalStateException::new")], "{exempt}");
  }
  assert_eq!(sites("crates/x/src/event_filter/cause_hierarchy.rs", &source).len(), 2);
}

#[test]
fn each_site_fails_the_run_and_is_annotated_by_no_warning() {
  let failed = run(&[(SOURCE, TAG)], ".", "text", true);
  assert_eq!(failed.status.code(), Some(1), "{failed:?}");
  assert_eq!(stderr(&failed), "");
  let text = String::from_utf8(failed.stdout).unwrap();
  assert!(text.contains(&format!("{SOURCE}:1:")) && text.contains(TAG_MESSAGE), "{text}");

  let clean = run(&[(SOURCE, "struct A;\n")], ".", "text", true);
  assert_eq!(clean.status.code(), Some(0), "{clean:?}");
  assert_eq!(stderr(&clean), "");
}
