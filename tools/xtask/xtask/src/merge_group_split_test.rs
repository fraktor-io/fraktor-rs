// SPDX-License-Identifier: Apache-2.0
//! The split and its broken versions on a small workspace, read by the real `cargo --unit-graph`.
use std::path::Path;

use tempfile::TempDir;

use super::*;

#[path = "../../tests/merge_group_split/workspace.rs"]
mod workspace;

struct Fixture {
  root:  TempDir,
  today: Graph,
}

impl Fixture {
  fn new(root: TempDir) -> Self {
    let today = read(root.path(), &owned(TODAY));
    Self { root, today }
  }

  fn graph(&self, args: &[String]) -> Graph {
    read(self.root.path(), args)
  }

  fn selections(&self) -> Selections {
    select(&self.today, &self.graph(&owned(EVERY_LIB)))
  }

  fn parts(&self, selections: &Selections) -> Parts {
    Parts {
      first:    self.graph(&shard_args(&selections.first)),
      second:   self.graph(&shard_args(&selections.second)),
      examples: self.graph(&owned(EXAMPLES)),
    }
  }

  fn judge(&self, parts: &Parts) -> Result<String> {
    judge(&self.today, parts, &[])
  }
}

fn read(root: &Path, args: &[String]) -> Graph {
  let target_dir = tempfile::tempdir().unwrap();
  let mut command = graph_command(args, target_dir.path());
  command.current_dir(root).env("CARGO_NET_OFFLINE", "true");
  Graph::parse(&output(command, "cargo --unit-graph").unwrap()).unwrap()
}

fn words(text: &str) -> Vec<String> {
  text.split(' ').map(str::to_owned).collect()
}

/// The verdict of a rejected split, and its lines without the features.
fn rejected(result: Result<String>) -> (String, Vec<String>) {
  let error = result.unwrap_err();
  let mut lines = error.lines();
  let verdict = lines.next().unwrap().split(": ").nth(1).unwrap().to_owned();
  (verdict, lines.map(|line| line.trim().split(" features ").next().unwrap().to_owned()).collect())
}

#[test]
fn both_shards_build_what_the_workspace_builds() {
  let fixture = Fixture::new(workspace::workspace());
  let selections = fixture.selections();
  assert_eq!(selections.first, words("--workspace --exclude held --lib --test c_first"));
  assert_eq!(selections.second, words("--workspace --test a_only --test b_first --test integration"));
  assert_eq!(selections.unsupported, [""; 0]);
  let line = fixture.judge(&fixture.parts(&selections)).unwrap();
  assert!(line.starts_with("merge-group-split: Complete: "), "{line}");
  assert!(line.contains("7 test executables (3 and 4), 0 missing, 0 extra, 0 built twice, 0 unsupported"), "{line}");
}

/// As in a new crate. `cargo test` also builds such a library without its unit tests, for doctests.
#[test]
fn a_library_that_only_its_unit_tests_use_is_built() {
  let root = workspace::workspace();
  let members = "[workspace]\nresolver = \"2\"\nmembers = [\"held\", \"plain\", \"wide\", \"fresh\"]\n";
  workspace::write(root.path(), "Cargo.toml", members);
  let manifest = "[package]\nname = \"fresh\"\nversion = \"0.1.0\"\nedition = \"2021\"\n";
  workspace::write(root.path(), "fresh/Cargo.toml", manifest);
  workspace::write(root.path(), "fresh/src/lib.rs", "#[test]\nfn unit() {}\n");
  workspace::lock(root.path());
  let fixture = Fixture::new(root);
  let line = fixture.judge(&fixture.parts(&fixture.selections())).unwrap();
  assert!(line.starts_with("merge-group-split: Complete: "), "{line}");
  assert!(line.contains("8 test executables (4 and 4), 0 missing, 0 extra, "), "{line}");
}

#[test]
fn a_dropped_name_is_missing() {
  let fixture = Fixture::new(workspace::workspace());
  let mut selections = fixture.selections();
  assert_eq!(selections.first.split_off(selections.first.len() - 2), ["--test", "c_first"]);
  let (verdict, lines) = rejected(fixture.judge(&fixture.parts(&selections)));
  assert_eq!((verdict.as_str(), lines), ("Missing", vec!["missing: wide c_first (test, test)".to_owned()]));
}

#[test]
fn a_name_in_both_shards_is_built_twice() {
  let fixture = Fixture::new(workspace::workspace());
  let mut selections = fixture.selections();
  selections.first.extend(words("--test b_first"));
  let (verdict, lines) = rejected(fixture.judge(&fixture.parts(&selections)));
  assert_eq!((verdict.as_str(), lines), ("BuiltTwice", vec!["built twice: plain b_first (test, test)".to_owned()]));
}

#[test]
fn forgotten_examples_are_missing() {
  let fixture = Fixture::new(workspace::workspace());
  let mut parts = fixture.parts(&fixture.selections());
  parts.examples = Graph::parse(r#"{"version": 1, "units": []}"#).unwrap();
  let (verdict, lines) = rejected(fixture.judge(&parts));
  assert_eq!((verdict.as_str(), lines), ("Missing", vec!["missing: wide demo (example, build)".to_owned()]));
}

#[test]
fn a_library_without_unit_tests_is_extra_when_not_excluded() {
  let fixture = Fixture::new(workspace::workspace());
  let mut selections = fixture.selections();
  assert_eq!(selections.first.drain(1..3).collect::<Vec<_>>(), ["--exclude", "held"]);
  let (verdict, lines) = rejected(fixture.judge(&fixture.parts(&selections)));
  assert_eq!((verdict.as_str(), lines), ("Extra", vec!["extra: held held (lib, test)".to_owned()]));
}

#[test]
fn examples_built_as_tests_are_extra_and_missing() {
  let fixture = Fixture::new(workspace::workspace());
  let mut parts = fixture.parts(&fixture.selections());
  parts.examples = fixture.graph(&words("test --workspace --examples --no-run"));
  let (verdict, lines) = rejected(fixture.judge(&parts));
  assert_eq!(verdict, "Extra");
  assert_eq!(lines, ["missing: wide demo (example, build)", "extra: wide demo (example, test)"]);
}

#[test]
fn a_package_selection_builds_other_features() {
  let fixture = Fixture::new(workspace::workspace());
  let mut selections = fixture.selections();
  // Without `wide` in the selection nothing turns on `held/extra`.
  selections.second = words("-p held -p plain --test a_only --test b_first --test integration");
  let error = fixture.judge(&fixture.parts(&selections)).unwrap_err();
  assert!(error.starts_with("merge-group-split: Extra: "), "{error}");
  assert!(!error.contains("missing: held held "), "shard 1 still builds it with the feature: {error}");
  assert!(error.contains("\n  extra: held held (lib, build) features []"), "{error}");
  for suite in ["held a_only", "held integration", "plain b_first", "plain integration"] {
    assert!(error.contains(&format!("\n  extra: {suite} (test, test)")), "extra {suite}: {error}");
    assert!(error.contains(&format!("\n  missing: {suite} (test, test)")), "missing {suite}: {error}");
  }
}

#[test]
fn an_empty_graph_is_not_accepted() {
  let empty = || Graph::parse(r#"{"version": 1, "units": [], "roots": []}"#).unwrap();
  let parts = Parts { first: empty(), second: empty(), examples: empty() };
  let (verdict, lines) = rejected(judge(&empty(), &parts, &[]));
  assert_eq!((verdict.as_str(), lines), ("Empty", vec![]));
}

#[test]
fn the_tests_of_a_binary_are_unsupported() {
  let root = workspace::workspace();
  workspace::write(root.path(), "wide/src/bin/tool.rs", "fn main() {}\n#[test]\nfn t() {}\n");
  let fixture = Fixture::new(root);
  let selections = fixture.selections();
  let (verdict, lines) = rejected(judge(&fixture.today, &fixture.parts(&selections), &selections.unsupported));
  assert_eq!(verdict, "Unsupported");
  assert!(lines.contains(&"unsupported: wide tool (bin, test)".to_owned()), "{lines:?}");
  assert!(lines.contains(&"missing: wide tool (bin, test)".to_owned()), "{lines:?}");
}

#[test]
fn another_form_of_the_unit_graph_is_an_error() {
  let error = |text: &str| Graph::parse(text).err().unwrap();
  assert_eq!(error(r#"{"version": 2, "units": []}"#), "unit graph: version 2 is not 1, the one form this check reads");
  assert_eq!(error("{}"), "unit graph: version null is not 1, the one form this check reads");
  assert!(error(r#"{"version": 1, "units": [{"pkg_id": "a"}]}"#).starts_with("unit graph: units: missing field"));
  assert!(error("").starts_with("unit graph: "));
}

#[test]
fn only_the_unit_graph_process_gets_rustc_bootstrap() {
  let bootstrap = |command: &Command| command.get_envs().any(|(name, _)| name == "RUSTC_BOOTSTRAP");
  assert!(bootstrap(&graph_command(&owned(TODAY), Path::new("/tmp/graph"))));
  for args in [EXAMPLES, PORT_CONTRACT, TRACING] {
    assert!(!bootstrap(&cargo(args)), "{args:?}");
  }
  let selection = words("--workspace --lib");
  assert!(!bootstrap(&cargo(&nextest_list_args(&selection))));
  assert!(!bootstrap(&cargo(&nextest_run_args(&selection, "full", ""))));
}

#[test]
fn the_scope_narrows_the_run_and_not_the_build() {
  let selection = words("--workspace --test integration");
  let full = words("nextest run --locked --workspace --test integration --fail-fast --retries 0 --no-tests=pass");
  assert_eq!(nextest_run_args(&selection, "full", "fraktor-actor"), full);
  assert_eq!(nextest_run_args(&selection, "selected", ""), full);
  let mut selected = full.clone();
  selected.extend(owned(&["-E", "package(fraktor-actor-kernel) | package(fraktor-actor)"]));
  assert_eq!(nextest_run_args(&selection, "selected", "fraktor-actor-kernel,fraktor-actor"), selected);
}

#[test]
fn feature_tests_run_only_on_shard_one_when_full_or_fraktor_actor_affected() {
  assert!(needs_feature_tests(Shard::First, "full", ""));
  assert!(needs_feature_tests(Shard::First, "selected", "fraktor-actor-kernel,fraktor-actor"));
  assert!(!needs_feature_tests(Shard::First, "selected", "fraktor-config-kernel-domain"));
  assert!(!needs_feature_tests(Shard::Second, "full", ""));
  assert!(!needs_feature_tests(Shard::Second, "selected", "fraktor-actor"));
}

#[test]
fn listed_executables_are_compared_by_name() {
  let suite = |status: &str, name: &str| {
    format!(r#""{name}": {{"package-name": "p", "kind": "test", "binary-name": "{name}", "status": "{status}"}}"#)
  };
  let list = |suites: &[String]| format!(r#"{{"test-count": 3, "rust-suites": {{{}}}}}"#, suites.join(","));
  let (listed, tests) = listed_suites(&list(&[suite("listed", "a"), suite("listed", "b")])).unwrap();
  assert_eq!(tests, 3);
  let planned = |names: &[&str]| names.iter().map(|name| ("p".to_owned(), "test", (*name).to_owned())).collect();
  assert_eq!(check_listed(&planned(&["a", "b"]), &listed), Ok(()));
  assert_eq!(
    check_listed(&planned(&["b", "c"]), &listed).unwrap_err(),
    "nextest lists other test executables than the unit graph\n  not listed by nextest: p c (test)\n  not in the unit \
     graph: p a (test)"
  );
  assert_eq!(listed_suites(&list(&[suite("skipped", "a")])).unwrap_err(), "nextest list: a is \"skipped\", not listed");
}

#[test]
fn a_shard_is_one_of_two() {
  assert_eq!(parse_shard("1/2"), Ok(Shard::First));
  assert_eq!(parse_shard("2/2"), Ok(Shard::Second));
  for part in ["0/2", "3/2", "1/3", "1/1", "1", ""] {
    assert_eq!(parse_shard(part), Err(format!("merge-group shard {part:?} is neither 1/2 nor 2/2")));
  }
}

#[test]
fn a_long_list_of_units_is_cut() {
  let lines = fault_lines("missing", (10..35).map(|n| n.to_string()).collect());
  assert_eq!(lines.lines().count(), 22);
  assert!(lines.ends_with("\n  missing: 29\n  missing: and 5 more"), "{lines}");
}
