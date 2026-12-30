// SPDX-License-Identifier: Apache-2.0
//! The split and its broken versions on a small workspace, read by the real `cargo --unit-graph`.
use std::path::Path;

use tempfile::TempDir;

use super::*;

#[path = "../../tests/merge_group_split/workspace.rs"]
mod workspace;

struct Fixture {
  root:      TempDir,
  workspace: Workspace,
}

impl Fixture {
  fn new(root: TempDir) -> Self {
    let [today, every_lib, examples] = [TODAY, EVERY_LIB, EXAMPLES].map(|args| read(root.path(), &owned(args)));
    Self { root, workspace: Workspace { today, every_lib, examples } }
  }

  fn selections(&self, count: ShardCount) -> Selections {
    select(&self.workspace.today, &self.workspace.every_lib, count)
  }

  fn halves(&self) -> Vec<Selection> {
    self.selections(ShardCount::Two).shards
  }

  fn judge(&self, shards: &[Selection]) -> Result<String> {
    judge(&self.workspace, &self.graphs(shards), &[])
  }

  fn graphs(&self, shards: &[Selection]) -> Vec<Graph> {
    shards
      .iter()
      .map(|selection| match shard_args(selection) {
        | args if args.is_empty() => Graph::default(),
        | args => read(self.root.path(), &args),
      })
      .collect()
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
  let Selections { shards, unsupported } = fixture.selections(ShardCount::Two);
  assert_eq!(shards, [
    words("--workspace --exclude held --lib --test c_first"),
    words("--workspace --test a_only --test b_first --test integration"),
  ]);
  assert!(unsupported.is_empty());
  let line = fixture.judge(&shards).unwrap();
  assert!(line.starts_with("merge-group-split: Complete: 2 shards, "), "{line}");
  assert!(line.contains("7 test executables (3 + 4), 0 missing, 0 extra, 0 built twice, 0 unsupported"), "{line}");
}

/// `integration` of `held` and of `plain` go to two shards, and each leaves the other package out.
/// The names of the small workspace do not fill all shards.
#[test]
fn more_shards_build_what_the_workspace_builds() {
  let fixture = Fixture::new(workspace::workspace());
  let (held, plain) =
    (words("--workspace --exclude plain --test integration"), words("--workspace --exclude held --test integration"));
  let libs = || words("--workspace --exclude held --lib");
  let nothing = Selection::new;
  for (count, expected, suites) in [
    (
      ShardCount::Four,
      vec![libs(), words("--workspace --test a_only --test b_first --test c_first"), held.clone(), plain.clone()],
      "2 + 3 + 1 + 1",
    ),
    (
      ShardCount::Eight,
      vec![
        libs(),
        words("--workspace --test a_only --test b_first"),
        nothing(),
        words("--workspace --test c_first"),
        nothing(),
        plain,
        held,
        nothing(),
      ],
      "2 + 2 + 0 + 1 + 0 + 1 + 1 + 0",
    ),
  ] {
    let selections = fixture.selections(count);
    assert_eq!(selections.shards, expected, "{count:?}");
    let line = fixture.judge(&selections.shards).unwrap();
    assert!(line.contains(&format!("7 test executables ({suites}), 0 missing, 0 extra, 0 built twice")), "{line}");
  }
}

#[test]
fn a_dropped_shard_is_missing() {
  let fixture = Fixture::new(workspace::workspace());
  for (dropped, missing) in [(2, "held"), (3, "plain")] {
    let mut shards = fixture.selections(ShardCount::Four).shards;
    shards[dropped].clear();
    let (verdict, lines) = rejected(fixture.judge(&shards));
    assert_eq!((verdict.as_str(), lines), ("Missing", vec![format!("missing: {missing} integration (test, test)")]));
  }
}

#[test]
fn a_package_that_an_integration_shard_does_not_leave_out_is_built_twice() {
  let fixture = Fixture::new(workspace::workspace());
  let mut shards = fixture.selections(ShardCount::Four).shards;
  assert_eq!(shards[3].drain(1..3).collect::<Vec<_>>(), ["--exclude", "held"]);
  let (verdict, lines) = rejected(fixture.judge(&shards));
  assert_eq!((verdict.as_str(), lines), ("BuiltTwice", vec!["built twice: held integration (test, test)".to_owned()]));
}

/// `cargo nextest run` without a selection runs the whole workspace.
#[test]
fn a_shard_without_a_target_has_no_call() {
  assert_eq!(shard_args(&Selection::new()), [""; 0]);
  assert!(graphs(&[Vec::new()]).unwrap()[0].units.is_empty());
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
  for (count, suites) in [(ShardCount::Two, "4 + 4"), (ShardCount::Four, "3 + 3 + 1 + 1")] {
    let line = fixture.judge(&fixture.selections(count).shards).unwrap();
    assert!(line.starts_with("merge-group-split: Complete: "), "{line}");
    assert!(line.contains(&format!("8 test executables ({suites}), 0 missing, 0 extra, ")), "{line}");
  }
}

#[test]
fn a_dropped_name_is_missing() {
  let fixture = Fixture::new(workspace::workspace());
  let mut shards = fixture.halves();
  assert_eq!(shards[0].split_off(4), ["--test", "c_first"]);
  let (verdict, lines) = rejected(fixture.judge(&shards));
  assert_eq!((verdict.as_str(), lines), ("Missing", vec!["missing: wide c_first (test, test)".to_owned()]));
}

#[test]
fn a_name_in_both_shards_is_built_twice() {
  let fixture = Fixture::new(workspace::workspace());
  let mut shards = fixture.halves();
  shards[0].extend(words("--test b_first"));
  let (verdict, lines) = rejected(fixture.judge(&shards));
  assert_eq!((verdict.as_str(), lines), ("BuiltTwice", vec!["built twice: plain b_first (test, test)".to_owned()]));
}

#[test]
fn forgotten_examples_are_missing() {
  let mut fixture = Fixture::new(workspace::workspace());
  fixture.workspace.examples = Graph::default();
  let (verdict, lines) = rejected(fixture.judge(&fixture.halves()));
  assert_eq!((verdict.as_str(), lines), ("Missing", vec!["missing: wide demo (example, build)".to_owned()]));
}

#[test]
fn a_library_without_unit_tests_is_extra_when_not_excluded() {
  let fixture = Fixture::new(workspace::workspace());
  let mut shards = fixture.halves();
  assert_eq!(shards[0].drain(1..3).collect::<Vec<_>>(), ["--exclude", "held"]);
  let (verdict, lines) = rejected(fixture.judge(&shards));
  assert_eq!((verdict.as_str(), lines), ("Extra", vec!["extra: held held (lib, test)".to_owned()]));
}

#[test]
fn examples_built_as_tests_are_extra_and_missing() {
  let mut fixture = Fixture::new(workspace::workspace());
  fixture.workspace.examples = read(fixture.root.path(), &words("test --workspace --examples --no-run"));
  let (verdict, lines) = rejected(fixture.judge(&fixture.halves()));
  assert_eq!(verdict, "Extra");
  assert_eq!(lines, ["missing: wide demo (example, build)", "extra: wide demo (example, test)"]);
}

#[test]
fn a_package_selection_builds_other_features() {
  let fixture = Fixture::new(workspace::workspace());
  let mut shards = fixture.halves();
  // Without `wide` in the selection nothing turns on `held/extra`.
  shards[1] = words("-p held -p plain --test a_only --test b_first --test integration");
  let error = fixture.judge(&shards).unwrap_err();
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
  let workspace = Workspace { today: empty(), every_lib: empty(), examples: empty() };
  let (verdict, lines) = rejected(judge(&workspace, &[empty(), empty()], &[]));
  assert_eq!((verdict.as_str(), lines), ("Empty", vec![]));
}

#[test]
fn the_tests_of_a_binary_are_unsupported() {
  let root = workspace::workspace();
  workspace::write(root.path(), "wide/src/bin/tool.rs", "fn main() {}\n#[test]\nfn t() {}\n");
  let fixture = Fixture::new(root);
  let Selections { shards, unsupported } = fixture.selections(ShardCount::Two);
  let (verdict, lines) = rejected(judge(&fixture.workspace, &fixture.graphs(&shards), &unsupported));
  assert_eq!(verdict, "Unsupported");
  assert!(lines.contains(&"unsupported: wide tool (other)".to_owned()), "{lines:?}");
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
  assert!(needs_feature_tests(Shard::FIRST, "full", ""));
  assert!(needs_feature_tests(Shard::FIRST, "selected", "fraktor-actor-kernel,fraktor-actor"));
  assert!(!needs_feature_tests(Shard::FIRST, "selected", "fraktor-remote-domain"));
  for shard in shards(ShardCount::Sixteen).skip(1) {
    assert!(!needs_feature_tests(shard, "full", ""));
    assert!(!needs_feature_tests(shard, "selected", "fraktor-actor"));
  }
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
fn a_shard_is_one_of_an_accepted_number() {
  for count in ShardCount::ALL {
    for shard in shards(count) {
      assert_eq!(parse_shard(&format!("{}/{}", shard.number(), count.number())), Ok((shard, count)));
    }
  }
  for part in [
    "0/2", "3/2", "5/4", "17/16", "1/0", "1/1", "1/3", "1/6", "1/32", "01/4", "1/04", "+1/4", "1", "/4", "1/", "1/4/4",
    " 1/4", "",
  ] {
    let error = format!("shard {part:?} is not K/N with N one of 2, 4, 8, 16 and K from 1 to N");
    assert_eq!(parse_shard(part), Err(error));
  }
}

/// `fraktor-examples` and `fraktor-stream` build other units apart from each other.
#[test]
fn a_package_without_a_row_has_a_slot() {
  assert_eq!(integration_slot("fraktor-examples"), integration_slot("fraktor-stream"));
  assert_eq!(integration_slot("fraktor-stream-testkit"), 3);
  assert_eq!(integration_slot("held"), first_byte("held"));
}

#[test]
fn a_long_list_of_units_is_cut() {
  let lines = fault_lines("missing", (10..35).map(|n| n.to_string()).collect());
  assert_eq!(lines.lines().count(), 22);
  assert!(lines.ends_with("\n  missing: 29\n  missing: and 5 more"), "{lines}");
}
