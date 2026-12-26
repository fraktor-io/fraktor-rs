// SPDX-License-Identifier: Apache-2.0
//! `xtask qnt-coverage --pekko-specs` on a small repository with a small checkout of Pekko (#3006).

use std::{
  fs,
  process::{Command, Output},
};

use serde_json::{json, Value};
use tempfile::TempDir;

const XTASK: &str = env!("CARGO_BIN_EXE_xtask");
const HUB: &str = "stream-tests/src/test/scala/org/apache/pekko/stream/HubSpec.scala";
const TIMER: &str = "actor-tests/src/test/scala/org/apache/pekko/actor/TimerSpec.scala";
const TYPED_TIMER: &str = "actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/TimerSpec.scala";
const TYPED_ACTOR: &str = "actor-tests/src/test/scala/org/apache/pekko/actor/TypedActorSpec.scala";
const COMMIT: &str = "9fbd2283b1cf701c90a1223bf621942c191db61f";

const HUB_SOURCE: &str = r#"class HubSpec {
  "A MergeHub" must {
    "merge" in {
      run()
    }
    "complete" in {
      run()
    }
  }
}
"#;

struct Repo(TempDir);

impl Repo {
  /// Two crates, four `*Spec` tests, and one spec of version 0.2.0, one from before it, and one
  /// that is not an `interface`.
  fn new() -> Self {
    let repo = Self(tempfile::tempdir().expect("a directory"));
    let node = |id: &str, kind: &str, status: &str, owner: &str| {
      format!("- id: {id}\n  kind: {kind}\n  status: {status}\n  rust:\n    crate: {owner}\n    test_file: null\n")
    };
    repo.write(
      "ledger/nodes.yaml",
      &[
        "nodes:\n".to_owned(),
        node(HUB, "test", "green", "fraktor-stream"),
        node(TYPED_TIMER, "test", "unported", "null"),
        node(TIMER, "test", "red", "fraktor-actor"),
        node(TYPED_ACTOR, "test", "do_not_port", "null"),
        node("actor-tests/src/test/scala/FixtureSpec.scala", "fixture", "not_built", "null"),
        node("actor-tests/src/test/java/FooTest.java", "test", "unported", "null"),
      ]
      .concat(),
    );
    repo.write(
      "crates/stream/specs/interface/hub_contract.qnt",
      &format!(
        "// SPDX-License-Identifier: Apache-2.0\n// spec-kind: interface\n// spec-version: 0.2.0\n// Pekko \
         {COMMIT}\n// spec: {HUB}:3-4\n// Differences: none, see {TYPED_TIMER}:1\nmodule hub_contract {{\n  // Pekko \
         {COMMIT} {HUB}:5\n  pure val A = 1\n}}\n"
      ),
    );
    repo.write(
      "crates/actor/specs/interface/timer.qnt",
      "// spec-kind: interface\n// actor/TimerSpec.scala:12 and TimerSpec.scala:3, GoneSpec.scala:1\nmodule timer {}\n",
    );
    repo.write(
      "crates/actor/specs/impl/timer_impl.qnt",
      &format!("// spec-kind: impl\n// {TYPED_TIMER}:1\nmodule timer_impl {{}}\n"),
    );
    repo
  }

  fn write(&self, path: &str, text: &str) {
    let path = self.0.path().join(path);
    fs::create_dir_all(path.parent().expect("a parent")).expect("a directory");
    fs::write(path, text).expect("a file");
  }

  fn run(&self, args: &[&str]) -> Output {
    let mut command = Command::new(XTASK);
    command.env_remove("PEKKO_ORIGINAL_ROOT").args(["qnt-coverage", "--pekko-specs"]).args(args);
    command.arg(self.0.path()).output().expect("run xtask qnt-coverage")
  }

  fn json(&self, args: &[&str]) -> Value {
    serde_json::from_str(&text(&self.run(&[&["--json"], args].concat()))).expect("JSON")
  }

  /// Why the run failed with exit code 1.
  fn error(&self, args: &[&str]) -> String {
    let output = self.run(args);
    assert_eq!((output.status.code(), output.stdout.len()), (Some(1), 0));
    String::from_utf8(output.stderr).expect("UTF-8")
  }

  /// Adds Pekko where the command looks for it. `TypedActorSpec` is gone from it.
  fn with_pekko(self) -> Self {
    self.write(&format!("pekko/{HUB}"), HUB_SOURCE);
    self.write(&format!("pekko/{TIMER}"), "class TimerSpec {\n  \"tick\" in {\n  }\n}\n");
    self.write(&format!("pekko/{TYPED_TIMER}"), "class TimerSpec {\n  val a = \"\"\"open\n");
    self
  }
}

fn text(output: &Output) -> String {
  assert_eq!(output.status.code(), Some(0), "{}", String::from_utf8_lossy(&output.stderr));
  String::from_utf8(output.stdout.clone()).expect("UTF-8")
}

fn verdicts(report: &Value) -> Vec<(&str, bool, bool)> {
  let rows = report["pekko_specs"].as_array().expect("rows");
  let flag = |row: &Value, name: &str| row[name].as_bool().expect("a flag");
  rows
    .iter()
    .map(|row| (row["pekko_spec"].as_str().expect("a path"), flag(row, "cited"), flag(row, "cited_by_provenance")))
    .collect()
}

#[test]
fn json_tells_covered_from_uncovered_specs() {
  let repo = Repo::new();
  let report = repo.json(&[]);
  // `actor/TimerSpec.scala` is in `actor-tests`; the bare name fits two files. The `impl` spec and
  // the prose of the 0.2.0 spec cover nothing.
  let expected = [(TIMER, true, false), (TYPED_ACTOR, false, false), (TYPED_TIMER, false, false), (HUB, true, true)];
  assert_eq!(verdicts(&report), expected);
  assert_eq!(
    report["workspace"],
    json!({
      "pekko_specs": 4, "do_not_port": 1, "covered": 2, "covered_by_provenance": 1, "uncovered": 1,
      "coverage_pct": 66.6, "cases": 0, "cases_covered": 0, "case_coverage_pct": null, "case_files_unreadable": 0,
    })
  );
  assert_eq!((&report["interface_specs"], &report["cases_measured"]), (&json!(2), &json!(false)));
  assert_eq!(report["pekko_specs"][3]["cited_by"], json!(["crates/stream/specs/interface/hub_contract.qnt"]));
  assert_eq!(report["pekko_specs"][3]["cases"], Value::Null);
  let group = |rows: &Value| -> Vec<(String, Value)> {
    let row = |row: &Value| (row["name"].as_str().expect("a name").to_owned(), row["coverage_pct"].clone());
    rows.as_array().expect("rows").iter().map(row).collect()
  };
  let expected = [("(no crate yet)", json!(0.0)), ("fraktor-actor", json!(100.0)), ("fraktor-stream", json!(100.0))];
  assert_eq!(group(&report["crates"]), expected.map(|(name, pct)| (name.to_owned(), pct)));
  let expected = [("actor-tests", json!(100.0)), ("actor-typed-tests", json!(0.0)), ("stream-tests", json!(100.0))];
  assert_eq!(group(&report["modules"]), expected.map(|(name, pct)| (name.to_owned(), pct)));
  let spec = "crates/actor/specs/interface/timer.qnt";
  assert_eq!(
    report["unmatched_citations"],
    json!([
      { "spec_path": spec, "cited": "GoneSpec.scala", "reason": "not_in_ledger" },
      { "spec_path": spec, "cited": "TimerSpec.scala", "reason": "ambiguous" },
    ])
  );
  assert_eq!(repo.run(&["--json"]).stdout, repo.run(&["--json"]).stdout);
}

#[test]
fn a_checkout_of_pekko_adds_the_test_cases() {
  let repo = Repo::new().with_pekko();
  let report = repo.json(&[]);
  let cases = |row: usize| report["pekko_specs"][row]["cases"].clone();
  let missed = json!([{ "name": "complete", "first_line": 6, "last_line": 8 }]);
  assert_eq!(cases(3), json!({ "total": 2, "covered": 1, "uncovered": missed }));
  // Line 12 is behind the only case.
  assert_eq!((&cases(0)["total"], &cases(0)["covered"]), (&json!(1), &json!(0)));
  assert_eq!(cases(1), json!({ "unreadable": "not in the checkout of Pekko" }));
  assert!(cases(2)["unreadable"].is_string(), "{}", cases(2));
  let all = &report["workspace"];
  assert_eq!([&all["cases"], &all["cases_covered"], &all["case_coverage_pct"], &all["case_files_unreadable"]], [
    &json!(3),
    &json!(1),
    &json!(33.3),
    &json!(1)
  ]);
  assert_eq!(report["cases_measured"], true);
}

#[test]
fn text_lists_what_is_uncovered() {
  let without = text(&Repo::new().run(&[]));
  assert!(without.contains("cases not measured"), "{without}");
  let shown = text(&Repo::new().with_pekko().run(&[]));
  let has_line = |parts: &[&str]| shown.lines().any(|line| line.split_whitespace().eq(parts.iter().copied()));
  assert!(has_line(&["fraktor-stream", "1/1", "100.0%", "1", "0", "1/2", "50.0%"]), "{shown}");
  assert!(has_line(&["workspace", "2/3", "66.6%", "1", "1", "1/3", "33.3%"]), "{shown}");
  let summary = "4 `*Spec` in the ledger: 2 covered, 1 uncovered, 1 not to be ported; 2 `interface` specs read\n";
  assert!(shown.contains(summary), "{shown}");
  assert!(shown.contains(&format!("\nuncovered `*Spec`:\n  {TYPED_TIMER}\n\n")), "{shown}");
  assert!(shown.contains(&format!("  {HUB} (1/2)\n    :6-8 complete\n")), "{shown}");
  assert!(shown.contains("timer.qnt: TimerSpec.scala (several files have this name)\n"), "{shown}");
}

#[test]
fn a_path_limits_the_specs_that_cite() {
  let repo = Repo::new();
  let report = repo.json(&["--path", "crates/stream"]);
  assert_eq!((&report["interface_specs"], &report["workspace"]["pekko_specs"]), (&json!(1), &json!(4)));
  assert_eq!(verdicts(&report).iter().filter(|row| row.1).collect::<Vec<_>>(), [&(HUB, true, true)]);
  let file = repo.json(&["--path", "./crates/actor/specs/impl/timer_impl.qnt"]);
  assert_eq!((&file["interface_specs"], &file["workspace"]["covered"]), (&json!(0), &json!(0)));
}

#[test]
fn bad_input_is_an_error() {
  let repo = Repo::new();
  assert!(repo.error(&["--path", "crates/none"]).contains("no `.qnt` spec at or below `crates/none`"));
  let missing = repo.0.path().join("missing").display().to_string();
  assert!(repo.error(&["--pekko-root", &missing]).contains("no checkout of Pekko at"));
  let other = repo.0.path().join("crates").display().to_string();
  assert!(repo.error(&["--pekko-root", &other]).contains("so it is no checkout of Pekko"));
  repo.write("ledger/nodes.yaml", "nodes: [{ id: a }]\n");
  assert!(repo.error(&[]).contains("cannot parse `ledger/nodes.yaml`"));
  let node = format!("- {{ id: {HUB}, kind: test, status: red }}\n");
  repo.write("ledger/nodes.yaml", &format!("nodes:\n{node}{node}"));
  assert!(repo.error(&[]).contains(&format!("two nodes `{HUB}`")));
  fs::remove_file(repo.0.path().join("ledger/nodes.yaml")).expect("removed");
  assert!(repo.error(&[]).contains("cannot read"));
}
