// SPDX-License-Identifier: Apache-2.0
use std::{fs, path::Path};

use serde_json::{json, Value};
use tempfile::TempDir;

use super::{parse_args, report::WorkspaceReport, scan, trace::is_mutant_name};

const SPEC: &str = "crates/demo/kernel/specs/impl/door_impl.qnt";

/// `Jammed` hides in comments, and `Mode` is reached only through a record and a map.
const DOOR: &str = r#"
module door {
  // type Ghost = Jammed | Lost
  /* type Phase = Jammed */
  type Phase =
    | Closed // closed first
    | Open(int)
    | Locked
  type Mode = Quiet | Loud
  type State = { phase: Phase, modes: int -> Mode }
  type Unused = Never | Used
  type Action = Init | Push(int) | Lock
  var state: State
  var lastAction: Action
  action step = any { push, lock }
}
"#;

fn door_state(phase: &Value, mode: &str, action: &str) -> Value {
  json!({
    "#meta": { "index": 0 },
    "mbt::nondetPicks": { "phase": { "tag": "Some", "value": { "tag": "Locked", "value": { "#tup": [] } } } },
    "state": { "phase": phase, "modes": { "#map": [[{ "#bigint": "1" }, { "tag": mode, "value": { "#tup": [] } }]] } },
    "lastAction": { "tag": action, "value": { "#tup": [] } },
  })
}

fn variant(name: &str) -> Value {
  json!({ "tag": name, "value": { "#tup": [] } })
}

struct Fixture {
  root:    TempDir,
  entries: serde_json::Map<String, Value>,
}

impl Fixture {
  fn new(spec: &str, text: &str) -> Self {
    let fixture = Self { root: tempfile::tempdir().expect("a directory"), entries: serde_json::Map::new() };
    fixture.write(spec, text);
    fixture
  }

  fn write(&self, path: &str, text: &str) {
    let path = self.root.path().join(path);
    fs::create_dir_all(path.parent().expect("a parent")).expect("a directory");
    fs::write(path, text).expect("a file");
  }

  fn trace(&mut self, id: &str, spec: &str, document: &Value) {
    let path = format!("itf-cache/traces/{id}.itf.json");
    self.write(&path, &document.to_string());
    self.entries.insert(id.to_owned(), json!({ "spec": spec, "trace": path, "kind": "run", "init": "init" }));
  }

  fn scan(&self) -> WorkspaceReport {
    self.scan_at(None).expect("a report")
  }

  fn scan_at(&self, filter: Option<&str>) -> Result<WorkspaceReport, String> {
    let manifest = json!({ "schema_version": 1, "entries": self.entries });
    self.write("itf-cache/manifest.json", &manifest.to_string());
    scan(self.root.path(), filter)
  }
}

fn complete_door() -> Fixture {
  let mut fixture = Fixture::new(SPEC, DOOR);
  let open = json!({ "tag": "Open", "value": { "#bigint": "2" } });
  let bundle = json!({ "format": "fraktor-itf-bundle-v1", "traces": [
    { "states": [door_state(&variant("Closed"), "Quiet", "Init"), door_state(&open, "Loud", "Push")] },
    { "states": [door_state(&variant("Locked"), "Loud", "Lock")] },
  ] });
  fixture.trace("door_impl/init", SPEC, &bundle);
  fixture
}

#[test]
fn full_coverage_has_no_misses() {
  let report = complete_door().scan();
  let spec = &report.specs[0];
  assert_eq!((spec.state_variants_declared, spec.state_variants_reached), (5, 5));
  assert_eq!((spec.actions_declared, spec.actions_fired), (3, 3));
  assert_eq!((spec.state_coverage_pct, spec.action_coverage_pct), (Some(100.0), Some(100.0)));
  assert!(spec.unreached_state_variants.is_empty() && spec.unfired_actions.is_empty(), "{spec:?}");
  assert!(!report.to_text().contains(SPEC), "a spec without a miss is only in the totals");
}

#[test]
fn an_unreached_state_variant_is_named() {
  let mut fixture = Fixture::new(SPEC, DOOR);
  let states = [
    door_state(&variant("Closed"), "Quiet", "Init"),
    door_state(&variant("Open"), "Loud", "Push"),
    door_state(&variant("Closed"), "Loud", "Lock"),
  ];
  fixture.trace("door_impl/init", SPEC, &json!({ "states": states }));
  let report = fixture.scan();
  let spec = &report.specs[0];
  assert_eq!(spec.unreached_state_variants, ["Phase::Locked"], "a nondeterministic pick is no state");
  assert_eq!(spec.state_coverage_pct, Some(80.0));
  assert_eq!(spec.action_coverage_pct, Some(100.0));
  assert!(report.to_text().contains("unreached states: Phase::Locked"), "{}", report.to_text());
}

#[test]
fn an_unfired_action_is_named() {
  let mut fixture = Fixture::new(SPEC, DOOR);
  let states = [
    door_state(&variant("Closed"), "Quiet", "Init"),
    door_state(&variant("Open"), "Loud", "Push"),
    door_state(&variant("Locked"), "Loud", "Push"),
  ];
  fixture.trace("door_impl/init", SPEC, &json!({ "states": states }));
  let report = fixture.scan();
  let spec = &report.specs[0];
  assert_eq!(spec.unfired_actions, ["Lock"]);
  assert_eq!(spec.action_coverage_pct, Some(66.6));
  assert_eq!(spec.state_coverage_pct, Some(100.0));
  assert!(report.to_text().contains("unfired actions: Lock"), "{}", report.to_text());
}

#[test]
fn a_variant_only_in_a_mutant_trace_is_not_reached() {
  let mut fixture = Fixture::new(SPEC, DOOR);
  let correct = [door_state(&variant("Closed"), "Quiet", "Init"), door_state(&variant("Open"), "Loud", "Push")];
  let broken = [door_state(&variant("Locked"), "Loud", "Lock")];
  fixture.trace("door_impl/init", SPEC, &json!({ "states": correct }));
  fixture.trace("door_impl/mutant/LocksOpenDoor", SPEC, &json!({ "states": broken }));
  let report = fixture.scan();
  let spec = &report.specs[0];
  assert_eq!((spec.trace_count, spec.mutant_trace_count), (1, 1));
  assert_eq!(spec.unreached_state_variants, ["Phase::Locked"]);
  assert_eq!(spec.unfired_actions, ["Lock"]);
}

#[test]
fn a_mutant_is_told_by_whole_words() {
  for name in ["mutant/KeepRef", "init_mutantSharedStep", "init__brokenStep", "stepBugLooksAtNewest", "CapMutant"] {
    assert!(is_mutant_name(name), "{name}");
  }
  for name in ["startLoggersPublishesDebugTest", "infoLevelDoesNotPublishDebugTest", "init", "debugStep"] {
    assert!(!is_mutant_name(name), "{name}");
  }
}

/// Without an action variable, the actions that `any` offers are compared with `mbt::actionTaken`.
#[test]
fn a_dead_step_action_is_named_without_an_action_variable() {
  let text = r"
module door {
  var count: int
  action push(n: int): bool = count' = n
  action lock = count' = 0
  action rests = count' = count
  action turns = any { rests, all { count > 9, lock } }
  action bugSkip = count' = 7
  action step = any { { nondet n = oneOf(Set(1, 2)) push(n) }, turns, bugSkip }
}
";
  let mut fixture = Fixture::new(SPEC, text);
  let state = |action: &str| json!({ "mbt::actionTaken": action, "count": { "#bigint": "0" } });
  fixture.trace("door_impl/init", SPEC, &json!({ "states": [state("init"), state("push"), state("door::rests")] }));
  let spec = fixture.scan().specs.remove(0);
  assert_eq!(spec.unfired_actions, ["lock"]);
  assert_eq!((spec.actions_declared, spec.actions_fired), (3, 2));
  assert_eq!(spec.state_coverage_pct, None, "the state has no sum type");
}

#[test]
fn types_and_variables_of_an_import_count_when_a_trace_shows_them() {
  let main = r#"module main { import rules as r from "../interface/rules_contract" action step = r::go }"#;
  let rules =
    "module rules { type Lamp = On | Off type Idle = A | B var lamp: Set[Lamp] var idle: Idle action go = lamp }";
  let mut fixture = Fixture::new(SPEC, main);
  fixture.write("crates/demo/kernel/specs/interface/rules_contract.qnt", rules);
  fixture.trace("door_impl/init", SPEC, &json!({ "states": [{ "main::r::lamp": { "#set": [variant("On")] } }] }));
  let report = fixture.scan();
  assert_eq!(report.specs[0].unreached_state_variants, ["Lamp::Off"]);
  assert_eq!(report.specs[1].state_coverage_pct, None, "the imported spec has no trace of its own");
  let totals = serde_json::to_value(&report.workspace).expect("JSON");
  assert_eq!((&totals["specs"], &totals["specs_with_traces"]), (&json!(2), &json!(1)));
}

#[test]
fn json_has_the_documented_fields() {
  let mut fixture = complete_door();
  fixture.write("tools/demo/specs/unread.qnt", "module unread { # }");
  fixture.trace("other/x", "tools/demo/specs/unread.qnt", &json!({ "states": [{}] }));
  let text = serde_json::to_string(&fixture.scan()).expect("JSON");
  assert_eq!(text, serde_json::to_string(&fixture.scan()).expect("JSON"), "the report is deterministic");
  let value: Value = serde_json::from_str(&text).expect("JSON");
  assert_eq!(value["schema_version"], 1);
  assert_eq!(value["workspace"]["specs_unparsed"], 1);
  assert_eq!(value["crates"][0]["crate"], "crates/demo/kernel");
  assert_eq!(value["crates"][0]["state_coverage_pct"], 100.0);
  let expected = json!({
    "spec_path": SPEC, "crate": "crates/demo/kernel", "trace_count": 1, "mutant_trace_count": 0,
    "state_variants_declared": 5, "state_variants_reached": 5, "state_coverage_pct": 100.0,
    "unreached_state_variants": [], "action_source": "variable", "actions_declared": 3, "actions_fired": 3,
    "action_coverage_pct": 100.0, "unfired_actions": [], "error": null,
  });
  assert_eq!(value["specs"][0], expected);
  assert!(value["specs"][1]["error"].is_string(), "{}", value["specs"][1]);
}

#[test]
fn a_path_selects_specs_and_a_bad_cache_is_an_error() {
  let mut fixture = complete_door();
  fixture.write("tools/demo/specs/other.qnt", "module other { var x: int }");
  let selected = fixture.scan_at(Some("./crates/demo")).expect("a report");
  assert_eq!(selected.specs.iter().map(|spec| spec.spec_path.as_str()).collect::<Vec<_>>(), [SPEC]);
  let missing = fixture.scan_at(Some("crates/dem")).expect_err("no such directory");
  assert_eq!(missing, "no `.qnt` spec at or below `crates/dem`");
  fixture.trace("door_impl/empty", SPEC, &json!({ "states": [] }));
  let empty = fixture.scan_at(None).expect_err("a trace without a state");
  assert_eq!(empty, "`itf-cache/traces/door_impl/empty.itf.json` holds no state");
}

#[test]
fn arguments_are_checked() {
  let parse = |args: &[&str]| parse_args(&args.iter().map(ToString::to_string).collect::<Vec<_>>());
  let options = parse(&["--json", "--path", "crates", "repo"]).expect("options");
  assert_eq!(
    (options.root.as_path(), options.path.as_deref(), options.json),
    (Path::new("repo"), Some("crates"), true)
  );
  assert_eq!(parse(&[]).expect("options").root, Path::new("."));
  for (args, message) in [
    (&["--path"][..], "usage: xtask qnt-coverage"),
    (&["--jsn"][..], "unknown option `--jsn`"),
    (&["a", "b"][..], "unexpected argument `b`"),
  ] {
    let error = parse(args).expect_err("an error");
    assert!(error.starts_with(message), "{error}");
  }
}
