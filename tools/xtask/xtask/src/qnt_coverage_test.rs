// SPDX-License-Identifier: Apache-2.0
use std::{collections::BTreeMap, fs, path::Path};

use serde_json::{Value, json};
use tempfile::TempDir;

use super::{parse_args, report::WorkspaceReport, scan};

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
    let mut manifests: BTreeMap<&str, serde_json::Map<String, Value>> = BTreeMap::new();
    for (id, entry) in &self.entries {
      let (stem, _) = id.split_once('/').expect("a spec stem");
      manifests.entry(stem).or_default().insert(id.clone(), entry.clone());
    }
    for (stem, entries) in manifests {
      let manifest = json!({ "schema_version": 1, "entries": entries });
      self.write(&format!("itf-cache/manifests/{stem}.json"), &manifest.to_string());
    }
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

/// `Setting` is generic itself, and its payload sits behind two aliases.
#[test]
fn an_alias_keeps_its_type_argument() {
  let text = r"
module door {
  type Phase = Closed | Open
  type Mode = Quiet | Loud
  type Setting[a] = Inherited | Supplied(a)
  type Box[a] = { value: a }
  type Pair[a, b] = (Box[a], Set[Box[Setting[b]]])
  var phase: Box[Phase]
  var pair: Pair[int, Mode]
}
";
  let mut fixture = Fixture::new(SPEC, text);
  let supplied = json!({ "value": { "tag": "Supplied", "value": variant("Loud") } });
  let pair = json!({ "#tup": [{ "value": { "#bigint": "1" } }, { "#set": [supplied] }] });
  let state = json!({ "phase": { "value": variant("Closed") }, "pair": pair });
  fixture.trace("door_impl/init", SPEC, &json!({ "states": [state] }));
  let spec = fixture.scan().specs.remove(0);
  assert_eq!(spec.unreached_state_variants, ["Mode::Quiet", "Phase::Open", "Setting::Inherited"]);
  assert_eq!((spec.state_variants_declared, spec.state_variants_reached), (6, 3));
}

/// A local type and an imported type share a name. Each variable is read with its own type.
#[test]
fn equal_names_in_two_modules_stay_apart() {
  let main = r#"
module door {
  import rules as r from "../interface/rules_contract"
  type Phase = Closed | Open
  var phase: Phase
  var other: r::Phase
}
"#;
  let rules = "module rules { type Phase = Waiting | Done | Closed var phase: Phase }";
  let mut fixture = Fixture::new(SPEC, main);
  fixture.write("crates/demo/kernel/specs/interface/rules_contract.qnt", rules);
  let state = |imported: &str| json!({ "phase": variant("Open"), "other": variant("Done"), "door::rules::phase": variant(imported) });
  fixture.trace("door_impl/init", SPEC, &json!({ "states": [state("Waiting")] }));
  let spec = fixture.scan().specs.remove(0);
  assert_eq!(spec.unreached_state_variants, ["door::Phase::Closed", "rules::Phase::Closed"]);
  assert_eq!((spec.state_variants_declared, spec.state_variants_reached), (5, 3));
}

/// Two modules of one file, an open import, a re-export and an instance with constants.
#[test]
fn a_name_means_what_the_clauses_of_its_module_say() {
  let main = r#"
module rules { type Phase = Closed | Open }
module steps { import base(N = max(1, 2)).* from "../interface/base_contract" export base.* }
module door {
  import steps.*
  import rules as r
  var phase: Phase
  var ruled: r::Phase
}
module other { type Phase = Left | Right var phase: Phase }
"#;
  let base = "module base { const N: int type Phase = Waiting | Done var held: Phase }";
  let mut fixture = Fixture::new(SPEC, main);
  fixture.write("crates/demo/kernel/specs/interface/base_contract.qnt", base);
  let state = json!({ "phase": variant("Waiting"), "ruled": variant("Open"), "held": variant("Done") });
  fixture.trace("door_impl/init", SPEC, &json!({ "states": [state] }));
  fixture.entries["door_impl/init"]["main"] = json!("door");
  let spec = fixture.scan().specs.remove(0);
  assert_eq!(spec.unreached_state_variants, ["rules::Phase::Closed", "other::Phase::Left", "other::Phase::Right"]);
  assert_eq!((spec.state_variants_declared, spec.state_variants_reached), (6, 3));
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

/// The spec error stays in the report, but a cached file that is gone still fails the scan.
#[test]
fn an_unparsed_spec_does_not_hide_an_unreadable_trace() {
  let mut fixture = Fixture::new(SPEC, "module door { # }");
  fixture.trace("door_impl/init", SPEC, &json!({ "states": [{}] }));
  assert!(fixture.scan().specs[0].error.is_some());
  fixture.entries["door_impl/init"]["trace"] = json!("itf-cache/traces/gone.itf.json");
  let error = fixture.scan_at(None).expect_err("a missing trace");
  assert!(error.starts_with("cannot read `itf-cache/traces/gone.itf.json`"), "{error}");
}

#[test]
fn a_mutant_word_before_the_slash_of_an_id_counts() {
  let mut fixture = Fixture::new(SPEC, DOOR);
  let states = json!({ "states": [door_state(&variant("Closed"), "Quiet", "Init")] });
  fixture.trace("mutant_case/init", SPEC, &states);
  let spec = fixture.scan().specs.remove(0);
  assert_eq!((spec.trace_count, spec.mutant_trace_count), (0, 1));
}

/// Only one of two modules fires `Fire`, and the report says which one does not.
#[test]
fn an_action_name_of_two_types_is_reported_with_its_type() {
  let text = r"
module left { type Action = Init | Fire | Rest var lastAction: Action }
module right { type Action = Init | Fire var lastAction: Action }
";
  for (fires, other, missed) in [("left", "right", "right::Action::Fire"), ("right", "left", "left::Action::Fire")] {
    let mut fixture = Fixture::new(SPEC, text);
    let states = |names: &[&str]| {
      let states: Vec<_> = names.iter().map(|name| json!({ "lastAction": variant(name) })).collect();
      json!({ "states": states })
    };
    fixture.trace("door_impl/fires", SPEC, &states(&["Init", "Fire"]));
    fixture.trace("door_impl/other", SPEC, &states(&["Init"]));
    fixture.entries["door_impl/fires"]["main"] = json!(fires);
    fixture.entries["door_impl/other"]["main"] = json!(other);
    let report = fixture.scan();
    let mut unfired = report.specs[0].unfired_actions.clone();
    unfired.sort();
    assert_eq!(unfired, ["Rest", missed]);
    assert!(report.to_text().contains(missed), "{}", report.to_text());
  }
}

/// `kinds` is imported for a type only, so no trace has its `lastAction`.
#[test]
fn an_imported_action_variable_counts_only_when_a_trace_shows_it() {
  let main = r#"
module door {
  import kinds.Lamp from "../interface/kinds_contract"
  var lamp: Lamp
  action push = lamp' = lamp
  action lock = lamp' = lamp
  action step = any { push, lock }
}
"#;
  let kinds = r"
module kinds {
  type Lamp = On | Off
  type Mode = Quiet | Loud
  type Action = Go(Mode) | Stop
  var mode: Mode
  var lastAction: Action
}
";
  let mut fixture = Fixture::new(SPEC, main);
  fixture.write("crates/demo/kernel/specs/interface/kinds_contract.qnt", kinds);
  let hidden = json!({ "mbt::actionTaken": "push", "lamp": variant("On") });
  fixture.trace("door_impl/init", SPEC, &json!({ "states": [hidden] }));
  let spec = fixture.scan().specs.remove(0);
  assert_eq!(serde_json::to_value(spec.action_source).expect("JSON"), "action_taken");
  assert_eq!(spec.unfired_actions, ["lock"]);

  let go = json!({ "tag": "Go", "value": variant("Loud") });
  let shown = json!({ "lamp": variant("On"), "mode": variant("Quiet"), "lastAction": go });
  fixture.trace("door_impl/init", SPEC, &json!({ "states": [shown] }));
  let spec = fixture.scan().specs.remove(0);
  assert_eq!(serde_json::to_value(spec.action_source).expect("JSON"), "variable");
  assert_eq!(spec.unfired_actions, ["Stop"]);
  assert_eq!(spec.unreached_state_variants, ["Lamp::Off", "Mode::Loud"], "the payload of an action is no state");
}

/// `r` is an instance here, and an action only in a module that the clause does not name.
#[test]
fn a_qualified_action_is_the_one_its_instance_declares() {
  let main = r#"
module door {
  import rules as r from "../interface/rules_contract"
  action step = any { r::push, r::lock }
}
"#;
  let rules = "module unused { action r = true } module rules { var n: int action push = n' = 1 action lock = n' = 0 }";
  let mut fixture = Fixture::new(SPEC, main);
  fixture.write("crates/demo/kernel/specs/interface/rules_contract.qnt", rules);
  let state = json!({ "mbt::actionTaken": "push", "n": { "#bigint": "1" } });
  fixture.trace("door_impl/init", SPEC, &json!({ "states": [state] }));
  let spec = fixture.scan().specs.remove(0);
  assert_eq!((spec.actions_declared, spec.actions_fired), (2, 1));
  assert_eq!(spec.unfired_actions, ["lock"]);
}

/// Scans a `step` over `actions` with a trace that takes none of them.
fn offered(actions: &[&str], step: &str) -> Vec<String> {
  let declared: String = actions.iter().map(|name| format!("  action {name} = true\n")).collect();
  let mut fixture = Fixture::new(SPEC, &format!("module door {{\n{declared}  action step = {step}\n}}\n"));
  fixture.trace("door_impl/init", SPEC, &taken(&["init"]));
  let spec = fixture.scan().specs.remove(0);
  assert_eq!(spec.actions_declared, spec.unfired_actions.len(), "{step}");
  spec.unfired_actions
}

/// The shape of `step` in `fsm_timing_contract.qnt`.
#[test]
fn both_branches_of_a_conditional_alternative_count() {
  let text = r"
module door {
  var count: int
  action receiveReplying(n: int): bool = count' = n
  action receive(n: int): bool = count' = n
  action startTimer(n: int): bool = count' = n
  action cancelTimer(n: int): bool = count' = n
  action stopActor = count' = 0
  action restartActor = count' = 1
  action step = any {
    {
      nondet n = Set(1, 2).oneOf()
      nondet replying = Set(false, true).oneOf()
      if (replying) receiveReplying(n)
      else receive(n)
    },
    {
      nondet isStart = Set(true, false).oneOf()
      if (isStart) startTimer(1) else cancelTimer(1)
    },
    {
      nondet draw = 0.to(9).oneOf()
      nondet isStop = Set(false, true).oneOf()
      all {
        draw == 0,
        if (isStop) stopActor else restartActor,
      }
    },
  }
}
";
  let mut fixture = Fixture::new(SPEC, text);
  fixture.trace("door_impl/init", SPEC, &taken(&["init", "receive", "startTimer", "restartActor"]));
  let spec = fixture.scan().specs.remove(0);
  assert_eq!(spec.unfired_actions, ["cancelTimer", "receiveReplying", "stopActor"]);
  assert_eq!((spec.actions_declared, spec.actions_fired), (6, 3));
}

#[test]
fn nested_conditionals_and_blocks_offer_the_actions_of_every_branch() {
  let actions = ["a", "b", "c", "d", "bugA"];
  let steps = [
    "any { if (x == 1) a else if (x == 2) b else if (x == 3) c else d }",
    "any { if (x == 1) if (y) a else b else { if (y) { c } else { d } } }",
    "any { if (x == 1) any { a, b } else any { if (y) c else d } }",
    "any { all { if (x == 1) all { y, a } else b, y }, all { y, any { c, if (y) bugA else d } } }",
    "any { match m { | One(n) => a | Two => if (y) b else c | _ => d } }",
  ];
  for step in steps {
    assert_eq!(offered(&actions, step), ["a", "b", "c", "d"], "{step}");
  }
}

/// Quint records the first action that runs, so a later one counts only when a branch has none.
#[test]
fn an_action_after_a_conditional_counts_only_when_a_branch_has_none() {
  let actions = ["a", "b", "c"];
  let steps: [(&str, &[&str]); 5] = [
    ("any { all { if (x) a else b, c } }", &["a", "b"]),
    ("any { all { if (x) a else y, c } }", &["a", "c"]),
    ("any { all { a, if (x) b else c } }", &["a"]),
    ("any { all { a(if (x) 1 else 2), b } }", &["a"]),
    ("any { { val n = if (x) 1 else 2 if (y) a else b }, c }", &["a", "b", "c"]),
  ];
  for (step, expected) in steps {
    assert_eq!(offered(&actions, step), expected, "{step}");
  }
}

/// `any` clears `mbt::actionTaken` before each alternative, so a nested block replaces the name of
/// an action before it. The expected names are those that `quint run --mbt` 0.35.0 records.
#[test]
fn a_block_after_an_action_replaces_its_name() {
  let actions = ["a", "b", "c", "d"];
  let steps: [(&str, &[&str]); 13] = [
    ("any { all { a, any { b, c } } }", &["b", "c"]),
    ("all { a, any { b, c } }", &["b", "c"]),
    ("any { a, any { b, c } }", &["a", "b", "c"]),
    ("any { all { any { b, c }, a } }", &["b", "c"]),
    ("any { all { any { b, c, }, a } }", &["b", "c"]),
    ("any { all { any { a, x }, b } }", &["a", "b"]),
    ("any { all { any { a, x }, any { b, c } } }", &["b", "c"]),
    ("any { all { a, any { x, c } } }", &["c"]),
    ("any { all { a, if (x) any { b, c } else d } }", &["a", "b", "c"]),
    ("any { all { a, match m { | One(n) => any { b, c } | _ => d } } }", &["a", "b", "c"]),
    // The else branch records `step`, whose name is already set.
    ("if (x) any { a, b } else c", &["a", "b"]),
    ("any { if (x) any { a, b } else c }", &["a", "b", "c"]),
    ("any { if (x) c else any { a, b } }", &["a", "b", "c"]),
  ];
  for (step, expected) in steps {
    assert_eq!(offered(&actions, step), expected, "{step}");
  }
}

/// The shape of `balancing_team_impl.qnt`: a field has the name of the action that sets it.
#[test]
fn a_member_access_names_no_action() {
  let text = r"
module door {
  var s: { suspends: int, stops: int }
  action suspends(m: int): bool = all { s.suspends < 1, s' = { ...s, suspends: s.suspends + 1 } }
  action stops(m: int): bool = all { s.stops < 2, s' = s.with(m, s.stops) }
  action rest = all { s.stops == 0, s' = s }
  action step = any { suspends(1), stops(1), rest }
}
";
  let mut fixture = Fixture::new(SPEC, text);
  fixture.trace("door_impl/init", SPEC, &taken(&["init", "rest"]));
  let spec = fixture.scan().specs.remove(0);
  assert_eq!(spec.unfired_actions, ["stops", "suspends"]);
  assert_eq!((spec.actions_declared, spec.actions_fired), (3, 1));
}

#[test]
fn a_record_label_names_no_action() {
  let text = r"
module door {
  var s: { fire: bool }
  action fire = s' = { fire: true }
  action rest = s' = s
  action step = any { fire, rest }
}
";
  let mut fixture = Fixture::new(SPEC, text);
  fixture.trace("door_impl/init", SPEC, &taken(&["init", "rest"]));
  let spec = fixture.scan().specs.remove(0);
  assert_eq!(spec.unfired_actions, ["fire"]);
  assert_eq!((spec.actions_declared, spec.actions_fired), (2, 1));
}

/// Of the names around a dot or a colon, only fields are left out. `x.a()` is Quint for `a(x)`.
#[test]
fn a_name_beside_a_field_still_names_its_action() {
  let steps: [(&str, &[&str]); 5] = [
    ("any { all { s.a, b }, c }", &["b", "c"]),
    ("any { all { s' = { a: s.b, c: 1 }, d }, b }", &["b", "d"]),
    ("any { all { s' = { ...s, a: b } }, c }", &["b", "c"]),
    ("any { 1.a(), s.b.c(2) }", &["a", "c"]),
    ("any { a.then(b), c }", &["a", "c"]),
  ];
  for (step, expected) in steps {
    assert_eq!(offered(&["a", "b", "c", "d"], step), expected, "{step}");
  }
}

/// The shape of `auto_receive_contract.qnt`: `tickWith` binds a value with the name of the action
/// that calls it.
#[test]
fn a_local_value_with_the_name_of_an_action_is_not_that_action() {
  let text = r"
module door {
  type Slot = Empty | Holds(int)
  var cell: { mailbox: List[int], timer: int }
  action gives(mailbox: List[int]): bool = cell' = { ...cell, mailbox: mailbox }
  action tickWith(message: int, waiting: Slot): bool = {
    val tick = { message: if (message == 1) 2 else 3, sender: 0 }
    val behind = match waiting { | Holds(notice) => [notice] | Empty => [] }
    gives([tick].concat(behind))
  }
  action tick = {
    nondet message = Set(1, 2).oneOf()
    tickWith(message, Empty)
  }
  action rest = cell' = cell
  action step = any { tick, rest }
}
";
  let mut fixture = Fixture::new(SPEC, text);
  fixture.trace("door_impl/init", SPEC, &taken(&["init", "rest"]));
  let spec = fixture.scan().specs.remove(0);
  assert_eq!(spec.unfired_actions, ["tick"]);
  assert_eq!((spec.actions_declared, spec.actions_fired), (2, 1));
}

/// Each step binds `a`, and only the names outside the scope of the binding are the action `a`.
#[test]
fn a_local_name_hides_an_action_only_in_its_scope() {
  let steps: [(&str, &[&str]); 21] = [
    // `val`, `nondet` and the name of a `def` hold up to the end of the expression around them.
    ("any { { val a = 1 all { a > 0, b } }, c }", &["b", "c"]),
    ("any { { val a = 1 all { a > 0, b } }, a }", &["a", "b"]),
    ("any { { val a = 1; [a].concat(l) b }, c }", &["b", "c"]),
    ("any { { pure val a = 1 [a].size() > 0 and b }, c }", &["b", "c"]),
    ("any { { val (a, d) = t all { a > d, b } }, c }", &["b", "c"]),
    ("any { { nondet a = Set(1, 2).oneOf() all { a > 0, b } }, a }", &["a", "b"]),
    ("any { { pure def a(n: int): int = n all { a(1) > 0, 1.a() > 0, b } }, a }", &["a", "b"]),
    ("any { if (x) { val a = 1 all { a > 0, b } } else a, c }", &["a", "b", "c"]),
    ("any { if (x) val a = 1 all { a > 0, b } else a, c }", &["a", "b", "c"]),
    // A name that the value of another binding binds ends with that value.
    ("any { { val m = val a = 1 a + 1 all { m > 0, a } }, c }", &["a", "c"]),
    ("any { { val m = { val a = 1 a + 1 } all { m > 0, a } }, c }", &["a", "c"]),
    // The parameters of a `def` hold in its value.
    ("any { { def f(a: int, d: int): int = a + d all { f(1, 2) > 0, a } }, c }", &["a", "c"]),
    ("any { { def f(a) = if (a > 0) a else 1 any { a, d } }, c }", &["a", "c", "d"]),
    // The type of a parameter binds nothing.
    ("any { { def f(m: a => (int, a)): int = 1 all { a, b } }, c }", &["a", "c"]),
    // Lambdas, and the patterns of a `match`.
    ("any { all { l.forall(a => a > 0), b }, a }", &["a", "b"]),
    ("any { all { l.foldl(0, (d, a) => a + d), b }, d }", &["b", "d"]),
    ("any { all { l.map(((a, d)) => a + d), b }, d }", &["b", "d"]),
    ("any { { def f = a => a + 1 all { f(1) > 0, a } }, c }", &["a", "c"]),
    ("any { all { l.forall((_) => a), b }, c }", &["a", "c"]),
    ("any { match m { | One(a) => all { a > 0, b } | _ => a }, c }", &["a", "b", "c"]),
    // A qualified name is no local one, and `r` is no action here.
    ("any { { val a = 1 all { r::a, b } }, c }", &["b", "c"]),
  ];
  for (step, expected) in steps {
    assert_eq!(offered(&["a", "b", "c", "d"], step), expected, "{step}");
  }
}

#[test]
fn a_parameter_with_the_name_of_an_action_is_not_that_action() {
  let steps: [(&str, &[&str]); 4] = [
    ("any { turns(1), c } action turns(a: int): bool = any { all { a > 0, b } }", &["b", "c"]),
    ("any { turns(1, 2), a } action turns(d, a) = any { all { a > d, b } }", &["a", "b"]),
    ("any { turns(f), c } action turns(m: a => (int, a)): bool = any { all { a, b } }", &["a", "c"]),
    ("any { turns(1), others } action turns(a: int): bool = any { b } action others = any { a }", &["a", "b"]),
  ];
  for (step, expected) in steps {
    assert_eq!(offered(&["a", "b", "c", "d"], step), expected, "{step}");
  }
}

/// `r::push` is the action of the instance, also where a local value is called `push`.
#[test]
fn a_qualified_action_stays_an_action_beside_a_local_name() {
  let main = r#"
module door {
  import rules as r from "../interface/rules_contract"
  action step = any { { val push = 1 r::push(push) }, r::lock }
}
"#;
  let rules = "module rules { var n: int action push(m: int): bool = n' = m action lock = n' = 0 }";
  let mut fixture = Fixture::new(SPEC, main);
  fixture.write("crates/demo/kernel/specs/interface/rules_contract.qnt", rules);
  fixture.trace("door_impl/init", SPEC, &taken(&["init"]));
  assert_eq!(fixture.scan().specs[0].unfired_actions, ["lock", "push"]);
}

/// The same holds when the block is the body of an action that the step names.
#[test]
fn the_block_of_a_called_action_replaces_a_name_too() {
  let steps: [(&str, &[&str]); 3] = [
    ("any { all { a, turns } } action turns = any { b, c }", &["b", "c"]),
    ("any { all { other, turns } } action turns = any { b, c } action other = any { a, d }", &["b", "c"]),
    ("any { all { turns, a }, d } action turns = any { b, c }", &["b", "c", "d"]),
  ];
  for (step, expected) in steps {
    assert_eq!(offered(&["a", "b", "c", "d"], step), expected, "{step}");
  }
}

/// `mbt::actionTaken` names the chosen leaf, also when an imported `step` makes the choice.
#[test]
fn an_imported_choice_in_a_local_step_offers_its_actions() {
  let main = r#"
module door {
  import rules as r from "../interface/rules_contract"
  action push = r::n' = 1
  action step = any { push, r::step }
}
"#;
  let rules = r"
module rules {
  var n: int
  action lock = n' = 2
  action unlock = n' = 3
  action unused = n' = 4
  action turns = any { unlock, step }
  action bugStep = any { unused }
  action broken = any { bugStep }
  action wrong = any { bugStep }
  action step = any { lock, turns, bugStep, broken, wrong }
}
";
  let mut fixture = Fixture::new(SPEC, main);
  fixture.write("crates/demo/kernel/specs/interface/rules_contract.qnt", rules);
  let state = |action: &str| json!({ "mbt::actionTaken": action, "n": { "#bigint": "1" } });
  fixture.trace("door_impl/init", SPEC, &json!({ "states": [state("init"), state("push")] }));
  let spec = fixture.scan().specs.remove(0);
  assert_eq!(spec.unfired_actions, ["lock", "unlock"]);
  assert_eq!((spec.actions_declared, spec.actions_fired), (3, 1));

  fixture.trace("door_impl/more", SPEC, &json!({ "states": [state("lock"), state("unlock")] }));
  assert_eq!(fixture.scan().specs[0].action_coverage_pct, Some(100.0));
}

fn taken(actions: &[&str]) -> Value {
  let states: Vec<_> = actions.iter().map(|action| json!({ "mbt::actionTaken": action })).collect();
  json!({ "states": states })
}

/// `main` of the manifest says whose `fire` a trace took. `outer` only runs the step of `left`.
#[test]
fn an_action_name_of_two_modules_counts_for_the_module_that_ran() {
  let text = r"
module left { action fire = true action rest = true action step = any { fire, rest } }
module right { import left as l action fire = true action rest = true action step = any { fire, rest } }
module outer { import left.* }
";
  for (fires, other, missed) in
    [("left", "right", "right::fire"), ("right", "left", "left::fire"), ("outer", "right", "right::fire")]
  {
    let mut fixture = Fixture::new(SPEC, text);
    fixture.trace("door_impl/fires", SPEC, &taken(&["init", "fire", "rest"]));
    fixture.trace("door_impl/left", SPEC, &taken(&["rest"]));
    fixture.trace("door_impl/other", SPEC, &taken(&["init", "rest"]));
    fixture.entries["door_impl/fires"]["main"] = json!(fires);
    fixture.entries["door_impl/left"]["main"] = json!("left");
    fixture.entries["door_impl/other"]["main"] = json!(other);
    let spec = fixture.scan().specs.remove(0);
    assert_eq!(spec.unfired_actions, [missed], "{fires} ran");
    assert_eq!((spec.actions_declared, spec.actions_fired), (4, 3), "{fires} ran");
  }
}

/// Without `main`, and without a module named after the file, any module may have run.
#[test]
fn an_action_of_an_unknown_main_counts_for_each_module() {
  let text = r"
module left { action fire = true action rest = true action step = any { fire, rest } }
module right { action fire = true action step = any { fire } }
";
  let mut fixture = Fixture::new(SPEC, text);
  fixture.trace("door_impl/init", SPEC, &taken(&["fire"]));
  let spec = fixture.scan().specs.remove(0);
  assert_eq!(spec.unfired_actions, ["rest"]);
  assert_eq!((spec.actions_declared, spec.actions_fired), (3, 2));
}

/// The shape of `source_stage_attributes_contract.qnt`: `val` and `def` of the module follow the
/// step. The body of an action may bind names itself, in its block or without one.
#[test]
fn a_definition_of_the_module_ends_the_action_before_it() {
  let step = |text: &str| offered(&["hold", "push", "pull"], text);
  let expected = ["hold", "pull", "push"];
  for definition in [
    "val invariant = any { all { n == 1, n > 0 }, all { n == 2 } }",
    "pure val limits = any { true, false }",
    "def allows(limit: int): bool = any { n < limit, n == 0 }",
    "pure def allows(limit: int): bool = any { limit > 1, limit == 0 }",
  ] {
    for body in [
      "any { hold, push, pull }",
      "{ val limit = n + 1 any { hold, push, pull } }",
      "val limit = n + 1 any { hold, push, pull }",
      "val limit = n + 1; any { hold, push, pull }",
      "nondet limit = Set(1, 2).oneOf() pure val more = -limit { any { hold, push, pull } }",
      "pure def more(limit: int): int = if (limit > 1) limit else 1 val m = more(n) any { hold, push, pull }",
      "val limit = match n { | 1 => 2 | _ => 3 } any { hold, push, pull }",
      "val limit = val m = n m + 1 any { hold, push, pull }",
      "if (n == 1) any { hold, push } else any { pull, push }",
    ] {
      assert_eq!(step(&format!("{body} {definition}")), expected, "{body} {definition}");
    }
  }
}

/// The block of `jump` clears its name and sets none, so Quint 0.35.0 records an empty string.
#[test]
fn a_block_without_a_named_action_offers_nothing() {
  let text = r"
module door {
  var count: int
  action lone = any { count' = 1, count' = 2 }
  action jump = any { count' = 3, count' = 4 }
  action rests = count' = count
  action step = any { jump, rests }
}
";
  let mut fixture = Fixture::new(SPEC, text);
  fixture.trace("door_impl/init", SPEC, &taken(&["init"]));
  let spec = fixture.scan().specs.remove(0);
  assert_eq!(spec.unfired_actions, ["rests"]);
}

/// Quint calls the variable of `b` `x` in both cases, also behind an import without an export.
#[test]
fn a_clause_that_opens_another_name_does_not_supply_a_variable() {
  let a = "module a { type Phase = Closed | Open val marker = 3 var x: Phase }";
  let b = "module b { type Phase = Waiting | Done var x: Phase }";
  let steps = r#"module steps { import b.* from "./b" }"#;
  for clause in [r#"import b.* from "./b""#, r#"import steps.* from "./steps""#] {
    let mut fixture =
      Fixture::new("specs/door.qnt", &format!(r#"module door {{ import a.marker from "./a" {clause} }}"#));
    fixture.write("specs/a.qnt", a);
    fixture.write("specs/b.qnt", b);
    fixture.write("specs/steps.qnt", steps);
    fixture.trace("door/init", "specs/door.qnt", &json!({ "states": [{ "x": variant("Done") }] }));
    let report = fixture.scan_at(Some("specs/door.qnt")).expect("a report");
    assert_eq!(report.specs[0].unreached_state_variants, ["Phase::Waiting"], "{clause}");
    assert_eq!(report.specs[0].state_variants_reached, 1, "{clause}");
  }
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
    (&["--pekko-specs", "--pekko-root"][..], "usage: xtask qnt-coverage"),
    (&["--pekko-root", "pekko"][..], "`--pekko-root` needs `--pekko-specs`"),
  ] {
    let error = parse(args).expect_err("an error");
    assert!(error.starts_with(message), "{error}");
  }
}
