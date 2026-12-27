// SPDX-License-Identifier: Apache-2.0
//! Every rule of `0.2.x` rejects one edit of a template of docs/design/spec-kind.md section 9.4,
//! and nothing else is reported for it.

use std::{collections::BTreeSet, fs, path::Path};

use super::{check_text, diagnostic::Findings, provenance::baseline};

const API: &str = "crates/actor/kernel/specs/interface/cancellable_once_contract.qnt";
const RULES: &str = "crates/actor/kernel/specs/boundary/task_slot_boundary.qnt";
const MODEL: &str = "crates/actor/kernel/specs/impl/task_slot_impl.qnt";
const COMMIT: &str = "9fbd2283b1cf701c90a1223bf621942c191db61f";
const SCHEDULER: &str = "actor/src/main/scala/org/apache/pekko/actor/Scheduler.scala";
const ADDED: &str = "// fraktor-added: for the test.";

fn repository() -> &'static Path {
  Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/../../.."))
}

/// The template that stands behind its path in the document.
fn documented(document: &str, path: &str) -> String {
  let text = fs::read_to_string(repository().join(document)).unwrap();
  let (_, rest) = text.split_once(&format!("`{path}`:\n\n```quint\n")).unwrap_or_else(|| panic!("{document}: {path}"));
  rest.split_once("```\n").unwrap().0.to_owned()
}

fn template(path: &str) -> String {
  documented("docs/design/spec-kind.md", path)
}

/// The violations as `(line, rule, message)`.
fn lint(path: &str, text: &str) -> Vec<(usize, &'static str, String)> {
  let mut found = Findings::new(path);
  check_text(path, text, false, false, COMMIT, &mut found);
  found.finish().into_iter().map(|one| (one.line, one.rule, one.message)).collect()
}

/// One edit gives violations of this rule alone, and one of them says `message`.
#[track_caller]
fn rejects(path: &str, edits: &[(&str, &str)], rule: &str, message: &str) {
  let mut text = template(path);
  for (from, to) in edits {
    assert!(text.contains(from), "the template has no {from:?}");
    text = text.replacen(from, to, 1);
  }
  rejects_text(path, &text, rule, message);
}

#[track_caller]
fn rejects_text(path: &str, text: &str, rule: &str, message: &str) {
  let found = lint(path, text);
  let rules: BTreeSet<&str> = found.iter().map(|(_, rule, _)| *rule).collect();
  assert_eq!(rules, BTreeSet::from([rule]), "{found:#?}");
  assert!(found.iter().any(|(_, _, found)| found.contains(message)), "{message}: {found:#?}");
}

#[track_caller]
fn accepts(path: &str, text: &str) {
  assert_eq!(lint(path, text), vec![]);
}

#[test]
fn the_templates_follow_the_rules() {
  for path in [API, RULES, MODEL] {
    accepts(path, &template(path));
    assert_eq!(template(path), documented("docs/design/spec-kind.ja.md", path));
  }
  assert_eq!(baseline(repository()), Ok(COMMIT.to_owned()));
}

/// A `boundary` spec that takes steps, with its rules in the same file.
fn stateful_boundary() -> String {
  let rules = template(RULES);
  let model = template(MODEL);
  let (_, model) = model.split_once("module task_slot_impl {\n").unwrap();
  let model = model.replace(
    "import task_slot_rules as contract from \"../boundary/task_slot_boundary\"",
    "import task_slot_rules as contract",
  );
  format!("{rules}\nmodule task_slot_boundary {{\n{model}")
}

#[test]
fn other_valid_forms_pass() {
  accepts(RULES, &stateful_boundary());
  let through_a_val = stateful_boundary()
    .replace("  val invariant: bool = and {\n    contract::contractHolds(state.seen),", &format!(
      "  val contractKept: bool = contract::contractHolds(state.seen)\n\n  {ADDED}\n  val invariant: bool = and {{\n    contractKept,"
    ));
  accepts(RULES, &through_a_val);
  // Rules alone under the name of the rules.
  accepts("crates/actor/kernel/specs/boundary/task_slot_rules.qnt", &template(RULES));
  // Without `lastAction`.
  let mut alone = template(API);
  for part in [
    "  // fraktor-added: the step that a replay plays.\n  type Action = Init | Cancel | Execute | MutantCancel\n\n",
    "  // fraktor-added: names the step for the replay.\n  var lastAction: Action\n\n",
    ", lastAction' = Init",
    "    lastAction' = Cancel,\n",
    "    lastAction' = Execute,\n",
    "    lastAction' = MutantCancel,\n",
  ] {
    assert!(alone.contains(part), "{part}");
    alone = alone.replacen(part, "", 1);
  }
  accepts(API, &alone);
  // An `interface` spec with its rules beside it.
  let (header, module) = template(API).split_once("module ").map(|(a, b)| (a.to_owned(), b.to_owned())).unwrap();
  let helper = format!("module cancellable_once_rules {{\n  {ADDED}\n  pure def twice(n: int): int = n + n\n}}\n\n");
  accepts(API, &format!("{header}{helper}module {module}"));
  // An approved difference, and one source of the two.
  let differs =
    "// CAUTION (2026-12-26, #3000): the first answer differs.\n// Differences: the first answer, see above.";
  accepts(API, &template(API).replace("// Differences: none.", differs));
  let (before, rest) = template(MODEL).split_once("// spec: ").map(|(a, b)| (a.to_owned(), b.to_owned())).unwrap();
  let (_, after) = rest.split_once('\n').unwrap();
  accepts(MODEL, &format!("{before}// spec: no counterpart.\n{after}"));
}

/// The template as a spec without a source in Pekko.
fn without_pekko(path: &str) -> String {
  let mut text = String::new();
  for line in template(path).lines() {
    let is_source = ["// impl: ", "// spec: ", "// Differences: "].iter().any(|start| line.starts_with(start));
    if line == format!("// Pekko {COMMIT}") {
      text.push_str("// Pekko: no counterpart.\n");
    } else if line.trim_start().starts_with("// Pekko ") {
      text.push_str(&format!("  {ADDED}\n"));
    } else if !is_source {
      text.push_str(&format!("{line}\n"));
    }
  }
  text
}

#[test]
fn an_interface_spec_comes_from_pekko_outside_edge() {
  accepts("crates/edge/kernel/specs/interface/cancellable_once_contract.qnt", &without_pekko(API));
  accepts(MODEL, &without_pekko(MODEL));
  accepts("tools/demo/specs/boundary/task_slot_boundary.qnt", &without_pekko(RULES));
  for owner in ["actor", "persistence", "stream", "remote", "cluster", "config", "edgeless"] {
    let path = format!("crates/{owner}/kernel/specs/interface/cancellable_once_contract.qnt");
    rejects_text(&path, &without_pekko(API), "pekko-origin", "says `Pekko: no counterpart.`");
    rejects_text(
      &path,
      &without_pekko(API),
      "pekko-origin",
      "no declaration of this `interface` spec comes from Pekko",
    );
  }
  // One declaration of Pekko does not excuse the header, and a sourced header no spec of additions.
  let one = without_pekko(API).replacen(ADDED, &format!("// Pekko {COMMIT} {SCHEDULER}:458"), 1);
  rejects_text(API, &one, "pekko-origin", "says `Pekko: no counterpart.`");
  let only_header: String = template(API)
    .lines()
    .map(|line| if line.starts_with("  // Pekko ") { format!("  {ADDED}\n") } else { format!("{line}\n") })
    .collect();
  rejects_text(API, &only_header, "pekko-origin", "no declaration of this `interface` spec comes from Pekko");
}

#[test]
fn the_first_three_lines_are_fixed() {
  let (license, kind, version) =
    ("// SPDX-License-Identifier: Apache-2.0\n", "// spec-kind: interface\n", "// spec-version: 0.2.0\n");
  rejects(API, &[(license, "// Copyright\n")], "header-order", "line 1 is not the license");
  let swapped = format!("{license}{version}{kind}");
  rejects(API, &[(&format!("{license}{kind}{version}"), &swapped)], "header-order", "line 2 is not the kind");
  rejects(API, &[(&format!("{license}{kind}{version}"), &swapped)], "header-order", "line 3 is not the version");
  rejects(API, &[(version, "//\n// spec-version: 0.2.0\n")], "header-order", "line 3 is not the version");
  rejects(API, &[(kind, "//\n")], "header-order", "has no `// spec-kind:` line");
  rejects(API, &[(kind, "// spec-kind: contract\n")], "header-order", "unknown kind `contract`");
  rejects(API, &[(kind, "// spec-kind: interface\n// spec-kind: interface\n")], "header-order", "more than one");
}

#[test]
fn a_new_spec_is_of_version_0_2() {
  let version = "// spec-version: 0.2.0\n";
  for (line, message) in [
    ("", "a new spec declares no version"),
    ("// spec-version: 0.1.0\n", "a new spec declares 0.1.0"),
    ("// spec-version: 0.1.9\n", "a new spec declares 0.1.9"),
    ("// spec-version: 0.0.1\n", "version 0.0.1 has no rules here"),
    ("// spec-version: 0.3.0\n", "version 0.3.0 has no rules here"),
    ("// spec-version: 1.2.0\n", "version 1.2.0 has no rules here"),
    ("// spec-version:\n", "a number is missing"),
    ("// spec-version: 0.2\n", "fewer than three numbers"),
    ("// spec-version: 0.2.0.0\n", "more than three numbers"),
    ("// spec-version: 0.02.0\n", "begins with 0"),
    ("// spec-version: 0.2.4294967296\n", "does not fit 32 bits"),
    ("// spec-version: 0.2.0-rc1\n", "something else than digits and dots"),
    ("// spec-version:  0.2.0\n", "something else than digits and dots"),
    ("// spec-version: 0.2.0 \n", "something else than digits and dots"),
    ("// spec-version: 0.1.9 \n", "something else than digits and dots"),
    ("// spec-version: 0.2.0\n  // spec-version: 0.2.0 \n", "a second `// spec-version:` line"),
    ("// spec-version: 0.2.0\n// spec-version: 0.2.0\n", "a second `// spec-version:` line"),
    ("// spec-version: 0.2.0\n// spec-version: 0.1.0\n", "a second `// spec-version:` line"),
  ] {
    rejects(API, &[(version, line)], "spec-version", message);
  }
  let late = format!("{}// spec-version: 0.1.0\n", template(API));
  rejects_text(API, &late, "spec-version", "a second `// spec-version:` line");
  accepts(API, &template(API).replace("0.2.0", "0.2.17"));
}

/// A blank is no part of a version, so a row does not let such a line pass as an older spec.
#[test]
fn a_row_does_not_excuse_a_blank_in_the_version() {
  for value in ["0.1.9 ", " 0.1.9", "0.1.9\t", "0.2.0 "] {
    let text = template(API).replace("// spec-version: 0.2.0\n", &format!("// spec-version: {value}\n"));
    let mut found = Findings::new(API);
    check_text(API, &text, true, false, COMMIT, &mut found);
    let found: Vec<_> = found.finish().into_iter().map(|one| (one.line, one.rule)).collect();
    assert_eq!(found, [(3, "spec-version")], "{value:?}");
  }
}

#[test]
fn the_header_names_the_source() {
  let commit = format!("// Pekko {COMMIT}\n");
  let other = "0123456789abcdef0123456789abcdef01234567";
  let rule = "header-provenance";
  rejects(API, &[(&commit, &format!("// Pekko {other}\n"))], rule, "is not the pinned commit of Pekko");
  rejects(API, &[(&commit, "")], rule, "does not cite the pinned commit");
  rejects(API, &[("// impl: ", "// source: ")], rule, "no `// impl:` line");
  rejects(API, &[("// spec: ", "// tests: ")], rule, "no `// spec:` line");
  rejects(API, &[("Scheduler.scala:449-466", "Scheduler.scala")], rule, "`impl:` names no `<path>:<line>`");
  rejects(API, &[("Scheduler.scala:449-466", "Scheduler.scala:466-449")], rule, "`impl:` names no");
  rejects(API, &[("SchedulerSpec.scala:129-135", "SchedulerSpec.scala:0")], rule, "`spec:` names no");
  rejects(API, &[("// Differences: none.\n", "")], rule, "no `// Differences:` line");
  rejects(API, &[("// Differences: none.", "// Differences:")], "header-provenance", "`Differences:` says nothing");
  let none: String = template(API)
    .lines()
    .map(|line| match line.split_once(": ") {
      | Some((name @ ("// impl" | "// spec"), _)) => format!("{name}: no counterpart.\n"),
      | _ => format!("{line}\n"),
    })
    .collect();
  rejects_text(API, &none, rule, "neither `impl:` nor `spec:` cites a place");
}

#[test]
fn a_difference_needs_an_approval() {
  let none = "// Differences: none.";
  rejects(API, &[(none, "// Differences: the first answer.")], "caution", "without an approved `CAUTION`");
  for (path, note) in [
    (API, "// Differences: none.\n// CAUTION: the first answer differs."),
    (API, "// Differences: none.\n// CAUTION (2026-13-01, #3000): the first answer differs."),
    (MODEL, "// Differences: none.\n// CAUTION (#3000): the first answer differs."),
  ] {
    rejects(path, &[(none, note)], "caution", "`CAUTION` without an approval of the owner");
  }
}

#[test]
fn every_declaration_says_where_it_comes_from() {
  let forms = [
    (API, "  type Phase", "`type Phase`"),
    (API, "  pure val MAX_CALLS", "`pure val MAX_CALLS`"),
    (API, "  pure def cancelled", "`pure def cancelled`"),
    (API, "  var state", "`var state`"),
    (API, "  action cancel", "`action cancel`"),
    (API, "  val refusedOnceExecuted", "`val refusedOnceExecuted`"),
    (API, "  run cancelTwiceTest", "`run cancelTwiceTest`"),
    (RULES, "  type Contract", "`type Contract`"),
    (RULES, "  pure val initial", "`pure val initial`"),
    (RULES, "  pure def contractHolds", "`pure def contractHolds`"),
  ];
  for (path, start, name) in forms {
    // An empty line cuts the comment off.
    let missing = format!("\n{start}");
    rejects(path, &[(start, &missing)], "provenance", &format!("{name} does not say where it comes from"));
    let above = template(path);
    let line = above.lines().position(|line| line.starts_with(start)).unwrap();
    let above = above.lines().nth(line - 1).unwrap().to_owned();
    for (comment, message) in [
      (format!("  // Pekko 0123456789abcdef0123456789abcdef01234567 {SCHEDULER}:458"), "is not the pinned commit"),
      (format!("  // Pekko {} {SCHEDULER}:458", &COMMIT[..10]), "is not the pinned commit"),
      (format!("  // Pekko {COMMIT} {SCHEDULER}"), "is not the pinned commit and one place"),
      (format!("  // Pekko {COMMIT} {SCHEDULER}:"), "is not the pinned commit and one place"),
      (format!("  // Pekko v2.0.0 {SCHEDULER}:458"), "does not say where it comes from"),
      ("  // fraktor-added:".to_owned(), "gives no reason"),
      ("  // A plain comment.".to_owned(), "does not say where it comes from"),
    ] {
      rejects(path, &[(&format!("{above}\n{start}"), &format!("{comment}\n{start}"))], "provenance", message);
    }
  }
}

#[test]
fn a_spec_lies_where_its_kind_says() {
  let text = template(API);
  for path in [
    "crates/actor/kernel/specs/cancellable_once_contract.qnt",
    "crates/actor/kernel/specs/impl/cancellable_once_contract.qnt",
    "crates/actor/kernel/specs/interface/deep/cancellable_once_contract.qnt",
    "docs/cancellable_once_contract.qnt",
  ] {
    rejects_text(path, &text, "placement", "does not lie in `specs/interface/`");
  }
  let renamed = |name: &str| text.replace("module cancellable_once_contract", &format!("module {name}"));
  rejects_text(
    "crates/actor/kernel/specs/interface/cancellable_once.qnt",
    &renamed("cancellable_once"),
    "file-name",
    "`cancellable_once.qnt` does not end as an `interface` spec",
  );
  let model = template(MODEL).replace("module task_slot_impl", "module task_slot_rules");
  rejects_text("crates/actor/kernel/specs/impl/task_slot_rules.qnt", &model, "file-name", "does not end as an `impl`");
}

#[test]
fn a_module_has_the_name_of_its_file() {
  rejects(API, &[("module cancellable_once_contract", "module cancellable")], "module-name", "name of its file");
  let helper =
    |name: &str| template(API) + &format!("\nmodule {name} {{\n  {ADDED}\n  pure def id(n: int): int = n\n}}\n");
  accepts(API, &helper("cancellable_once_rules"));
  rejects_text(API, &helper("cancellable_once_helpers"), "module-name", "neither the primary module nor");
  rejects_text(API, &helper("cancellable_once_contract_rules"), "module-name", "neither the primary module nor");
}

#[test]
fn a_rules_module_takes_no_step() {
  for (declaration, name) in [
    ("var seen: int", "var seen"),
    ("action wait: bool = true", "action wait"),
    ("run waitTest = init", "run waitTest"),
  ] {
    let helper = format!("\nmodule cancellable_once_rules {{\n  {ADDED}\n  {declaration}\n}}\n");
    let message = format!("`{name}` stands in the rules module `cancellable_once_rules`");
    rejects_text(API, &(template(API) + &helper), "rules-module", &message);
  }
  let path = "crates/actor/kernel/specs/boundary/task_slot_rules.qnt";
  let step = format!("\n  {ADDED}\n  action wait: bool = true\n}}\n");
  let text = template(RULES).trim_end().trim_end_matches('}').to_owned() + &step;
  rejects_text(path, &text, "rules-module", "`action wait` stands in the rules module");
}

/// Moves the declaration that starts with `start`, with its comment, to the end of the module.
fn moved_to_the_end(path: &str, start: &str) -> String {
  let text = template(path);
  let mut blocks: Vec<&str> = text.trim_end().trim_end_matches('}').trim_end().split("\n\n").collect();
  let at = blocks.iter().rposition(|block| block.contains(start)).unwrap();
  let block = blocks.remove(at);
  blocks.push(block);
  blocks.join("\n\n") + "\n}\n"
}

#[test]
fn the_sections_have_one_order() {
  for (start, message) in [
    ("  type Answer", "`type Answer` belongs to `types` and stands behind `witness scenarios`"),
    ("  var lastAction", "`var lastAction` belongs to `state variables`"),
    ("  pure val initial", "`pure val initial` belongs to `initial state and pure helpers`"),
    ("  pure def cancelled", "`pure def cancelled` belongs to `initial state and pure helpers`"),
    ("  action execute", "`action execute` belongs to `state transitions`"),
    ("  val invariant", "`val invariant` belongs to `invariants`"),
  ] {
    rejects_text(API, &moved_to_the_end(API, start), "section-order", message);
  }
  let constant = format!("  {ADDED}\n  pure val LATE = 1\n\n  // fraktor-added: next-state relation");
  let late = [("  // fraktor-added: next-state relation", &*constant)];
  rejects(API, &late, "section-order", "`pure val LATE` belongs to `constants` and stands behind `state transitions`");
  let import = "  import task_slot_rules as contract from \"../boundary/task_slot_boundary\"\n";
  let behind = format!("  var state: State\n{import}");
  rejects(MODEL, &[(import, ""), ("  var state: State\n", &behind)], "section-order", "behind a declaration");
}

#[test]
fn the_state_is_one_record() {
  let rule = "state-record";
  rejects(API, &[("  var state: State", "  var st: State")], rule, "`var st` is neither");
  rejects(API, &[("  var state: State", "  var st: State")], rule, "the module has no `var state`");
  rejects(API, &[("  var state: State", "  var state: Phase")], rule, "`var state` is neither");
  rejects(API, &[("  var lastAction: Action", "  var lastAction: str")], rule, "`var lastAction` is neither");
  let flat = format!("  var state: State\n\n  {ADDED}\n  var calls: int");
  rejects(API, &[("  var state: State", &flat)], rule, "`var calls` is neither");
  rejects(API, &[("  type State = {", "  type Whole = {")], rule, "no record `type State`");
  rejects(
    API,
    &[("type State = { phase: Phase, answer: Answer, calls: int }", "type State = Phase")],
    rule,
    "no record",
  );
  rejects(API, &[("pure val initial: State", "pure val initial")], rule, "`initial` is no `State`");
}

#[test]
fn a_state_is_a_sum_type() {
  let rule = "state-code";
  rejects(API, &[("phase: Phase, answer", "phase: int, answer")], rule, "`phase` is a state with a raw type");
  rejects(API, &[("phase: Phase, answer", "taskState: int, answer")], rule, "`taskState` is a state");
  rejects(API, &[("phase: Phase, answer", "phases: str -> int, answer")], rule, "`phases` is a state");
  rejects(API, &[("phase: Phase, answer", "status: str, answer")], rule, "`status` is a state");
  rejects(API, &[("type Phase = Pending | Cancelled | Executed", "type Phase = int")], rule, "type `Phase` is a state");
  let codes = format!("pure val PHASE_IDLE = 0\n\n  {ADDED}\n  pure val PHASE_BUSY = 1");
  rejects(API, &[("pure val MAX_CALLS = 3", &codes)], rule, "constant `PHASE_IDLE` numbers a state");
  for comment in [
    "// 0 = pending, 1 = cancelled",
    "// 0=pending",
    "// The phase (0: pending, 1: cancelled)",
    "// 0 => \"a\" 1 => \"b\"",
    "/// `0 = Idle`",
  ] {
    let edit = format!("{comment}\n  // fraktor-added: one record");
    rejects(API, &[("// fraktor-added: one record", &edit)], rule, "gives numbers the meaning of states");
  }
  for comment in
    ["// The count n - 1 = calls before.", "// Scheduler.scala:10: text", "// at 10: ten", "// MAX_CALLS = 3"]
  {
    let edit = format!("{comment}\n  // fraktor-added: one record");
    accepts(API, &template(API).replacen("// fraktor-added: one record", &edit, 1));
  }
}

#[test]
fn the_required_declarations_have_their_types() {
  let rule = "required-declaration";
  for (path, from, to, message) in [
    (API, "action init: bool", "action start: bool", "no `action init: bool`"),
    (API, "action init: bool", "action init", "no `action init: bool`"),
    (API, "action step: bool", "action next: bool", "no `action step: bool`"),
    (MODEL, "action step: bool", "action step", "no `action step: bool`"),
    (API, "val invariant: bool", "val holds: bool", "no `val invariant: bool`"),
    (API, "val invariant: bool", "val invariant", "no `val invariant: bool`"),
    (MODEL, "val invariant: bool", "val holds: bool", "no `val invariant: bool`"),
    (RULES, "pure def contractHolds", "pure def holds", "no `pure def contractHolds`"),
  ] {
    rejects(path, &[(from, to)], rule, message);
  }
  let text = template(MODEL);
  let (before, _) = text.split_once("  run ").unwrap();
  rejects_text(MODEL, &format!("{before}}}\n"), rule, "no witness scenario");
}

#[test]
fn an_internal_spec_joins_its_contract() {
  let call = "    contract::contractHolds(state.seen),\n";
  let message = "does not join `contractHolds(...)`";
  rejects(MODEL, &[(call, "")], "contract", message);
  rejects(MODEL, &[(call, "    contract::contractHolds(state.seen) or true,\n")], "contract", message);
  rejects(MODEL, &[(call, "    // contract::contractHolds(state.seen),\n")], "contract", message);
  rejects_text(RULES, &stateful_boundary().replace(call, ""), "contract", message);
}

#[test]
fn a_mutant_has_its_prefix() {
  let action = "action mutantCancel: bool";
  let rule = "mutant-name";
  // Its comment says that it is a negative control.
  rejects(API, &[(action, "action lateCancel: bool")], rule, "`action lateCancel` is a mutant without the prefix");
  let plain = ("negative control, a cancel", "a cancel");
  for name in ["brokenCancel", "buggyCancel", "cancelMutant", "stepMutantCancel", "initBugLate"] {
    let named = format!("action {name}: bool");
    if name.starts_with("bug") {
      accepts(API, &template(API).replacen(action, &named, 1));
    } else {
      rejects(API, &[plain, (action, &named)], rule, &format!("`action {name}` is a mutant without the prefix"));
    }
  }
  accepts(API, &template(API).replacen(action, "action bugCancel: bool", 1));
}

#[test]
fn a_declaration_has_the_style_of_its_form() {
  for (from, to, message) in [
    ("pure val MAX_CALLS", "pure val maxCalls", "`pure val maxCalls` has another style"),
    ("type Answer =", "type answer_kind =", "`type answer_kind` has another style"),
    ("action cancel: bool", "action do_cancel: bool", "`action do_cancel` has another style"),
    ("action cancel: bool", "action Cancel: bool", "`action Cancel` has another style"),
    ("run cancelTwiceTest", "run cancelTwice", "`run cancelTwice` has another style"),
  ] {
    rejects(API, &[(from, to)], "declaration-name", message);
  }
}

#[test]
fn a_declaration_has_a_section_and_a_line() {
  let rule = "declaration-form";
  for (from, to, message) in [
    ("pure val MAX_CALLS = 3", "const MAX_CALLS: int", "`const MAX_CALLS` has no section"),
    ("pure def cancelled", "def cancelled", "`def cancelled` has no section"),
    ("val refusedOnceExecuted: bool", "temporal refusedOnceExecuted: bool", "`temporal refusedOnceExecuted` has no"),
    ("val refusedOnceExecuted: bool", "invariant refusedOnceExecuted", "`invariant refusedOnceExecuted` has no"),
  ] {
    rejects(API, &[(from, to)], rule, message);
  }
  let second = "pure val MAX_CALLS = 3 pure val MIN_CALLS = 0";
  rejects(API, &[("pure val MAX_CALLS = 3", second)], rule, "`pure val MIN_CALLS` does not begin its line");
}

#[test]
fn a_file_is_modules_only() {
  let open = "the file has an open comment or string";
  rejects_text(API, &(template(API) + "/* open"), "syntax", open);
  rejects_text(API, &(template(API) + "val stray = 1\n"), "syntax", "only `module <name> {` may stand outside");
  rejects_text(API, template(API).trim_end().trim_end_matches('}'), "syntax", "has no closing brace");
  let (header, _) = template(API).split_once("module ").map(|(a, b)| (a.to_owned(), b.to_owned())).unwrap();
  rejects_text(API, &header, "syntax", "the file has no module");
}
