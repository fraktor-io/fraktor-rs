// SPDX-License-Identifier: Apache-2.0
//! What `xtask spec-kind` reads in a spec, in its replays and in the list (#2745). Which rows it
//! accepts is replayed in `spec_separation_mbt.rs`.
use std::path::Path;

use serde_json::json;
use tempfile::{tempdir, TempDir};

#[path = "spec_kind/repository.rs"]
mod repository;
use repository::{create, git, run_cli, spec_kind, write, LIST};

const RULES: &str = "crates/lib-a/specs/door_rules.qnt";
const RULES_TEXT: &str = r#"// spec-kind: boundary
module door_rules {
  type Contract = { opened: int, closed: int }

  pure val fresh: Contract = { opened: 0, closed: 0 }
  pure def open(c: Contract): Contract = { ...c, opened: c.opened + 1 }
  pure def contractHolds(c: Contract, quiet: bool): bool =
    c.closed <= c.opened and (quiet implies c.opened == c.closed)
}
"#;

const MODEL: &str = "crates/lib-a/specs/door.qnt";
const MODEL_TEXT: &str = r#"// spec-kind: impl
module door {
  import door_rules as contract from "./door_rules"

  var isOpen: bool
  var seen: contract::Contract

  action init = all { isOpen' = false, seen' = contract::fresh }
  action step = all { not(isOpen), isOpen' = true, seen' = contract::open(seen) }

  invariant contractKept = contract::contractHolds(seen, not(isOpen))
  val openedOnce = seen.opened <= 1
  val invariant = and { contractKept, openedOnce }
}
"#;

/// A `0.2.x` model, which keeps the state of its contract in a field of its one state record
/// (#3000).
const RECORD_TEXT: &str = r#"// spec-kind: impl
// spec-version: 0.2.0
module door {
  import door_rules as contract from "./door_rules"

  type State = { isOpen: bool, seen: contract::Contract }

  var state: State

  action init = state' = { isOpen: false, seen: contract::fresh }
  action step = state' = { isOpen: true, seen: contract::open(state.seen) }

  val openedOnce = state.seen.opened <= 1
  val invariant = and { contract::contractHolds(state.seen, not(state.isOpen)), openedOnce }
}
"#;

const API: &str = "crates/lib-a/specs/bell.qnt";
const API_TEXT: &str = r#"// spec-kind: interface
// Pekko v2.0.0, Mailbox.scala:219-240.
module bell {
  var rings: int
  var lastTone: str

  action init = all { rings' = 0, lastTone' = "" }
  action step = all { rings' = rings + 1, lastTone' = "high" }
}
"#;
const API_REPLAY: &str = "use lib_a::Bell;\nassert_eq!((state.rings, state.last_tone), (bell.rings(), bell.tone()));\n";

/// A repository with one library crate, the examples, a tool, and these files.
fn repository(files: &[(&str, &str)]) -> TempDir {
  let directory = tempdir().unwrap();
  create(directory.path(), &[("lib-a", "crates/lib-a"), ("demo-examples", "examples")]);
  for (path, text) in files {
    write(directory.path(), path, text);
  }
  directory
}

fn register(root: &Path, spec: &str, main: &str, invariant: &str) {
  write(root, "quint-verify/one.json", &json!({"spec": spec, "main": main, "invariant": invariant}).to_string());
}

fn replayed(root: &Path, spec: &str, source: &str, text: &str) {
  write(root, source, text);
  let entry = json!({"spec": spec, "source": source, "target_crate": "lib-a", "role": "positive"});
  write(root, "mbt-replays/one.json", &entry.to_string());
}

/// Every `[CODE] <path>: <detail>` line of a run, without its `fix:` line, and the exit code.
fn errors(root: &Path) -> (Option<i32>, Vec<String>) {
  let output = run_cli(root);
  let stderr = String::from_utf8(output.stderr).unwrap();
  (output.status.code(), stderr.lines().filter(|line| line.starts_with('[')).map(str::to_owned).collect())
}

/// The codes that `--list` prints for `spec`, hints included.
fn codes(root: &Path, spec: &str) -> String {
  let output = spec_kind(root).arg("--list").output().unwrap();
  let stdout = String::from_utf8(output.stdout).unwrap();
  let line = stdout.lines().find_map(|line| line.strip_prefix(spec)).unwrap_or_else(|| panic!("no {spec}: {stdout}"));
  line.split_whitespace().last().unwrap().to_owned()
}

fn replaced(text: &str, old: &str, new: &str) -> String {
  assert!(text.contains(old), "{old}");
  text.replace(old, new)
}

/// What the command says about the model and its contract with this change.
fn tie(model: &str, rules: &str, main: &str, invariant: &str) -> Vec<String> {
  let repository = repository(&[(MODEL, model), (RULES, rules)]);
  register(repository.path(), MODEL, main, invariant);
  errors(repository.path()).1
}

#[test]
fn a_model_may_keep_its_contract_in_these_forms() {
  let invariant = "val invariant = and { contractKept, openedOnce }";
  let more = |text: &str| format!("{MODEL_TEXT}\n{text}");
  let by_name = "module proof {\n  import door as m\n\n  val invariant = m::contractKept and m::openedOnce\n}\n";
  let whole = "module replay {\n  import door.*\n\n  var picks: int\n}\n";
  let forms = [
    ("a block of terms", MODEL_TEXT.to_owned(), "door", "invariant"),
    ("all", replaced(MODEL_TEXT, invariant, "val invariant = all { openedOnce, contractKept }"), "door", "invariant"),
    ("and", replaced(MODEL_TEXT, invariant, "val invariant = openedOnce and contractKept"), "door", "invariant"),
    ("the contract alone", replaced(MODEL_TEXT, invariant, "val invariant = contractKept"), "door", "invariant"),
    (
      "lines",
      replaced(MODEL_TEXT, invariant, "val invariant = and {\n    contractKept, // the contract\n    openedOnce,\n  }"),
      "door",
      "invariant",
    ),
    (
      "another registered name",
      replaced(MODEL_TEXT, invariant, "val safety = and { contractKept, openedOnce }"),
      "door",
      "safety",
    ),
    ("a proof that names the model", more(by_name), "proof", "invariant"),
    (
      "a proof with constants",
      more(&replaced(by_name, "import door as m", "import door(SIZE = 2) as m")),
      "proof",
      "invariant",
    ),
    ("a module that takes everything", more(whole), "replay", "invariant"),
  ];
  for (name, model, main, registered) in forms {
    assert_eq!(tie(&model, RULES_TEXT, main, registered), Vec::<String>::new(), "{name}");
  }
}

#[test]
fn a_model_that_is_not_tied_says_which_piece_is_missing() {
  let import = "  import door_rules as contract from \"./door_rules\"\n";
  let variable = "  var seen: contract::Contract\n";
  let kept = "  invariant contractKept = contract::contractHolds(seen, not(isOpen))\n";
  let invariant = "and { contractKept, openedOnce }";
  let more = |text: &str| format!("{MODEL_TEXT}\n{text}");
  let no_import = "has not one line `import <x>_rules as contract from \"<file>\"`";
  let no_holder = "has no single module with a `var <seen>: contract::Contract` beside its own state";
  let no_line = "has no line `invariant contractKept = contract::contractHolds(<seen>, ...)` over its variable";
  let no_term = "its registered invariant does not join `contractKept`";
  let wrapper =
    "module checked {\n  import door_rules as contract from \"./door_rules\"\n\n  var seen: contract::Contract\n\n  \
                 invariant contractKept = contract::contractHolds(seen, true)\n  val invariant = contractKept\n}\n";
  let bare = replaced(&replaced(&replaced(MODEL_TEXT, import, ""), variable, ""), kept, "");
  let forms = [
    ("no import", replaced(MODEL_TEXT, import, ""), "door", no_import),
    ("two contracts", replaced(MODEL_TEXT, import, &import.repeat(2)), "door", no_import),
    (
      "a file that is not there",
      replaced(MODEL_TEXT, "\"./door_rules\"", "\"./gate_rules\""),
      "door",
      "imports `door_rules` from crates/lib-a/specs/gate_rules.qnt, which is no `interface` or `boundary` spec with \
       that contract",
    ),
    (
      "a field in place of the variable",
      replaced(MODEL_TEXT, variable, "  var all: { seen: int }\n"),
      "door",
      no_holder,
    ),
    ("a wrapper without a state of its own", format!("{bare}\n{wrapper}"), "checked", no_holder),
    (
      "a second variable",
      replaced(MODEL_TEXT, variable, &format!("{variable}  var old: contract::Contract\n")),
      "door",
      no_line,
    ),
    (
      "a val, which quint does not check in every step",
      replaced(MODEL_TEXT, "  invariant c", "  val c"),
      "door",
      no_line,
    ),
    (
      "a constant in place of the variable",
      replaced(MODEL_TEXT, "Holds(seen", "Holds(contract::fresh"),
      "door",
      no_line,
    ),
    ("not in the registered invariant", replaced(MODEL_TEXT, invariant, "and { openedOnce }"), "door", no_term),
    ("joined with or", replaced(MODEL_TEXT, invariant, "contractKept or openedOnce"), "door", no_term),
    (
      "a block joined with or",
      replaced(MODEL_TEXT, invariant, "and { contractKept, openedOnce } or and { openedOnce }"),
      "door",
      no_term,
    ),
    (
      "a proof that leaves it out",
      more("module proof {\n  import door as m\n\n  val invariant = m::openedOnce\n}\n"),
      "proof",
      no_term,
    ),
    ("another file is registered", MODEL_TEXT.to_owned(), "gate", no_term),
    (
      "a module that takes the model by a name",
      more("module replay {\n  import door as m\n}\n"),
      "door",
      "module `replay` does not import `door` with `.*`, and there quint skips `contractKept`",
    ),
  ];
  for (name, model, main, detail) in forms {
    let above = format!("[NO_CONTRACT_ABOVE] {MODEL}: {detail}");
    assert_eq!(tie(&model, RULES_TEXT, main, "invariant").first(), Some(&above), "{name}");
  }
}

/// A `0.2.x` spec keeps the state of its contract in a field of its one state record (#3000).
#[test]
fn a_model_with_one_state_record_keeps_its_contract_in_a_field() {
  let record = RECORD_TEXT;
  assert_eq!(tie(record, RULES_TEXT, "door", "invariant"), Vec::<String>::new());

  let no_field = "its registered main module has no `var state: State` with one field of `contract::Contract`";
  let no_term = "its registered invariant does not join `contract::contractHolds(state.seen)`";
  let forms = [
    ("a field of another type", "seen: contract::Contract }", "seen: int }", no_field),
    ("two contracts", "seen: contract::Contract }", "seen: contract::Contract, old: contract::Contract }", no_field),
    ("another variable", "var state: State", "var other: State", no_field),
    ("another field", "Holds(state.seen", "Holds(state.isOpen", no_term),
    ("joined with or", ", not(state.isOpen)), openedOnce", ", not(state.isOpen)) or openedOnce", no_term),
    (
      "a model from before 0.2",
      "// spec-version: 0.2.0",
      "// spec-version: 0.1.0",
      "has no single module with a `var <seen>: contract::Contract` beside its own state",
    ),
  ];
  for (name, old, new, detail) in forms {
    let above = format!("[NO_CONTRACT_ABOVE] {MODEL}: {detail}");
    assert_eq!(tie(&replaced(record, old, new), RULES_TEXT, "door", "invariant").first(), Some(&above), "{name}");
  }
}

/// Only a trimmed line before the first `module` says the version, as with `// spec-kind:`.
#[test]
fn only_the_header_says_that_a_model_has_one_state_record() {
  let version = "// spec-version: 0.2.0\n";
  let indented = replaced(RECORD_TEXT, version, &format!("  {version}"));
  assert_eq!(tie(&indented, RULES_TEXT, "door", "invariant"), Vec::<String>::new());

  let old_form = "has no single module with a `var <seen>: contract::Contract` beside its own state";
  let above = format!("[NO_CONTRACT_ABOVE] {MODEL}: {old_form}");
  let without = replaced(RECORD_TEXT, version, "");
  for late in
    [format!("{without}{version}"), replaced(&without, "module door {\n", &format!("module door {{\n{version}"))]
  {
    assert_eq!(tie(&late, RULES_TEXT, "door", "invariant").first(), Some(&above), "{late}");
  }
  let old_model = format!("{MODEL_TEXT}{version}");
  assert_eq!(tie(&old_model, RULES_TEXT, "door", "invariant"), Vec::<String>::new());
}

/// A field of a record inside `State` is no field of `State`.
#[test]
fn a_contract_inside_a_nested_record_is_no_field_of_the_state() {
  let field = "seen: contract::Contract }";
  for (name, fields) in [
    ("beside the field", "last: { at: int, old: contract::Contract, by: int }, seen: contract::Contract }"),
    ("last in the record", "seen: contract::Contract, last: { at: int, old: contract::Contract }}"),
    ("in a tuple", "seen: contract::Contract, last: (int, { at: int, old: contract::Contract, by: int }), }"),
  ] {
    assert_eq!(
      tie(&replaced(RECORD_TEXT, field, fields), RULES_TEXT, "door", "invariant"),
      Vec::<String>::new(),
      "{name}"
    );
  }

  let no_field = "its registered main module has no `var state: State` with one field of `contract::Contract`";
  let above = format!("[NO_CONTRACT_ABOVE] {MODEL}: {no_field}");
  for fields in
    ["last: { at: int, seen: contract::Contract, by: int } }", "last: { at: int, seen: contract::Contract }}"]
  {
    let nested = replaced(RECORD_TEXT, field, fields);
    assert_eq!(tie(&nested, RULES_TEXT, "door", "invariant").first(), Some(&above), "{fields}");
  }
}

#[test]
fn a_contract_that_promises_nothing_ties_no_model() {
  let holds = "c.closed <= c.opened and (quiet implies c.opened == c.closed)";
  let forms = [
    ("always true", replaced(RULES_TEXT, holds, "true")),
    ("another name", replaced(RULES_TEXT, "contractHolds", "holds")),
    ("a state of its own", replaced(RULES_TEXT, "  pure val fresh", "  var last: int\n  pure val fresh")),
    ("the kind of a mechanism", replaced(RULES_TEXT, "boundary", "impl")),
  ];
  for (name, rules) in forms {
    let said = tie(MODEL_TEXT, &rules, "door", "invariant");
    let above = format!(
      "[NO_CONTRACT_ABOVE] {MODEL}: imports `door_rules` from {RULES}, which is no `interface` or `boundary` spec \
       with that contract"
    );
    assert!(said.contains(&above), "{name}: {said:?}");
  }
}

/// A contract with a small system of its own, and a file of rules alone.
#[test]
fn a_boundary_spec_checks_its_contract() {
  let system = |invariant: &str| {
    let open = "module door_contract {\n  import door_rules.*\n\n  var c: Contract\n\n";
    let steps = "  action init = c' = fresh\n  action step = c' = open(c)\n\n";
    format!("{RULES_TEXT}\n{open}{steps}{invariant}}}\n")
  };
  let named = "  val contractKept = contractHolds(c, false)\n  val invariant = and { contractKept, true }\n";
  let rules = "has no module `<x>_rules` without state whose `contractHolds` uses what it is given";
  let unchecked = "its registered invariant does not join `contractHolds(...)`";
  let ignored = replaced(RULES_TEXT, "c.closed <= c.opened and (quiet implies c.opened == c.closed)", "true");
  let forms = [
    ("a term", system("  val invariant = and { contractHolds(c, false), true }\n"), None),
    ("a named term", system(named), None),
    ("not registered", system("  val invariant = c.opened >= 0\n"), Some(unchecked)),
    ("negated", system("  val invariant = not(contractHolds(c, false))\n"), Some(unchecked)),
    ("direct disjunction", system("  val invariant = contractHolds(c, false) or not(false)\n"), Some(unchecked)),
    (
      "named disjunction",
      system(&replaced(named, "contractHolds(c, false)", "contractHolds(c, false) or not(false)")),
      Some(unchecked),
    ),
    (
      "a name for something else",
      system(&replaced(named, "contractHolds(c, false)", "c.opened >= 0")),
      Some(unchecked),
    ),
    ("always true", replaced(&system(named), RULES_TEXT, &ignored), Some(rules)),
    ("rules under another name", replaced(&system(named), "door_rules", "door_promises"), Some(rules)),
    ("rules alone", RULES_TEXT.to_owned(), Some("no `impl` spec keeps the contract of this file of rules")),
  ];
  for (name, text, missing) in forms {
    let repository = repository(&[(RULES, &text)]);
    register(repository.path(), RULES, "door_contract", "invariant");
    let expected: Vec<String> =
      missing.map(|detail| format!("[NO_CONTRACT_FORM] {RULES}: {detail}")).into_iter().collect();
    assert_eq!(errors(repository.path()).1, expected, "{name}");
  }
}

/// What an API spec and its replay show: the whole list of codes for each pair.
#[test]
fn an_api_spec_shows_what_no_user_can_see() {
  let observed =
    "// spec-kind: interface\n// Pekko: Bell.java:7.\nmodule bell_rules {\n  type Observation = { rings: int }\n  \
                  pure def contractHolds(o: Observation): bool = o.rings >= 0\n}\nmodule bell {\n  var inner: int\n}\n";
  let record =
    "// spec-kind: interface\n// Pekko: reference.conf:12.\nmodule bell {\n  type State = {\n    rings: int, \
                // counted\n    tone: contract::Tone,\n  }\n\n  var s: State\n}\n";
  let inline = replaced(record, "var s: State", "var s: { rings: int, hidden: bool }");
  let note = |text: &str| replaced(API_TEXT, "module bell", &format!("// {text}\nmodule bell"));
  let forms = [
    ("separated", API_TEXT.to_owned(), API_REPLAY, "-"),
    ("in snake case only", API_TEXT.to_owned(), "(rings, last_tone)", "-"),
    ("a name inside another", API_TEXT.to_owned(), "(rings_seen, last_tone)", "STATE_NOT_SEEN"),
    ("a name in a comment", API_TEXT.to_owned(), "last_tone // rings\n/* rings */", "STATE_NOT_SEEN"),
    ("the fields of a record", record.to_owned(), "(rings, tone)", "-"),
    ("not the record itself", record.to_owned(), "(s, tone)", "STATE_NOT_SEEN"),
    ("a record without a name", inline, "(rings, tone)", "STATE_NOT_SEEN"),
    ("only what the rules observe", observed.to_owned(), "rings", "-"),
    ("a hidden item", API_TEXT.to_owned(), "use lib_a::test_support::Bell; (rings, last_tone)", "HIDDEN_ITEM"),
    ("a hidden item in a comment", API_TEXT.to_owned(), "(rings, last_tone) // not test_support", "-"),
    ("no line of Pekko", replaced(API_TEXT, ".scala:219-240", ".scala"), API_REPLAY, "NO_PEKKO_LINES"),
    ("a document of Pekko", replaced(API_TEXT, "Mailbox.scala:219-240", "mailboxes.md:31"), API_REPLAY, "-"),
    ("a difference", note("CAUTION it rings twice."), API_REPLAY, "CAUTION_NOT_APPROVED"),
    ("an approved one", note("CAUTION it rings twice (2026-12-24, #2745)."), API_REPLAY, "-"),
    ("an approval over two lines", note("CAUTION: it rings twice (2026-12-24,\n// #2745)."), API_REPLAY, "-"),
    ("no such day", note("CAUTION it rings twice (2026-24-12, #2745)."), API_REPLAY, "CAUTION_NOT_APPROVED"),
    ("no number sign", note("CAUTION it rings twice (2026-12-24, 2745)."), API_REPLAY, "CAUTION_NOT_APPROVED"),
    ("no number", note("CAUTION it rings twice (2026-12-24, #)."), API_REPLAY, "CAUTION_NOT_APPROVED"),
    ("not a number", note("CAUTION it rings twice (2026-12-24, #27TBD)."), API_REPLAY, "CAUTION_NOT_APPROVED"),
    ("one of two", note("CAUTION it hums. CAUTION it rings (2026-12-24, #2745)."), API_REPLAY, "CAUTION_NOT_APPROVED"),
    ("another paragraph", note("CAUTION it hums.\n//\n// (2026-12-24, #2745)"), API_REPLAY, "CAUTION_NOT_APPROVED"),
    ("another word", note("PRECAUTION, CAUTIONARY"), API_REPLAY, "-"),
  ];
  for (name, spec, replay, expected) in forms {
    let repository = repository(&[(API, &spec)]);
    replayed(repository.path(), API, "crates/lib-a/tests/bell.rs", replay);
    assert_eq!(codes(repository.path(), API), expected, "{name}");
  }
}

/// An internal spec may name hidden items and internal state, and may differ from Pekko.
#[test]
fn an_internal_spec_has_no_further_duty() {
  let text = replaced(MODEL_TEXT, "module door {", "// CAUTION\nmodule door {");
  let repository = repository(&[(MODEL, &text), (RULES, RULES_TEXT)]);
  register(repository.path(), MODEL, "door", "invariant");
  replayed(repository.path(), MODEL, "crates/lib-a/src/door_test.rs", "use crate::test_support;");
  assert_eq!(errors(repository.path()), (Some(0), vec![]));
}

#[test]
fn every_spec_of_a_crate_is_judged() {
  let loose = "// spec-kind: impl\nmodule m {}\n";
  let repository = repository(&[
    (".gitignore", "ignored.qnt\n"),
    ("crates/lib-a/specs/ignored.qnt", loose),
    ("crates/lib-a/specs/tracked.qnt", loose),
    ("crates/lib-a/specs/untracked.qnt", loose),
    ("crates/lib-a/tests/stray.qnt", loose),
    ("crates/lib-a/specs/of_examples.qnt", loose),
    ("examples/tests/shown.rs", ""),
    ("examples/specs/outside.qnt", loose),
    ("tools/demo-tool/specs/tool.qnt", loose),
    ("crates/edge/specs/frame.qnt", "// spec-kind: interface\nmodule m {}\n"),
  ]);
  let root = repository.path();
  replayed(root, "crates/lib-a/specs/of_examples.qnt", "examples/tests/shown.rs", "");
  write(root, "crates/lib-a/specs/gone.qnt", loose);
  git(root, &["add", "crates/lib-a/specs/tracked.qnt", "crates/lib-a/specs/gone.qnt"]);
  std::fs::remove_file(root.join("crates/lib-a/specs/gone.qnt")).unwrap();
  let no_import = "has not one line `import <x>_rules as contract from \"<file>\"`";
  let expected = vec![
    "[SPEC_KIND_INPUT] crates/lib-a/tests/stray.qnt: lies in no `specs/` directory, so no check would find it".into(),
    format!("[NO_CONTRACT_ABOVE] crates/lib-a/specs/tracked.qnt: {no_import}"),
    format!("[NO_CONTRACT_ABOVE] crates/lib-a/specs/untracked.qnt: {no_import}"),
  ];
  assert_eq!(errors(root), (Some(1), expected));
  assert_eq!(codes(root, "crates/lib-a/specs/of_examples.qnt"), "-");
  assert_eq!(codes(root, "crates/edge/specs/frame.qnt"), "-", "Pekko has no edge module to cite");
}

#[test]
fn every_line_of_the_list_is_a_path_or_a_path_with_a_reason() {
  let (loose, other) = ("crates/lib-a/specs/a.qnt", "crates/lib-a/specs/b.qnt");
  let form = |line: &str| format!("`{line}` is neither `<path>` nor `<path>  # <reason>`");
  let reason = format!("`{loose}` is not followed by two spaces, `# ` and a reason");
  let order = |path: &str, before: &str| format!("`{path}` is not after `{before}`; sort the rows, one for each path");
  let lists = [
    (format!("{loose}\n{other}  # an urgent fix\n"), None),
    (format!("{loose}  # \n{other}\n"), Some((1, reason.clone()))),
    (format!("{loose}  #\n{other}\n"), Some((1, reason.clone()))),
    (format!("{loose} # an urgent fix\n{other}\n"), Some((1, reason.clone()))),
    (format!("{loose}  # an urgent fix \n{other}\n"), Some((1, reason.clone()))),
    (format!("{loose}  an urgent fix\n{other}\n"), Some((1, reason.clone()))),
    (format!("{loose} \n{other}\n"), Some((1, reason))),
    (format!("{loose}\n\n{other}\n"), Some((2, form("")))),
    (format!("# not separated yet\n{loose}\n{other}\n"), Some((1, form("# not separated yet")))),
    (
      format!("{loose}\n{other}\ntools/xtask/specs/spec_kind.qnt\n"),
      Some((3, form("tools/xtask/specs/spec_kind.qnt"))),
    ),
    (format!("{other}\n{loose}\n"), Some((2, order(loose, other)))),
    (format!("{loose}\n{loose}\n{other}\n"), Some((2, order(loose, loose)))),
  ];
  for (list, wrong) in lists {
    let text = "// spec-kind: impl\nmodule m {}\n";
    let repository = repository(&[(loose, text), (other, text), (LIST, &list)]);
    let expected: Vec<String> =
      wrong.into_iter().map(|(line, detail)| format!("[SPEC_KIND_INPUT] {LIST}:{line}: {detail}")).collect();
    assert_eq!(errors(repository.path()), (Some(i32::from(!expected.is_empty())), expected), "{list}");
  }
}

/// The totals and the warnings of a run that separates a spec, changes one that stays listed, and
/// adds a listed spec and an internal one: first as a developer sees them, then as annotations in
/// GitHub Actions.
#[test]
fn a_run_prints_every_row_and_the_totals() {
  let (old, hinted, new) = ("crates/lib-a/specs/a.qnt", "crates/lib-a/specs/b.qnt", "crates/lib-a/specs/c.qnt");
  let done = "crates/lib-a/specs/d.qnt";
  let difference = |status: &str, more: &str| format!("status: {status}\ntitle: \"one\"\n{more}");
  let loose = "// spec-kind: impl\nmodule m {}\n";
  let repository = repository(&[
    (old, loose),
    (hinted, "// spec-kind: interface\nmodule m {\n  var x: int\n}\n"),
    (done, "// spec-kind: interface\nmodule m {}\n"),
    (LIST, &format!("{old}\n{hinted}\n{done}\n")),
    ("docs/pekko-differences/open.yaml", &difference("open", "")),
    ("docs/pekko-differences/seen.yaml", &difference("—", "")),
    ("docs/pekko-differences/said.yaml", &difference("—", "api_visible: true\n")),
    ("docs/pekko-differences/inside.yaml", &difference("—", "api_visible: false\n")),
  ]);
  let root = repository.path();
  git(root, &["add", "-A"]);
  git(root, &["commit", "-qm", "main"]);
  write(root, old, "// spec-kind: impl\nmodule m {\n  var x: int\n}\n");
  write(root, done, "// spec-kind: interface\n// Pekko: Bell.java:7.\nmodule m {\n  pure val one = 1\n}\n");
  write(root, new, loose);
  write(root, MODEL, MODEL_TEXT);
  write(root, RULES, RULES_TEXT);
  register(root, MODEL, "door", "invariant");
  write(root, LIST, &format!("{old}\n{hinted}\n{new}  # an urgent fix\n"));
  let warnings = format!(
    "warning[unseparated-spec]: {old}: NO_CONTRACT_ABOVE\nwarning[unseparated-spec]: {hinted}: STATE_NOT_SEEN, \
     NO_PEKKO_LINES\nwarning[unseparated-spec]: {new}: NO_CONTRACT_ABOVE\n"
  );
  let totals = [
    format!("specs not separated yet: 3 (2 by a certain finding, 1 by hints only, 1 with a reason), see {LIST}"),
    "lasting differences from Pekko that users can see: 2, see docs/pekko-differences/".to_owned(),
    format!("new rows: {new} (an urgent fix)"),
    format!("changed here and still not separated: {old}"),
    format!("new internal specs: {new} (2 lines), {MODEL} (14 lines), {RULES} (9 lines)"),
  ];
  let printed = |prefix: &str| totals.iter().map(|line| format!("{prefix}{line}\n")).collect::<String>();
  let warnings = warnings + &printed("warning[spec-kind]: ");
  let output = run_cli(root);
  assert_eq!(String::from_utf8(output.stderr).unwrap(), warnings);
  assert_eq!(String::from_utf8(output.stdout).unwrap(), "spec-kind: ok (6 specs)\n");
  assert_eq!(output.status.code(), Some(0));
  let output = spec_kind(root).env("GITHUB_ACTIONS", "true").output().unwrap();
  assert_eq!(String::from_utf8(output.stderr).unwrap(), warnings);
  let annotations = printed("::warning title=spec-kind::");
  assert_eq!(String::from_utf8(output.stdout).unwrap(), annotations + "spec-kind: ok (6 specs)\n");
}

/// A change of a listed spec is named and fails nothing. Comments and imports are no change.
#[test]
fn a_change_of_a_listed_spec_is_named() {
  let path = "crates/lib-a/specs/a.qnt";
  let text = "// spec-kind: impl\nmodule m {\n  import basics.* from \"./basics\"\n\n  var x: int\n}\n";
  let forms = [
    ("nothing", text.to_owned(), false),
    ("a definition", replaced(text, "x: int", "x: str"), true),
    ("a new definition", replaced(text, "x: int", "x: int\n  var y: int"), true),
    ("a comment", replaced(text, "x: int", "x: int // how many"), false),
    ("an import", replaced(text, "./basics", "../basics"), false),
    ("empty lines", replaced(text, "\n\n", "\n\n\n"), false),
  ];
  for (name, changed, is_named) in forms {
    let repository = repository(&[(path, text), (LIST, &format!("{path}\n"))]);
    let root = repository.path();
    git(root, &["add", "-A"]);
    git(root, &["commit", "-qm", "main"]);
    write(root, path, &changed);
    let output = run_cli(root);
    let stderr = String::from_utf8(output.stderr).unwrap();
    let said: Vec<&str> = stderr.lines().filter(|line| line.contains("changed here")).collect();
    let line = format!("warning[spec-kind]: changed here and still not separated: {path}");
    assert_eq!(said, if is_named { vec![line.as_str()] } else { vec![] }, "{name}");
    assert_eq!(output.status.code(), Some(0), "{name}");
  }
}

#[test]
fn an_empty_list_asks_to_be_deleted_with_its_rules() {
  let repository = repository(&[(LIST, "")]);
  let output = run_cli(repository.path());
  let retire = format!("{LIST} has no row left; delete it and remove its rules from `xtask spec-kind`");
  let stderr = String::from_utf8(output.stderr).unwrap();
  assert_eq!(stderr, format!("warning[empty-spec-separation-lock]: {retire}\n"));
  assert_eq!(String::from_utf8(output.stdout).unwrap(), "spec-kind: ok (0 specs)\n");
  assert_eq!(output.status.code(), Some(0));
}

/// A developer without a base sees the findings. CI has one, or something is wrong with its
/// checkout.
#[test]
fn ci_needs_a_base_to_compare_the_list_with() {
  let repository = repository(&[]);
  let root = repository.path();
  assert_eq!(errors(root), (Some(0), vec![]));
  let output = spec_kind(root).env("GITHUB_ACTIONS", "true").output().unwrap();
  assert_eq!(output.status.code(), Some(1));
  let stderr = String::from_utf8(output.stderr).unwrap();
  assert_eq!(stderr, "[SPEC_KIND_INPUT] base commit: none found to compare the list with\n");
}

/// Comment markers inside normal, escaped or raw string literals do not hide later code or drop
/// contract lines, while real comments after strings are still stripped.
#[test]
fn comment_markers_inside_strings_do_not_hide_code() {
  let hidden = "crates/lib-a/tests/replay.rs";
  let cases = [
    ("line comment marker in string", "let _u = \"https://example.com\"; lib_a::test_support::x();\n", true),
    ("block comment marker in string", "let _s = \"/*\"; lib_a::test_support::x();\n", true),
    ("escaped quote before marker", "let _s = \"a \\\" /*\"; lib_a::test_support::x();\n", true),
    ("raw string with comment markers", "let _s = r#\"/* raw //\"#; lib_a::test_support::x();\n", true),
    ("escaped backslash closes string before comment", "let _s = \"a \\\\\"; // lib_a::test_support::x()\n", false),
    ("char quote literal before comment", "let _q = '\"'; // lib_a::test_support::x()\n", false),
  ];
  for (name, extra, expects_hidden) in cases {
    let repository = repository(&[(API, API_TEXT)]);
    let root = repository.path();
    replayed(root, API, hidden, &format!("{API_REPLAY}{extra}"));
    let expected = if expects_hidden { "HIDDEN_ITEM" } else { "-" };
    assert_eq!(codes(root, API), expected, "{name}");
  }

  let with_string_marker =
    replaced(MODEL_TEXT, "var isOpen: bool", "var isOpen: bool\n  pure val note: str = \"/* kept //\"\n");
  let repository = repository(&[(RULES, RULES_TEXT), (MODEL, &with_string_marker)]);
  register(repository.path(), MODEL, "door", "invariant");
  assert_eq!(errors(repository.path()), (Some(0), vec![]));
}
