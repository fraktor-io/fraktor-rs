// SPDX-License-Identifier: Apache-2.0
//! Replay every Quint state through the production CLI in both roles.
//!
//! The base role is this binary judging a sandbox checkout against its embedded
//! lock, as CI's base step does. The candidate role is a checker whose lock is the
//! candidate's own lock.
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::atomic::{AtomicUsize, Ordering},
};

use serde_json::{Value, json};
use syn_check::rule_ids;

const LOCK: &str = "tools/syn-check/complexity.lock";
const FRESH: &str = "crates/h1-sandbox/src/lib.rs";
const RULE: [&str; 2] = ["--rules", "function-complexity"];
const BOTH: [&str; 2] = ["verdicts", "candVerdicts"];

// Sandboxes sit below `tests` and `target`, so the replay fails if scoping looks at absolute paths.
fn sandbox() -> PathBuf {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let id = NEXT.fetch_add(1, Ordering::Relaxed);
  let root = env::temp_dir().join("tests/target").join(format!("complexity-{}-{id}", std::process::id()));
  fs::create_dir_all(&root).unwrap();
  root
}

fn syn_check(root: &Path, args: &[&str]) -> Output {
  Command::new(env!("CARGO_BIN_EXE_syn-check")).current_dir(root).args(args).output().unwrap()
}

/// A real function of the embedded lock: the only one of its file, locked at cyclomatic 17 and cognitive 16.
fn locked() -> (String, String) {
  let rows: Vec<Vec<&str>> =
    include_str!("../complexity.lock").lines().map(|l| l.split_whitespace().collect()).collect();
  rows
    .iter()
    .filter(|row| row[2] == "cyclomatic" && row[3] == "17")
    .find(|row| {
      let same_file: Vec<_> = rows.iter().filter(|other| other[0] == row[0]).collect();
      same_file.len() == 2 && same_file.iter().any(|o| o[1] == row[1] && o[2] == "cognitive" && o[3] == "16")
    })
    .map(|row| (row[0].to_string(), row[1].to_string()))
    .expect("the embedded lock has a function locked alone in its file at cyclomatic 17 and cognitive 16")
}

/// A body with the exact scores: each `?` adds 1 cyclomatic, each closure around the one `if` adds 1 cognitive.
fn body(scores: &Value) -> Option<String> {
  let (cyc, cog) = (scores["cyc"].as_u64().unwrap() as usize, scores["cog"].as_u64().unwrap() as usize);
  (cyc > 0).then(|| format!("{}let _c = {}{{ if x.is_some() {{}} }}; x", "x?; ".repeat(cyc - 2), "|| ".repeat(cog - 1)))
}

/// A file defining `name` once per live entry of `scores`. Later definitions keep the name through a
/// trait impl for a method, or an inline module for a free function, as a contributor would write them.
fn source(name: &str, scores: &[&Value], as_tests: bool) -> String {
  let mut out = String::from(if as_tests { "#![cfg(test)]\n" } else { "" });
  let (ty, method) = name.split_once("::").map_or((None, name), |(ty, method)| (Some(ty), method));
  if let Some(ty) = ty {
    out.push_str(&format!("struct {ty};\n"));
  }
  for (index, body) in scores.iter().filter_map(|scores| body(scores)).enumerate() {
    let def = format!("fn {method}(x: Option<u32>) -> Option<u32> {{ {body} }}");
    out.push_str(&match (ty, index) {
      | (Some(ty), 0) => format!("impl {ty} {{\n  {def}\n}}\n"),
      | (Some(ty), _) => format!("trait Shadow{index} {{ fn {method}(x: Option<u32>) -> Option<u32>; }}\nimpl Shadow{index} for {ty} {{\n  {def}\n}}\n"),
      | (None, 0) => format!("{def}\n"),
      | (None, _) => format!("mod shadow{index} {{\n  {def}\n}}\n"),
    });
  }
  out
}

fn verdicts(file: &str, output: &Output) -> Value {
  let report: Value =
    serde_json::from_slice(&output.stdout).unwrap_or_else(|_| panic!("{}", String::from_utf8_lossy(&output.stderr)));
  assert_eq!(report["summary"]["parse_failures"], 0);
  let violations = report["violations"].as_array().unwrap();
  assert_eq!(output.status.code(), Some(i32::from(!violations.is_empty())));
  let mut seen = json!({"fCyc": "clean", "fCog": "clean", "gCyc": "clean", "gCog": "clean"});
  for v in violations {
    let path = v["path"].as_str().unwrap().replace('\\', "/");
    let function = if path == file { "f" } else { "g" };
    assert!(function == "f" || path == FRESH, "{path}");
    let message = v["message"].as_str().unwrap();
    let metric = if message.contains(" cyclomatic: ") { "Cyc" } else { "Cog" };
    let key = format!("{function}{metric}");
    assert_eq!(seen[&key], "clean", "one verdict per metric: {v}");
    let kinds = [
      ("locked function defined", "sharedRow"),
      ("lower lock", "tighten"),
      ("remove stale", "stale"),
      ("exceeds lock", "growth"),
      ("limit ", "overflow"),
      ("new lock", "newRow"),
      ("raised lock", "raisedRow"),
    ];
    seen[&key] = json!(kinds.iter().find(|(text, _)| message.contains(text)).unwrap().1);
  }
  seen
}

fn observe(locked: &(String, String), state: &Value, as_tests: bool) -> Value {
  let (file, function) = locked;
  let root = sandbox();
  let files =
    [(file.as_str(), function.as_str(), vec![&state["f"], &state["twin"]]), (FRESH, "fresh", vec![&state["g"]])];
  for (path, name, scores) in files {
    fs::create_dir_all(root.join(path).parent().unwrap()).unwrap();
    fs::write(root.join(path), source(name, &scores, as_tests)).unwrap();
  }
  let mut rows = String::new();
  for (key, path, name) in [("rowF", file.as_str(), function.as_str()), ("rowG", FRESH, "fresh")] {
    for (field, metric) in [("cyc", "cyclomatic"), ("cog", "cognitive")] {
      let cap = state[key][field].as_u64().unwrap();
      if cap > 0 {
        rows.push_str(&format!("{path} {name} {metric} {cap}\n"));
      }
    }
  }
  let scan = [&RULE[..], &[file.as_str(), FRESH]].concat();
  fs::create_dir_all(root.join("tools/syn-check")).unwrap();
  fs::write(root.join(LOCK), &rows).unwrap();
  let base = verdicts(file, &syn_check(&root, &scan));
  fs::remove_dir_all(root.join("tools")).unwrap();
  fs::write(root.join("cand.lock"), &rows).unwrap();
  let candidate = verdicts(file, &syn_check(&root, &[&["--complexity-baseline", "cand.lock"], &scan[..]].concat()));
  fs::remove_dir_all(root).unwrap();
  json!({"verdicts": base, "candVerdicts": candidate})
}

fn expected(state: &Value) -> Value {
  json!({"verdicts": state["verdicts"], "candVerdicts": state["candVerdicts"]})
}

/// The first state whose observation differs. `broken` turns the observation into what a
/// checker with one known defect would report; `as_tests` feeds it a classifier's view.
fn replay(as_tests: bool, broken: fn(&mut Value)) -> Option<Value> {
  let traces: Vec<Vec<Value>> = serde_json::from_str(include_str!("complexity_traces.json")).unwrap();
  assert_eq!(traces.len(), 11);
  let locked = locked();
  for (index, trace) in traces.iter().enumerate() {
    assert!(!trace.is_empty());
    for (step, state) in trace.iter().enumerate() {
      let mut observed = observe(&locked, state, as_tests);
      broken(&mut observed);
      if observed != expected(state) {
        return Some(json!([index, step, state["event"], expected(state), observed]));
      }
    }
  }
  None
}

fn first_divergence(diff: Option<Value>) -> (u64, u64, String) {
  let diff = diff.expect("the defect must make the replay diverge");
  (diff[0].as_u64().unwrap(), diff[1].as_u64().unwrap(), diff[2].as_str().unwrap().to_string())
}

/// A checker that accepts `verdict` in the base role only, or in both roles.
fn accept(observed: &mut Value, verdict: &str, roles: &[&str]) {
  for role in roles {
    for key in ["fCyc", "fCog", "gCyc", "gCog"] {
      if observed[role][key] == verdict {
        observed[role][key] = json!("clean");
      }
    }
  }
}

#[test]
fn replay_complexity() {
  assert!(rule_ids().contains(&("function-complexity", true)));
  assert_eq!(replay(false, |_| {}), None);
}

#[test]
fn accepts_new_row() {
  assert_eq!(first_divergence(replay(false, |v| accept(v, "newRow", &["verdicts"]))), (1, 2, "addRow".into()));
}

#[test]
fn accepts_raised_row() {
  assert_eq!(first_divergence(replay(false, |v| accept(v, "raisedRow", &["verdicts"]))), (2, 1, "raiseRow".into()));
}

#[test]
fn accepts_growth() {
  assert_eq!(first_divergence(replay(false, |v| accept(v, "growth", &BOTH))), (3, 1, "grow".into()));
}

#[test]
fn accepts_stale() {
  assert_eq!(first_divergence(replay(false, |v| accept(v, "stale", &BOTH))), (5, 1, "shrink".into()));
}

#[test]
fn accepts_shared_row() {
  let diff = replay(false, |v| accept(v, "sharedRow", &BOTH)).expect("the defect must make the replay diverge");
  assert_eq!((diff[0].as_u64(), diff[1].as_u64(), diff[2].as_str()), (Some(8), Some(1), Some("swapFn")));
  assert_eq!((&diff[3]["verdicts"]["fCyc"], &diff[4]["verdicts"]["fCyc"]), (&json!("sharedRow"), &json!("clean")));
}

#[test]
fn scopes_on_absolute_path() {
  assert_eq!(first_divergence(replay(true, |_| {})), (0, 0, "init".into()));
}

fn fixture(lock: &str, files: &[(&str, &str)]) -> PathBuf {
  let root = sandbox();
  fs::write(root.join("own.lock"), lock).unwrap();
  for (path, text) in files {
    fs::create_dir_all(root.join(path).parent().unwrap()).unwrap();
    fs::write(root.join(path), text).unwrap();
  }
  root
}

fn branchy(name: &str, ifs: usize) -> String {
  format!("fn {name}(x: u32) {{ {} }}\n", "if x > 0 {} ".repeat(ifs))
}

#[test]
fn a_checkout_without_its_lock_fails_closed() {
  let root = fixture("", &[(FRESH, "fn fresh() {}\n")]);
  fs::create_dir_all(root.join("tools/syn-check")).unwrap();
  let output = syn_check(&root, &[&RULE[..], &[FRESH]].concat());
  fs::remove_dir_all(root).unwrap();
  assert_eq!(output.status.code(), Some(2));
}

#[test]
fn baseline_flag_is_refused_inside_a_checkout_with_a_lock() {
  let root = fixture("", &[(FRESH, "fn fresh() {}\n")]);
  fs::create_dir_all(root.join("tools/syn-check")).unwrap();
  fs::write(root.join(LOCK), "").unwrap();
  let output = syn_check(&root, &["--complexity-baseline", "own.lock", FRESH]);
  fs::remove_dir_all(root).unwrap();
  assert_eq!(output.status.code(), Some(2));
  assert!(String::from_utf8(output.stderr).unwrap().contains("--complexity-baseline is refused"));
}

#[test]
fn invalid_lock_rows_are_errors() {
  let rows = [
    "bad row",
    "crates/x/src/a.rs f cyclomatic 15",
    "crates/x/src/a.rs f halstead 16",
    "crates/x/src/a.rs f cyclomatic 16 #0",
    "tools/x/src/a.rs f cyclomatic 16",
    "crates/x/../a.rs f cyclomatic 16",
    "crates/x/src/a.rs f cyclomatic 16\ncrates/x/src/a.rs f cyclomatic 17",
  ];
  for row in rows {
    let root = fixture(row, &[(FRESH, "fn fresh() {}\n")]);
    let output = syn_check(&root, &["--complexity-baseline", "own.lock", FRESH]);
    fs::remove_dir_all(root).unwrap();
    assert_eq!(output.status.code(), Some(2), "{row}");
    assert!(String::from_utf8(output.stderr).unwrap().contains("invalid or duplicate lock"), "{row}");
  }
}

fn questions(count: usize) -> String {
  "x?; ".repeat(count)
}

#[test]
fn same_named_functions_count_as_their_highest_score_where_unlocked() {
  let low = "struct S;\nimpl From<u8> for S { fn from(x: u8) -> S { if x > 0 {} S } }\n";
  let high = format!("impl From<u16> for S {{ fn from(x: u16) -> S {{ {}S }} }}\n", "if x > 0 {} ".repeat(16));
  let root = fixture("", &[(FRESH, &format!("{low}{high}"))]);
  let output = syn_check(&root, &["--complexity-baseline", "own.lock", "--format", "text", FRESH]);
  fs::remove_dir_all(root).unwrap();
  let text = String::from_utf8(output.stdout).unwrap();
  assert!(text.contains(&format!("{FRESH}:3:1: function-complexity: S::from cyclomatic: 17, limit 15")), "{text}");
}

// A new same-named function takes over a locked function's scores while the original is hollowed out.
#[test]
fn a_swapped_in_twin_of_a_locked_function_names_both_definitions() {
  let original = "struct Message;\nimpl Message {\n  fn display_text(x: Option<u32>) -> Option<u32> { x }\n}\n";
  let twin = format!(
    "trait Shadow {{ fn display_text(x: Option<u32>) -> Option<u32>; }}\nimpl Shadow for Message {{\n  fn display_text(x: Option<u32>) -> Option<u32> {{ {}x }}\n}}\n",
    questions(16)
  );
  let lock = format!("{FRESH} Message::display_text cyclomatic 17 #1144\n");
  let root = fixture(&lock, &[(FRESH, &format!("{original}{twin}"))]);
  let output = syn_check(&root, &["--complexity-baseline", "own.lock", "--format", "text", FRESH]);
  fs::remove_dir_all(root).unwrap();
  assert_eq!(output.status.code(), Some(1));
  let first = String::from_utf8(output.stdout).unwrap().lines().next().unwrap_or_default().to_string();
  assert_eq!(
    first,
    format!(
      "{FRESH}:7:1: function-complexity: Message::display_text cyclomatic: 17, locked function defined 2 times at lines 3, 7 (tracked in #1144)"
    )
  );
}

#[test]
fn functions_inside_const_static_and_associated_initializers_are_measured() {
  let body = format!("(x: Option<u32>) -> Option<u32> {{ {}x }}", questions(17));
  let forms = [
    ("_", format!("const _: () = {{ fn hidden{body} }};\n")),
    ("_", format!("struct P;\nconst _: () = {{ impl P {{ fn run{body} }} }};\n")),
    ("HOOK", format!("static HOOK: fn(Option<u32>) -> Option<u32> = |x| {{ {}x }};\n", questions(17))),
    ("P::CHECK", format!("struct P;\nimpl P {{ const CHECK: () = {{ fn hidden{body} }}; }}\n")),
    ("T::CHECK", format!("trait T {{ const CHECK: () = {{ fn hidden{body} }}; }}\n")),
    ("outer", format!("fn outer() {{ mod inner {{ pub fn hidden{body} }} }}\n")),
  ];
  for (name, text) in forms {
    let root = fixture("", &[(FRESH, &text)]);
    let output =
      syn_check(&root, &[&RULE[..], &["--complexity-baseline", "own.lock", "--format", "text", FRESH]].concat());
    fs::remove_dir_all(root).unwrap();
    let report = String::from_utf8(output.stdout).unwrap();
    assert!(report.contains(&format!("function-complexity: {name} cyclomatic: 18, limit 15")), "{text}\n{report}");
  }
}

#[test]
fn test_functions_and_test_files_are_not_measured() {
  let module = format!("#[cfg(test)]\nmod tests {{\n  {}}}\n#[test]\n{}", branchy("in_mod", 16), branchy("marked", 16));
  let files = [(FRESH, module.as_str()), ("crates/h1-sandbox/src/lib_test.rs", &branchy("helper", 16))];
  let root = fixture("", &files);
  let output = syn_check(&root, &[&RULE[..], &["--complexity-baseline", "own.lock", "crates/h1-sandbox"]].concat());
  assert_eq!(output.status.code(), Some(0), "{}", String::from_utf8_lossy(&output.stdout));
  fs::write(root.join(FRESH), branchy("prod", 16)).unwrap();
  let args = ["--complexity-baseline", "own.lock", "--format", "text", "crates/h1-sandbox"];
  let output = syn_check(&root, &[&RULE[..], &args].concat());
  fs::remove_dir_all(root).unwrap();
  assert!(String::from_utf8(output.stdout).unwrap().contains("prod cyclomatic: 17, limit 15"));
}

#[test]
fn a_crate_scan_leaves_the_rows_of_other_crates_alone() {
  let lock = "crates/other/src/lib.rs gone cyclomatic 16\n";
  let root = fixture(lock, &[(FRESH, "fn fresh() {}\n"), ("crates/other/src/lib.rs", "")]);
  let scan = |dir: &str| syn_check(&root, &["--complexity-baseline", "own.lock", dir]).status.code();
  assert_eq!(scan("crates/h1-sandbox"), Some(0));
  assert_eq!(scan("crates/other"), Some(1));
  fs::remove_dir_all(root).unwrap();
}

// The forms of the second review: constant expressions in type positions, discriminants, and
// const generic arguments, scored with their owner. Each `h` alone scores cyclomatic 18.
#[test]
fn functions_in_constant_expressions_outside_bodies_are_measured() {
  let h = format!("fn h(x: Option<u32>) -> Option<u32> {{ {}x }}", questions(17));
  let closure = format!("let _c = |x: Option<u32>| -> Option<u32> {{ {}x }};", questions(17));
  let run = format!("impl PD {{ fn run(x: Option<u32>) -> Option<u32> {{ {}x }} }}", questions(17));
  let pick = format!("const fn pick(a: bool) -> usize {{ {}1 }}", "if a {} ".repeat(16));
  let forms = [
    ("E", 18, format!("enum E {{ A = {{ {h} 0 }} }}")),
    ("S", 18, format!("struct S {{ a: [u8; {{ {h} 1 }}] }}")),
    ("A", 18, format!("type A = [u8; {{ {h} 1 }}];")),
    ("C", 18, format!("const C: [u8; {{ {h} 1 }}] = [0];")),
    ("S", 18, format!("static S: [u8; {{ {h} 1 }}] = [0];")),
    ("f", 18, format!("fn f(_a: [u8; {{ {h} 1 }}]) {{}}")),
    ("f", 18, format!("fn f() -> [u8; {{ {h} 1 }}] {{ [0] }}")),
    ("W", 18, format!("struct W<const N: usize>;\nimpl W<{{ {h} 1 }}> {{ fn noop() {{}} }}")),
    ("D", 18, format!("struct D<const N: usize = {{ {h} 3 }}>;")),
    ("X", 18, format!("trait T {{ type T; }}\nstruct X;\nimpl T for X {{ type T = [u8; {{ {h} 1 }}]; }}")),
    ("f", 18, format!("fn f() where [u8; {{ {h} 1 }}]: Sized {{}}")),
    ("S", 18, format!("struct S {{ a: [u8; {{ {closure} 1 }}] }}")),
    ("E", 18, format!("struct PD;\nenum E {{ A = {{ {run} 0 }} }}")),
    ("T", 18, format!("trait T {{ fn m(&self, _a: [u8; {{ {h} 1 }}]); }}")),
    ("T", 18, format!("struct T([u8; {{ {h} 1 }}]);")),
    ("U", 18, format!("union U {{ a: [u8; {{ {h} 1 }}] }}")),
    ("A", 17, format!("pub type A = [u8; {{ {pick} pick(true) }}];")),
  ];
  for (name, score, text) in forms {
    let root = fixture("", &[(FRESH, &format!("{text}\n"))]);
    let args = [&RULE[..], &["--complexity-baseline", "own.lock", "--format", "text", FRESH]].concat();
    let output = syn_check(&root, &args);
    fs::remove_dir_all(root).unwrap();
    let report = String::from_utf8(output.stdout).unwrap();
    assert!(report.contains(&format!("function-complexity: {name} cyclomatic: {score}, limit 15")), "{text}\n{report}");
  }
}

// A nested `tools/syn-check` would let its own lock repeat rows of the real lock under a mirrored path.
#[test]
fn a_checkout_inside_another_checkout_is_refused() {
  let nested = "crates/outer/crates/fraktor-actor-kernel/src/lib.rs";
  let root = fixture("", &[(nested, &format!("fn deep(x: Option<u32>) -> Option<u32> {{ {}x }}\n", questions(16)))]);
  for dir in ["tools/syn-check", "crates/outer/tools/syn-check"] {
    fs::create_dir_all(root.join(dir)).unwrap();
    fs::write(root.join(dir).join("complexity.lock"), "").unwrap();
  }
  let refused = syn_check(&root, &[&RULE[..], &["crates/outer"]].concat());
  assert_eq!(refused.status.code(), Some(2));
  let stderr = String::from_utf8(refused.stderr).unwrap();
  assert!(stderr.contains("has its own tools/syn-check inside the checkout"), "{stderr}");
  let outer = syn_check(&root, &[&RULE[..], &["--format", "text", "crates"]].concat());
  fs::remove_dir_all(root).unwrap();
  let report = String::from_utf8(outer.stdout).unwrap();
  assert!(report.contains(&format!("{nested}:1:1: function-complexity: deep cyclomatic: 17, limit 15")), "{report}");
}

// The forms of the third review: type positions and patterns inside a function body count
// toward the enclosing function. `pick` alone scores cyclomatic 17 and cognitive 16.
#[test]
fn type_positions_and_patterns_inside_a_body_are_measured() {
  let pick = format!("{{ const fn pick(a: bool) -> usize {{ {}1 }} pick(true) }}", "if a {} ".repeat(16));
  let forms = [
    ("form_a", 17, 48, format!("fn form_a() -> usize {{ let f = |a: [u8; {pick}]| a.len(); f([0; 16]) }}")),
    ("form_b", 17, 48, format!("fn form_b() -> usize {{ let f = || -> [u8; {pick}] {{ [0; 16] }}; f().len() }}")),
    (
      "form_c",
      17,
      48,
      format!("fn form_c() -> usize {{ fn inner(a: [u8; {pick}]) -> usize {{ a.len() }} inner([0; 16]) }}"),
    ),
    (
      "form_d",
      19,
      49,
      format!(
        "fn form_d(w: Option<[u8; 16]>) -> usize {{ match w {{ Option::<[u8; {pick}]>::Some(v) => v.len(), None => 0 }} }}"
      ),
    ),
    (
      "form_e",
      18,
      33,
      format!(
        "struct W<const N: usize>(usize);\nfn form_e() -> usize {{ let mut t = 0; for W::<{pick}>(v) in [W::<16>(1)] {{ t += v; }} t }}"
      ),
    ),
  ];
  for (name, cyclomatic, cognitive, text) in forms {
    let root = fixture("", &[(FRESH, &format!("{text}\n"))]);
    let args = [&RULE[..], &["--complexity-baseline", "own.lock", "--format", "text", FRESH]].concat();
    let output = syn_check(&root, &args);
    fs::remove_dir_all(root).unwrap();
    let report = String::from_utf8(output.stdout).unwrap();
    let line = report.lines().filter(|line| line.contains("function-complexity:")).collect::<Vec<_>>();
    let at = if name == "form_e" { 2 } else { 1 };
    assert_eq!(
      line,
      [
        format!("{FRESH}:{at}:1: function-complexity: {name} cyclomatic: {cyclomatic}, limit 15"),
        format!("{FRESH}:{at}:1: function-complexity: {name} cognitive: {cognitive}, limit 15"),
      ],
      "{text}"
    );
  }
}

// A directory taken as a checkout only because it holds `crates` belongs to the outer checkout.
#[test]
fn a_crate_holding_a_crates_directory_is_judged_in_the_outer_checkout() {
  let nested = "crates/outer/crates/inner/src/lib.rs";
  let root = fixture("", &[(nested, &format!("fn deep(x: Option<u32>) -> Option<u32> {{ {}x }}\n", questions(16)))]);
  fs::create_dir_all(root.join("tools/syn-check")).unwrap();
  fs::write(root.join(LOCK), "").unwrap();
  let output = syn_check(&root, &[&RULE[..], &["--format", "text", "crates/outer"]].concat());
  fs::remove_dir_all(root).unwrap();
  assert_eq!(output.status.code(), Some(1), "{}", String::from_utf8_lossy(&output.stderr));
  let report = String::from_utf8(output.stdout).unwrap();
  assert!(report.contains(&format!("{nested}:1:1: function-complexity: deep cyclomatic: 17, limit 15")), "{report}");
}

#[test]
fn findings_judged_against_a_baseline_name_that_lock() {
  let text = format!("fn deep(x: Option<u32>) -> Option<u32> {{ {}x }}\n", questions(16));
  let root = fixture(&format!("{FRESH} deep cyclomatic 18\n"), &[(FRESH, &text)]);
  let output =
    syn_check(&root, &[&RULE[..], &["--complexity-baseline", "own.lock", "--format", "json", FRESH]].concat());
  fs::remove_dir_all(root).unwrap();
  let report: Value = serde_json::from_slice(&output.stdout).unwrap();
  let finding = &report["violations"][0];
  assert_eq!(finding["message"], "deep cyclomatic: 17, lower lock 18");
  assert_eq!(finding["help"], "Lower this row's cap to 17 in `own.lock` so the complexity ratchet stays tight.");
}

// A root holding `crates` below a nested `tools/syn-check` must not be judged by the nested lock.
#[test]
fn a_crates_holding_root_below_a_nested_checkout_is_refused() {
  let file = "tools/zz/crates/kernel/src/lib.rs";
  let root = fixture("", &[(file, &format!("fn deep(x: Option<u32>) -> Option<u32> {{ {}x }}\n", questions(16)))]);
  fs::create_dir_all(root.join("tools/zz/crates/kernel/crates/x")).unwrap();
  for dir in ["tools/syn-check", "tools/zz/tools/syn-check"] {
    fs::create_dir_all(root.join(dir)).unwrap();
    fs::write(root.join(dir).join("complexity.lock"), "").unwrap();
  }
  let output = syn_check(&root, &["--format", "text", "tools/zz/crates/kernel"]);
  fs::remove_dir_all(root).unwrap();
  assert_eq!(output.status.code(), Some(2));
  let stderr = String::from_utf8(output.stderr).unwrap();
  assert!(stderr.contains("tools/zz has its own tools/syn-check inside the checkout"), "{stderr}");
}

fn base_role(lock: &str, files: &[(&str, &str)]) -> Output {
  let root = fixture("", files);
  fs::create_dir_all(root.join("tools/syn-check")).unwrap();
  fs::write(root.join(LOCK), lock).unwrap();
  let paths: Vec<&str> = files.iter().map(|(path, _)| *path).collect();
  let output = syn_check(&root, &[&RULE[..], &paths[..]].concat());
  fs::remove_dir_all(root).unwrap();
  output
}

fn messages(output: &Output) -> Vec<String> {
  let report: Value =
    serde_json::from_slice(&output.stdout).unwrap_or_else(|_| panic!("{}", String::from_utf8_lossy(&output.stderr)));
  report["violations"].as_array().unwrap().iter().map(|v| v["message"].as_str().unwrap().to_string()).collect()
}

#[test]
fn a_lock_without_a_header_and_measurement_1_read_the_same() {
  let text = format!("fn deep(x: Option<u32>) -> Option<u32> {{ {}x }}\n", questions(16));
  for lock in ["", "measurement 1\n"] {
    let output = base_role(lock, &[(FRESH, &text)]);
    assert_eq!(output.status.code(), Some(1), "{lock:?}");
    assert_eq!(messages(&output), ["deep cyclomatic: 17, limit 15"], "{lock:?}");
  }
}

// A checker cannot compute a newer measurement, so it judges the code against its own rows: a raised
// row admits nothing the base measurement sees, while a row rewritten upward is left to the candidate step.
#[test]
fn a_newer_measurement_is_judged_against_the_base_lock() {
  let (file, function) = locked();
  let grown = source(&function, &[&json!({"cyc": 18, "cog": 16})], false);
  let rows = format!("measurement 2\n{file} {function} cognitive 16\n{file} {function} cyclomatic 18\n");
  let output = base_role(&rows, &[(file.as_str(), &grown)]);
  assert_eq!(output.status.code(), Some(1));
  assert_eq!(
    messages(&output),
    [format!(
      "{function} cyclomatic: 18, exceeds lock 17 (judged against the base lock: measurement 2 is newer than 1)"
    )]
  );
  let kept = source(&function, &[&json!({"cyc": 17, "cog": 16})], false);
  let output = base_role(&rows, &[(file.as_str(), &kept)]);
  assert_eq!((output.status.code(), messages(&output)), (Some(0), Vec::<String>::new()));
  let fresh = format!("fn deep(x: Option<u32>) -> Option<u32> {{ {}x }}\n", questions(16));
  let output = base_role(&format!("measurement 2\n{FRESH} deep cyclomatic 17\n"), &[(FRESH, &fresh)]);
  assert_eq!(
    messages(&output),
    ["deep cyclomatic: 17, limit 15 (judged against the base lock: measurement 2 is newer than 1)"]
  );
}

#[test]
fn malformed_or_misplaced_measurement_headers_are_errors() {
  let row = format!("{FRESH} deep cyclomatic 17");
  let cases = [
    ("measurement x\n".to_string(), "invalid measurement header on line 1: expected `measurement <N>` with N >= 1"),
    ("measurement 0\n".to_string(), "invalid measurement header on line 1: expected `measurement <N>` with N >= 1"),
    ("measurement 2 3\n".to_string(), "invalid measurement header on line 1: expected `measurement <N>` with N >= 1"),
    ("measurement\n".to_string(), "invalid measurement header on line 1: expected `measurement <N>` with N >= 1"),
    (format!("{row}\nmeasurement 2\n"), "the measurement header must be the first line, found on line 2"),
  ];
  for (lock, expected) in cases {
    let root = fixture(&lock, &[(FRESH, "fn fresh() {}\n")]);
    let output = syn_check(&root, &[&RULE[..], &["--complexity-baseline", "own.lock", FRESH]].concat());
    fs::remove_dir_all(root).unwrap();
    assert_eq!(output.status.code(), Some(2), "{lock:?}");
    assert_eq!(
      String::from_utf8(output.stderr).unwrap(),
      format!("syn-check: complexity.lock: {expected}\n"),
      "{lock:?}"
    );
  }
}
