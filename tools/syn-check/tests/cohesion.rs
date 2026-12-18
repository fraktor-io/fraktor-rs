// SPDX-License-Identifier: Apache-2.0
//! Replay every Quint state through the production CLI in both roles.
//!
//! The base role is this binary judging a sandbox checkout against its embedded
//! lock and the files of the checkout it was built from, as CI's base step does.
//! The candidate role is a checker whose lock is the candidate's own lock.
use std::{
  collections::BTreeMap,
  env, fs,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::atomic::{AtomicUsize, Ordering},
};

use serde_json::{Value, json};
use syn_check::rule_ids;

const DIR: &str = "crates/sample/src";
const LOCK: &str = "tools/syn-check/cohesion.lock";
const SPLIT: &str = "crates/h1-sandbox/src";
const SHIM: &str = "crates/h1-shim/src";

// Sandboxes sit below `tests` and `target`, so the replay fails if counting looks at absolute paths.
fn sandbox() -> PathBuf {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root = env::temp_dir().join("tests/target").join(format!(
    "cohesion-{}-{}",
    std::process::id(),
    NEXT.fetch_add(1, Ordering::Relaxed)
  ));
  fs::create_dir_all(&root).unwrap();
  root
}

fn syn_check(root: &Path, args: &[&str]) -> Output {
  Command::new(env!("CARGO_BIN_EXE_syn-check")).current_dir(root).args(args).output().unwrap()
}

/// A real prefix row of the embedded lock: the only row of its directory, one step over the limit.
struct Locked {
  dir: String,
  group: String,
  leaves: Vec<String>,
}

fn locked() -> Locked {
  let home = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
  let mut rows = BTreeMap::<&str, Vec<Vec<&str>>>::new();
  for line in include_str!("../cohesion.lock").lines() {
    let fields: Vec<&str> = line.split_whitespace().collect();
    rows.entry(fields[0]).or_default().push(fields);
  }
  rows
    .into_iter()
    .filter_map(|(dir, rows)| {
      let [row] = rows.as_slice() else { return None };
      let (group, cap) = (row[1], row[2]);
      if group == "-" || group.contains('_') || cap != "6" {
        return None;
      }
      let mut leaves: Vec<String> = fs::read_dir(home.join(dir))
        .ok()?
        .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
        .filter(|name| name.starts_with(&format!("{group}_")) && name.ends_with(".rs") && !name.ends_with("_test.rs"))
        .filter(|name| !home.join(dir).join(name.trim_end_matches(".rs")).is_dir())
        .collect();
      leaves.sort();
      (leaves.len() == 6).then(|| Locked { dir: dir.into(), group: group.into(), leaves })
    })
    .next()
    .expect("the embedded lock has a single prefix row with cap 6")
}

/// The files of a model state: base leaves of A in order, then new files, split between A and B.
fn layout(locked: &Locked, state: &Value, as_tests: bool) -> [(String, Vec<String>); 2] {
  let num = |dir: &str, key: &str| state[dir][key].as_u64().unwrap() as usize;
  let fresh = |range: std::ops::Range<usize>| range.map(|i| format!("{}_h1new{i}.rs", locked.group));
  let (a_base, b_base, a_new, b_new) = (num("a", "base"), num("b", "base"), num("a", "fresh"), num("b", "fresh"));
  let mut a: Vec<String> = locked.leaves[..a_base].to_vec();
  a.extend(fresh(0..a_new));
  let mut b: Vec<String> = locked.leaves[a_base..a_base + b_base].to_vec();
  b.extend(fresh(a_new..a_new + b_new));
  // A checker that classifies absolute paths drops every leaf of a checkout below `tests`.
  let rename = |names: Vec<String>| {
    if as_tests { names.into_iter().map(|name| name.replace(".rs", "_test.rs")).collect() } else { names }
  };
  [(locked.dir.clone(), rename(a)), (SPLIT.to_string(), rename(b))]
}

fn verdicts(locked: &Locked, output: &Output) -> Value {
  let report: Value =
    serde_json::from_slice(&output.stdout).unwrap_or_else(|_| panic!("{}", String::from_utf8_lossy(&output.stderr)));
  assert_eq!(report["summary"]["parse_failures"], 0);
  let violations = report["violations"].as_array().unwrap();
  assert_eq!(output.status.code(), Some(i32::from(!violations.is_empty())));
  let mut seen = json!({"A": "clean", "B": "clean", "shim": false});
  for v in violations {
    if v["rule"] == "no-compat-shim" {
      seen["shim"] = json!(true);
      continue;
    }
    let dir = v["path"].as_str().unwrap().replace('\\', "/");
    let key = if dir == locked.dir { "A" } else { "B" };
    assert!(key == "A" || dir == SPLIT, "{dir}");
    assert!(v["message"].as_str().unwrap().starts_with(&format!("prefix {}_", locked.group)), "{v}");
    assert_eq!(seen[key], "clean", "one verdict per directory: {v}");
    let message = v["message"].as_str().unwrap();
    let kinds = [
      ("lower lock", "tighten"),
      ("remove stale", "stale"),
      ("exceeds lock", "growth"),
      ("limit ", "overflow"),
      ("new lock", "newRow"),
      ("raised lock", "raisedRow"),
      ("to a locked directory", "closedDirAddition"),
    ];
    seen[key] = json!(kinds.iter().find(|(text, _)| message.contains(text)).unwrap().1);
  }
  seen
}

fn observe(locked: &Locked, state: &Value, as_tests: bool) -> Value {
  let root = sandbox();
  for (dir, names) in layout(locked, state, as_tests) {
    fs::create_dir_all(root.join(&dir)).unwrap();
    for name in names {
      fs::write(root.join(&dir).join(name), "").unwrap();
    }
  }
  fs::create_dir_all(root.join(SHIM)).unwrap();
  let shim = if state["shim"] == true { "pub type Thing = inner::Thing;\n" } else { "pub struct Thing;\n" };
  fs::write(root.join(SHIM).join("lib.rs"), shim).unwrap();
  let mut rows = String::new();
  for (key, dir) in [("rowA", locked.dir.as_str()), ("rowB", SPLIT)] {
    let cap = state[key].as_u64().unwrap();
    if cap > 0 {
      rows.push_str(&format!("{dir} {} {cap}\n", locked.group));
    }
  }
  let scan = ["--rules", "package-cohesion,no-compat-shim", &locked.dir, SPLIT, SHIM];
  fs::create_dir_all(root.join("tools/syn-check")).unwrap();
  fs::write(root.join(LOCK), &rows).unwrap();
  let base = verdicts(locked, &syn_check(&root, &scan));
  fs::remove_dir_all(root.join("tools")).unwrap();
  fs::write(root.join("cand.lock"), &rows).unwrap();
  let candidate = verdicts(locked, &syn_check(&root, &[&["--cohesion-baseline", "cand.lock"], &scan[..]].concat()));
  fs::remove_dir_all(root).unwrap();
  json!({
    "verdictA": base["A"], "verdictB": base["B"],
    "candVerdictA": candidate["A"], "candVerdictB": candidate["B"],
    "shim": base["shim"],
  })
}

fn expected(state: &Value) -> Value {
  json!({
    "verdictA": state["verdictA"], "verdictB": state["verdictB"],
    "candVerdictA": state["candVerdictA"], "candVerdictB": state["candVerdictB"],
    "shim": state["shim"],
  })
}

/// The first state whose observation differs. `broken` turns the observation into what a
/// checker with one known defect would report; `as_tests` feeds it a classifier's view.
fn replay(as_tests: bool, broken: fn(&mut Value)) -> Option<Value> {
  let traces: Vec<Vec<Value>> = serde_json::from_str(include_str!("cohesion_traces.json")).unwrap();
  assert_eq!(traces.len(), 10);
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

fn accept(observed: &mut Value, verdict: &str) {
  for key in ["verdictA", "verdictB"] {
    if observed[key] == verdict {
      observed[key] = json!("clean");
    }
  }
}

#[test]
fn replay_cohesion() {
  assert!(rule_ids().contains(&("package-cohesion", true)));
  assert!(rule_ids().contains(&("no-compat-shim", true)));
  assert_eq!(replay(false, |_| {}), None);
}

#[test]
fn accepts_new_row() {
  assert_eq!(first_divergence(replay(false, |v| accept(v, "newRow"))), (3, 3, "addRow".into()));
}

#[test]
fn accepts_raised_row() {
  assert_eq!(first_divergence(replay(false, |v| accept(v, "raisedRow"))), (4, 1, "raiseRow".into()));
}

#[test]
fn accepts_swap() {
  assert_eq!(first_divergence(replay(false, |v| accept(v, "closedDirAddition"))), (0, 1, "addLeaf".into()));
}

#[test]
fn counts_on_absolute_path() {
  assert_eq!(first_divergence(replay(true, |_| {})), (0, 0, "init".into()));
}

#[test]
fn accepts_type_alias_shim() {
  assert_eq!(first_divergence(replay(false, |v| v["shim"] = json!(false))), (7, 1, "addShim".into()));
}

#[test]
fn workspace_cannot_grant_itself_a_new_lock() {
  let root = sandbox();
  fs::create_dir_all(root.join(DIR)).unwrap();
  fs::create_dir_all(root.join("tools/syn-check")).unwrap();
  fs::write(root.join(LOCK), format!("{DIR} - 21\n")).unwrap();
  let output = syn_check(&root, &["--rules", "package-cohesion", "--format", "text", DIR]);
  fs::remove_dir_all(root).unwrap();
  assert_eq!(output.status.code(), Some(1));
  assert!(String::from_utf8(output.stdout).unwrap().contains("flat: 0 leaves, new lock 21 absent from the base lock"));
}

#[test]
fn baseline_flag_is_refused_inside_a_checkout_with_a_lock() {
  let root = sandbox();
  fs::create_dir_all(root.join(DIR)).unwrap();
  fs::create_dir_all(root.join("tools/syn-check")).unwrap();
  fs::write(root.join(LOCK), "").unwrap();
  fs::write(root.join("own.lock"), format!("{DIR} - 21\n")).unwrap();
  let output = syn_check(&root, &["--cohesion-baseline", "own.lock", DIR]);
  fs::remove_dir_all(root).unwrap();
  assert_eq!(output.status.code(), Some(2));
  assert!(String::from_utf8(output.stderr).unwrap().contains("--cohesion-baseline is refused"));
}

#[test]
fn invalid_lock_rows_are_errors() {
  for row in ["bad lock", "crates/x/src - 21 7", "crates/x/src - 21 #0", "crates/x/src - 21 #7 extra"] {
    let root = sandbox();
    fs::create_dir_all(root.join(DIR)).unwrap();
    fs::write(root.join("own.lock"), row).unwrap();
    let output = syn_check(&root, &["--cohesion-baseline", "own.lock", DIR]);
    fs::remove_dir_all(root).unwrap();
    assert_eq!(output.status.code(), Some(2), "{row}");
    assert!(String::from_utf8(output.stderr).unwrap().contains("invalid or duplicate lock"), "{row}");
  }
}

#[test]
fn rows_may_name_their_burn_down_issue() {
  let root = sandbox();
  let dir = root.join(DIR);
  fs::create_dir_all(&dir).unwrap();
  for i in 0..22 {
    fs::write(dir.join(format!("leaf{i}.rs")), "").unwrap();
  }
  fs::write(root.join("own.lock"), format!("{DIR} - 22 #1078\n")).unwrap();
  let clean = syn_check(&root, &["--cohesion-baseline", "own.lock", DIR]);
  assert_eq!(clean.status.code(), Some(0));
  fs::write(dir.join("extra.rs"), "").unwrap();
  let growth = syn_check(&root, &["--cohesion-baseline", "own.lock", "--format", "text", DIR]);
  fs::remove_dir_all(root).unwrap();
  assert!(String::from_utf8(growth.stdout).unwrap().contains("flat: 23 leaves, exceeds lock 22 (tracked in #1078)"));
}

#[test]
fn detects_nested_prefix_growth_and_deleted_groups() {
  let root = sandbox();
  let dir = root.join(DIR);
  fs::create_dir_all(&dir).unwrap();
  fs::write(root.join("own.lock"), format!("{DIR} dead 7\n{DIR} dead_letter 6\n")).unwrap();
  for n in 0..7 {
    fs::write(dir.join(format!("dead_letter_{n}.rs")), "").unwrap();
  }
  let run = || syn_check(&root, &["--cohesion-baseline", "own.lock", "--format", "text", DIR]);
  let growth = run();
  assert_eq!(growth.status.code(), Some(1));
  assert!(String::from_utf8(growth.stdout).unwrap().contains("prefix dead_letter_: 7 leaves, exceeds lock 6"));
  fs::remove_dir_all(&dir).unwrap();
  fs::create_dir(&dir).unwrap();
  let stale = run();
  assert_eq!(stale.status.code(), Some(1));
  assert_eq!(String::from_utf8(stale.stdout).unwrap().matches("remove stale lock").count(), 2);
  fs::remove_dir_all(root).unwrap();
}

#[test]
fn checkout_scopes() {
  let root = sandbox();
  let dir = root.join(DIR);
  fs::create_dir_all(&dir).unwrap();
  for i in 0..11 {
    fs::write(dir.join(format!("leaf{i}.rs")), "").unwrap();
  }
  let lock = root.join("own.lock");
  let run = |paths: &[&str]| {
    let args = [&["--rules", "package-cohesion", "--cohesion-baseline", "own.lock"], paths].concat();
    syn_check(&root, &args).status.code()
  };
  fs::write(&lock, "").unwrap();
  assert_eq!(run(&[DIR, "./crates/sample/src"]), Some(0));
  fs::write(&lock, format!("{DIR} dead 7")).unwrap();
  assert_eq!(run(&[root.to_str().unwrap()]), Some(1));
  assert_eq!(run(&["crates/sample/src/leaf0.rs"]), Some(0));
  fs::write(&lock, "crates/gone/src - 21").unwrap();
  assert_eq!(run(&["crates/sample"]), Some(1));
  fs::create_dir_all(root.join("examples/examples")).unwrap();
  fs::write(&lock, "examples/examples - 21").unwrap();
  assert_eq!(run(&["examples"]), Some(1));
  // A package's examples directory is a Cargo target root: its files and its rows do not count.
  fs::write(root.join("examples/Cargo.toml"), "[package]\nname = \"examples\"\n").unwrap();
  for i in 0..30 {
    fs::write(root.join(format!("examples/examples/leaf{i}.rs")), "").unwrap();
  }
  assert_eq!(run(&["examples"]), Some(0));
  fs::remove_dir_all(root).unwrap();
}

#[test]
fn cargo_target_roots_are_not_counted() {
  let root = sandbox();
  fs::write(root.join("own.lock"), "").unwrap();
  let package = root.join("crates/pkg");
  fs::create_dir_all(&package).unwrap();
  fs::write(package.join("Cargo.toml"), "[package]\nname = \"pkg\"\n").unwrap();
  for dir in ["examples", "benches", "src/bin", "examples/nested"] {
    fs::create_dir_all(package.join(dir)).unwrap();
    for i in 0..21 {
      fs::write(package.join(dir).join(format!("leaf{i}.rs")), "").unwrap();
    }
  }
  let run = || syn_check(&root, &["--rules", "package-cohesion", "--cohesion-baseline", "own.lock", "crates/pkg"]);
  assert_eq!(run().status.code(), Some(0));
  // Rows for target roots, `tests` included, are ignored rather than reported as stale.
  fs::create_dir_all(package.join("tests")).unwrap();
  fs::write(root.join("own.lock"), "crates/pkg/tests - 21\ncrates/pkg/examples - 21\n").unwrap();
  assert_eq!(run().status.code(), Some(0));
  // Without a package manifest the directories are ordinary module directories, and the rows count.
  fs::remove_file(package.join("Cargo.toml")).unwrap();
  let report: Value = serde_json::from_slice(&run().stdout).unwrap();
  let tests_row = report["violations"].as_array().unwrap().iter().find(|v| v["path"] == "crates/pkg/tests");
  assert_eq!(tests_row.unwrap()["message"], "flat: 0 leaves, remove stale lock 21", "{report}");
  fs::remove_dir_all(root).unwrap();
}

#[test]
fn external_workspace_uses_only_its_own_locks() {
  let root = sandbox();
  let outside = root.join("outside");
  let target = outside.join("crates/stub-clean");
  fs::create_dir_all(&target).unwrap();
  fs::write(outside.join("Cargo.toml"), "[workspace]\n").unwrap();
  fs::write(target.join("leaf.rs"), "").unwrap();
  let run = |cwd: &PathBuf, path: &PathBuf| {
    Command::new(env!("CARGO_BIN_EXE_syn-check"))
      .current_dir(cwd)
      .args(["--rules", "package-cohesion"])
      .arg(path)
      .output()
      .unwrap()
  };
  let clean = run(&outside, &target);
  assert!(clean.status.success(), "{}", String::from_utf8_lossy(&clean.stdout));
  fs::create_dir_all(root.join("crates/sample")).unwrap();
  fs::create_dir_all(root.join("tools/syn-check")).unwrap();
  let row = include_str!("../cohesion.lock").lines().find(|line| line.starts_with("crates/")).unwrap();
  fs::write(root.join(LOCK), row).unwrap();
  assert!(run(&root, &target).status.success());
  assert!(run(&root, &outside).status.success());
  for i in 0..20 {
    fs::write(target.join(format!("file{i}.rs")), "").unwrap();
  }
  let overflow = run(&root, &target);
  assert_eq!(overflow.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&overflow.stdout).contains("flat: 21 leaves"));
  for scope in [root.join("crates/sample"), root.join("crates"), root.clone()] {
    let stale = run(&outside, &scope);
    assert_eq!(stale.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&stale.stdout).contains("remove stale lock"));
  }
  fs::remove_dir_all(root).unwrap();
}

fn scan_tree(path: &Path) -> Value {
  let output =
    Command::new(env!("CARGO_BIN_EXE_syn-check")).args(["--rules", "package-cohesion"]).arg(path).output().unwrap();
  assert_ne!(output.status.code(), Some(2), "{}", String::from_utf8_lossy(&output.stderr));
  serde_json::from_slice(&output.stdout).unwrap()
}

// A checkout below a directory named `examples` keeps its own lock, judged against the
// embedded row and the files of the checkout this binary was built from.
#[test]
fn checkout_parent_named_examples_keeps_nested_lock() {
  let locked = locked();
  let root = sandbox();
  let project = root.join("outer/examples/project");
  fs::create_dir_all(project.join("tools/syn-check")).unwrap();
  fs::write(project.join(LOCK), format!("{} {} 6\n", locked.dir, locked.group)).unwrap();
  let dir = project.join(&locked.dir);
  fs::create_dir_all(&dir).unwrap();
  for name in &locked.leaves {
    fs::write(dir.join(name), "").unwrap();
  }
  for scope in [project.join("crates"), dir.clone()] {
    let report = scan_tree(&scope);
    assert_eq!(report["clean"], true, "{report}");
  }
  fs::write(dir.join("extra.rs"), "").unwrap();
  assert_eq!(
    scan_tree(&dir)["violations"][0]["message"],
    format!("prefix {}_: 6 leaves, adds extra.rs to a locked directory", locked.group)
  );
  fs::remove_dir_all(root).unwrap();
}

#[test]
fn checkout_tree_counts_distinct_directories_separately() {
  let root = sandbox();
  fs::create_dir_all(root.join("tools/syn-check")).unwrap();
  fs::write(root.join(LOCK), "").unwrap();
  let nested = root.join("outside").join(DIR);
  for dir in [root.join(DIR), nested.clone()] {
    fs::create_dir_all(&dir).unwrap();
    for i in 0..11 {
      fs::write(dir.join(format!("leaf{i}.rs")), "").unwrap();
    }
  }
  let report = scan_tree(&root);
  assert_eq!(report["clean"], true, "{report}");
  for i in 11..21 {
    fs::write(nested.join(format!("leaf{i}.rs")), "").unwrap();
  }
  let report = scan_tree(&root);
  assert_eq!(report["summary"]["violations"], 1);
  assert_eq!(report["violations"][0]["path"].as_str().unwrap().replace('\\', "/"), "outside/crates/sample/src");
  fs::remove_dir_all(root).unwrap();
}
