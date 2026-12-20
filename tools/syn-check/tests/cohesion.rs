// SPDX-License-Identifier: Apache-2.0
//! Replay every Quint state through the production CLI in both roles.
//!
//! The base role reads a fixed six-leaf checkout that matches the model.
//! The candidate role is a checker whose lock is the candidate's own lock.

use std::{
  env, fs,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::atomic::{AtomicUsize, Ordering},
};

use serde_json::{Value, json};
use syn_check::rule_ids;

#[path = "cohesion/transition.rs"]
mod transition;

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

/// The model starts one leaf above the prefix limit.
struct Locked {
  dir: String,
  group: String,
  leaves: Vec<String>,
}

fn locked() -> &'static Locked {
  static BASE: std::sync::OnceLock<Locked> = std::sync::OnceLock::new();
  BASE.get_or_init(|| Locked {
    dir: "crates/h1-base/src".into(),
    group: "sample".into(),
    leaves: (0..6).map(|i| format!("sample_{i}.rs")).collect(),
  })
}

fn base_lock(root: &Path) -> PathBuf {
  let base = root.join("base");
  let dir = base.join(&locked().dir);
  fs::create_dir_all(&dir).unwrap();
  for name in &locked().leaves {
    fs::write(dir.join(name), "").unwrap();
  }
  fs::create_dir_all(base.join("tools/syn-check")).unwrap();
  let path = base.join(LOCK);
  fs::write(&path, format!("{} {} 6\n", locked().dir, locked().group)).unwrap();
  path
}

fn base_checker(lock: &Path) -> Command {
  let mut command = Command::new(env!("CARGO_BIN_EXE_syn-check"));
  command.arg("--cohesion-base-lock").arg(lock);
  command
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

// Read the two input directories and caps back from the candidate before comparing the CLI
// verdicts.
fn inputs(root: &Path, locked: &Locked) -> Value {
  let leaves = |dir: &str| {
    let mut base = 0;
    let mut fresh = 0;
    for entry in fs::read_dir(root.join(dir)).unwrap() {
      let name = entry.unwrap().file_name().into_string().unwrap().replace("_test.rs", ".rs");
      if locked.leaves.contains(&name) { base += 1 } else { fresh += 1 }
    }
    json!({"base": base, "fresh": fresh})
  };
  let rows = fs::read_to_string(root.join(LOCK)).unwrap();
  let cap = |dir: &str| {
    let prefix = format!("{dir} {} ", locked.group);
    rows.lines().find_map(|line| line.strip_prefix(&prefix)).map_or(0, |n| n.parse::<u64>().unwrap())
  };
  json!({"a": leaves(&locked.dir), "b": leaves(SPLIT), "rowA": cap(&locked.dir), "rowB": cap(SPLIT)})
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
  let mut observed = inputs(&root, locked);
  let output = base_checker(&base_lock(&root)).current_dir(&root).args(scan).output().unwrap();
  let base = verdicts(locked, &output);
  fs::remove_dir_all(root.join("tools")).unwrap();
  fs::write(root.join("cand.lock"), &rows).unwrap();
  let candidate = verdicts(locked, &syn_check(&root, &[&["--cohesion-baseline", "cand.lock"], &scan[..]].concat()));
  // A scan from a directory above a checkout: the lock of a nested checkout decides, not the scan root.
  let probe = sandbox();
  let repo = probe.join("repo");
  fs::create_dir_all(repo.join("crates/demo/src")).unwrap();
  fs::write(repo.join("crates/demo/src/lib.rs"), "pub fn sample() {}\n").unwrap();
  if state["aboveLock"] == true {
    fs::create_dir_all(repo.join("tools/syn-check")).unwrap();
    fs::write(repo.join("tools/syn-check/cohesion.lock"), "").unwrap();
  }
  fs::write(probe.join("own.lock"), "").unwrap();
  let above = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .current_dir(&probe)
    .args(["--rules", "package-cohesion", "--cohesion-baseline", "own.lock", "."])
    .output()
    .unwrap();
  let above_verdict = match above.status.code() {
    | Some(2) if String::from_utf8_lossy(&above.stderr).contains("repo/tools/syn-check/cohesion.lock") => "refused",
    | Some(2) => "unnamed-refusal",
    | Some(0) => "accepted",
    | _ => "error",
  };
  let above_lock = repo.join("tools/syn-check/cohesion.lock").is_file();
  fs::remove_dir_all(&probe).unwrap();
  fs::remove_dir_all(root).unwrap();
  assert_eq!(base["shim"], candidate["shim"], "shim verdict differs across checker roles");
  observed["verdictA"] = base["A"].clone();
  observed["verdictB"] = base["B"].clone();
  observed["candVerdictA"] = candidate["A"].clone();
  observed["candVerdictB"] = candidate["B"].clone();
  observed["shim"] = base["shim"].clone();
  observed["aboveLock"] = json!(above_lock);
  observed["aboveVerdict"] = json!(above_verdict);
  observed
}

/// The first state whose observation differs. `broken` turns the observation into what a
/// checker with one known defect would report; `as_tests` feeds it a classifier's view.
fn replay(as_tests: bool, broken: fn(&mut Value)) -> Option<Value> {
  let traces: Vec<Vec<Value>> = serde_json::from_str(include_str!("cohesion_traces.json")).unwrap();
  assert_eq!(traces.len(), 11);
  let locked = locked();
  for (index, trace) in traces.iter().enumerate() {
    assert!(!trace.is_empty());
    let mut previous = None;
    for (step, state) in trace.iter().enumerate() {
      let mut observed = observe(locked, state, as_tests);
      let current = transition::State::read(&observed);
      observed["event"] = json!(current.clone().event(previous));
      previous = Some(current);
      broken(&mut observed);
      if &observed != state {
        return Some(json!([index, step, state["event"], state, observed]));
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
fn refusing_baseline_above_a_checkout_changes_the_status() {
  let broken = |v: &mut Value| {
    if v["aboveLock"] == true {
      assert_eq!(v["aboveVerdict"], json!("refused"), "real CLI must refuse before mutation: {v}");
      v["aboveVerdict"] = json!("accepted");
    }
  };
  let diff = replay(false, broken).expect("the defect must make the replay diverge");
  assert_eq!((diff[0].as_u64().unwrap(), diff[1].as_u64().unwrap(), diff[2].as_str().unwrap()), (10, 1, "aboveLocked"));
  assert_eq!(diff[3]["aboveLock"], json!(true));
  assert_eq!(diff[3]["aboveVerdict"], json!("refused"));
  assert_eq!(diff[4]["aboveLock"], json!(true));
  assert_eq!(diff[4]["aboveVerdict"], json!("accepted"));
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
fn replay_rejects_wrong_actions_even_when_verdicts_match() {
  let mismatch = replay(false, |v| {
    if v["event"] == "swapLeaf" {
      v["event"] = json!("addLeaf");
    }
  });
  assert_eq!(first_divergence(mismatch), (8, 1, "swapLeaf".into()));
}

#[test]
fn explicit_base_requires_directory_roots() {
  let root = sandbox();
  let lock = base_lock(&root);
  let dir = root.join(DIR);
  fs::create_dir_all(&dir).unwrap();
  fs::create_dir_all(root.join("tools/syn-check")).unwrap();
  fs::write(root.join(LOCK), "").unwrap();
  let file = dir.join("leaf.rs");
  fs::write(&file, "").unwrap();
  for base in [lock, root.join("missing"), root.join(LOCK)] {
    for roots in [vec![&file], vec![&dir, &file], vec![&file, &dir]] {
      let output = base_checker(&base).args(&roots).output().unwrap();
      assert_eq!(output.status.code(), Some(2), "{base:?} {roots:?}");
      assert!(String::from_utf8_lossy(&output.stderr).contains("--cohesion-base-lock requires directory roots"));
    }
  }
  fs::remove_dir_all(root).unwrap();
}

#[test]
fn base_lock_rejects_self_comparison_and_conflicting_options() {
  let root = sandbox();
  let lock = base_lock(&root);
  let dir = root.join("base").join(&locked().dir);
  let same = base_checker(&lock).arg(&dir).output().unwrap();
  assert_eq!(same.status.code(), Some(2));
  assert!(String::from_utf8_lossy(&same.stderr).contains("separate base checkout"));
  for args in [["--cohesion-baseline", "--cohesion-base-lock"], ["--cohesion-base-lock", "--cohesion-baseline"]] {
    let both = syn_check(&root, &[args[0], "a", args[1], "b", "base"]);
    assert_eq!(both.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&both.stderr).contains("only one cohesion lock"));
  }
  fs::remove_dir_all(root).unwrap();
}

#[test]
fn workspace_cannot_grant_itself_a_new_lock() {
  let root = sandbox();
  fs::create_dir_all(root.join(DIR)).unwrap();
  fs::create_dir_all(root.join("tools/syn-check")).unwrap();
  fs::write(root.join(LOCK), format!("{DIR} - 21\n")).unwrap();
  let output = syn_check(&root, &["--rules", "package-cohesion", "--format", "text", DIR]);
  let embedded = scan_tree(Command::new(env!("CARGO_BIN_EXE_syn-check")), &root.join(DIR));
  let explicit = scan_tree(base_checker(&base_lock(&root)), &root.join(DIR));
  assert_eq!(explicit["violations"], embedded["violations"]);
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
  let output = syn_check(&root, &["--rules", "package-cohesion", "--cohesion-baseline", "own.lock", DIR]);
  fs::remove_dir_all(root).unwrap();
  assert_eq!(output.status.code(), Some(2));
  assert!(String::from_utf8(output.stderr).unwrap().contains("--cohesion-baseline is refused"));
}

#[test]
fn baseline_flag_is_refused_above_a_checkout_with_a_lock() {
  let root = sandbox();
  let repo = root.join("repo");
  fs::create_dir_all(repo.join(DIR)).unwrap();
  fs::create_dir_all(repo.join("tools/syn-check")).unwrap();
  fs::write(repo.join(LOCK), "").unwrap();
  fs::write(repo.join(DIR).join("leaf.rs"), "").unwrap();
  fs::write(root.join("own.lock"), "").unwrap();
  let output = syn_check(&root, &["--rules", "package-cohesion", "--cohesion-baseline", "own.lock", "."]);
  assert_eq!(output.status.code(), Some(2));
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert!(stderr.contains("--cohesion-baseline is refused"));
  assert!(stderr.contains("repo/tools/syn-check/cohesion.lock"));
  fs::remove_file(repo.join(LOCK)).unwrap();
  let external = syn_check(&root, &["--rules", "package-cohesion", "--cohesion-baseline", "own.lock", "."]);
  fs::remove_dir_all(root).unwrap();
  assert_eq!(external.status.code(), Some(0), "{}", String::from_utf8_lossy(&external.stderr));
}

#[test]
fn invalid_lock_rows_are_errors() {
  for row in ["bad lock", "crates/x/src - 21 7", "crates/x/src - 21 #0", "crates/x/src - 21 #7 extra"] {
    let root = sandbox();
    fs::create_dir_all(root.join(DIR)).unwrap();
    fs::write(root.join("own.lock"), row).unwrap();
    let output = syn_check(&root, &["--rules", "package-cohesion", "--cohesion-baseline", "own.lock", DIR]);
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
  let run =
    || syn_check(&root, &["--rules", "package-cohesion", "--cohesion-baseline", "own.lock", "--format", "text", DIR]);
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
  let row = format!("{} {} 6", locked().dir, locked().group);
  fs::write(root.join(LOCK), row).unwrap();
  assert!(run(&root, &target).status.success());
  assert!(run(&root, &outside).status.success());
  for i in 0..20 {
    fs::write(target.join(format!("file{i}.rs")), "").unwrap();
  }
  let overflow = run(&root, &target);
  assert_eq!(overflow.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&overflow.stdout).contains("flat: 21 leaves"));
  let fixture = sandbox();
  let lock = base_lock(&fixture);
  for scope in [root.join("crates/sample"), root.join("crates"), root.clone()] {
    let stale =
      base_checker(&lock).current_dir(&outside).args(["--rules", "package-cohesion"]).arg(scope).output().unwrap();
    assert_eq!(stale.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&stale.stdout).contains("remove stale lock"));
  }
  fs::remove_dir_all(fixture).unwrap();
  fs::remove_dir_all(root).unwrap();
}

fn scan_tree(mut command: Command, path: &Path) -> Value {
  let output = command.args(["--rules", "package-cohesion"]).arg(path).output().unwrap();
  assert_ne!(output.status.code(), Some(2), "{}", String::from_utf8_lossy(&output.stderr));
  serde_json::from_slice(&output.stdout).unwrap()
}

// A checkout below a directory named `examples` keeps its own lock, judged against the
// row and filenames of the separate base checkout.
#[test]
fn checkout_parent_named_examples_keeps_nested_lock() {
  let locked = locked();
  let root = sandbox();
  let lock = base_lock(&root);
  let project = root.join("outer/examples/project");
  fs::create_dir_all(project.join("tools/syn-check")).unwrap();
  fs::write(project.join(LOCK), format!("{} {} 6\n", locked.dir, locked.group)).unwrap();
  let dir = project.join(&locked.dir);
  fs::create_dir_all(&dir).unwrap();
  for name in &locked.leaves {
    fs::write(dir.join(name), "").unwrap();
  }
  for scope in [project.join("crates"), dir.clone()] {
    let report = scan_tree(base_checker(&lock), &scope);
    assert_eq!(report["clean"], true, "{report}");
  }
  fs::write(dir.join("extra.rs"), "").unwrap();
  assert_eq!(
    scan_tree(base_checker(&lock), &dir)["violations"][0]["message"],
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
  let report = scan_tree(Command::new(env!("CARGO_BIN_EXE_syn-check")), &root);
  assert_eq!(report["clean"], true, "{report}");
  for i in 11..21 {
    fs::write(nested.join(format!("leaf{i}.rs")), "").unwrap();
  }
  let report = scan_tree(Command::new(env!("CARGO_BIN_EXE_syn-check")), &root);
  assert_eq!(report["summary"]["violations"], 1);
  assert_eq!(report["violations"][0]["path"].as_str().unwrap().replace('\\', "/"), "outside/crates/sample/src");
  fs::remove_dir_all(root).unwrap();
}

// A stem made of punctuation names a prefix group like any other and never the directory itself:
// `-.rs` heads the `-_` group, and neither file counts twice toward the flat limit.
#[test]
fn punctuation_stems_count_once_toward_the_flat_limit() {
  let root = sandbox();
  let dir = root.join(DIR);
  fs::create_dir_all(&dir).unwrap();
  fs::write(root.join("own.lock"), "").unwrap();
  for i in 0..18 {
    fs::write(dir.join(format!("leaf{i}.rs")), "").unwrap();
  }
  fs::write(dir.join("-.rs"), "").unwrap();
  fs::write(dir.join("-_a.rs"), "").unwrap();
  let run =
    || syn_check(&root, &["--rules", "package-cohesion", "--cohesion-baseline", "own.lock", "--format", "text", DIR]);
  let at_limit = run();
  assert_eq!(at_limit.status.code(), Some(0), "{}", String::from_utf8_lossy(&at_limit.stdout));
  fs::write(dir.join("leaf18.rs"), "").unwrap();
  let over = run();
  fs::remove_dir_all(root).unwrap();
  assert!(String::from_utf8(over.stdout).unwrap().contains("flat: 21 leaves, limit 20"));
}

// A head named with several tokens joins its own group while counting as a leaf of the shorter
// prefix, and only the group it joined is reported with a head.
#[test]
fn a_multi_token_head_joins_only_its_own_group() {
  let root = sandbox();
  let dir = root.join(DIR);
  fs::create_dir_all(&dir).unwrap();
  fs::write(root.join("own.lock"), "").unwrap();
  for name in ["dead_letter", "dead_letter_a", "dead_letter_b", "dead_letter_c", "dead_letter_d", "dead_letter_e"] {
    fs::write(dir.join(format!("{name}.rs")), "").unwrap();
  }
  fs::write(dir.join("a.rs"), "").unwrap();
  for i in 1..=5 {
    fs::write(dir.join(format!("a_{i}.rs")), "").unwrap();
  }
  for i in 1..=6 {
    fs::write(dir.join(format!("b_{i}.rs")), "").unwrap();
  }
  let output =
    syn_check(&root, &["--rules", "package-cohesion", "--cohesion-baseline", "own.lock", "--format", "text", DIR]);
  fs::remove_dir_all(root).unwrap();
  let text = String::from_utf8(output.stdout).unwrap();
  for message in [
    "prefix a_: 6 files (5 leaves and the head a.rs), limit 5",
    "prefix b_: 6 leaves, limit 5",
    "prefix dead_: 6 leaves, limit 5",
    "prefix dead_letter_: 6 files (5 leaves and the head dead_letter.rs), limit 5",
  ] {
    assert!(text.contains(message), "{message}\n{text}");
  }
  assert_eq!(text.matches("package-cohesion:").count(), 4, "{text}");
}

#[cfg(unix)]
#[test]
fn dangling_symlink_before_or_after_checkout_still_refuses_cohesion_baseline() {
  use std::os::unix::fs::symlink;

  let root = sandbox();
  fs::write(root.join("ext.lock"), "").unwrap();
  for (dir, broken_name) in [("parent_before", "a.rs"), ("parent_after", "z.rs")] {
    let repo = root.join(dir).join("repo");
    fs::create_dir_all(repo.join("src")).unwrap();
    fs::create_dir_all(repo.join("tools/syn-check")).unwrap();
    fs::write(repo.join("src/lib.rs"), "pub fn ok() {}\n").unwrap();
    fs::write(repo.join("tools/syn-check/cohesion.lock"), "").unwrap();
    symlink(root.join(dir).join("missing.rs"), root.join(dir).join(broken_name)).unwrap();
    let out = syn_check(&root, &["--rules", "package-cohesion", "--cohesion-baseline", "ext.lock", dir]);
    assert_eq!(out.status.code(), Some(2), "{dir}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("--cohesion-baseline is refused inside a checkout"), "{dir}: {stderr}");
    assert!(stderr.contains("repo/tools/syn-check/cohesion.lock"), "{dir}: {stderr}");
  }

  let broken_root = root.join("broken_root");
  fs::create_dir_all(&broken_root).unwrap();
  symlink(broken_root.join("missing.rs"), broken_root.join("dangling.rs")).unwrap();
  for roots in [["broken_root", "parent_before"], ["parent_before", "broken_root"]] {
    let out = syn_check(&root, &["--rules", "package-cohesion", "--cohesion-baseline", "ext.lock", roots[0], roots[1]]);
    assert_eq!(out.status.code(), Some(2), "{roots:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("repo/tools/syn-check/cohesion.lock"), "{roots:?}: {stderr}");
  }

  let broken_only =
    syn_check(&root, &["--rules", "package-cohesion", "--cohesion-baseline", "ext.lock", "broken_root"]);
  assert_eq!(broken_only.status.code(), Some(2));
  let stderr = String::from_utf8_lossy(&broken_only.stderr);
  assert!(stderr.contains("dangling.rs") && !stderr.contains("cohesion.lock"), "stderr: {stderr}");

  let clean_ext = root.join("clean_ext/src");
  fs::create_dir_all(&clean_ext).unwrap();
  fs::write(clean_ext.join("lib.rs"), "pub fn ok() {}\n").unwrap();
  let clean_out = syn_check(&root, &["--rules", "package-cohesion", "--cohesion-baseline", "ext.lock", "clean_ext"]);
  assert_eq!(clean_out.status.code(), Some(0), "{}", String::from_utf8_lossy(&clean_out.stderr));
  fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn combined_ledger_and_cohesion_baseline_with_dangling_symlink_reports_cohesion_lock() {
  use std::os::unix::fs::symlink;

  let root = sandbox();
  fs::write(root.join("ext.lock"), "").unwrap();
  fs::write(root.join("ext-rules.json"), include_str!("../rules.json")).unwrap();

  let repo = root.join("parent/repo");
  fs::create_dir_all(repo.join("src")).unwrap();
  fs::create_dir_all(repo.join("tools/syn-check")).unwrap();
  fs::write(repo.join("src/lib.rs"), "pub fn ok() {}\n").unwrap();
  fs::write(repo.join("tools/syn-check/cohesion.lock"), "").unwrap();
  symlink(root.join("parent/missing.rs"), root.join("parent/a.rs")).unwrap();

  for args in [
    &["--ledger", "ext-rules.json", "--cohesion-baseline", "ext.lock", "parent"][..],
    &[
      "--rules",
      "package-cohesion,function-complexity",
      "--ledger",
      "ext-rules.json",
      "--cohesion-baseline",
      "ext.lock",
      "parent",
    ][..],
  ] {
    let out = syn_check(&root, args);
    assert_eq!(out.status.code(), Some(2), "{args:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("--cohesion-baseline is refused inside a checkout"), "{args:?}: {stderr}");
    assert!(stderr.contains("repo/tools/syn-check/cohesion.lock"), "{args:?}: {stderr}");
  }

  fs::write(repo.join("tools/syn-check/rules.json"), include_str!("../rules.json")).unwrap();
  let both_configs = syn_check(
    &root,
    &[
      "--rules",
      "package-cohesion,function-complexity",
      "--ledger",
      "ext-rules.json",
      "--cohesion-baseline",
      "ext.lock",
      "parent",
    ],
  );
  assert_eq!(both_configs.status.code(), Some(2));
  let stderr = String::from_utf8_lossy(&both_configs.stderr);
  assert!(stderr.contains("repo/tools/syn-check/rules.json"), "stderr: {stderr}");

  let broken_only = root.join("broken_only");
  fs::create_dir_all(&broken_only).unwrap();
  symlink(broken_only.join("missing.rs"), broken_only.join("dangling.rs")).unwrap();
  let ext_broken = syn_check(
    &root,
    &[
      "--rules",
      "package-cohesion,function-complexity",
      "--ledger",
      "ext-rules.json",
      "--cohesion-baseline",
      "ext.lock",
      "broken_only",
    ],
  );
  assert_eq!(ext_broken.status.code(), Some(2));
  let stderr = String::from_utf8_lossy(&ext_broken.stderr);
  assert!(
    stderr.contains("dangling.rs") && !stderr.contains("cohesion.lock") && !stderr.contains("rules.json"),
    "{stderr}"
  );
  fs::remove_dir_all(root).unwrap();
}
