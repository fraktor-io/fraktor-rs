// SPDX-License-Identifier: Apache-2.0
//! Real-path replay of `tools/xtask/specs/xtask_tests.qnt` (#1805).
//!
//! Every trace state names the three facts `xtask xtask-tests` reads about one integration test
//! target of the `xtask` package, and each state is replayed twice: through
//! `workflows_domain::xtask_test_run` and through `xtask xtask-tests` on a repository whose
//! manifests, `Workflow replays` step and fast gates script hold those facts. The positive trace
//! compares both with the spec. The negative traces are the spec's mutants, and each replay names
//! the step, the action and the two verdicts that diverged.
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::Command,
  sync::OnceLock,
};

use serde_json::Value;
use workflows_domain::{
  contract::XTASK_TESTS_ELSEWHERE, counts_manifest, xtask_test_run, ManifestPlace, XtaskTestRun, XtaskTestTarget,
};

fn xtask() -> &'static Path {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  CLI.get_or_init(|| {
    if let Some(path) = option_env!("CARGO_BIN_EXE_xtask") {
      return PathBuf::from(path);
    }
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "-p", "xtask", "--bin", "xtask", "--message-format=json"])
      .output()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .expect("built xtask CLI")
  })
}

fn write(root: &Path, path: &str, text: &str) {
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, text).unwrap();
}

fn facts(state: &Value) -> XtaskTestTarget {
  let fact = |name: &str| state[name].as_bool().unwrap();
  XtaskTestTarget { root: fact("root"), named: fact("named"), elsewhere: fact("elsewhere") }
}

fn place(state: &Value) -> ManifestPlace {
  ManifestPlace { in_tests: state["tests"].as_bool().unwrap(), in_target: state["target"].as_bool().unwrap() }
}

/// The directory of the extra workspace a state places: below `target` and `tests` as the place says.
fn extra_dir(place: ManifestPlace) -> String {
  let target = if place.in_target { "/target" } else { "" };
  let tests = if place.in_tests { "/tests" } else { "" };
  format!("tools/xtask{target}{tests}/extra")
}

/// Builds a repository whose one `xtask` test target has the state's facts, runs the CLI on it and
/// returns the verdict it printed for the target.
///
/// The target is the one `XTASK_TESTS_ELSEWHERE` lists, so `elsewhere` writes that command into the
/// fast gates script. `root` gives the root package a `[[test]]` with the target's file, and
/// `named` adds a `cargo test -p xtask --test <target>` line to the step beside its bare `cargo
/// test`. Beside it the state's place holds one more workspace, `extra`, that no step runs, so the CLI
/// names its lib exactly when it counts that manifest.
fn observe(target: XtaskTestTarget, place: ManifestPlace, root: &Path) -> (String, bool) {
  let (name, gates, command) = XTASK_TESTS_ELSEWHERE[0];
  let package = |name: &str| format!("[package]\nname = \"{name}\"\nversion = \"0.0.0\"\nedition = \"2021\"\n");
  let mut manifest = format!("[workspace]\nmembers = [\"xtask\"]\n\n{}", package("workflow-verify"));
  if target.root {
    manifest.push_str(&format!("\n[[test]]\nname = \"{name}\"\npath = \"xtask/tests/{name}.rs\"\n"));
  }
  write(root, "tools/xtask/Cargo.toml", &manifest);
  write(root, "tools/xtask/src/lib.rs", "");
  write(root, "tools/xtask/xtask/Cargo.toml", &package("xtask"));
  write(root, "tools/xtask/xtask/src/main.rs", "fn main() {}\n");
  write(root, &format!("tools/xtask/xtask/tests/{name}.rs"), "");
  let extra = extra_dir(place);
  write(root, &format!("{extra}/Cargo.toml"), &format!("{}\n[workspace]\n", package("extra")));
  write(root, &format!("{extra}/src/lib.rs"), "");
  let manifest_path = "--manifest-path tools/xtask/Cargo.toml";
  // The bare `cargo test` runs the root package and this line the `xtask` binary, so the probed
  // target is the only one whose run depends on the state.
  let mut run =
    format!("cargo test -j2 --locked {manifest_path}\ncargo test -j2 --locked {manifest_path} -p xtask --bin xtask\n");
  if target.named {
    run.push_str(&format!("cargo test -j2 --locked {manifest_path} -p xtask --test {name}\n"));
  }
  let step = serde_json::json!({"jobs": {"check-tests": {"steps": [{"name": "Workflow replays", "run": run}]}}});
  write(root, ".github/workflows/ci.yml", &step.to_string());
  write(root, gates, &if target.elsewhere { format!("{command}\n") } else { String::new() });
  let output = Command::new(xtask()).args(["xtask-tests", "--root"]).arg(root).output().unwrap();
  let stdout = String::from_utf8(output.stdout).unwrap();
  let stderr = String::from_utf8_lossy(&output.stderr);
  let verdict = stdout
    .lines()
    .find_map(|line| line.strip_prefix(&format!("xtask\ttest\t{name}\t")))
    .unwrap_or_else(|| panic!("xtask-tests printed no verdict for {name}: {stderr}"))
    .to_owned();
  let counted = stdout.lines().any(|line| line.starts_with("extra\tlib\textra\t"));
  let named_in_error = stderr.contains(&format!("xtask test target {name} runs in no required step"));
  let extra_in_error = stderr.contains("extra lib target extra runs in no required step");
  assert_eq!(
    (output.status.success(), named_in_error, extra_in_error),
    (verdict != "unrun" && !counted, verdict == "unrun", counted),
    "xtask-tests exit and error disagree with its verdict {verdict} and counted {counted}: {stderr}"
  );
  (verdict, counted)
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step:     usize,
  action:   String,
  field:    &'static str,
  expected: String,
  actual:   String,
}

fn replay(trace: &str) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(trace).expect("expected a Quint xtask tests trace");
  let states = trace["verdictsTest"].as_array().unwrap();
  for (step, state) in states.iter().enumerate() {
    let action = state["action"].as_str().unwrap();
    let expected = state["result"].as_str().unwrap();
    let counted = state["counted"].as_bool().unwrap();
    let target = facts(&state["current"]);
    let place = place(&state["manifest"]);
    let diverged = |field, expected: String, actual: String| Divergence { step, action: action.into(), field, expected, actual };
    let domain = xtask_test_run(&target).code();
    if domain != expected {
      return Err(diverged("result", expected.into(), domain.into()));
    }
    if counts_manifest(&place) != counted {
      return Err(diverged("counted", counted.to_string(), counts_manifest(&place).to_string()));
    }
    let root = tempfile::tempdir().unwrap();
    let (actual, observed) = observe(target, place, root.path());
    if actual != expected {
      return Err(diverged("result", expected.into(), actual));
    }
    if observed != counted {
      return Err(diverged("counted", counted.to_string(), observed.to_string()));
    }
  }
  Ok(())
}

#[test]
fn replays_xtask_tests_trace() {
  assert_eq!(replay(include_str!("data/xtask_tests_traces.json")), Ok(()));
}

#[test]
fn root_ignored_diverges() {
  assert_eq!(
    replay(include_str!("data/xtask_tests_root_ignored_traces.json")),
    Err(Divergence { step: 1, action: "step".into(), field: "result", expected: "unrun".into(), actual: "root".into() })
  );
}

#[test]
fn elsewhere_ignored_diverges() {
  assert_eq!(
    replay(include_str!("data/xtask_tests_elsewhere_ignored_traces.json")),
    Err(Divergence { step: 2, action: "step".into(), field: "result", expected: "unrun".into(), actual: "elsewhere".into() })
  );
}

#[test]
fn unrun_accepted_diverges() {
  assert_eq!(
    replay(include_str!("data/xtask_tests_unrun_accepted_traces.json")),
    Err(Divergence { step: 3, action: "step".into(), field: "result", expected: "root".into(), actual: "unrun".into() })
  );
}

#[test]
fn tests_counted_diverges() {
  assert_eq!(
    replay(include_str!("data/xtask_tests_tests_counted_traces.json")),
    Err(Divergence { step: 1, action: "step".into(), field: "counted", expected: "true".into(), actual: "false".into() })
  );
}

#[test]
fn exhaustive_domain_decisions_match_order_and_manifest_place() {
  for named in [false, true] {
    for root in [false, true] {
      for elsewhere in [false, true] {
        let got = xtask_test_run(&XtaskTestTarget { root, named, elsewhere });
        let (want, code) = if named {
          (XtaskTestRun::Named, "named")
        } else if root {
          (XtaskTestRun::Root, "root")
        } else if elsewhere {
          (XtaskTestRun::Elsewhere, "elsewhere")
        } else {
          (XtaskTestRun::Unrun, "unrun")
        };
        assert_eq!((got, got.code()), (want, code));
      }
    }
  }
  for in_tests in [false, true] {
    for in_target in [false, true] {
      assert_eq!(counts_manifest(&ManifestPlace { in_tests, in_target }), !in_tests && !in_target);
    }
  }
}
