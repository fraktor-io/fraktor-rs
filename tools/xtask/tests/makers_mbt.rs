// SPDX-License-Identifier: Apache-2.0
//! Replay changes to the root task definitions and their actual cargo-make invocations.
use std::{
  collections::BTreeMap,
  env, fs,
  os::unix::fs::symlink,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::{Mutex, OnceLock},
};

use serde_json::{json, Value};
use tempfile::tempdir;
use workflow_verify::{tools_names, tools_outcomes, xtask_cli};
use workflows_domain::{LINTS, LINTS_BUILD, TESTS};

const MAKEFILE: &str = include_str!("../../../Makefile.toml");
const SCRIPT: &str = include_str!("../../../scripts/check_fast_gates.sh");
const CI: &str = include_str!("../../../.github/workflows/ci.yml");
const DOWNLOAD: &str = "ci-check-workflows-download";
const NEEDS: &str = "ci-check-workflows-needs";
const GATES: &str = "ci-check-workflows-if-needed";

/// The committed stand-in for `curl`, which fails when `$MOCK/fail` exists.
/// A test must not run a file it has just written: a child that another test forks at that moment
/// still holds it open for writing (`ETXTBSY`, #2337).
const STUBS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/makers-stubs");

fn repo() -> PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn change(text: &mut String, from: &str, to: &str) {
  assert!(text.contains(from), "fixture lacks {from}");
  *text = text.replacen(from, to, 1);
}

fn alter(case: &str, file: &mut String, script: &mut String, ci: &mut String) -> &'static str {
  let flags = r#""--if-needed", "--gates", "${CHECK_GATES}""#;
  match case {
    | "valid" => return "",
    | "lost-download" | "lost-needs" | "lost-gates" => {
      let task = match case {
        | "lost-download" => DOWNLOAD,
        | "lost-needs" => NEEDS,
        | _ => GATES,
      };
      let start = file.find(&format!("[tasks.{task}]")).unwrap();
      let end = file[start..].find("\n\n").map_or(file.len(), |n| start + n);
      file.replace_range(start..end, "");
      return "expected exactly the reviewed tasks";
    },
    | "extra" => {
      file.push_str("\n[tasks.extra]\ncommand = \"cargo\"\n");
      return "expected exactly the reviewed tasks";
    },
    | "renamed" => {
      change(file, NEEDS, "ci-renamed");
      return "expected exactly the reviewed tasks";
    },
    | "duplicate" => {
      file.push_str("\n[tasks.ci-check-workflows-needs]\ncommand = \"sh\"\n");
      return "duplicate key";
    },
    | "override" => {
      file.push_str("\nenv = { CHECK_GATES = \"docs\" }\n");
      return "expected only the reviewed config and task fields";
    },
    | "shell" => {
      change(file, "needs]\ncommand = \"cargo\"", "needs]\ncommand = \"sh\"");
      return "ci-check-workflows-needs must run cargo";
    },
    | "swapped" => change(file, flags, r#""--gates", "--if-needed", "${CHECK_GATES}""#),
    | "dropped" => change(file, flags, r#""--if-needed", "--gates""#),
    | "appended" => change(file, flags, &format!("{flags}, \"extra\"")),
    | "substitution" => change(file, "${CHECK_GATES}", "${OTHER}"),
    | "ignore-error" => {
      file.push_str("\nignore_errors = true\n");
      return "expected only the reviewed config and task fields";
    },
    | "needs-guard" => {
      change(
        ci,
        "run: makers ci-check-workflows-needs",
        "continue-on-error: true\n        run: makers ci-check-workflows-needs",
      );
      return "expected reviewed step: Validate workflow and dependencies";
    },
    | "lost-export" | "lost-queue" => {
      if case == "lost-export" {
        change(script, "export CHECK_GATES=", "CHECK_GATES=");
      } else {
        change(script, "queue_task \"workflows\"", "echo \"workflows\"");
      }
      return "expected the selected gates and both fixed makers invocations";
    },
    | _ => panic!("unmapped mutation {case}"),
  }
  "ci-check-workflows-if-needed must keep the reviewed ordered cargo arguments"
}

fn evaluate(case: &str) -> (Output, &'static str) {
  let dir = tempdir().unwrap();
  let root = dir.path();
  let mut file = MAKEFILE.to_owned();
  let mut script = SCRIPT.to_owned();
  let mut ci = CI.to_owned();
  let reason = alter(case, &mut file, &mut script, &mut ci);
  for folder in [".github/workflows", "scripts"] {
    fs::create_dir_all(root.join(folder)).unwrap();
    for entry in fs::read_dir(repo().join(folder)).unwrap() {
      let entry = entry.unwrap();
      if entry.file_name() != "ci.yml" && entry.file_name() != "check_fast_gates.sh" {
        symlink(entry.path(), root.join(folder).join(entry.file_name())).unwrap();
      }
    }
  }
  fs::copy(repo().join("Cargo.toml"), root.join("Cargo.toml")).unwrap();
  for path in [".github/actions", "crates", "examples", "tools", "Cargo.lock"] {
    symlink(repo().join(path), root.join(path)).unwrap();
  }
  fs::write(root.join("Makefile.toml"), file).unwrap();
  fs::write(root.join("scripts/check_fast_gates.sh"), script).unwrap();
  fs::write(root.join(".github/workflows/ci.yml"), ci).unwrap();
  (xtask_cli().current_dir(root).arg("check-workflows").output().unwrap(), reason)
}

fn identity(cmd: &mut Command) {
  cmd
    .env("GITHUB_RUN_ID", "321")
    .env("GITHUB_RUN_ATTEMPT", "1")
    .env("GITHUB_SHA", "a".repeat(40))
    .env("GITHUB_EVENT_NAME", "merge_group");
}

fn receipts(root: &Path) -> Value {
  let plan: BTreeMap<_, _> =
    tools_names().iter().map(|name| (name.clone(), if name == "Crates" { 2 } else { 1 })).collect();
  let owners = json!(plan).to_string();
  let succeeded = |ids: &[&str]| Value::from_iter(ids.iter().map(|id| (*id, json!({"outcome":"success"}))));
  let mut data = json!({
    "pr-ci-jobs": {"outputs": {"run-check-tools": "true"}},
    "matrix-plan": {"outputs": {"check-tools-shard-count": "2", "check-tools-owners": owners}},
    "check-tools-gate": {"result": "success"},
    "check-tests-workspace": {"result": "success"},
    "check-loom": {"result": "success"},
    "check-tests": {"result": "success"}
  });
  for (lane, job, output, steps) in [
    ("lints", "check-lints", "receipt", succeeded(LINTS)),
    ("lints-build", "check-lints-build", "receipt", succeeded(LINTS_BUILD)),
    ("tools-1", "check-tools", "receipt-1", tools_outcomes(&plan, 1)),
    ("tools-2", "check-tools", "receipt-2", tools_outcomes(&plan, 2)),
  ] {
    let path = root.join(format!("{lane}.out"));
    fs::write(&path, "").unwrap();
    let mut cmd = xtask_cli();
    identity(&mut cmd);
    let recorded = cmd
      .current_dir(repo())
      .args(["check-workflows", "--receipt", lane])
      .env("CHECK_STEPS", steps.to_string())
      .env("CHECK_TOOLS_OWNERS", &owners)
      .env("GITHUB_OUTPUT", &path)
      .output()
      .unwrap();
    assert_eq!(recorded.status.code(), Some(0), "{lane} receipt: {}", String::from_utf8_lossy(&recorded.stderr));
    let text = fs::read_to_string(path).unwrap();
    let receipt = text.trim().strip_prefix("receipt=").unwrap();
    data[job]["result"] = json!("success");
    data[job]["outputs"][output] = json!(receipt);
  }
  data
}

/// The two lint receipts that `--needs` joined, with the tests receipt of `check`, prove every step.
fn verify_evidence(root: &Path) {
  let steps = Value::from_iter(TESTS.iter().map(|id| (*id, json!({"outcome":"success"}))));
  let files = ["tests.json", "lints.json"].map(|file| root.join(file));
  for args in
    [vec!["check-workflows".into(), "--receipt".into(), "tests".into()], vec!["check-verify".into(), files[0].clone(), files[1].clone()]]
  {
    let mut cmd = xtask_cli();
    identity(&mut cmd);
    cmd.current_dir(repo()).env("RUNNER_TEMP", root).env("CHECK_STEPS", steps.to_string()).args(&args);
    let output = cmd.output().unwrap();
    assert!(output.status.success(), "{args:?}: {}", String::from_utf8_lossy(&output.stderr));
  }
}

fn run_task(case: &str) -> (Output, &'static str) {
  let scratch = tempdir().unwrap();
  let root = scratch.path();
  fs::write(root.join("path"), "").unwrap();
  let mut cmd = Command::new("makers");
  identity(&mut cmd);
  cmd
    .current_dir(repo())
    .env("RUNNER_TEMP", root)
    .env("GITHUB_PATH", root.join("path"))
    .env("CARGO_MAKE_DISABLE_UPDATE_CHECK", "true")
    .env_remove("CHECK_GATES")
    .env_remove("CHECK_NEEDS");
  let fixed = "expected fixed arguments and the declared input";
  let mut reason = "";
  match case {
    | "download" | "download-failed" | "download-extra" => {
      if case == "download-failed" {
        fs::write(root.join("fail"), "").unwrap();
      }
      cmd.env("MOCK", root);
      cmd.env(
        "PATH",
        env::join_paths(std::iter::once(PathBuf::from(STUBS)).chain(env::split_paths(&env::var_os("PATH").unwrap())))
          .unwrap(),
      );
      cmd.arg(DOWNLOAD);
      if case == "download-failed" {
        reason = "nextest download failed";
      }
    },
    | "needs" | "needs-failed" | "needs-extra" => {
      let mut data = receipts(root);
      if case == "needs-failed" {
        data["check-lints"]["result"] = json!("failure");
        reason = "check requires the success of check-lints, which ended as \"failure\"";
      }
      cmd.arg(NEEDS).env("CHECK_NEEDS", data.to_string());
    },
    | "unknown" => {
      cmd.arg("ci-check-workflows-unknown");
      reason = "not found";
    },
    | "empty" | "multi" | "unset" | "extra-arg" | "empty-failed" | "multi-failed" => {
      cmd.arg(GATES);
      if case == "unset" {
        reason = fixed;
      } else {
        cmd.env("CHECK_GATES", if case.starts_with("empty") { "" } else { "python ledger" });
      }
      if case.ends_with("-failed") {
        for path in ["tools", "Makefile.toml"] {
          symlink(repo().join(path), root.join(path)).unwrap();
        }
        cmd.current_dir(root);
        reason = "scripts/check_fast_gates.sh";
      }
    },
    | _ => panic!("unmapped command {case}"),
  }
  if matches!(case, "extra-arg" | "needs-extra" | "download-extra") {
    cmd.arg("extra");
    reason = fixed;
  }
  let output = cmd.output().unwrap();
  if case == "download" && output.status.success() {
    assert!(fs::read_to_string(root.join("nextest.tar.gz")).unwrap().contains("nextest-rs/nextest"));
  }
  if case == "needs" && output.status.success() {
    verify_evidence(root);
  }
  (output, reason)
}

type EvalOutcome = (Option<i32>, String, &'static str);

fn evaluate_cached(case: &str) -> EvalOutcome {
  static CACHE: OnceLock<Mutex<BTreeMap<String, EvalOutcome>>> = OnceLock::new();
  let cache = CACHE.get_or_init(|| Mutex::new(BTreeMap::new()));
  if let Some(entry) = cache.lock().unwrap().get(case).cloned() {
    return entry;
  }
  let (out, reason) = evaluate(case);
  let log = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
  let entry = (out.status.code(), log, reason);
  cache.lock().unwrap().insert(case.to_owned(), entry.clone());
  entry
}

fn compare(replace: Option<usize>) -> Result<(), (usize, String, bool, bool)> {
  let trace: Value = serde_json::from_str(include_str!("makers_contract.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 30);
  for (step, state) in states.iter().enumerate() {
    let case = state["scenario"].as_str().unwrap();
    let (code, log, reason) = if replace == Some(step) {
      let (out, reason) = evaluate("valid");
      let log = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
      (out.status.code(), log, reason)
    } else if step < 17 {
      evaluate_cached(case)
    } else {
      let (out, reason) = run_task(case);
      let log = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
      (out.status.code(), log, reason)
    };
    let actual = match code {
      | Some(0) => true,
      | Some(1) if step < 17 || case == "unknown" => false,
      | Some(105) if step >= 17 && log.contains("Error while executing command, exit code: 1") => false,
      | code => panic!("step {step} {case}: {code:?} {log}"),
    };
    eprintln!("step {step} {case} exit={}: {log}", code.unwrap());
    let expected = state["accepted"].as_bool().unwrap();
    if actual != expected {
      return Err((step, case.into(), expected, actual));
    }
    if !actual {
      assert!(!reason.is_empty() && log.contains(reason), "step {step} {case} missing {reason}: {log}");
    }
  }
  Ok(())
}

#[test]
fn makers_contract() {
  assert_eq!(compare(None), Ok(()));
}

#[test]
fn rejects_changed_task() {
  assert_eq!(compare(Some(9)), Err((9, "swapped".into(), false, true)));
}
