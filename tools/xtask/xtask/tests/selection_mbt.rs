// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  io::Write,
  path::{Path, PathBuf},
  process::{Command, Output, Stdio},
  sync::OnceLock,
};

use serde_json::{json, Value};
use tempfile::tempdir;
use xtask_domain::{
  audit::{CHECK_JOB_NAME, QUINT_SHARDS_STEP, SYN_CHECKER_STEP},
  evidence::{binding_valid, RunBinding},
};

const TOOL_FILE: &str = "tools/xtask/xtask/src/bin/release.rs";
const PRODUCT_FILE: &str = "crates/fraktor-actor-kernel/src/lib.rs";
const DOCS_FILE: &str = "docs/guide.md";

fn cli() -> &'static Path {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  CLI.get_or_init(|| {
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
      .unwrap()
  })
}

fn git(dir: &Path, args: &[&str]) -> String {
  let out = Command::new("git")
    .current_dir(dir)
    .env("GIT_CONFIG_NOSYSTEM", "1")
    .env("GIT_CONFIG_GLOBAL", "/dev/null")
    .args(["-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid"])
    .args(args)
    .output()
    .unwrap();
  assert!(out.status.success(), "{:?}", String::from_utf8_lossy(&out.stderr));
  String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

fn commit_files(dir: &Path, files: &[&str], parents: &[&str]) -> String {
  for path in files {
    let full = dir.join(path);
    fs::create_dir_all(full.parent().unwrap()).unwrap();
    fs::write(full, path).unwrap();
  }
  git(dir, &["add", "-A"]);
  let tree = git(dir, &["write-tree"]);
  let mut args = vec!["commit-tree", &tree, "-m", "fixture"];
  for p in parents {
    args.extend(["-p", *p]);
  }
  git(dir, &args)
}

fn run_cmd(dir: &Path, mode: &str, event: &str, base: &str, head: &str, stdin: &Value) -> Output {
  let mut child = Command::new(cli())
    .env_clear()
    .env("PATH", "/usr/bin:/bin")
    .env("GIT_CONFIG_NOSYSTEM", "1")
    .env("GIT_CONFIG_GLOBAL", "/dev/null")
    .current_dir(dir)
    .args([mode, event, base, head])
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .unwrap();
  child.stdin.take().unwrap().write_all(stdin.to_string().as_bytes()).unwrap();
  child.wait_with_output().unwrap()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mutant {
  None,
  DropSynChecker,
  DropQuintShardsStep,
  DropMacOsPlatform,
  DropQuintShard,
  MismatchRunAttempt,
}

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  step:     usize,
  action:   &'static str,
  field:    &'static str,
  expected: String,
  actual:   String,
}

struct CaseInput {
  route:                String,
  stage:                String,
  binding_ok:           bool,
  parents_ok:           bool,
  syn_checker_ok:       bool,
  quint_shards_step_ok: bool,
  exec_host_linux_ok:   bool,
  exec_host_mac_ok:     bool,
  parts_ok:             bool,
  shards_ok:            bool,
  all_rows_passed:      bool,
}

fn read_case(state: &Value) -> CaseInput {
  let c = &state["current"];
  let flag = |k: &str| c[k].as_bool().unwrap();
  CaseInput {
    route:                c["route"].as_str().unwrap().to_owned(),
    stage:                c["stage"].as_str().unwrap().to_owned(),
    binding_ok:           flag("bindingOk"),
    parents_ok:           flag("parentsOk"),
    syn_checker_ok:       flag("synCheckerOk"),
    quint_shards_step_ok: flag("quintShardsStepOk"),
    exec_host_linux_ok:   flag("execHostLinuxOk"),
    exec_host_mac_ok:     flag("execHostMacOk"),
    parts_ok:             flag("partsOk"),
    shards_ok:            flag("shardsOk"),
    all_rows_passed:      flag("allRowsPassed"),
  }
}

fn node(path: &str) -> Value {
  json!({ "path": path, "dependencies": [], "generated": [], "registrations": [] })
}

fn job(name: &str, head: &str, run: u64, attempt: u32, conclusion: &str, steps: Value) -> Value {
  json!({
    "name": name,
    "conclusion": conclusion,
    "head": head,
    "run": run,
    "attempt": attempt,
    "steps": steps,
  })
}

fn build_jobs(case: &CaseInput, head: &str, mutant: Mutant) -> Vec<Value> {
  let (run, attempt) = (17_u64, 1_u32);
  let base_attempt = if mutant == Mutant::MismatchRunAttempt { 2 } else { attempt };
  let fg_conclusion = if case.all_rows_passed { "success" } else { "failure" };
  let mut jobs = vec![
    job("Run CI / trusted-base", head, run, base_attempt, "success", json!([])),
    job("Run CI / candidate", head, run, attempt, "success", json!([])),
  ];

  if case.route == "docs" {
    jobs.push(job("Run CI / docs-check", head, run, attempt, fg_conclusion, json!([])));
    return jobs;
  }

  jobs.push(job("Run CI / fast-gates", head, run, attempt, fg_conclusion, json!([])));
  if case.stage == "draft" {
    return jobs;
  }

  if case.route == "tools" || case.route == "both" {
    for name in [
      "Tools CI / tools-locked",
      "Tools CI / tools-quint",
      "Tools CI / tools-cli-mbt",
      "Tools CI / tools-negative",
      "Tools CI / tools-lean",
      "Tools CI / tools-axioms",
    ] {
      jobs.push(job(name, head, run, attempt, "success", json!([])));
    }
  }

  if case.route == "product" || case.route == "both" {
    let mut steps = Vec::new();
    if case.syn_checker_ok && mutant != Mutant::DropSynChecker {
      steps.push(json!({ "name": SYN_CHECKER_STEP, "conclusion": "success" }));
    }
    if case.quint_shards_step_ok && mutant != Mutant::DropQuintShardsStep {
      steps.push(json!({ "name": QUINT_SHARDS_STEP, "conclusion": "success" }));
    }
    jobs.push(job(CHECK_JOB_NAME, head, run, attempt, "success", Value::Array(steps)));
    for name in [
      "Run CI / windows",
      "Run CI / id-allocator",
      "Run CI / no-std-reentry",
      "Run CI / kernel-no-std",
      "Run CI / embedded-link-check",
      "Run CI / fsm-timer-scan-coverage",
      "Run CI / condition-one-coverage",
    ] {
      jobs.push(job(name, head, run, attempt, "success", json!([])));
    }
    if case.exec_host_linux_ok {
      jobs.push(job("Run CI / execution-host-link-check (ubuntu-latest)", head, run, attempt, "success", json!([])));
    }
    if case.exec_host_mac_ok && mutant != Mutant::DropMacOsPlatform {
      jobs.push(job("Run CI / execution-host-link-check (macos-15-intel)", head, run, attempt, "success", json!([])));
    }
    jobs.push(job("Run CI / quint (mbt 1/2)", head, run, attempt, "success", json!([])));
    if case.shards_ok && mutant != Mutant::DropQuintShard {
      jobs.push(job("Run CI / quint (mbt 2/2)", head, run, attempt, "success", json!([])));
    }
    jobs.push(job("Run CI / quint (mutants)", head, run, attempt, "success", json!([])));
  }

  jobs
}

fn map_cli_outcome(output: &Output) -> String {
  if output.status.success() {
    return "ok".to_owned();
  }
  let stderr = String::from_utf8_lossy(&output.stderr);
  let line = stderr.lines().next().unwrap_or("");
  if line == "missing-obligation: syn_checker" {
    "missing-syn-checker".to_owned()
  } else if line == "missing-obligation: quint-shards" {
    "missing-quint-shards-step".to_owned()
  } else if line.starts_with("missing-execution-host-platform:") {
    "missing-execution-host-platform".to_owned()
  } else if line.starts_with("invalid-matrix-parts:") {
    "invalid-matrix-parts".to_owned()
  } else if line.starts_with("invalid-shard-count:") {
    "invalid-shard-count".to_owned()
  } else if line.starts_with("failed-obligation:") {
    "failed-obligation".to_owned()
  } else if line.starts_with("unbound-row:") {
    "unbound-row".to_owned()
  } else if line == "invalid-binding" {
    "invalid-binding".to_owned()
  } else if line == "invalid-git-parents" {
    "invalid-git-parents".to_owned()
  } else {
    line.to_owned()
  }
}

fn observe_case(case: &CaseInput, mutant: Mutant) -> (String, String) {
  let tmp = tempdir().unwrap();
  let dir = tmp.path();
  git(dir, &["init", "--template=", "-q"]);

  let base = commit_files(dir, &["README.md"], &[]);
  let changed_files: Vec<&str> = match case.route.as_str() {
    | "product" => vec![PRODUCT_FILE],
    | "tools" => vec![TOOL_FILE],
    | "docs" => vec![DOCS_FILE],
    | "both" => vec![TOOL_FILE, PRODUCT_FILE],
    | other => panic!("unexpected route {other}"),
  };
  let event = if case.stage == "group" { "merge_group" } else { "pull_request" };
  let (head, source) = if event == "pull_request" {
    let tip = commit_files(dir, &changed_files, &[&base]);
    let merge = if case.parents_ok {
      commit_files(dir, &changed_files, &[&base, &tip])
    } else {
      commit_files(dir, &changed_files, &[&tip])
    };
    (merge, Some(tip))
  } else {
    let group = if case.parents_ok {
      commit_files(dir, &changed_files, &[&base])
    } else {
      let unrelated = commit_files(dir, &["OTHER.md"], &[]);
      commit_files(dir, &changed_files, &[&unrelated])
    };
    (group, None)
  };

  let parts = if case.parts_ok { 2 } else { 3 };
  let run_id = if case.binding_ok { 17 } else { 0 };
  let domain_binding = RunBinding {
    event,
    base: &base,
    head: &head,
    source: source.as_deref(),
    parts,
    shards: 3,
    run: run_id,
    attempt: 1,
    stage: &case.stage,
  };
  assert_eq!(binding_valid(domain_binding), case.binding_ok);
  let context = json!({
    "event": event,
    "base": base,
    "head": head,
    "source": source,
    "parts": parts,
    "shards": 3,
    "run": run_id,
    "attempt": 1,
    "stage": case.stage,
  });
  let old = json!({ "revision": base, "complete": true, "nodes": [] });
  let new = json!({
    "revision": head,
    "complete": true,
    "nodes": changed_files.iter().map(|p| node(p)).collect::<Vec<_>>(),
  });
  let jobs = build_jobs(case, &head, mutant);
  let checks = if case.route == "docs" {
    json!([{ "name": "Docs public hygiene", "conclusion": "success", "head": head }])
  } else {
    json!([])
  };

  let audit_in = json!({
    "context": context,
    "old": old,
    "new": new,
    "jobs": jobs,
    "checks": checks,
  });
  let audit_out = run_cmd(dir, "audit", event, &base, &head, &audit_in);
  let audit_verdict = map_cli_outcome(&audit_out);

  let capture_in = json!({
    "context": context,
    "jobs": jobs,
    "checks": checks,
  });
  let capture_out = run_cmd(dir, "capture", event, &base, &head, &capture_in);
  let verify_verdict = if capture_out.status.success() {
    let captured: Value = serde_json::from_slice(&capture_out.stdout).unwrap();
    let verify_in = json!({
      "context": captured["context"],
      "old": old,
      "new": new,
      "rows": captured["rows"],
    });
    map_cli_outcome(&run_cmd(dir, "verify", event, &base, &head, &verify_in))
  } else {
    map_cli_outcome(&capture_out)
  };

  (audit_verdict, verify_verdict)
}

fn replay(mutant: Mutant) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(include_str!("data/selection.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 13);
  for (step, state) in states.iter().enumerate() {
    let action = if step == 0 { "init" } else { "step" };
    let expected = state["result"].as_str().unwrap().to_owned();
    let case = read_case(state);
    let (audit_actual, verify_actual) = observe_case(&case, mutant);
    if audit_actual != expected {
      return Err(Divergence { step, action, field: "audit", expected, actual: audit_actual });
    }
    if verify_actual != expected {
      return Err(Divergence { step, action, field: "verify", expected, actual: verify_actual });
    }
  }
  Ok(())
}

#[test]
fn replays_selection_trace() {
  assert_eq!(replay(Mutant::None), Ok(()));
}

#[test]
fn missing_syn_checker_diverges() {
  let expected = Divergence {
    step:     0,
    action:   "init",
    field:    "audit",
    expected: "ok".to_owned(),
    actual:   "missing-syn-checker".to_owned(),
  };
  assert_eq!(replay(Mutant::DropSynChecker), Err(expected));
}

#[test]
fn missing_quint_shards_step_diverges() {
  let expected = Divergence {
    step:     0,
    action:   "init",
    field:    "audit",
    expected: "ok".to_owned(),
    actual:   "missing-quint-shards-step".to_owned(),
  };
  assert_eq!(replay(Mutant::DropQuintShardsStep), Err(expected));
}

#[test]
fn missing_macos_platform_diverges() {
  let expected = Divergence {
    step:     0,
    action:   "init",
    field:    "audit",
    expected: "ok".to_owned(),
    actual:   "missing-execution-host-platform".to_owned(),
  };
  assert_eq!(replay(Mutant::DropMacOsPlatform), Err(expected));
}

#[test]
fn missing_quint_shard_diverges() {
  let expected = Divergence {
    step:     0,
    action:   "init",
    field:    "audit",
    expected: "ok".to_owned(),
    actual:   "invalid-shard-count".to_owned(),
  };
  assert_eq!(replay(Mutant::DropQuintShard), Err(expected));
}

#[test]
fn mismatched_run_attempt_diverges() {
  let expected = Divergence {
    step:     0,
    action:   "init",
    field:    "audit",
    expected: "ok".to_owned(),
    actual:   "unbound-row".to_owned(),
  };
  assert_eq!(replay(Mutant::MismatchRunAttempt), Err(expected));
}
