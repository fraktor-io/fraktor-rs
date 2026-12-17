// SPDX-License-Identifier: Apache-2.0
use serde_json::Value;
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::{id, Command},
  sync::OnceLock,
};

// (event, docs_only, draft, dispatch_quint, due, ci, check, fast_gates, docs_check, full_check, quint_ran, quint_specs, changes, should_run, full_needed, verify_pr, verify_full, lean_should_run, lean_verify)
type Row = (
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
);

const SCENARIOS: [Row; 10] = [
  (
    "merge_group",
    "false",
    "false",
    "false",
    "true",
    "success",
    "success",
    "success",
    "skipped",
    "true",
    "false",
    "false",
    "success",
    "true",
    "true",
    "skipped",
    "skipped",
    "true",
    "success",
  ),
  (
    "merge_group",
    "true",
    "false",
    "false",
    "false",
    "success",
    "skipped",
    "skipped",
    "success",
    "false",
    "false",
    "false",
    "success",
    "false",
    "false",
    "skipped",
    "skipped",
    "false",
    "skipped",
  ),
  (
    "merge_group",
    "false",
    "false",
    "false",
    "true",
    "success",
    "skipped",
    "success",
    "skipped",
    "false",
    "false",
    "false",
    "success",
    "true",
    "false",
    "skipped",
    "skipped",
    "false",
    "skipped",
  ),
  (
    "merge_group",
    "false",
    "false",
    "false",
    "true",
    "success",
    "success",
    "success",
    "skipped",
    "true",
    "false",
    "false",
    "success",
    "true",
    "true",
    "failure",
    "skipped",
    "false",
    "skipped",
  ),
  (
    "pull_request",
    "false",
    "false",
    "false",
    "true",
    "success",
    "success",
    "success",
    "skipped",
    "true",
    "true",
    "true",
    "success",
    "true",
    "true",
    "success",
    "success",
    "true",
    "success",
  ),
  (
    "pull_request",
    "false",
    "false",
    "false",
    "true",
    "success",
    "success",
    "success",
    "skipped",
    "true",
    "false",
    "false",
    "success",
    "true",
    "true",
    "skipped",
    "skipped",
    "true",
    "skipped",
  ),
  (
    "pull_request",
    "false",
    "true",
    "false",
    "true",
    "success",
    "skipped",
    "success",
    "skipped",
    "false",
    "false",
    "false",
    "success",
    "true",
    "true",
    "skipped",
    "skipped",
    "true",
    "skipped",
  ),
  (
    "push_main",
    "false",
    "false",
    "false",
    "true",
    "success",
    "success",
    "success",
    "skipped",
    "true",
    "true",
    "true",
    "success",
    "true",
    "true",
    "skipped",
    "skipped",
    "true",
    "success",
  ),
  (
    "schedule", "false", "false", "false", "true", "skipped", "skipped", "skipped", "skipped", "false", "false",
    "false", "skipped", "false", "false", "skipped", "skipped", "false", "skipped",
  ),
  (
    "workflow_dispatch",
    "false",
    "false",
    "true",
    "false",
    "success",
    "skipped",
    "skipped",
    "skipped",
    "false",
    "true",
    "true",
    "skipped",
    "false",
    "false",
    "skipped",
    "skipped",
    "false",
    "skipped",
  ),
];

fn cli() -> Command {
  static BIN: OnceLock<PathBuf> = OnceLock::new();
  Command::new(BIN.get_or_init(|| {
    let result = Command::new(env!("CARGO"))
      .args(["build", "--locked", "-p", "xtask", "--bin", "xtask", "--message-format=json"])
      .output()
      .unwrap();
    assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
    String::from_utf8(result.stdout)
      .unwrap()
      .lines()
      .filter_map(|l| serde_json::from_str::<Value>(l).ok())
      .find_map(|v| v["executable"].as_str().map(PathBuf::from))
      .unwrap()
  }))
}

fn run_cli(args: &[&str]) -> String {
  let out = cli().args(args).output().unwrap();
  assert!(out.status.success(), "cli failed for {:?}: {}", args, String::from_utf8_lossy(&out.stderr));
  String::from_utf8(out.stdout).unwrap().trim().to_string()
}

fn repo_root() -> PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap().parent().unwrap().to_path_buf()
}

fn replay(mutation: Option<(usize, &str)>) -> Result<(), usize> {
  let states: Vec<Value> = serde_json::from_str(include_str!("merge_group_gate.json")).unwrap();
  assert_eq!(states.len(), SCENARIOS.len());
  for (i, (expected, s)) in states.iter().zip(SCENARIOS.iter()).enumerate() {
    let ev = match mutation {
      | Some((idx, "force_pr_event")) if idx == i => "pull_request",
      | Some((idx, "force_mg_event")) if idx == i => "merge_group",
      | _ => s.0,
    };
    let qran = if matches!(mutation, Some((idx, "skip_pr_quint")) if idx == i) { "false" } else { s.10 };
    let vpr = if matches!(mutation, Some((idx, "skip_pr_verify")) if idx == i) { "skipped" } else { s.15 };
    let ok = run_cli(&["merge-group-gate", "ci-quint", ev, s.1, s.2, s.3])
      == expected["ci_quint_runs"].as_bool().unwrap().to_string()
      && run_cli(&["merge-group-gate", "quint-verify", ev, s.4, s.2])
        == expected["qv_runs"].as_bool().unwrap().to_string()
      && run_cli(&["merge-group-gate", "quint-schedule", ev])
        == expected["schedule_full"].as_bool().unwrap().to_string()
      && run_cli(&["merge-group-gate", "fraktor-gate", ev, s.1, s.2, s.5, s.6, s.7, s.8, s.9, qran, s.11])
        == expected["fraktor_gate"].as_str().unwrap()
      && run_cli(&["merge-group-gate", "quint-gate", ev, s.2, s.12, s.13, s.14, vpr, s.16])
        == expected["quint_gate"].as_str().unwrap()
      && run_cli(&["merge-group-gate", "lean-gate", ev, s.2, s.12, s.17, s.18])
        == expected["lean_gate"].as_str().unwrap()
      && run_cli(&["merge-group-gate", "downstream", "quint_result_record", ev])
        == expected["downstream_record"].as_bool().unwrap().to_string()
      && run_cli(&["merge-group-gate", "downstream", "quint_net", ev])
        == expected["downstream_net"].as_bool().unwrap().to_string()
      && run_cli(&["merge-group-gate", "downstream", "pr_readiness", ev])
        == expected["downstream_readiness"].as_bool().unwrap().to_string();
    if !ok {
      return Err(i);
    }
  }
  Ok(())
}

#[test]
fn merge_group_gate_replays() {
  assert_eq!(replay(None), Ok(()));
  assert_eq!(run_cli(&["merge-group-gate", "audit-workflows", repo_root().to_str().unwrap()]), "ok");
}

#[test]
fn rejects_merge_group_gate_mutants() {
  for (index, mutant) in [
    (0, "force_pr_event"),
    (4, "skip_pr_quint"),
    (4, "skip_pr_verify"),
    (5, "force_mg_event"),
    (7, "force_mg_event"),
    (8, "force_mg_event"),
  ] {
    assert_eq!(replay(Some((index, mutant))), Err(index), "mutant ({index}, {mutant}) must fail");
  }
  let dir = env::temp_dir().join(format!("mg-gate-audit-{}", id()));
  let wf = dir.join(".github/workflows");
  fs::create_dir_all(&wf).unwrap();
  for name in [
    "ci.yml",
    "main-pr-ci.yml",
    "quint-verify.yml",
    "lean-verify.yml",
    "quint-result-record.yml",
    "quint-net.yml",
    "pr-readiness.yml",
  ] {
    fs::copy(repo_root().join(".github/workflows").join(name), wf.join(name)).unwrap();
  }
  assert_eq!(run_cli(&["merge-group-gate", "audit-workflows", dir.to_str().unwrap()]), "ok");
  let main_pr = wf.join("main-pr-ci.yml");
  let orig = fs::read_to_string(&main_pr).unwrap();
  fs::write(&main_pr, orig.replace("if [[ \"$QUINT_RAN\" != true ]]; then", "if false; then")).unwrap();
  assert!(!cli()
    .args(["merge-group-gate", "audit-workflows", dir.to_str().unwrap()])
    .output()
    .unwrap()
    .status
    .success());
  fs::remove_dir_all(&dir).unwrap();
}

fn extract_gate_script(workflow_file: &str, step_name: &str) -> String {
  let content = fs::read_to_string(repo_root().join(".github/workflows").join(workflow_file)).unwrap();
  let after_run = content.split_once(&format!("- name: {step_name}")).unwrap().1.split_once("run: |\n").unwrap().1;
  after_run
    .lines()
    .take_while(|l| l.is_empty() || l.starts_with("          "))
    .map(|l| l.strip_prefix("          ").unwrap_or(""))
    .collect::<Vec<_>>()
    .join("\n")
}

fn bash_gate_ok(script: &str, envs: &[(&str, &str)]) -> bool {
  let mut cmd = Command::new("bash");
  cmd.args(["-e", "-c", script]).env("GITHUB_STEP_SUMMARY", "");
  for (k, v) in envs {
    cmd.env(k, v);
  }
  cmd.output().unwrap().status.success()
}

#[test]
fn real_workflow_gate_scripts_match_domain() {
  let fraktor = extract_gate_script("main-pr-ci.yml", "Require CI success");
  let quint = extract_gate_script("quint-verify.yml", "Require Quint Verify success");
  let lean = extract_gate_script("lean-verify.yml", "Require Lean Verify success");

  // 1. merge_group happy path: Quint skipped -> all 3 real gate scripts exit 0.
  assert!(bash_gate_ok(
    &fraktor,
    &[
      ("EVENT", "merge_group"),
      ("DRAFT", "false"),
      ("ATTEMPT", "1"),
      ("DOCS_ONLY", "false"),
      ("CI_RESULT", "success"),
      ("CHECK_RESULT", "success"),
      ("FAST_GATES_RESULT", "success"),
      ("DOCS_CHECK_RESULT", ""),
      ("FULL_CHECK", "true"),
      ("QUINT_SPECS", ""),
      ("QUINT_RAN", ""),
    ],
  ));
  assert!(bash_gate_ok(
    &quint,
    &[
      ("EVENT", "merge_group"),
      ("DRAFT", "false"),
      ("ATTEMPT", "1"),
      ("CHANGES_RESULT", "success"),
      ("SHOULD_RUN", "true"),
      ("PR_SHARDS", "[1,2,3,4,5,6,7]"),
      ("FULL_COUNT", "1"),
      ("VERIFY_RESULT", "skipped"),
      ("FULL_RESULT", "skipped"),
    ],
  ));
  assert!(bash_gate_ok(
    &lean,
    &[
      ("DRAFT", "false"),
      ("ATTEMPT", "1"),
      ("CHANGES_RESULT", "success"),
      ("SHOULD_RUN", "true"),
      ("VERIFY_RESULT", "success")
    ],
  ));

  // 2. Negative control: pull_request ready with skipped Quint MUST fail closed.
  assert!(!bash_gate_ok(
    &fraktor,
    &[
      ("EVENT", "pull_request"),
      ("DRAFT", "false"),
      ("ATTEMPT", "1"),
      ("DOCS_ONLY", "false"),
      ("CI_RESULT", "success"),
      ("CHECK_RESULT", "success"),
      ("FAST_GATES_RESULT", "success"),
      ("DOCS_CHECK_RESULT", ""),
      ("FULL_CHECK", "true"),
      ("QUINT_SPECS", ""),
      ("QUINT_RAN", ""),
    ],
  ));
  assert!(!bash_gate_ok(
    &quint,
    &[
      ("EVENT", "pull_request"),
      ("DRAFT", "false"),
      ("ATTEMPT", "1"),
      ("CHANGES_RESULT", "success"),
      ("SHOULD_RUN", "true"),
      ("PR_SHARDS", "[1,2,3,4,5,6,7]"),
      ("FULL_COUNT", "1"),
      ("VERIFY_RESULT", "skipped"),
      ("FULL_RESULT", "skipped"),
    ],
  ));

  // 3. Negative control: merge_group with non-skipped Quint Verify MUST fail closed.
  assert!(!bash_gate_ok(
    &quint,
    &[
      ("EVENT", "merge_group"),
      ("DRAFT", "false"),
      ("ATTEMPT", "1"),
      ("CHANGES_RESULT", "success"),
      ("SHOULD_RUN", "true"),
      ("PR_SHARDS", "[1,2,3,4,5,6,7]"),
      ("FULL_COUNT", "1"),
      ("VERIFY_RESULT", "failure"),
      ("FULL_RESULT", "skipped"),
    ],
  ));
}
