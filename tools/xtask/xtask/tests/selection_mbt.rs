// SPDX-License-Identifier: Apache-2.0
//! Dual-mode (live `quint-connect` + hash-verified `FRAKTOR_MBT_MODE=cache`) replay of
//! `tools/xtask/specs/selection.qnt` through the `audit`, `capture`, and `verify` commands of the
//! `xtask` CLI (#821), and of `tools/xtask/specs/boundary/fast_gates_halves_boundary.qnt` through
//! the same commands.
//!
//! The negative controls take one piece of evidence out of every capture and name the first case
//! whose verdict changes.
use std::{
  cell::RefCell,
  fs,
  io::Write,
  path::{Path, PathBuf},
  process::{Command, Output, Stdio},
  rc::Rc,
  sync::OnceLock,
};

use quint_connect::{
  runner::{run_test, Config, TestConfig},
  Driver, Result as ConnectResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};
use serde_json::{json, Map, Value};
use tempfile::tempdir;
use xtask_domain::{
  audit::{
    CHECK_JOB_NAME, CHECK_LINTS_JOB_NAME, CHECK_TESTS_JOB_NAME, CHECK_TOOLS_JOB_NAME, MERGE_GROUP_PREFLIGHT_JOB_NAME,
    QUINT_SHARDS_STEP, SYN_CHECKER_STEP,
  },
  evidence::{binding_valid, RunBinding},
};

#[path = "../../tests/spec_kind/itf_cache_replay.rs"]
#[expect(dead_code, reason = "a whole case is read at once, so the readers of single fields stay unused")]
mod itf_cache_replay;
use itf_cache_replay::{normalize_itf_bigints, replay_cached_entry, ReplayMode};

const SPEC: &str = "specs/selection.qnt";
const HALVES_SPEC: &str = "specs/boundary/fast_gates_halves_boundary.qnt";
const HALVES_MAIN: &str = "fast_gates_halves_boundary";
/// The shards of a run whose plan has two.
const CHECK_TOOLS_SHARD_JOB_NAMES: [&str; 2] = ["Run CI / check-tools (1)", "Run CI / check-tools (2)"];
const TOOL_FILE: &str = "tools/xtask/xtask/src/bin/release.rs";
const PRODUCT_FILE: &str = "crates/fraktor-actor-kernel/src/lib.rs";
const PRODUCT_MANIFEST: &str = "crates/fraktor-actor-kernel/Cargo.toml";
const PRODUCT_SPEC: &str = "crates/fraktor-actor-kernel/specs/boundary/fixture_boundary.qnt";
const PRODUCT_BUILD_SCRIPT: &str = "crates/fraktor-actor-kernel/build.rs";
const DOCS_FILE: &str = "docs/guide.md";

/// `tools/xtask`, from which the shared replayer takes the repository root. This file is a test of
/// two packages, the one in that directory and `xtask` below it.
fn tools_xtask() -> &'static Path {
  let package = Path::new(env!("CARGO_MANIFEST_DIR"));
  package.ancestors().find(|dir| dir.join("xtask/Cargo.toml").is_file()).expect("the workspace of the package `xtask`")
}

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
    let content = if *path == "Cargo.toml" {
      "[workspace]\nmembers = [\"crates/fraktor-actor-kernel\"]\n"
    } else if *path == PRODUCT_MANIFEST {
      "[package]\nname = \"fraktor-actor-kernel\"\nversion = \"0.1.0\"\n"
    } else if path.ends_with("/Cargo.toml") {
      "[package]\nname = \"fixture\"\nversion = \"0.1.0\"\n"
    } else {
      path
    };
    fs::write(full, content).unwrap();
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
  DropItfCacheVerify,
  DropItfMbt,
  DropItfMbtShard,
  DropItfMbtGate,
  FailItfMbt,
  DropQuintPrChecks,
  DropQuintShard,
  DropMergeGroupPreflight,
  DropMergeGroupTestsShard,
  DropMergeGroupTestsGate,
  DropDocsHygiene,
  DropAislopJob,
  StaleAislopJob,
  DropAislopCheck,
  StaleAislopCheck,
  UnverifiedAislopCheck,
  MismatchRunAttempt,
}

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  step:     usize,
  field:    &'static str,
  expected: String,
  actual:   String,
}

/// The name of a constructor without arguments.
fn tag<'de, D: Deserializer<'de>>(from: D) -> Result<String, D::Error> {
  #[derive(Deserialize)]
  struct Constructor {
    tag: String,
  }
  Constructor::deserialize(from).map(|constructor| constructor.tag)
}

/// What `fast-gates-aislop` reports, compared with the audited run.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AislopReport {
  #[serde(deserialize_with = "tag")]
  source:     String,
  #[serde(deserialize_with = "tag")]
  conclusion: String,
  same_head:  bool,
  #[serde(deserialize_with = "tag")]
  of_run:     String,
  #[serde(deserialize_with = "tag")]
  of_attempt: String,
}

/// The two halves of the fast gates.
struct Halves {
  /// What reports `fast-gates`: `Job` or `CheckRun`.
  fast_gates: String,
  aislop:     Option<AislopReport>,
}

impl Default for Halves {
  /// Both halves are jobs of the audited run, as in every case of `selection.qnt`.
  fn default() -> Self {
    let [source, conclusion, of_run, of_attempt] = ["Job", "Success", "Same", "Same"].map(str::to_owned);
    Self {
      fast_gates: "Job".to_owned(),
      aislop:     Some(AislopReport { source, conclusion, same_head: true, of_run, of_attempt }),
    }
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CaseInput {
  route:                    String,
  stage:                    String,
  attempt:                  u32,
  check_tools_required:     bool,
  binding_ok:               bool,
  parents_ok:               bool,
  syn_checker_ok:           bool,
  quint_shards_step_ok:     bool,
  exec_host_linux_ok:       bool,
  exec_host_mac_ok:         bool,
  itf_mbt_shard1:           String,
  itf_mbt_shard2:           String,
  itf_mbt_shard3:           String,
  itf_mbt_shard4:           String,
  itf_cache_verify:         String,
  quint_pr_checks_required: bool,
  quint_pr_checks:          String,
  live_quint:               String,
  parts_ok:                 bool,
  shards_ok:                bool,
  merge_group_preflight_ok: bool,
  merge_group_tests_ok:     bool,
  docs_hygiene_ok:          bool,
  all_rows_passed:          bool,
  #[serde(skip)]
  halves:                   Halves,
}

impl CaseInput {
  /// A Draft product pull request whose other obligations all passed.
  fn draft_product(halves: Halves) -> Self {
    let skipped = || "skipped".to_owned();
    Self {
      route: "product".to_owned(),
      stage: "draft".to_owned(),
      attempt: 1,
      check_tools_required: false,
      binding_ok: true,
      parents_ok: true,
      syn_checker_ok: false,
      quint_shards_step_ok: false,
      exec_host_linux_ok: false,
      exec_host_mac_ok: false,
      itf_mbt_shard1: skipped(),
      itf_mbt_shard2: skipped(),
      itf_mbt_shard3: skipped(),
      itf_mbt_shard4: skipped(),
      itf_cache_verify: skipped(),
      quint_pr_checks_required: false,
      quint_pr_checks: skipped(),
      live_quint: "none".to_owned(),
      parts_ok: true,
      shards_ok: true,
      merge_group_preflight_ok: false,
      merge_group_tests_ok: false,
      docs_hygiene_ok: false,
      all_rows_passed: true,
      halves,
    }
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

fn push_tools_jobs(jobs: &mut Vec<Value>, head: &str, run: u64, attempt: u32) {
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

fn push_skipped_pr_jobs(jobs: &mut Vec<Value>, head: &str, run: u64, attempt: u32) {
  for name in [
    CHECK_JOB_NAME,
    CHECK_TESTS_JOB_NAME,
    CHECK_LINTS_JOB_NAME,
    CHECK_TOOLS_JOB_NAME,
    "Run CI / docs-check",
    "Run CI / windows",
    "Run CI / id-allocator",
    "Run CI / no-std-reentry",
    "Run CI / kernel-no-std",
    "Run CI / execution-host-link-check",
    "Run CI / itf-cache-verify",
    "Run CI / itf-mbt",
    "Run CI / quint-pr-checks",
    "Run CI / quint-parts",
  ] {
    jobs.push(job(name, head, run, attempt, "skipped", json!([])));
  }
}

/// The check of the cache, the four shards of `itf-mbt` that replay it, and the job behind them,
/// which starts when all four succeed. GitHub reports a matrix job that it skips once, without a
/// shard.
fn push_itf_jobs(jobs: &mut Vec<Value>, case: &CaseInput, head: &str, run: u64, attempt: u32, mutant: Mutant) {
  let cache = if mutant == Mutant::DropItfCacheVerify { "skipped" } else { &case.itf_cache_verify };
  jobs.push(job("Run CI / itf-cache-verify", head, run, attempt, cache, json!([])));
  let mut shards =
    [&case.itf_mbt_shard1, &case.itf_mbt_shard2, &case.itf_mbt_shard3, &case.itf_mbt_shard4].map(String::as_str);
  match mutant {
    | Mutant::DropItfMbt => shards = ["skipped"; 4],
    | Mutant::DropItfMbtShard => shards[3] = "skipped",
    | Mutant::FailItfMbt => shards[0] = "failure",
    | _ => (),
  }
  if shards == ["skipped"; 4] {
    for name in ["Run CI / itf-mbt", "Run CI / itf-mbt-gate"] {
      jobs.push(job(name, head, run, attempt, "skipped", json!([])));
    }
    return;
  }
  for (shard, conclusion) in (1..).zip(shards) {
    jobs.push(job(&format!("Run CI / itf-mbt ({shard})"), head, run, attempt, conclusion, json!([])));
  }
  let joined = shards == ["success"; 4] && mutant != Mutant::DropItfMbtGate;
  let gate = if joined { "success" } else { "skipped" };
  jobs.push(job("Run CI / itf-mbt-gate", head, run, attempt, gate, json!([])));
}

/// The live Quint matrix: `mbt` in two shards and `mutants` in one.
fn push_live_quint_jobs(jobs: &mut Vec<Value>, case: &CaseInput, head: &str, run: u64, attempt: u32, mutant: Mutant) {
  if case.live_quint != "ran" {
    return;
  }
  jobs.push(job("Run CI / quint (mbt 1/2)", head, run, attempt, "success", json!([])));
  if case.shards_ok && mutant != Mutant::DropQuintShard {
    jobs.push(job("Run CI / quint (mbt 2/2)", head, run, attempt, "success", json!([])));
  }
  jobs.push(job("Run CI / quint (mutants)", head, run, attempt, "success", json!([])));
}

/// The conclusion of `fast-gates` itself.
fn own_half(case: &CaseInput) -> &'static str {
  if case.all_rows_passed {
    "success"
  } else {
    "failure"
  }
}

/// The run or attempt that the report states, when the audited one is `audited`.
fn stated(relation: &str, audited: u64) -> Option<u64> {
  match relation {
    | "Same" => Some(audited),
    | "Other" => Some(audited + 1),
    | "Absent" => None,
    | other => panic!("unexpected relation {other}"),
  }
}

fn aislop_head<'a>(report: &AislopReport, head: &'a str) -> &'a str {
  if report.same_head {
    head
  } else {
    "dddddddddddddddddddddddddddddddddddddddd"
  }
}

fn push_fast_gates_jobs(jobs: &mut Vec<Value>, case: &CaseInput, head: &str, run: u64, attempt: u32, mutant: Mutant) {
  if case.halves.fast_gates == "Job" {
    jobs.push(job("Run CI / fast-gates", head, run, attempt, own_half(case), json!([])));
  }
  let Some(report) = case.halves.aislop.as_ref().filter(|report| report.source == "Job") else {
    return;
  };
  if mutant == Mutant::DropAislopJob {
    return;
  }
  let run = stated(&report.of_run, run).expect("a job states its run");
  let mut attempt = stated(&report.of_attempt, attempt.into()).expect("a job states its attempt");
  if mutant == Mutant::StaleAislopJob {
    attempt += 1;
  }
  let (head, attempt) = (aislop_head(report, head), u32::try_from(attempt).unwrap());
  let conclusion = report.conclusion.to_ascii_lowercase();
  jobs.push(job("Run CI / fast-gates-aislop", head, run, attempt, &conclusion, json!([])));
}

/// The halves of the fast gates that the case reports as check runs.
fn fast_gates_checks(case: &CaseInput, head: &str, run: u64, mutant: Mutant) -> Vec<Value> {
  let mut checks = Vec::new();
  if case.halves.fast_gates == "CheckRun" {
    checks.push(json!({
      "name": "Run CI / fast-gates",
      "conclusion": own_half(case),
      "head": head,
      "run": run,
      "attempt": case.attempt,
    }));
  }
  let report = case.halves.aislop.as_ref().filter(|report| report.source == "CheckRun");
  if let Some(report) = report.filter(|_| mutant != Mutant::DropAislopCheck) {
    let of_run = if mutant == Mutant::StaleAislopCheck { "Other" } else { &report.of_run };
    let of_attempt = if mutant == Mutant::UnverifiedAislopCheck { "Absent" } else { &report.of_attempt };
    let mut check = json!({
      "name": "Run CI / fast-gates-aislop",
      "conclusion": report.conclusion.to_ascii_lowercase(),
      "head": aislop_head(report, head),
    });
    if let Some(run) = stated(of_run, run) {
      check["run"] = run.into();
    }
    if let Some(attempt) = stated(of_attempt, case.attempt.into()) {
      check["attempt"] = attempt.into();
    }
    checks.push(check);
  }
  checks
}

fn build_group_jobs(case: &CaseInput, head: &str, run: u64, attempt: u32, mutant: Mutant) -> Vec<Value> {
  let base_attempt = if mutant == Mutant::MismatchRunAttempt { attempt + 1 } else { attempt };
  let fg_conclusion = own_half(case);
  let mut jobs = vec![
    job("Run CI / trusted-base", head, run, base_attempt, "success", json!([])),
    job("Run CI / candidate", head, run, attempt, "success", json!([])),
  ];

  if case.route == "docs" {
    jobs.push(job("Run CI / docs-check", head, run, attempt, fg_conclusion, json!([])));
    jobs.push(job("Run CI / fast-gates", head, run, attempt, "skipped", json!([])));
    jobs.push(job("Run CI / fast-gates-aislop", head, run, attempt, "skipped", json!([])));
    jobs.push(job(MERGE_GROUP_PREFLIGHT_JOB_NAME, head, run, attempt, "skipped", json!([])));
    jobs.push(job("Run CI / merge-group-tests", head, run, attempt, "skipped", json!([])));
    jobs.push(job("Run CI / merge-group-tests-gate", head, run, attempt, "skipped", json!([])));
    jobs.push(job(CHECK_JOB_NAME, head, run, attempt, "skipped", json!([])));
    return jobs;
  }

  push_fast_gates_jobs(&mut jobs, case, head, run, attempt, mutant);
  if case.route == "tools" || case.route == "both" {
    push_tools_jobs(&mut jobs, head, run, attempt);
  }
  if case.merge_group_preflight_ok && mutant != Mutant::DropMergeGroupPreflight {
    let mut syn_steps = Vec::new();
    if case.syn_checker_ok && mutant != Mutant::DropSynChecker {
      syn_steps.push(json!({ "name": SYN_CHECKER_STEP, "conclusion": "success" }));
    }
    jobs.push(job(MERGE_GROUP_PREFLIGHT_JOB_NAME, head, run, attempt, "success", Value::Array(syn_steps)));
  } else {
    jobs.push(job(MERGE_GROUP_PREFLIGHT_JOB_NAME, head, run, attempt, "skipped", json!([])));
  }
  let last_shard = case.merge_group_tests_ok && mutant != Mutant::DropMergeGroupTestsShard;
  let gate = last_shard && mutant != Mutant::DropMergeGroupTestsGate;
  for (name, ran) in [
    ("Run CI / merge-group-tests (1)", true),
    ("Run CI / merge-group-tests (2)", true),
    ("Run CI / merge-group-tests (3)", true),
    ("Run CI / merge-group-tests (4)", last_shard),
    ("Run CI / merge-group-tests-gate", gate),
  ] {
    jobs.push(job(name, head, run, attempt, if ran { "success" } else { "skipped" }, json!([])));
  }
  push_skipped_pr_jobs(&mut jobs, head, run, attempt);
  push_live_quint_jobs(&mut jobs, case, head, run, attempt, mutant);
  jobs
}

const RUN: u64 = 17;

fn build_jobs(case: &CaseInput, head: &str, mutant: Mutant) -> Vec<Value> {
  let (run, attempt) = (RUN, case.attempt);
  if case.stage == "group" {
    return build_group_jobs(case, head, run, attempt, mutant);
  }
  let base_attempt = if mutant == Mutant::MismatchRunAttempt { attempt + 1 } else { attempt };
  let fg_conclusion = own_half(case);
  let mut jobs = vec![
    job("Run CI / trusted-base", head, run, base_attempt, "success", json!([])),
    job("Run CI / candidate", head, run, attempt, "success", json!([])),
  ];

  if case.route == "docs" {
    jobs.push(job("Run CI / docs-check", head, run, attempt, fg_conclusion, json!([])));
    jobs.push(job("Run CI / fast-gates", head, run, attempt, "skipped", json!([])));
    jobs.push(job("Run CI / fast-gates-aislop", head, run, attempt, "skipped", json!([])));
    jobs.push(job(CHECK_JOB_NAME, head, run, attempt, "skipped", json!([])));
    jobs.push(job(CHECK_LINTS_JOB_NAME, head, run, attempt, "skipped", json!([])));
    return jobs;
  }

  push_fast_gates_jobs(&mut jobs, case, head, run, attempt, mutant);
  if case.stage == "draft" {
    jobs.push(job(CHECK_JOB_NAME, head, run, attempt, "skipped", json!([])));
    jobs.push(job(CHECK_LINTS_JOB_NAME, head, run, attempt, "skipped", json!([])));
    jobs.push(job(CHECK_TOOLS_JOB_NAME, head, run, attempt, "skipped", json!([])));
    jobs.push(job("Run CI / windows", head, run, attempt, "skipped", json!([])));
    jobs.push(job("Run CI / execution-host-link-check", head, run, attempt, "skipped", json!([])));
    push_itf_jobs(&mut jobs, case, head, run, attempt, Mutant::None);
    return jobs;
  }

  if case.route == "tools" || case.route == "both" {
    push_tools_jobs(&mut jobs, head, run, attempt);
    if case.route == "tools" {
      jobs.push(job(CHECK_JOB_NAME, head, run, attempt, "skipped", json!([])));
      jobs.push(job("Run CI / windows", head, run, attempt, "skipped", json!([])));
    }
  }

  if case.route == "product" || case.route == "both" {
    jobs.push(job(CHECK_JOB_NAME, head, run, attempt, "success", json!([])));
    let mut syn_steps = Vec::new();
    if case.syn_checker_ok && mutant != Mutant::DropSynChecker {
      syn_steps.push(json!({ "name": SYN_CHECKER_STEP, "conclusion": "success" }));
    }
    jobs.push(job(CHECK_LINTS_JOB_NAME, head, run, attempt, "success", Value::Array(syn_steps)));
    jobs.push(job(MERGE_GROUP_PREFLIGHT_JOB_NAME, head, run, attempt, "skipped", json!([])));
    jobs.push(job(CHECK_TESTS_JOB_NAME, head, run, attempt, "success", json!([])));
    if case.check_tools_required {
      let mut shards_steps = Vec::new();
      if case.quint_shards_step_ok && mutant != Mutant::DropQuintShardsStep {
        shards_steps.push(json!({ "name": QUINT_SHARDS_STEP, "conclusion": "success" }));
      }
      let skipped = json!([{ "name": QUINT_SHARDS_STEP, "conclusion": "skipped" }]);
      jobs.push(job(CHECK_TOOLS_SHARD_JOB_NAMES[0], head, run, attempt, "success", skipped));
      jobs.push(job(CHECK_TOOLS_SHARD_JOB_NAMES[1], head, run, attempt, "success", Value::Array(shards_steps)));
    } else {
      jobs.push(job(CHECK_TOOLS_JOB_NAME, head, run, attempt, "skipped", json!([])));
    }
    jobs.push(job("Run CI / docs-check", head, run, attempt, "skipped", json!([])));
    for name in [
      "Run CI / windows",
      "Run CI / id-allocator",
      "Run CI / no-std-reentry",
    ] {
      jobs.push(job(name, head, run, attempt, "success", json!([])));
    }
    let mut short_steps = vec![
      json!({ "name": "kernel unit tests with the blocking waits (#950)", "conclusion": "success" }),
      json!({ "name": "embedded link check (#1013)", "conclusion": "success" }),
      json!({ "name": "Count the clones per message with coverage", "conclusion": "success" }),
    ];
    if case.exec_host_linux_ok {
      short_steps.push(json!({ "name": "execution host link check (#946)", "conclusion": "success" }));
    }
    jobs.push(job("Run CI / kernel-no-std", head, run, attempt, "success", Value::Array(short_steps)));
    if case.exec_host_mac_ok && mutant != Mutant::DropMacOsPlatform {
      jobs.push(job("Run CI / execution-host-link-check", head, run, attempt, "success", json!([])));
    }
    push_itf_jobs(&mut jobs, case, head, run, attempt, mutant);
    let quint_pr_checks = if mutant == Mutant::DropQuintPrChecks { "skipped" } else { &case.quint_pr_checks };
    jobs.push(job("Run CI / quint-pr-checks", head, run, attempt, quint_pr_checks, json!([])));
    push_live_quint_jobs(&mut jobs, case, head, run, attempt, mutant);
  }

  jobs
}

fn map_cli_outcome(output: &Output) -> String {
  if output.status.success() {
    return "ok".to_owned();
  }
  let stderr = String::from_utf8_lossy(&output.stderr);
  let line = stderr.lines().next().unwrap_or("");
  if line == "missing-obligation: merge-group-preflight" {
    "missing-merge-group-preflight".to_owned()
  } else if matches!(line, "missing-obligation: merge-group-tests" | "missing-obligation: merge-group-tests-gate")
    || line.starts_with("missing-obligation: merge-group-tests:")
  {
    "missing-merge-group-tests".to_owned()
  } else if line == "missing-obligation: syn_checker" {
    "missing-syn-checker".to_owned()
  } else if line == "missing-obligation: itf-cache-verify" {
    "missing-itf-cache-verify".to_owned()
  } else if matches!(line, "missing-obligation: itf-mbt" | "missing-obligation: itf-mbt-gate")
    || line.starts_with("missing-obligation: itf-mbt:")
  {
    "missing-itf-mbt".to_owned()
  } else if line == "missing-obligation: quint-pr-checks" {
    "missing-quint-pr-checks".to_owned()
  } else if line == "missing-obligation: quint-shards" {
    "missing-quint-shards-step".to_owned()
  } else if line == "missing-obligation: docs-ci/hygiene" {
    "missing-docs-hygiene".to_owned()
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

  let base = commit_files(dir, &["README.md", "Cargo.toml", PRODUCT_MANIFEST], &[]);
  let mut changed_files: Vec<&str> = match case.route.as_str() {
    | "product" if case.check_tools_required => vec![PRODUCT_FILE, PRODUCT_BUILD_SCRIPT],
    | "product" => vec![PRODUCT_FILE],
    | "tools" => vec![TOOL_FILE],
    | "docs" => vec![DOCS_FILE],
    | "both" => vec![TOOL_FILE, PRODUCT_FILE],
    | other => panic!("unexpected route {other}"),
  };
  if case.quint_pr_checks_required {
    changed_files.push(PRODUCT_SPEC);
  }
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

  let (parts, shards) = if case.live_quint == "none" { (0, 0) } else { (if case.parts_ok { 2 } else { 3 }, 3) };
  let run_id = if case.binding_ok { RUN } else { 0 };
  let domain_binding = RunBinding {
    event,
    base: &base,
    head: &head,
    source: source.as_deref(),
    parts,
    shards,
    run: run_id,
    attempt: case.attempt,
    stage: &case.stage,
  };
  assert_eq!(binding_valid(domain_binding), case.binding_ok);
  let context = json!({
    "event": event,
    "base": base,
    "head": head,
    "source": source,
    "parts": parts,
    "shards": shards,
    "run": run_id,
    "attempt": case.attempt,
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
    let hygiene_conclusion =
      if case.docs_hygiene_ok && mutant != Mutant::DropDocsHygiene { "success" } else { "skipped" };
    json!([
      { "name": "Docs public hygiene", "conclusion": hygiene_conclusion, "head": head },
      { "name": "Website check", "conclusion": "skipped", "head": head },
    ])
  } else {
    Value::Array(fast_gates_checks(case, &head, RUN, mutant))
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

/// The verdict of the spec must be the verdict of `audit` and of `capture` followed by `verify`.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "SpecState")]
struct Verdicts {
  audit:  String,
  verify: String,
}

#[derive(Deserialize)]
struct SpecState {
  result: String,
}

thread_local! {
  /// The spec state that the replay compared last, which its error does not name.
  static LAST_SPEC_STATE: RefCell<Option<Verdicts>> = const { RefCell::new(None) };
}

impl Verdicts {
  /// `result` as the verdict of every command, noted as the spec state that is compared next.
  fn of_spec(result: String) -> Self {
    let verdicts = Self { audit: result.clone(), verify: result };
    LAST_SPEC_STATE.with_borrow_mut(|last| *last = Some(verdicts.clone()));
    verdicts
  }
}

impl From<SpecState> for Verdicts {
  fn from(state: SpecState) -> Self {
    Self::of_spec(state.result)
  }
}

type Log = Rc<RefCell<Vec<Verdicts>>>;

struct Replay {
  mutant: Mutant,
  log:    Log,
}

impl Replay {
  fn audited(&mut self, case: &CaseInput) -> Verdicts {
    let (audit, verify) = observe_case(case, self.mutant);
    let verdicts = Verdicts { audit, verify };
    self.log.borrow_mut().push(verdicts.clone());
    verdicts
  }

  fn apply_json_step(&mut self, tag: &str, obj: &Map<String, Value>) -> Result<Verdicts, String> {
    assert_eq!(tag, "Audited", "unknown selection event");
    let case = obj.get("case").ok_or("event missing `case`")?;
    let case = serde_json::from_value(normalize_itf_bigints(case)).map_err(|error| format!("read case: {error}"))?;
    Ok(self.audited(&case))
  }
}

impl State<Replay> for Verdicts {
  fn from_driver(driver: &Replay) -> ConnectResult<Self> {
    Ok(driver.log.borrow().last().expect("an audited case").clone())
  }
}

impl Driver for Replay {
  type State = Verdicts;

  fn config() -> quint_connect::Config {
    quint_connect::Config { nondet: &["event"], ..Default::default() }
  }

  fn step(&mut self, step: &Step) -> ConnectResult<()> {
    assert_eq!(step.action_taken, "Audited", "unknown selection event");
    let case = step.nondet_picks.get("case").expect("event missing `case`").clone();
    self.audited(&CaseInput::deserialize(case)?);
    Ok(())
  }
}

/// The verdict of `fast_gates_halves_boundary.qnt` on one capture.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "HalvesState")]
struct HalvesVerdicts(Verdicts);

#[derive(Deserialize)]
struct HalvesState {
  seen: SeenHalves,
}

#[derive(Deserialize)]
struct SeenHalves {
  #[serde(deserialize_with = "tag")]
  verdict: String,
}

impl From<HalvesState> for HalvesVerdicts {
  fn from(state: HalvesState) -> Self {
    let result = match state.seen.verdict.as_str() {
      | "NotAudited" => NOT_AUDITED,
      | "Passed" => "ok",
      | "Failed" => "failed-obligation",
      | other => panic!("unexpected verdict {other}"),
    };
    Self(Verdicts::of_spec(result.to_owned()))
  }
}

const NOT_AUDITED: &str = "not-audited";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OwnHalf {
  #[serde(deserialize_with = "tag")]
  fast_gates: String,
}

/// Audits a Draft product pull request with the halves that each step names.
struct HalvesReplay(Replay);

impl HalvesReplay {
  /// `own_half` and `report` read the arguments of the action.
  fn apply(
    &mut self,
    action: &str,
    own_half: impl FnOnce() -> Result<OwnHalf, String>,
    report: impl FnOnce() -> Result<AislopReport, String>,
  ) -> Result<HalvesVerdicts, String> {
    let aislop = match action {
      | "Init" => {
        let verdicts = Verdicts { audit: NOT_AUDITED.to_owned(), verify: NOT_AUDITED.to_owned() };
        self.0.log.borrow_mut().push(verdicts.clone());
        return Ok(HalvesVerdicts(verdicts));
      },
      | "AuditAlone" => None,
      | "AuditPair" => Some(report()?),
      | other => return Err(format!("unknown action {other}")),
    };
    let halves = Halves { fast_gates: own_half()?.fast_gates, aislop };
    Ok(HalvesVerdicts(self.0.audited(&CaseInput::draft_product(halves))))
  }

  fn apply_json_step(&mut self, action: &str, arguments: &Map<String, Value>) -> Result<HalvesVerdicts, String> {
    fn read<T: DeserializeOwned>(arguments: &Map<String, Value>) -> Result<T, String> {
      T::deserialize(Value::Object(arguments.clone())).map_err(|error| format!("read arguments: {error}"))
    }
    self.apply(action, || read(arguments), || read(arguments))
  }
}

impl State<HalvesReplay> for HalvesVerdicts {
  fn from_driver(driver: &HalvesReplay) -> ConnectResult<Self> {
    Ok(Self(driver.0.log.borrow().last().expect("an audited capture").clone()))
  }
}

impl Driver for HalvesReplay {
  type State = HalvesVerdicts;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> ConnectResult<()> {
    let pick = |name: &str| step.nondet_picks.get(name).cloned().ok_or_else(|| format!("no argument `{name}`"));
    let tag_of = |name: &str| tag(pick(name)?).map_err(|error| format!("{name}: {error}"));
    self
      .apply(
        &step.action_taken,
        || Ok(OwnHalf { fast_gates: tag_of("fastGates")? }),
        || {
          Ok(AislopReport {
            source:     tag_of("source")?,
            conclusion: tag_of("conclusion")?,
            same_head:  bool::deserialize(pick("sameHead")?).map_err(|error| format!("sameHead: {error}"))?,
            of_run:     tag_of("ofRun")?,
            of_attempt: tag_of("ofAttempt")?,
          })
        },
      )
      .unwrap_or_else(|error| panic!("{}: {error}", step.action_taken));
    Ok(())
  }
}

fn replay_halves(mode: ReplayMode, mutant: Mutant) -> (Result<(), String>, Vec<Verdicts>) {
  let log = Log::default();
  let mut driver = HalvesReplay(Replay { mutant, log: Rc::clone(&log) });
  let result = match mode {
    | ReplayMode::Cache => {
      let entry = format!("{HALVES_MAIN}/everyCaptureTest");
      replay_cached_entry(tools_xtask(), &entry, |action, arguments| driver.apply_json_step(action, arguments))
    },
    | ReplayMode::Live => run_test(driver, Config {
      test_name:  format!("{HALVES_MAIN} everyCaptureTest"),
      gen_config: TestConfig {
        spec:        HALVES_SPEC.into(),
        main:        Some(HALVES_MAIN.into()),
        test:        "everyCaptureTest".into(),
        max_samples: Some(1),
        seed:        "0x2879".into(),
      },
    })
    .map_err(|error| format!("{error:#}")),
  };
  let entries = log.borrow().clone();
  (result, entries)
}

fn replay(mutant: Mutant) -> (Result<(), String>, Vec<Verdicts>) {
  let log = Log::default();
  let mut driver = Replay { mutant, log: Rc::clone(&log) };
  let result = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      replay_cached_entry(tools_xtask(), "selection/verdictsTest", |tag, obj| driver.apply_json_step(tag, obj))
    },
    | ReplayMode::Live => run_test(driver, Config {
      test_name:  "selection verdictsTest".into(),
      gen_config: TestConfig {
        spec:        SPEC.into(),
        main:        Some("selection".into()),
        test:        "verdictsTest".into(),
        max_samples: Some(1),
        seed:        "0x2879".into(),
      },
    })
    .map_err(|error| format!("{error:#}")),
  };
  let entries = log.borrow().clone();
  (result, entries)
}

/// The first case of `selection.qnt` whose verdict changes when `mutant` takes its evidence out of
/// every capture.
fn divergence(mutant: Mutant) -> Divergence {
  first_divergence(|| replay(mutant))
}

fn first_divergence(replay: impl FnOnce() -> (Result<(), String>, Vec<Verdicts>)) -> Divergence {
  LAST_SPEC_STATE.with_borrow_mut(|last| *last = None);
  let (result, log) = replay();
  let error = result.expect_err("a capture without its evidence must not keep every verdict");
  assert!(error.to_ascii_lowercase().contains("state invariant failed"), "{error}");
  let spec = LAST_SPEC_STATE.with_borrow(Clone::clone).expect("a compared spec state");
  let actual = log.last().expect("an audited case");
  let (field, expected, actual) = if spec.audit != actual.audit {
    ("audit", spec.audit, actual.audit.clone())
  } else {
    ("verify", spec.verify, actual.verify.clone())
  };
  Divergence { step: log.len() - 1, field, expected, actual }
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn replays_selection_trace() {
  let (result, log) = replay(Mutant::None);
  result.expect("every verdict of the spec must be the verdict of the CLI");
  assert_eq!(log.len(), 40);
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

fn assert_halves_replay(mode: ReplayMode) {
  let (result, log) = replay_halves(mode, Mutant::None);
  result.expect("every verdict of the spec must be the verdict of the CLI");
  let passed = log.iter().filter(|verdicts| verdicts.audit == "ok").count();
  assert_eq!((log.len(), passed), (19, 4));
}

fn assert_halves_divergence(mode: ReplayMode, mutant: Mutant, step: usize) {
  assert_eq!(first_divergence(|| replay_halves(mode, mutant)), Divergence {
    step,
    field: "audit",
    expected: "ok".to_owned(),
    actual: "failed-obligation".to_owned(),
  });
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn replays_fast_gates_halves() {
  assert_halves_replay(mode());
}

/// `fast-gates-aislop` is a job for the first time in step 1 and a check run in step 8.
#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn missing_fast_gates_aislop_diverges() {
  assert_halves_divergence(mode(), Mutant::DropAislopJob, 1);
  assert_halves_divergence(mode(), Mutant::DropAislopCheck, 8);
}

/// A job of another attempt, a check run of another run, and a check run without its attempt.
#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn unverified_fast_gates_aislop_diverges() {
  assert_halves_divergence(mode(), Mutant::StaleAislopJob, 1);
  assert_halves_divergence(mode(), Mutant::StaleAislopCheck, 8);
  assert_halves_divergence(mode(), Mutant::UnverifiedAislopCheck, 8);
}

/// The short cached walk needs no Quint, so a plain `cargo test` replays it and one control too.
#[test]
fn fast_gates_halves_cached_walk() {
  assert_halves_replay(ReplayMode::Cache);
  assert_halves_divergence(ReplayMode::Cache, Mutant::UnverifiedAislopCheck, 8);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn missing_syn_checker_diverges() {
  assert_eq!(divergence(Mutant::DropSynChecker), Divergence {
    step:     0,
    field:    "audit",
    expected: "ok".to_owned(),
    actual:   "missing-syn-checker".to_owned(),
  });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn missing_quint_shards_step_diverges() {
  assert_eq!(divergence(Mutant::DropQuintShardsStep), Divergence {
    step:     0,
    field:    "audit",
    expected: "ok".to_owned(),
    actual:   "missing-quint-shards-step".to_owned(),
  });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn missing_macos_platform_diverges() {
  assert_eq!(divergence(Mutant::DropMacOsPlatform), Divergence {
    step:     0,
    field:    "audit",
    expected: "ok".to_owned(),
    actual:   "missing-execution-host-platform".to_owned(),
  });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn missing_itf_cache_verify_diverges() {
  assert_eq!(divergence(Mutant::DropItfCacheVerify), Divergence {
    step:     0,
    field:    "audit",
    expected: "ok".to_owned(),
    actual:   "missing-itf-cache-verify".to_owned(),
  });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn missing_itf_mbt_diverges() {
  assert_eq!(divergence(Mutant::DropItfMbt), Divergence {
    step:     0,
    field:    "audit",
    expected: "ok".to_owned(),
    actual:   "missing-itf-mbt".to_owned(),
  });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn missing_itf_mbt_shard_diverges() {
  for mutant in [Mutant::DropItfMbtShard, Mutant::DropItfMbtGate] {
    assert_eq!(divergence(mutant), Divergence {
      step:     0,
      field:    "audit",
      expected: "ok".to_owned(),
      actual:   "missing-itf-mbt".to_owned(),
    });
  }
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn failed_itf_mbt_diverges() {
  assert_eq!(divergence(Mutant::FailItfMbt), Divergence {
    step:     0,
    field:    "audit",
    expected: "ok".to_owned(),
    actual:   "failed-obligation".to_owned(),
  });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn missing_quint_pr_checks_diverges() {
  assert_eq!(divergence(Mutant::DropQuintPrChecks), Divergence {
    step:     24,
    field:    "audit",
    expected: "ok".to_owned(),
    actual:   "missing-quint-pr-checks".to_owned(),
  });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn missing_quint_shard_diverges() {
  assert_eq!(divergence(Mutant::DropQuintShard), Divergence {
    step:     27,
    field:    "audit",
    expected: "ok".to_owned(),
    actual:   "invalid-shard-count".to_owned(),
  });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn missing_merge_group_preflight_diverges() {
  assert_eq!(divergence(Mutant::DropMergeGroupPreflight), Divergence {
    step:     1,
    field:    "audit",
    expected: "ok".to_owned(),
    actual:   "missing-merge-group-preflight".to_owned(),
  });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn missing_merge_group_tests_diverges() {
  for mutant in [Mutant::DropMergeGroupTestsShard, Mutant::DropMergeGroupTestsGate] {
    assert_eq!(divergence(mutant), Divergence {
      step:     1,
      field:    "audit",
      expected: "ok".to_owned(),
      actual:   "missing-merge-group-tests".to_owned(),
    });
  }
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn missing_docs_hygiene_diverges() {
  assert_eq!(divergence(Mutant::DropDocsHygiene), Divergence {
    step:     3,
    field:    "audit",
    expected: "ok".to_owned(),
    actual:   "missing-docs-hygiene".to_owned(),
  });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn mismatched_run_attempt_diverges() {
  assert_eq!(divergence(Mutant::MismatchRunAttempt), Divergence {
    step:     0,
    field:    "audit",
    expected: "ok".to_owned(),
    actual:   "unbound-row".to_owned(),
  });
}

#[test]
fn plan_failures_report_distinct_error_codes() {
  let tmp = tempdir().unwrap();
  let dir = tmp.path();
  git(dir, &["init", "--template=", "-q"]);

  let base = commit_files(dir, &["README.md"], &[]);
  let tip = commit_files(dir, &[PRODUCT_FILE], &[&base]);
  let head = commit_files(dir, &[PRODUCT_FILE], &[&base, &tip]);
  let context = json!({
    "event": "pull_request",
    "base": base,
    "head": head,
    "source": tip,
    "parts": 2,
    "shards": 3,
    "run": 17,
    "attempt": 1,
    "stage": "ready",
  });
  let bad_old = json!({ "revision": tip, "complete": true, "nodes": [] });
  let new = json!({ "revision": head, "complete": true, "nodes": [node(PRODUCT_FILE)] });

  // Inventory revision mismatch reports invalid-inventory-revision, not invalid-git-parents.
  let audit_rev = json!({ "context": context, "old": bad_old, "new": new, "jobs": [], "checks": [] });
  let audit_out = run_cmd(dir, "audit", "pull_request", &base, &head, &audit_rev);
  assert!(!audit_out.status.success());
  assert_eq!(String::from_utf8_lossy(&audit_out.stderr).trim(), "invalid-inventory-revision");

  let verify_rev = json!({ "context": context, "old": bad_old, "new": new, "rows": [] });
  let verify_out = run_cmd(dir, "verify", "pull_request", &base, &head, &verify_rev);
  assert!(!verify_out.status.success());
  assert_eq!(String::from_utf8_lossy(&verify_out.stderr).trim(), "invalid-inventory-revision");

  // Empty diff with valid parents reports invalid-selection, not invalid-git-parents.
  let base_tree = git(dir, &["rev-parse", &format!("{base}^{{tree}}")]);
  let empty_tip = git(dir, &["commit-tree", &base_tree, "-m", "noop-tip", "-p", &base]);
  let empty_head = git(dir, &["commit-tree", &base_tree, "-m", "noop-merge", "-p", &base, "-p", &empty_tip]);
  let empty_ctx = json!({
    "event": "pull_request",
    "base": base,
    "head": empty_head,
    "source": empty_tip,
    "parts": 2,
    "shards": 3,
    "run": 17,
    "attempt": 1,
    "stage": "ready",
  });
  let empty_old = json!({ "revision": base, "complete": true, "nodes": [] });
  let empty_new = json!({ "revision": empty_head, "complete": true, "nodes": [] });

  let audit_empty = json!({ "context": empty_ctx, "old": empty_old, "new": empty_new, "jobs": [], "checks": [] });
  let audit_empty_out = run_cmd(dir, "audit", "pull_request", &base, &empty_head, &audit_empty);
  assert!(!audit_empty_out.status.success());
  assert_eq!(String::from_utf8_lossy(&audit_empty_out.stderr).trim(), "invalid-selection");

  let verify_empty = json!({ "context": empty_ctx, "old": empty_old, "new": empty_new, "rows": [] });
  let verify_empty_out = run_cmd(dir, "verify", "pull_request", &base, &empty_head, &verify_empty);
  assert!(!verify_empty_out.status.success());
  assert_eq!(String::from_utf8_lossy(&verify_empty_out.stderr).trim(), "invalid-selection");
}

#[test]
fn stale_and_unverified_checks_cannot_forge_primary_obligations() {
  let tmp = tempdir().unwrap();
  let dir = tmp.path();
  git(dir, &["init", "--template=", "-q"]);

  let base = commit_files(dir, &["README.md"], &[]);
  let tip = commit_files(dir, &[DOCS_FILE], &[&base]);
  let head = commit_files(dir, &[DOCS_FILE], &[&base, &tip]);
  let context = json!({
    "event": "pull_request",
    "base": base,
    "head": head,
    "source": tip,
    "parts": 0,
    "shards": 0,
    "run": 17,
    "attempt": 2,
    "stage": "ready",
  });
  let old = json!({ "revision": base, "complete": true, "nodes": [] });
  let new = json!({ "revision": head, "complete": true, "nodes": [node(DOCS_FILE)] });

  // Head-only checks (without run/attempt provenance) cannot pass a docs audit with no jobs.
  let unverified_checks = json!([
    { "name": "Run CI / trusted-base", "conclusion": "success", "head": head },
    { "name": "Run CI / candidate", "conclusion": "success", "head": head },
    { "name": "Run CI / docs-check", "conclusion": "success", "head": head },
    { "name": "Docs public hygiene", "conclusion": "success", "head": head },
  ]);
  let audit_unverified = json!({ "context": context, "old": old, "new": new, "jobs": [], "checks": unverified_checks });
  let out = run_cmd(dir, "audit", "pull_request", &base, &head, &audit_unverified);
  assert!(!out.status.success());
  assert_eq!(String::from_utf8_lossy(&out.stderr).trim(), "unbound-row: trusted-base");

  // capture -> verify preserves unverified run=0/attempt=0 and rejects instead of fabricating
  // provenance.
  let capture_unverified = json!({ "context": context, "jobs": [], "checks": unverified_checks });
  let cap_out = run_cmd(dir, "capture", "pull_request", &base, &head, &capture_unverified);
  assert!(cap_out.status.success(), "{}", String::from_utf8_lossy(&cap_out.stderr));
  let captured: Value = serde_json::from_slice(&cap_out.stdout).unwrap();
  assert_eq!(captured["rows"][0]["obligation"], "trusted-base");
  assert_eq!(captured["rows"][0]["context"]["run"], 0);
  assert_eq!(captured["rows"][0]["context"]["attempt"], 0);
  let verify_unverified = json!({
    "context": captured["context"],
    "old": old,
    "new": new,
    "rows": captured["rows"],
  });
  let ver_out = run_cmd(dir, "verify", "pull_request", &base, &head, &verify_unverified);
  assert!(!ver_out.status.success());
  assert_eq!(String::from_utf8_lossy(&ver_out.stderr).trim(), "unbound-row: trusted-base");

  // Stale checks from an earlier run (run=16) or earlier attempt (attempt=1) on the same head are
  // rejected.
  for stale_checks in [
    json!([
      { "name": "Run CI / trusted-base", "conclusion": "success", "head": head, "run": 16, "attempt": 2 },
      { "name": "Run CI / candidate", "conclusion": "success", "head": head, "run": 17, "attempt": 2 },
      { "name": "Run CI / docs-check", "conclusion": "success", "head": head, "run": 17, "attempt": 2 },
      { "name": "Docs public hygiene", "conclusion": "success", "head": head },
    ]),
    json!([
      { "name": "Run CI / trusted-base", "conclusion": "success", "head": head, "run": 17, "attempt": 1 },
      { "name": "Run CI / candidate", "conclusion": "success", "head": head, "run": 17, "attempt": 2 },
      { "name": "Run CI / docs-check", "conclusion": "success", "head": head, "run": 17, "attempt": 2 },
      { "name": "Docs public hygiene", "conclusion": "success", "head": head },
    ]),
  ] {
    let audit_stale = json!({ "context": context, "old": old, "new": new, "jobs": [], "checks": stale_checks });
    let stale_out = run_cmd(dir, "audit", "pull_request", &base, &head, &audit_stale);
    assert!(!stale_out.status.success());
    assert_eq!(String::from_utf8_lossy(&stale_out.stderr).trim(), "unbound-row: trusted-base");
  }

  // Primary checks with verified matching (run, attempt) provenance plus head-only Docs public
  // hygiene succeed.
  let verified_checks = json!([
    { "name": "Run CI / trusted-base", "conclusion": "success", "head": head, "run": 17, "attempt": 2 },
    { "name": "Run CI / candidate", "conclusion": "success", "head": head, "run": 17, "attempt": 2 },
    { "name": "Run CI / docs-check", "conclusion": "success", "head": head, "run": 17, "attempt": 2 },
    { "name": "Docs public hygiene", "conclusion": "success", "head": head },
  ]);
  let audit_ok = json!({ "context": context, "old": old, "new": new, "jobs": [], "checks": verified_checks });
  let ok_out = run_cmd(dir, "audit", "pull_request", &base, &head, &audit_ok);
  assert!(ok_out.status.success(), "{}", String::from_utf8_lossy(&ok_out.stderr));
}

#[test]
fn trees_selector_matches_flat_and_two_level_layouts_and_fails_closed() {
  let make_repo = |crates: &[(&str, &str)], changed: &str, root_override: Option<&str>| {
    let tmp = tempdir().unwrap();
    let dir = tmp.path();
    git(dir, &["init", "--template=", "-q"]);
    let mut members = Vec::new();
    for (rel_dir, pkg) in crates {
      let m = dir.join(rel_dir).join("Cargo.toml");
      fs::create_dir_all(m.parent().unwrap()).unwrap();
      fs::write(&m, format!("[package]\nname = \"{pkg}\"\nversion = \"0.1.0\"\n")).unwrap();
      members.push(format!("\"{rel_dir}\""));
    }
    let root_toml = root_override
      .map(str::to_owned)
      .unwrap_or_else(|| format!("[workspace]\nmembers = [{}]\n", members.join(", ")));
    fs::write(dir.join("Cargo.toml"), root_toml).unwrap();
    fs::write(dir.join("README.md"), "base\n").unwrap();
    git(dir, &["add", "-A"]);
    let base_tree = git(dir, &["write-tree"]);
    let base = git(dir, &["commit-tree", &base_tree, "-m", "base"]);

    let target = dir.join(changed);
    fs::create_dir_all(target.parent().unwrap()).unwrap();
    fs::write(&target, if changed.ends_with("Cargo.toml") { "[package]\nname = \"fraktor-stream\"\nversion = \"0.1.0\"\n# changed\n" } else { "// changed\n" }).unwrap();
    git(dir, &["add", "-A"]);
    let head_tree = git(dir, &["write-tree"]);
    let tip = git(dir, &["commit-tree", &head_tree, "-m", "tip", "-p", &base]);
    let head = git(dir, &["commit-tree", &head_tree, "-m", "merge", "-p", &base, "-p", &tip]);

    let stdin = json!({
      "context": {
        "event": "pull_request",
        "base": base,
        "head": head,
        "source": tip,
        "parts": 2,
        "shards": 3,
        "run": 17,
        "attempt": 1,
        "stage": "ready",
      },
      "old": { "revision": base, "complete": true, "nodes": [] },
      "new": { "revision": head, "complete": true, "nodes": [node(changed)] },
    });
    let out = run_cmd(dir, "trees", "pull_request", &base, &head, &stdin);
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let summary = String::from_utf8(out.stdout).unwrap();
    let route_and_jobs = summary.split_whitespace().skip(6).collect::<Vec<_>>().join(" ");
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    (route_and_jobs, stderr)
  };

  let flat_crates = [
    ("crates/fraktor-actor", "fraktor-actor"),
    ("crates/fraktor-actor-adaptor-std", "fraktor-actor-adaptor-std"),
    ("crates/fraktor-stream", "fraktor-stream"),
  ];
  let grouped_crates = [
    ("crates/actor/bundle", "fraktor-actor"),
    ("crates/actor/adaptor-std", "fraktor-actor-adaptor-std"),
    ("crates/stream/bundle", "fraktor-stream"),
  ];
  for (f, g) in [
    ("crates/fraktor-actor/src/lib.rs", "crates/actor/bundle/src/lib.rs"),
    ("crates/fraktor-actor/tests/a.json", "crates/actor/bundle/tests/a.json"),
    ("crates/fraktor-actor-adaptor-std/src/lib.rs", "crates/actor/adaptor-std/src/lib.rs"),
    ("crates/fraktor-stream/Cargo.toml", "crates/stream/bundle/Cargo.toml"),
  ] {
    let (res_f, _) = make_repo(&flat_crates, f, None);
    let (res_g, _) = make_repo(&grouped_crates, g, None);
    assert_eq!(res_f, res_g, "flat {f} vs grouped {g}");
  }

  // Unregistered directory, renamed package, broken manifest, duplicate name, and 0 crates run everything.
  let (unreg, _) = make_repo(&[("crates/fraktor-actor", "fraktor-actor")], "crates/fraktor-actor-kernel/src/lib.rs", None);
  assert!(unreg.starts_with("both ") && unreg.contains("heavy/execution-host-link-check"), "{unreg}");

  let (renamed, _) = make_repo(&[("crates/actor/bundle", "fraktor-renamed")], "crates/actor/bundle/src/lib.rs", None);
  assert!(renamed.starts_with("both ") && renamed.contains("heavy/execution-host-link-check"), "{renamed}");

  let (broken, err) = make_repo(&[("crates/a", "fraktor-actor")], "crates/a/src/lib.rs", Some("[workspace\nbroken"));
  assert!(broken.starts_with("both ") && err.contains("warning:"), "{broken} | {err}");

  let (dup, err) = make_repo(&[("crates/a", "fraktor-actor"), ("crates/b", "fraktor-actor")], "crates/a/src/lib.rs", None);
  assert!(dup.starts_with("both ") && err.contains("warning:"), "{dup} | {err}");

  let (empty, err) = make_repo(&[], "crates/a/src/lib.rs", Some("[workspace]\nmembers = [\"examples\"]\n"));
  assert!(empty.starts_with("both ") && err.contains("warning:"), "{empty} | {err}");
}
