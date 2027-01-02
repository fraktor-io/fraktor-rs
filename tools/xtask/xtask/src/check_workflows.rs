// SPDX-License-Identifier: Apache-2.0
use std::{
  collections::BTreeSet,
  env,
  error::Error,
  fs::{self, OpenOptions},
  io::Write,
  iter::once,
  path::{Path, PathBuf},
  process::Command,
};

use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use workflows_domain::{
  accepts_workflow, action_allowed, base_syn_fault,
  contract::{
    pinned_files, CARGO_MUTANTS_FILE, CARGO_MUTANTS_WORKFLOW, CI_SUCCESS_TAG_JOB, DRAFT_IDLE, DRAFT_READINESS,
    DRAFT_ROUTES, IGNORED_TEST_SHARDS, ITF_MBT_IF, LEAN_PROOF_GROUP, LEAN_RUN_GROUP, QUINT_IF, QUINT_PARTS_IF,
    QUINT_PR_CHECKS_IF, QUINT_VERIFY_HOURLY_STEPS, QUINT_VERIFY_SCHEDULE, READY_IF, READY_JOBS,
    SELECTOR_TIMEOUT_MINUTES,
  },
  check_needs::{unmet_need, CheckNeed, CheckNeeds},
  lean_queue_fault, main_cadence_fault, main_push_fault, runs_both_modes, short_checks_complete, should_run_workflows,
  BaseSynFault, GateCall, Interpreter, Layers, Layout, LeanQueueFault, MainCadence, MainCadenceFault,
  MainPushConcurrency, MainPushFault, Policy, ShortCheckOutcomes, ShortCheckSelection, ShortChecksVerdict, StepOutcome,
  CHECK, CI_ONLY, DOCS_CHECK, EVENTS, HEAVY_SCHEDULE, IGNORED_TESTS, ISSUE_READERS, LEAN_PROOFS,
  LEAN_PROOFS_TIMEOUT_MINUTES, LEAN_SCHEDULE, LINTS, LINTS_BUILD, LOCAL, MAIN_PUSH_CANCEL, MAIN_PUSH_GROUPS, PLATFORM_SCHEDULE,
  SELECT, SELECTED, SINGLE, SMOKE_JOBS, SMOKE_RUNNER, SONAR, TESTS,
};

type Check = Result<(), Box<dyn Error>>;

const PR_READINESS_CONTRACT: &str = "pr-readiness.yml: the reviewed merge group trigger and job contract changed";

mod app_token;
mod cadence;
mod cargo_jobs;
mod cargo_make;
mod check_tests_setup;
mod check_tools;
mod ci_success;
mod claude_review;
mod draft_ready;
mod fast_gates_job;
mod first_party_sync;
mod heavy_dispatch;
mod itf_cache_fetch;
mod itf_cache_publish;
mod lint_jobs;
mod matrix_plan;
mod parity;
mod publisher_queue;
mod python_debt;
mod quint_job;
mod quint_net;
mod registry_cache;
mod sccache;
mod structural;
mod syn_scan;
mod windows_std_io;

pub(crate) use matrix_plan::matrix as planned_matrix;

use crate::tool_replays;

// Match select_fast_gates_git.py, including a staged edit reverted only in the working tree.
fn workflow_inputs_changed() -> Option<bool> {
  let inputs = ["tools/xtask", "Makefile.toml"];
  let base = ["refs/remotes/origin/main", "refs/heads/main"].iter().find_map(|reference| {
    let result = Command::new("git").args(["merge-base", "HEAD", reference]).output().ok()?;
    if !result.status.success() {
      return None;
    }
    String::from_utf8(result.stdout).ok()
  })?;
  for options in [&["--cached"][..], &[]] {
    let result = Command::new("git")
      .args(["diff", "--quiet", "--no-renames"])
      .args(options)
      .args([base.trim(), "--"])
      .args(inputs)
      .output()
      .ok()?;
    match result.status.code() {
      | Some(0) => (),
      | Some(1) => return Some(true),
      | _ => return None,
    }
  }
  let result =
    Command::new("git").args(["ls-files", "-z", "--others", "--exclude-standard", "--"]).args(inputs).output().ok()?;
  result.status.success().then_some(!result.stdout.is_empty())
}

fn validate_if_needed(gates: &str) -> Check {
  let selected = |name| gates.split_whitespace().any(|gate| gate == name);
  let python = selected("python");
  let docs = selected("docs");
  let changed = if python || docs { Some(false) } else { workflow_inputs_changed() };
  if should_run_workflows(python, docs, changed.unwrap_or(false), changed.is_some()) {
    validate(None)?;
  }
  // The `python` gate is the one selected by MBT registrations and their replay sources.
  if python {
    crate::mbt_negative::enforce(Path::new("."))?;
    crate::mbt_manifest::enforce(Path::new("."))?;
  }
  Ok(())
}

pub(super) fn run(command: &[String]) -> Check {
  let args = &command[1..];
  cargo_make::invocation(args)?;
  match args {
    | [mode] if matches!(mode.as_str(), "--download" | "--doctests") => crate::check::execute(command),
    | [] => validate(None),
    | [mode, option, gates] if mode == "--if-needed" && option == "--gates" => validate_if_needed(gates),
    | [mode] if mode == "--needs" => validate(Some(serde_json::from_str(&env::var("CHECK_NEEDS")?)?)),
    | [mode, lane] if mode == "--receipt" => receipt(lane),
    | [mode] if mode == "--verify-short-checks" => verify_short_checks(),
    | [mode] if mode == "--publish" => {
      let full = env::var("VERIFY_OUTCOME")? == "success" && env::var("FULL_CHECK")? == "true";
      writeln!(OpenOptions::new().append(true).open(env::var("GITHUB_OUTPUT")?)?, "full-check={full}")?;
      if !full {
        return Err("check evidence incomplete".into());
      }
      Ok(())
    },
    | _ => Err(
      "expected check-workflows [--if-needed --gates GATES | --needs | --receipt tests|lints|lints-build|tools-<shard> | \
       --verify-short-checks | --publish]"
        .into(),
    ),
  }
}

fn parse_step_outcome(steps: &Value, id: &str) -> StepOutcome {
  parse_outcome(&steps[id]["outcome"])
}

/// The outcome of a step, or the result of a job.
fn parse_outcome(outcome: &Value) -> StepOutcome {
  match outcome.as_str() {
    | Some("success") => StepOutcome::Success,
    | Some("failure") => StepOutcome::Failure,
    | Some("cancelled") => StepOutcome::Cancelled,
    | Some("skipped") => StepOutcome::Skipped,
    | _ => StepOutcome::Missing,
  }
}

fn selected_from_env(name: &str) -> bool {
  env::var(name).ok().as_deref() != Some("false")
}

fn verify_short_checks() -> Check {
  let steps: Value = serde_json::from_str(&env::var("CHECK_STEPS")?)?;
  let sel = ShortCheckSelection {
    kernel_no_std:       selected_from_env("SEL_KERNEL_NO_STD"),
    execution_host_link: selected_from_env("SEL_EXECUTION_HOST_LINK"),
    embedded_link:       selected_from_env("SEL_EMBEDDED_LINK"),
    condition_one:       selected_from_env("SEL_CONDITION_ONE"),
  };
  let out = ShortCheckOutcomes {
    kernel_no_std_tests:   parse_step_outcome(&steps, "kernel_no_std_tests"),
    kernel_test_host:      parse_step_outcome(&steps, "kernel_test_host"),
    kernel_blocking_tests: parse_step_outcome(&steps, "kernel_blocking_tests"),
    kernel_mbt_replays:    parse_step_outcome(&steps, "kernel_mbt_replays"),
    execution_host_link:   parse_step_outcome(&steps, "execution_host_link"),
    embedded_link:         parse_step_outcome(&steps, "embedded_link"),
    coverage_build:        parse_step_outcome(&steps, "coverage_build"),
    condition_one:         parse_step_outcome(&steps, "condition_one"),
  };
  match short_checks_complete(sel, out) {
    | ShortChecksVerdict::Pass => Ok(()),
    | ShortChecksVerdict::KernelNoStdIncomplete => {
      Err("short-checks incomplete: kernel-no-std selected but not all steps succeeded".into())
    },
    | ShortChecksVerdict::ExecutionHostLinkIncomplete => {
      Err("short-checks incomplete: execution-host-link-check selected but step did not succeed".into())
    },
    | ShortChecksVerdict::EmbeddedLinkIncomplete => {
      Err("short-checks incomplete: embedded-link-check selected but step did not succeed".into())
    },
    | ShortChecksVerdict::CoverageBuildIncomplete => {
      Err("short-checks incomplete: coverage build required by condition-one-coverage did not succeed".into())
    },
    | ShortChecksVerdict::ConditionOneIncomplete => {
      Err("short-checks incomplete: condition-one-coverage selected but step did not succeed".into())
    },
    | ShortChecksVerdict::UnexpectedStepFailure => {
      Err("short-checks incomplete: an unselected short-check step failed or was cancelled".into())
    },
  }
}

/// The steps of `check` that join the test shards, or those of one of the two lint jobs.
fn lane_steps(lane: &str) -> Option<Vec<String>> {
  let steps = match lane {
    | "tests" => TESTS,
    | "lints" => LINTS,
    | "lints-build" => LINTS_BUILD,
    | _ => return None,
  };
  Some(steps.iter().map(|step| (*step).to_owned()).collect())
}

fn tool_parts() -> Result<Vec<String>, String> {
  tool_replays::parts(Path::new("."))
}

fn lane_record(lane: &str, steps: &[String]) -> Result<Value, Box<dyn Error>> {
  let notifications = if lane == "tests" { vec!["inventory", "start", "tests"] } else { vec![lane] };
  let run = env::var("GITHUB_RUN_ID")?.parse::<u64>()?;
  let attempt = env::var("GITHUB_RUN_ATTEMPT")?.parse::<u32>()?;
  let sha = env::var("GITHUB_SHA")?;
  if run == 0 || attempt == 0 || sha.len() != 40 || !sha.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
    return Err("invalid run identity".into());
  }
  Ok(json!({"event":env::var("GITHUB_EVENT_NAME")?,"run":run,
    "attempt":attempt,"sha":sha,
    "lane":lane,"steps":steps,"status":"pass","notifications":notifications}))
}

fn receipt(lane: &str) -> Check {
  let outcomes: Value = serde_json::from_str(&env::var("CHECK_STEPS")?)?;
  let listed = match lane_steps(lane) {
    | Some(steps) => {
      if let Some(id) = steps.iter().find(|id| outcomes[id.as_str()]["outcome"] != "success") {
        return Err(format!("missing success for {id}").into());
      }
      steps
    },
    | None => {
      let shard = check_tools::most_shards().find(|shard| lane == format!("tools-{shard}")).ok_or("unknown lane")?;
      check_tools::Owners::parse(&env::var("CHECK_TOOLS_OWNERS")?, &tool_parts()?)?.receipt(shard, &outcomes)?
    },
  };
  let record = lane_record(lane, &listed)?;
  // `check` records this lane itself, and its next step reads the file.
  if lane == "tests" {
    return write_evidence(lane, &record.to_string());
  }
  writeln!(OpenOptions::new().append(true).open(env::var("GITHUB_OUTPUT")?)?, "receipt={record}")?;
  Ok(())
}

/// Leaves the receipt of a lane where `check-verify` reads it.
fn write_evidence(lane: &str, receipt: &str) -> Check {
  let file = PathBuf::from(env::var("RUNNER_TEMP")?).join(format!("{lane}.json"));
  OpenOptions::new().write(true).create_new(true).open(file)?.write_all(receipt.as_bytes())?;
  Ok(())
}

/// The receipt of the lints lane, which the two lint jobs prove together. Each of them has to list
/// its own steps, so that a step that moved without its list is missed here and not in the sum.
fn lints_receipt(data: &Value) -> Result<String, Box<dyn Error>> {
  let mut proven = vec![];
  for lane in ["lints", "lints-build"] {
    let raw = data[format!("check-{lane}")]["outputs"]["receipt"].as_str().ok_or("missing receipt")?;
    let record: Value = serde_json::from_str(raw)?;
    let steps = lane_steps(lane).ok_or("unknown lane")?;
    let expected = lane_record(lane, &steps)?;
    if record != expected {
      return Err(check_tools::receipt_mismatch(lane, &record, &expected).into());
    }
    proven.extend(steps);
  }
  Ok(lane_record("lints", &proven)?.to_string())
}

/// Requires the success of each job that no later step of `check` asks for.
fn needs_succeeded(data: &Value) -> Check {
  let outcome = |need: CheckNeed| parse_outcome(&data[need.job()]["result"]);
  let needs = CheckNeeds {
    shards:      outcome(CheckNeed::Shards),
    loom:        outcome(CheckNeed::Loom),
    tests:       outcome(CheckNeed::Tests),
    lints:       outcome(CheckNeed::Lints),
    lints_build: outcome(CheckNeed::LintsBuild),
  };
  match unmet_need(needs) {
    | None => Ok(()),
    | Some(need) => {
      let job = need.job();
      Err(format!("check requires the success of {job}, which ended as {}", data[job]["result"]).into())
    },
  }
}

fn digest(value: &Value) -> String {
  format!("{:x}", Sha256::digest(value.to_string()))
}

fn steps_match(job: &Value, expected: &[(&str, &str)]) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  let reviewed = steps.iter().zip(expected).all(|(step, (name, hash))| {
    let mut normalized = step.clone();
    if let Some((action, _)) = step["uses"].as_str().and_then(|s| s.split_once('@')) {
      normalized["uses"] = json!(action);
    }
    if digest(&normalized) != *hash {
      eprintln!("expected reviewed step: {name}");
      return false;
    }
    true
  });
  if reviewed && steps.len() != expected.len() {
    eprintln!("expected {} reviewed steps, found {}", expected.len(), steps.len());
  }
  reviewed && steps.len() == expected.len()
}

fn worker(job: &Value, steps: &[(&str, &str)]) -> bool {
  job["needs"] == "pr-ci-jobs"
    && job["if"] == SELECT
    && job["permissions"] == json!({"contents":"read","issues":"read","pull-requests":"read"})
    && job["timeout-minutes"] == 54
    && job["env"]["CHECK_TIMEOUT_MINUTES"] == 54
    && job["env"]["CARGO_PROFILE_TEST_DEBUG"] == "line-tables-only"
    && job["strategy"].is_null()
    && steps_match(job, steps)
}

fn layout(ci: &Value, kind: Layout) -> bool {
  let jobs = &ci["jobs"];
  let dispatch = &ci["on"]["workflow_dispatch"]["inputs"]["jobs"];
  let outputs = &ci["on"]["workflow_call"]["outputs"];
  let check = &jobs["check"];
  let mut expected: BTreeSet<_> = LOCAL.iter().chain(CI_ONLY).chain(SELECTED).copied().collect();
  let shape = match kind {
    | Layout::Single => {
      worker(check, SINGLE)
        && check["outputs"]["last-step-result"] == "${{ steps.syn_checker.outcome }}"
        && check["outputs"]["full-check"] == "${{ steps.syn_checker.outcome == 'success' && 'true' || 'false' }}"
    },
    | Layout::B2 => {
      expected.extend([
        "check-tests",
        "check-loom",
        "check-lints",
        "check-lints-build",
        "check-tools",
        "check-tools-gate",
      ]);
      structural::check_tests_structural(&jobs["check-tests"])
        && structural::check_tests_workspace_structural(&jobs["check-tests-workspace"])
        && structural::check_loom_structural(&jobs["check-loom"])
        && structural::merge_group_pipeline_structural(jobs)
        && lint_jobs::check_lints_structural(&jobs["check-lints"])
        && lint_jobs::check_lints_build_structural(&jobs["check-lints-build"])
        && check_tools::check_tools_job(&jobs["check-tools"])
        && structural::check_without_join(check).is_some_and(|rest| steps_match(&rest, CHECK))
        && check["outputs"]["last-step-result"] == "${{ steps.verify.outcome }}"
        && check["outputs"]["full-check"] == "${{ steps.publish.outputs.full-check }}"
    },
  };
  shape
    && jobs.as_object().is_some_and(|m| m.keys().map(String::as_str).collect::<BTreeSet<_>>() == expected)
    && fast_gates_job::gates_structural(&jobs["fast-gates"])
    && fast_gates_job::aislop_structural(&jobs["fast-gates"], &jobs["fast-gates-aislop"])
    && cargo_jobs::guarded_cargo_jobs_ok(jobs)
    && structural::kernel_no_std_structural(&jobs["kernel-no-std"])
    && steps_match(&jobs["docs-check"], DOCS_CHECK)
    && ci["env"]["FRAKTOR_TEST_TIME_FACTOR"] == "3"
    && dispatch["default"] == "all"
    && dispatch["options"].as_array().is_some_and(|choices| choices.contains(&json!("check")))
    && outputs["check-result"]["value"] == "${{ jobs.check.outputs.last-step-result }}"
    && outputs["full-check"]["value"] == "${{ jobs.check.outputs.full-check }}"
    && outputs["fast-gates-result"]["value"] == fast_gates_job::FAST_GATES_RESULT
    && outputs["merge-group-preflight-result"]["value"] == "${{ jobs.merge-group-preflight.outputs.last-step-result }}"
    && outputs["merge-group-tests-result"]["value"] == structural::MERGE_GROUP_TESTS_RESULT
    && outputs["itf-mbt-ran"]["value"] == quint_job::ITF_MBT_RAN
    && outputs["quint-pr-checks-needed"]["value"] == "${{ jobs.pr-ci-jobs.outputs.quint-pr-checks }}"
    && outputs["quint-pr-checks-ran"]["value"] == "${{ jobs.quint-pr-checks.outputs.ran }}"
    && outputs.get("quint-ran").is_none()
    && outputs.get("quint-specs").is_none()
    && outputs["docs-only"]["value"] == "${{ jobs.pr-ci-jobs.outputs.docs-only }}"
    && outputs["docs-check-result"]["value"] == "${{ jobs.docs-check.outputs.last-step-result }}"
}

fn actions(ci: &Value, policy: &Policy) -> Check {
  for job in ci["jobs"].as_object().ok_or("missing jobs")?.values() {
    for step in once(job).chain(job["steps"].as_array().into_iter().flatten()) {
      if let Some(uses) = step.get("uses") {
        let action = uses.as_str().ok_or("invalid uses")?;
        let guard = &step["with"]["save-if"];
        let save = if guard == false { Some("false") } else { guard.as_str() };
        if !action_allowed(policy, action, save) {
          return Err(format!("invalid pin or cache policy for {action}").into());
        }
      }
    }
  }
  Ok(())
}

/// Reads one fast-gates line that names the MBT gate. A call is the task `queue_task "mbt"`
/// labelled with the gate's command line, under `uv run python3` or the `python3` fallback, with no
/// flag, `--io-adaptor` or `--trace-rules`; any other text is `Layers::Other`.
fn gate_call(line: &str) -> GateCall {
  let interpreter = if line.contains("uv run ") { Interpreter::Uv } else { Interpreter::Python3 };
  let command = match interpreter {
    | Interpreter::Uv => "uv run python3 scripts/check_mbt_gate.py",
    | Interpreter::Python3 => "python3 scripts/check_mbt_gate.py",
  };
  let layers = [("", Layers::Every), (" --io-adaptor", Layers::IoAdaptor), (" --trace-rules", Layers::TraceRules)]
    .into_iter()
    .find(|(flag, _)| line == format!(r#"queue_task "mbt" "scripts/check_mbt_gate.py{flag}" {command}{flag}"#))
    .map_or(Layers::Other, |(_, layers)| layers);
  GateCall { interpreter, layers }
}

/// The checks that every diff runs, as gate, arguments and issue. `check_fast_gates.sh` calls each
/// of them twice: when the diff selects no gate, and as a task beside the selected gates.
const ON_EVERY_DIFF: [(&str, &[&str], u32); 4] = [
  ("mbt", &["mbt-replay-policy"], 2158),
  ("spec-kind", &["spec-kind", "."], 2745),
  ("qnt-spec-lint", &["qnt-spec-lint", "."], 3000),
  ("itf-cache-size-cap", &["itf-cache", "size-cap"], 4084),
];

fn on_every_diff(script: &str) -> Check {
  for (gate, args, issue) in ON_EVERY_DIFF {
    let args = args.join(" ");
    let name = args.trim_end_matches(" .");
    let call = format!("cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- {args}");
    let queued = format!(r#"queue_task "{gate}" "xtask {name}" {call}"#);
    if ![call, queued].iter().all(|line| script.lines().any(|other| other.trim() == line)) {
      return Err(
        format!(
          "check_fast_gates.sh must run `xtask {name}` both on empty-gate diffs and in the `{gate}` gate (#{issue})"
        )
        .into(),
      );
    }
  }
  Ok(())
}

// The default mode checks every layer; `--io-adaptor` keeps the io-adaptor rules the default mode
// does not run until the gate's port to xtask (#1225, #1226).
fn mbt_gate_modes() -> Check {
  let script =
    fs::read_to_string("scripts/check_fast_gates.sh").map_err(|e| format!("scripts/check_fast_gates.sh: {e}"))?;
  let lines: Vec<_> =
    script.lines().map(str::trim).filter(|l| !l.starts_with('#') && l.contains("scripts/check_mbt_gate.py")).collect();
  let calls: Vec<_> = lines.iter().map(|line| gate_call(line)).collect();
  if !runs_both_modes(&calls) {
    return Err(
      format!(
        "check_fast_gates.sh must run the MBT gate on every layer and with --io-adaptor, under uv and under python3, \
         found {lines:?}"
      )
      .into(),
    );
  }
  on_every_diff(&script)?;
  cargo_make::gate_calls(&script)
}

fn validate(needs: Option<Value>) -> Check {
  mbt_gate_modes()?;
  let ci: Value = pr_signal_yaml::parse(&fs::read(".github/workflows/ci.yml")?)?;
  let jobs = ci["jobs"].as_object().ok_or("missing jobs")?;
  structural::check_ci_job_continue_on_error(jobs)?;
  let caller: Value = pr_signal_yaml::parse(&fs::read(".github/workflows/main-pr-ci.yml")?)?;
  let kind =
    Layout::detect(jobs.contains_key("check"), jobs.contains_key("check-tests"), jobs.contains_key("check-lints"))
      .ok_or("invalid worker set")?;
  if matches!(kind, Layout::B2) {
    cargo_make::validate(&ci)?;
    base_syn(&ci)?;
  }
  crate::workflow_route::check()?;
  issue_readers(&ci, &caller)?;
  sccache::check(&ci, &caller)?;
  itf_cache_fetch::check()?;
  let selector = &ci["jobs"]["pr-ci-jobs"];
  let steps = selector["steps"].as_array().ok_or("missing CI selector steps")?;
  if selector["timeout-minutes"] != SELECTOR_TIMEOUT_MINUTES
    || digest(&json!(&steps[steps.len().saturating_sub(4)..])) != DRAFT_READINESS
  {
    return Err("Draft routing changed in ci.yml".into());
  }
  main_cadence(&ci)?;
  quint_cadence(&ci)?;
  windows_std_io::check(&ci["jobs"]["windows"])?;
  matrix_plan::planned_matrices(&ci)?;
  heavy_dispatch::check(&ci)?;
  let mut policy = Policy {
    layout: layout(&ci, kind),
    gate: structural::gate_structural(&caller),
    routing: events("ci.yml", &ci),
    cache_write: false,
    push: false,
    main: false,
    external: false,
    revision_length: 0,
    lower_hex: false,
    cancelled: false,
    tests: true,
    lints: true,
  };
  if let Some(data) = &needs {
    let tests = &data["check-tests"]["result"];
    let lints = &data["check-lints"]["result"];
    let tools = &data["check-tools"]["result"];
    policy.cancelled = tests == "cancelled" || lints == "cancelled" || tools == "cancelled";
    policy.tests = tests == "success";
    policy.lints = lints == "success";
    needs_succeeded(data)?;
  }
  if !accepts_workflow(&policy) {
    return Err(
      format!(
        "invalid check contract: layout={} gate={} routing={} tests={} lints={}",
        policy.layout, policy.gate, policy.routing, policy.tests, policy.lints
      )
      .into(),
    );
  }
  if let Some(data) = &needs {
    check_tools::check_tools_needs(data)?;
  }
  actions(&ci, &policy)?;
  if caller["on"]
    != json!({"pull_request":{"branches":["main"],"types":["opened","synchronize","reopened","ready_for_review"]},"merge_group":{"types":["checks_requested"]}})
  {
    return Err("invalid main PR gate triggers".into());
  }
  validate_workflow_files(&ci, &policy)?;
  cadence::check()?;
  for name in pinned_files() {
    if !Path::new(".github/workflows").join(name).is_file() {
      return Err(format!("missing {name}").into());
    }
  }
  parity::parity(&ci)?;
  syn_scan::check()?;
  if let Some(data) = needs {
    write_evidence("lints", &lints_receipt(&data)?)?;
    check_tools::check_tools_receipts(&data, tool_parts, lane_record)?;
  }
  python_debt::report(Path::new("."))?;
  Ok(())
}

fn validate_workflow_files(ci: &Value, policy: &Policy) -> Check {
  let mut workflow_paths: Vec<PathBuf> =
    fs::read_dir(".github/workflows")?.collect::<Result<Vec<_>, _>>()?.into_iter().map(|entry| entry.path()).collect();
  workflow_paths.sort();
  for path in workflow_paths {
    if !matches!(path.extension().and_then(|e| e.to_str()), Some("yaml" | "yml")) {
      continue;
    }
    let name = path.file_name().and_then(|s| s.to_str()).ok_or("workflow name")?;
    let text = fs::read_to_string(&path)?;
    if name != "claude-review.yml" {
      claude_review::other_workflow(name, &text)?;
    }
    if name == "ci.yml" {
      publisher_queue::check(name, ci)?;
      main_push_concurrency(name, ci)?;
      continue;
    }
    let doc: Value = pr_signal_yaml::parse(text.as_bytes())?;
    if name == "ignored-tests.yml" {
      ignored_tests(&doc)?;
    }
    ready_job(name, &doc)?;
    publisher_queue::check(name, &doc)?;
    main_push_concurrency(name, &doc)?;
    if name == "quint-net.yml" {
      quint_net::check(&doc)?;
    }
    if name == "draft-ready.yml" {
      draft_ready::time_limits(&doc)?;
    }
    if name == CARGO_MUTANTS_FILE && digest(&doc) != CARGO_MUTANTS_WORKFLOW {
      return Err(
        format!("{name}: the cargo-mutants shard matrix, baseline, aggregate or workflow contract changed").into(),
      );
    }
    if name == "pr-readiness.yml" {
      pr_readiness_contract(&doc)?;
    }
    if name == "mq-concurrency.yml" {
      mq_concurrency_contract(&doc)?;
    }
    if name == "ci-success.yml" {
      ci_success::check_workflow(&doc)?;
    }
    if name == "itf-cache-publish.yml" {
      itf_cache_publish::check(&doc)?;
    }
    if name == first_party_sync::FILE {
      first_party_sync::check(&doc)?;
    }
    if matches!(name, "lean-verify.yml" | "pr-readiness-tests.yml") {
      ci_success::check_tag(name, &doc)?;
    }
    actions(&doc, policy).map_err(|e| format!("{name}: {e}"))?;
    app_token::app_token(name, &doc).map_err(|e| format!("{name}: {e}"))?;
    if name == "claude-review.yml" {
      claude_review::check(&doc)?;
    }
    draft_idle(name, &doc)?;
    if !events(name, &doc) {
      return Err(format!("runner or event contract changed in {name}").into());
    }
    draft_routing(name, &doc)?;
    if name == "lean-verify.yml" {
      lean_proofs(&doc).map_err(|e| format!("{name}: {e}"))?;
    }
  }
  Ok(())
}

// ci.yml runs the heavy checks on main every hour, and a push to main runs only main-smoke.yml
// (#1217).
fn main_cadence(ci: &Value) -> Check {
  let smoke: Value = fs::read(".github/workflows/main-smoke.yml")
    .ok()
    .and_then(|raw| pr_signal_yaml::parse(&raw).ok())
    .unwrap_or_default();
  let jobs = &smoke["jobs"];
  let pooled = |job: &Value| {
    job["runs-on"] == json!(SMOKE_RUNNER)
      && job.as_object().is_some_and(|keys| {
        keys.keys().all(|key| matches!(key.as_str(), "runs-on" | "timeout-minutes" | "env" | "steps"))
      })
  };
  let smoke_shape = smoke["on"] == json!({ "push": { "branches": ["main"] } })
    && smoke.get("defaults").is_none()
    && jobs
      .as_object()
      .is_some_and(|names| names.len() == SMOKE_JOBS.len() && SMOKE_JOBS.iter().all(|name| names.contains_key(*name)))
    && SMOKE_JOBS.iter().all(|name| pooled(&jobs[*name]))
    && structural::smoke_build_structural(&jobs["build"])
    && ["fast-gates", "fast-gates-aislop"].iter().all(|name| {
      let gates = &ci["jobs"][*name];
      jobs[*name]["steps"] == gates["steps"] && jobs[*name]["env"] == gates["env"]
    });
  let fault = main_cadence_fault(&MainCadence {
    heavy_on_push: ci["on"].get("push").is_some(),
    heavy_hourly: ci["on"]["schedule"] == json!([{ "cron": HEAVY_SCHEDULE }, { "cron": PLATFORM_SCHEDULE }]),
    smoke_shape,
  });
  match fault {
    | None => Ok(()),
    | Some(MainCadenceFault::HeavyOnPush) => {
      Err("ci.yml: the heavy checks start on a push to main; only main-smoke.yml may (#1217)".into())
    },
    | Some(MainCadenceFault::NoHourlySchedule) => {
      Err("ci.yml: the heavy checks lack the hourly HEAVY_SCHEDULE and the daily PLATFORM_SCHEDULE (#1217)".into())
    },
    | Some(MainCadenceFault::SmokeGrown) => {
      Err("main-smoke.yml: the smoke test must run only the build and the fast gates, on the self-hosted fraktor-pr pool, on a push to main (#1217)".into())
    },
  }
}

// itf-mbt runs cached ITF MBT replay on every Ready pull request, itf-cache-verify checks the cache
// under the same condition, and both gate merging; the hourly run
// on main and workflow_dispatch run every quint part with FRAKTOR_MBT_MODE=live (#2879).
fn quint_cadence(ci: &Value) -> Check {
  let jobs = &ci["jobs"];
  let planned = ITF_MBT_IF.replace(" }}", " && needs.matrix-plan.result == 'success' }}");
  if jobs["itf-mbt"]["if"] != planned
    || jobs["itf-mbt"]["needs"] != json!(["pr-ci-jobs", "matrix-plan"])
    || !quint_job::itf_mbt_job_structural(&jobs["itf-mbt"])
  {
    return Err(
      "ci.yml: itf-mbt must run cached ITF MBT replay on every Ready pull request with zero Node.js/quint setup, \
       replay-pool on every shard, and trace evidence verification (ITF_MBT_IF, itf_mbt_job_structural)"
        .into(),
    );
  }
  if jobs["itf-cache-verify"]["if"] != ITF_MBT_IF
    || jobs["itf-cache-verify"]["needs"] != json!(["pr-ci-jobs"])
    || !quint_job::itf_cache_verify_job_structural(&jobs["itf-cache-verify"])
  {
    return Err(
      "ci.yml: itf-cache-verify must run the full 1:1 itf-cache verify whenever itf-mbt runs (ITF_MBT_IF, \
       itf_cache_verify_job_structural)"
        .into(),
    );
  }
  if jobs["quint-pr-checks"]["if"] != QUINT_PR_CHECKS_IF
    || jobs["quint-pr-checks"]["needs"] != json!(["pr-ci-jobs"])
    || !quint_job::quint_pr_checks_job_structural(&jobs["quint-pr-checks"])
  {
    return Err(
      "ci.yml: quint-pr-checks must run changed-spec quint-pr-specs and quint-fixtures --check on pull requests \
       touching spec/fixture inputs (QUINT_PR_CHECKS_IF, quint_pr_checks_job_structural)"
        .into(),
    );
  }
  if jobs["quint-parts"]["if"] != QUINT_PARTS_IF
    || !quint_job::quint_parts_structural(&jobs["quint-parts"])
    || jobs["quint"]["if"] != QUINT_IF
    || jobs["quint"]["needs"] != "quint-parts"
    || !quint_job::quint_job_structural(&jobs["quint"])
  {
    return Err(
      "ci.yml: quint-parts and quint must run live quint-connect MBT on schedule and workflow_dispatch only, and \
                may not continue on error (QUINT_PARTS_IF, QUINT_IF, quint_job_structural)"
        .into(),
    );
  }
  let verify: Value = fs::read(".github/workflows/quint-verify.yml")
    .ok()
    .and_then(|raw| pr_signal_yaml::parse(&raw).ok())
    .unwrap_or_default();
  let hourly = &verify["jobs"]["quint-verify-hourly"];
  if hourly.get("continue-on-error").is_some() || !steps_match(hourly, QUINT_VERIFY_HOURLY_STEPS) {
    return Err("quint-verify.yml: the hourly shards may not continue on error (QUINT_VERIFY_HOURLY_STEPS)".into());
  }
  Ok(())
}

// A push to main must never end as cancelled: GitHub keeps one pending run per concurrency group
// (#1217).
fn main_push_concurrency(name: &str, doc: &Value) -> Check {
  let on = &doc["on"];
  let pushes_main = match on {
    | Value::String(event) => event == "push",
    | Value::Array(events) => events.iter().any(|event| event == "push"),
    | _ => on.get("push").is_some_and(|push| {
      push["branches"].as_array().map_or_else(
        || push.get("tags").is_none() && push.get("tags-ignore").is_none(),
        |b| b.iter().any(|b| b == "main"),
      )
    }),
  };
  if !pushes_main {
    return Ok(());
  }
  let block = &doc["concurrency"];
  let words = |value: &Value| match value.as_str() {
    | Some(text) => text.split_whitespace().collect::<Vec<_>>().join(" "),
    | None => value.to_string(),
  };
  let group = words(if block.is_string() { block } else { &block["group"] });
  let cancel = words(&block["cancel-in-progress"]);
  let fault = main_push_fault(&MainPushConcurrency {
    block: !block.is_null(),
    group_names_sha: group.contains("github.sha"),
    cancel_reviewed: MAIN_PUSH_CANCEL.contains(&cancel.as_str()),
    group_reviewed: MAIN_PUSH_GROUPS.contains(&(name, group.as_str())),
  });
  let reason = match fault {
    | None => return Ok(()),
    | Some(MainPushFault::NoConcurrency) => "a push to main starts it without a concurrency block",
    | Some(MainPushFault::GroupWithoutSha) => {
      "the concurrency group of a push to main lacks github.sha, so a newer push replaces the pending run"
    },
    | Some(MainPushFault::CancelsMainPush) => {
      "cancel-in-progress is not in MAIN_PUSH_CANCEL and can cancel a push run on main"
    },
    | Some(MainPushFault::GroupChanged) => "the concurrency group of a push to main differs from MAIN_PUSH_GROUPS",
  };
  Err(format!("{name}: {reason} (#1217)").into())
}

// `syn-check lock-issues` fails closed when it cannot read an issue, so every job that runs it
// holds `issues: read` and passes its token, and so does the caller that grants ci.yml its token.
fn issue_readers(ci: &Value, caller: &Value) -> Check {
  if caller["jobs"]["ci"]["permissions"]["issues"] != "read" {
    return Err("main-pr-ci.yml: job ci lacks issues: read for lock-issues".into());
  }
  let mut readers = Vec::new();
  for (name, job) in ci["jobs"].as_object().ok_or("missing jobs")? {
    for step in job["steps"].as_array().into_iter().flatten() {
      if !step["run"].as_str().is_some_and(|run| run.contains("-- lock-issues")) {
        continue;
      }
      if job["permissions"]["issues"] != "read" || step["env"]["GH_TOKEN"] != "${{ github.token }}" {
        return Err(format!("job {name} runs lock-issues without issues: read and GH_TOKEN").into());
      }
      readers.push(name.as_str());
    }
  }
  let actual: BTreeSet<&str> = readers.into_iter().collect();
  let expected: BTreeSet<&str> = ISSUE_READERS.iter().copied().collect();
  if actual != expected {
    return Err(format!("lock-issues runs in jobs {actual:?}, expected {expected:?}").into());
  }
  Ok(())
}

fn mq_concurrency_contract(doc: &Value) -> Check {
  let merge_line: Value = pr_signal_yaml::parse(&fs::read(".github/workflows/merge-line.yml")?)?;
  let main_smoke: Value = pr_signal_yaml::parse(&fs::read(".github/workflows/main-smoke.yml")?)?;
  let merge_line_name = merge_line["name"].as_str().ok_or("merge-line.yml missing name")?;
  let main_smoke_name = main_smoke["name"].as_str().ok_or("main-smoke.yml missing name")?;
  structural::mq_concurrency_structural(doc, merge_line_name, main_smoke_name)?;
  Ok(())
}

// PR readiness must run on merge groups and keep reconciling PR heads on the other events.
// The trigger and job conditions are pinned together so dropping merge_group, running reconcile
// there, or publishing merge-group on other events cannot pass unnoticed. The workflow_run
// trigger names PR Review Signal by its `name`, so a rename there must fail here too. The
// merge-group job runs reconcile's verified binary steps and differs only in its command.
fn pr_readiness_contract(doc: &Value) -> Check {
  let error = || PR_READINESS_CONTRACT;
  let signal: Value = pr_signal_yaml::parse(&fs::read(".github/workflows/pr-review-signal.yml")?)?;
  let signal_name = signal["name"].as_str().ok_or_else(error)?;
  let jobs = doc["jobs"].as_object().ok_or_else(error)?;
  let names: BTreeSet<&str> = jobs.keys().map(String::as_str).collect();
  let expected_names: BTreeSet<&str> = ["trusted-build", "reconcile", "merge-group"].into_iter().collect();
  let writers = json!({"contents":"read","pull-requests":"read","statuses":"write"});
  let reconcile = &doc["jobs"]["reconcile"];
  let merge_group = &doc["jobs"]["merge-group"];
  let trusted = &doc["jobs"]["trusted-build"];
  let mut merge_group_steps = reconcile["steps"].clone();
  let last = merge_group_steps.as_array_mut().and_then(|steps| steps.last_mut()).ok_or_else(error)?;
  if last["run"] != "\"./$BINARY\" reconcile" {
    return Err(error().into());
  }
  last["run"] = json!("\"./$BINARY\" merge-group");
  if doc["on"]
    != json!({
      "workflow_run":{"workflows":[signal_name],"types":["completed"]},
      "push":{"branches":["main"]},
      "schedule":[{"cron":"*/5 * * * *"}],
      "merge_group":{"types":["checks_requested"]},
    })
    || doc["permissions"] != json!({})
    || names != expected_names
    || trusted["permissions"] != json!({"contents":"read"})
    || reconcile["if"] != "${{ github.event_name != 'merge_group' }}"
    || reconcile["needs"] != "trusted-build"
    || reconcile["permissions"] != writers
    || merge_group["if"] != "${{ github.event_name == 'merge_group' }}"
    || merge_group["needs"] != "trusted-build"
    || merge_group["permissions"] != writers
    || merge_group["env"] != reconcile["env"]
    || merge_group["steps"] != merge_group_steps
  {
    return Err(error().into());
  }
  Ok(())
}

fn ready_job(name: &str, doc: &Value) -> Check {
  let error = || format!("Draft routing changed in {name}");
  if let Some(expected) = READY_JOBS.iter().find(|j| j.file == name) {
    let jobs = doc["jobs"].as_object().ok_or_else(error)?;
    let job = jobs.get(expected.job).ok_or_else(error)?;
    let expected_count = if name == "pr-readiness-tests.yml" { 2 } else { 1 };
    let extra_ok = name != "pr-readiness-tests.yml" || jobs.contains_key(CI_SUCCESS_TAG_JOB);
    if jobs.len() != expected_count
      || !extra_ok
      || doc["name"] != expected.workflow
      || job["name"].as_str().unwrap_or(expected.job) != expected.check
      || digest(&doc["on"]) != expected.triggers
      || job["if"] != READY_IF
    {
      return Err(error().into());
    }
  }
  Ok(())
}

fn draft_idle(name: &str, doc: &Value) -> Check {
  let Some((_, expected)) = DRAFT_IDLE.iter().find(|(file, _)| *file == name) else { return Ok(()) };
  let jobs = doc["jobs"].as_object().ok_or_else(|| format!("{name}: missing jobs"))?;
  if let Some(id) = jobs.keys().find(|id| !expected.iter().any(|(job, _)| job == id)) {
    return Err(format!("{name}: job {id} has no row in DRAFT_IDLE, so a Draft may start it").into());
  }
  for (id, condition) in *expected {
    let actual = jobs.get(*id).and_then(|job| job["if"].as_str());
    let actual = actual.map(|text| text.split_whitespace().collect::<Vec<_>>().join(" "));
    if actual.as_deref() != Some(*condition) {
      return Err(format!("{name}: job {id} must have `if: {condition}`, so a Draft takes no runner").into());
    }
  }
  Ok(())
}

fn draft_routing(name: &str, doc: &Value) -> Check {
  let error = || format!("Draft routing changed in {name}");
  if let Some((_, expected)) = DRAFT_ROUTES.iter().find(|(file, _)| *file == name) {
    let mut jobs = Map::new();
    for (id, job) in doc["jobs"].as_object().ok_or_else(error)? {
      let mut route = vec![&job["if"], &job["needs"], &job["outputs"]];
      if name == "docs-ci.yml" && id == "gate" {
        route.push(&job["steps"][0]["env"]["RUN_HYGIENE"]);
      }
      jobs.insert(id.clone(), json!(route));
    }
    let actual = digest(&json!([doc["on"], doc["run-name"], jobs]));
    if actual != *expected {
      return Err(error().into());
    }
  }
  Ok(())
}

fn base_syn(ci: &Value) -> Check {
  const PREFIX: &str =
    "inputs.syn-check-base || github.event.pull_request.base.sha || github.event.merge_group.base_sha || github.event.before";
  const SCHEDULE_TAIL: &str = " || (github.event_name == 'schedule' && github.sha) || ''";
  let expr = ci["jobs"]["check-lints"]["steps"]
    .as_array()
    .and_then(|steps| steps.iter().find(|step| step["id"] == "BaseSyn"))
    .and_then(|step| step["env"]["BASE_SHA"].as_str())
    .and_then(|raw| raw.trim().strip_prefix("${{").and_then(|s| s.strip_suffix("}}")))
    .map(str::trim);
  let schedule_pinned = expr.is_some_and(|e| e.ends_with(SCHEDULE_TAIL));
  let other_events_preserved = expr.is_some_and(|e| e.strip_suffix(SCHEDULE_TAIL).unwrap_or(e) == PREFIX);
  match base_syn_fault(schedule_pinned, other_events_preserved) {
    | Some(BaseSynFault::ScheduleUnpinned) => Err("ci.yml: BaseSyn must pin BASE_SHA to github.sha on schedule".into()),
    | Some(BaseSynFault::OtherEventsChanged) => {
      Err("ci.yml: BaseSyn must keep non-schedule event base selection unchanged".into())
    },
    | None => Ok(()),
  }
}

fn lean_queue(doc: &Value) -> Check {
  let jobs = &doc["jobs"];
  let isolated = doc["concurrency"]
    == json!({
      "group": LEAN_RUN_GROUP,
      "cancel-in-progress": "${{ github.event.action == 'synchronize' }}"
    })
    && jobs["changes"].get("concurrency").is_none()
    && jobs["gate"].get("concurrency").is_none();
  let queue = &jobs["verify"]["concurrency"];
  let serial = queue["group"] == LEAN_PROOF_GROUP;
  let queued = queue["queue"] == "max"
    && queue["cancel-in-progress"] == false
    && queue.as_object().is_some_and(|fields| fields.len() == 3);
  match lean_queue_fault(isolated, serial, queued) {
    | Some(LeanQueueFault::Workflow) => Err("keep full runs in separate workflow groups (#1558)".into()),
    | Some(LeanQueueFault::ProofGroup) => Err("serialize scheduled and dispatched proofs together (#1558)".into()),
    | Some(LeanQueueFault::Pending) => {
      Err("keep every waiting full proof with queue: max and cancel-in-progress: false (#1558)".into())
    },
    | None => Ok(()),
  }
}

// The Lean proofs job keeps the timeout its runs were measured against and its reviewed steps, so
// neither the host Layer 1 fallback nor the thread cap can drift unnoticed (#1335, #1336).
fn lean_proofs(doc: &Value) -> Check {
  lean_queue(doc)?;
  let job = &doc["jobs"]["verify"];
  // `continue-on-error` would report a failed proof as success to the gate, and a job-level `env`
  // could override the thread cap: only these keys are reviewed.
  let reviewed = ["name", "needs", "if", "runs-on", "timeout-minutes", "steps", "concurrency"];
  let keys_reviewed = job.as_object().is_some_and(|keys| keys.keys().all(|k| reviewed.contains(&k.as_str())));
  if job["name"] != "Lean proofs" || !keys_reviewed {
    return Err("Lean proofs job keys changed".into());
  }
  if job["timeout-minutes"] != LEAN_PROOFS_TIMEOUT_MINUTES {
    return Err(format!("Lean proofs timeout-minutes must be {LEAN_PROOFS_TIMEOUT_MINUTES}").into());
  }
  if !steps_match(job, LEAN_PROOFS) {
    return Err("Lean proofs steps changed".into());
  }
  structural::veil_verify_structural(doc)?;
  Ok(())
}

// Keep job selection, matrix rows and runner expressions together across the required workflows.
fn events(name: &str, doc: &Value) -> bool {
  // main_cadence pins main-smoke.yml's trigger, jobs, steps and its SMOKE_RUNNER pool (#1217).
  if name == "main-smoke.yml" {
    return true;
  }
  let Some(jobs) = doc["jobs"].as_object() else { return false };
  let expected = EVENTS.iter().find(|(file, _)| *file == name);
  let on = &doc["on"];
  if name == "sonarqube-cloud.yml" {
    let scan = &doc["jobs"]["scan"];
    if on != &json!({"schedule":[{"cron":"47 2 * * *"}],"workflow_dispatch":null})
      || doc["permissions"] != json!({"contents":"read"})
      || doc.get("env").is_some()
      || doc.get("defaults").is_some()
      || doc["concurrency"]
        != json!({"group":"${{ format('sonarqube-cloud-{0}', github.ref) }}","cancel-in-progress":false})
      || scan["env"] != json!({"HAS_TOKEN":"${{ secrets.SONAR_TOKEN != '' }}"})
      || !scan.as_object().is_some_and(|job| {
        job.keys().all(|key| matches!(key.as_str(), "runs-on" | "timeout-minutes" | "env" | "steps"))
      })
      || !steps_match(scan, SONAR)
    {
      return false;
    }
  } else if name == "quint-verify.yml" {
    // Quint Verify runs on main only: its two crons and a manual run (owner decision of
    // 2026-12-19).
    if on.get("pull_request").is_some()
      || on.get("merge_group").is_some()
      || on.get("push").is_some()
      || on["schedule"] != json!(QUINT_VERIFY_SCHEDULE.map(|cron| json!({ "cron": cron })))
      || on.get("workflow_dispatch").is_none()
    {
      return false;
    }
  } else if expected.is_some() {
    let pr = &on["pull_request"];
    if pr["types"] != json!(["opened", "synchronize", "reopened", "ready_for_review"])
      || (name == "ci.yml" && pr["branches-ignore"] != json!(["main"]))
      || (name != "ci.yml" && on["merge_group"]["types"] != json!(["checks_requested"]))
      || (name == "lean-verify.yml" && on["schedule"] != json!([{ "cron": LEAN_SCHEDULE }]))
      || (matches!(name, "quint-verify.yml" | "main-pr-ci.yml" | "lean-verify.yml") && on.get("push").is_some())
    {
      return false;
    }
  }
  let mut rows = Map::new();
  for (id, job) in jobs {
    if name == "ci.yml"
      && matches!(
        id.as_str(),
        "check" | "check-tests" | "check-loom" | "check-lints" | "check-lints-build" | "check-tools"
      )
    {
      continue;
    }
    if name == "lean-verify.yml" && id == "veil-verify" {
      continue;
    }
    if expected.is_none()
      && (crate::workflow_route::job_uses_hosted_runner_only(job)
        || crate::workflow_route::has_reviewed_runner(name, id, job))
    {
      continue;
    }
    let mut row = Map::new();
    for key in ["if", "needs", "runs-on", "strategy"] {
      if let Some(v) = job.get(key) {
        row.insert(key.into(), v.clone());
      }
    }
    rows.insert(id.clone(), Value::Object(row));
  }
  if name == "ci.yml" {
    return structural::ci_events_structural(jobs);
  }
  match expected {
    | Some((_, hash)) => digest(&Value::Object(rows)) == *hash,
    | None => rows.is_empty(),
  }
}

fn ignored_tests(doc: &Value) -> Check {
  let run = &doc["jobs"]["run"];
  let shards: Vec<Value> =
    IGNORED_TEST_SHARDS.iter().map(|(shard, selection)| json!({"shard": shard, "selection": selection})).collect();
  if run["strategy"]["matrix"] != json!({ "include": shards }) {
    return Err("ignored-tests.yml: the shards differ from IGNORED_TEST_SHARDS (#3177)".into());
  }
  if run["strategy"]["fail-fast"] != false {
    return Err("ignored-tests.yml: a failing shard must not cancel the others".into());
  }
  if run.get("if").is_some() || run.get("continue-on-error").is_some() {
    return Err("ignored-tests.yml: every shard must run and propagate failures".into());
  }
  let steps = run["steps"].as_array().ok_or("ignored-tests.yml: missing run steps")?;
  let (step, command) = IGNORED_TESTS;
  let mut named = steps.iter().filter(|s| s["name"] == step);
  let Some(target) = named.next().filter(|s| s["run"] == command && named.next().is_none()) else {
    return Err(format!("ignored-tests.yml: {step} requires cargo test --no-fail-fast").into());
  };
  if target.get("if").is_some() {
    return Err(format!("ignored-tests.yml: {step} has an unexpected condition").into());
  }
  if target.get("continue-on-error").is_some() {
    return Err(format!("ignored-tests.yml: {step} must propagate failures").into());
  }
  Ok(())
}
