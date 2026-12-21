// SPDX-License-Identifier: Apache-2.0
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::{
  collections::BTreeSet,
  env,
  error::Error,
  fs::{self, OpenOptions, Permissions},
  io::Write,
  iter::once,
  path::{Path, PathBuf},
  process::Command,
};
use tempfile::tempdir;
use workflows_domain::{
  accepts_workflow, action_allowed, base_syn_fault,
  contract::{
    pinned_files, CARGO_MUTANTS_FILE, CARGO_MUTANTS_WORKFLOW, CI_SUCCESS_TAG_JOB, DRAFT_READINESS, DRAFT_ROUTES,
    HEAVY_NOTIFY, LEAN_PROOF_GROUP, LEAN_RUN_GROUP, QUINT_IF, QUINT_NET, QUINT_PARTS_IF, QUINT_STEPS,
    QUINT_VERIFY_HOURLY_STEPS, QUINT_VERIFY_SCHEDULE, READY_IF, READY_JOBS, SELECTOR_TIMEOUT_MINUTES,
  },
  lean_queue_fault, main_cadence_fault, main_push_fault, runs_both_modes, should_run_workflows, BaseSynFault, GateCall,
  Interpreter, Layers, Layout, LeanQueueFault, MainCadence, MainCadenceFault, MainPushConcurrency, MainPushFault,
  Policy, CHECK, CHECK_LINTS, CI_ONLY, CI_RUN_NAME, DOCS_CHECK, EVENTS, FAST_GATES, HEAVY_DECIDE, HEAVY_DISPATCH,
  HEAVY_SCHEDULE, HEAVY_SETTLE, IGNORED_TESTS, ISSUE_READERS, LEAN_PROOFS, LEAN_PROOFS_TIMEOUT_MINUTES,
  LEAN_SCHEDULE, LINTS, LOCAL, MAIN_PUSH_CANCEL, MAIN_PUSH_GROUPS, PLATFORM_SCHEDULE, QUINT_VERIFY_HOURLY_IF, SELECT,
  SELECTED, SINGLE, SMOKE_BUILD, SMOKE_JOBS, SMOKE_RUNNER, SONAR, TESTS, TOOLS,
};

type Check = Result<(), Box<dyn Error>>;

const PR_READINESS_CONTRACT: &str = "pr-readiness.yml: the reviewed merge group trigger and job contract changed";

mod cargo_make;
mod check_tools;
mod ci_success;
mod claude_review;
mod structural;
mod syn_scan;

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
    | [mode, tool, rest @ ..] if mode == "--record" => record(tool, rest),
    | [mode, lane] if mode == "--receipt" => receipt(lane),
    | [mode] if mode == "--publish" => {
      let full = env::var("VERIFY_OUTCOME")? == "success" && env::var("FULL_CHECK")? == "true";
      writeln!(OpenOptions::new().append(true).open(env::var("GITHUB_OUTPUT")?)?, "full-check={full}")?;
      if !full {
        return Err("check evidence incomplete".into());
      }
      Ok(())
    },
    | _ => Err(
      "expected check-workflows [--if-needed --gates GATES | --needs | --receipt tests|lints|tools | --publish]".into(),
    ),
  }
}

fn lane_record(lane: &str) -> Result<Value, Box<dyn Error>> {
  let (steps, notifications) = match lane {
    | "tests" => (TESTS, &["inventory", "start", "tests"][..]),
    | "lints" => (LINTS, &["lints"][..]),
    | "tools" => (TOOLS, &["tools"][..]),
    | _ => return Err("unknown lane".into()),
  };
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
  let record = lane_record(lane)?;
  let steps = match lane {
    | "tests" => TESTS,
    | "lints" => LINTS,
    | "tools" => TOOLS,
    | _ => return Err("unknown lane".into()),
  };
  let outcomes: Value = serde_json::from_str(&env::var("CHECK_STEPS")?)?;
  for id in steps {
    if outcomes[*id]["outcome"] != "success" {
      return Err(format!("missing success for {id}").into());
    }
  }
  writeln!(OpenOptions::new().append(true).open(env::var("GITHUB_OUTPUT")?)?, "receipt={record}")?;
  Ok(())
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
    && job["continue-on-error"].is_null()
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
      expected.extend(["check-tests", "check-lints", "check-tools"]);
      structural::check_tests_structural(&jobs["check-tests"])
        && structural::check_tests_workspace_structural(&jobs["check-tests-workspace"])
        && structural::merge_group_pipeline_structural(jobs)
        && worker(&jobs["check-lints"], CHECK_LINTS)
        && jobs["check-lints"]["outputs"]["receipt"] == "${{ steps.receipt.outputs.receipt }}"
        && check_tools::check_tools_job(&jobs["check-tools"])
        && check["needs"] == json!(["check-tests", "check-lints", "check-tools", "pr-ci-jobs"])
        && check["if"] == SELECT
        && check["permissions"] == json!({"contents":"read"})
        && check["continue-on-error"].is_null()
        && check["strategy"].is_null()
        && steps_match(check, CHECK)
        && check["outputs"]["last-step-result"] == "${{ steps.verify.outcome }}"
        && check["outputs"]["full-check"] == "${{ steps.publish.outputs.full-check }}"
    },
  };
  shape
    && jobs.as_object().is_some_and(|m| m.keys().map(String::as_str).collect::<BTreeSet<_>>() == expected)
    && steps_match(&jobs["fast-gates"], FAST_GATES)
    && steps_match(&jobs["docs-check"], DOCS_CHECK)
    && ci["env"]["FRAKTOR_TEST_TIME_FACTOR"] == "3"
    && dispatch["default"] == "all"
    && dispatch["options"].as_array().is_some_and(|choices| choices.contains(&json!("check")))
    && outputs["check-result"]["value"] == "${{ jobs.check.outputs.last-step-result }}"
    && outputs["full-check"]["value"] == "${{ jobs.check.outputs.full-check }}"
    && outputs["fast-gates-result"]["value"] == "${{ jobs.fast-gates.outputs.last-step-result }}"
    && outputs["merge-group-preflight-result"]["value"] == "${{ jobs.merge-group-preflight.outputs.last-step-result }}"
    && outputs["merge-group-tests-result"]["value"] == "${{ jobs.merge-group-tests.outputs.last-step-result }}"
    && outputs["quint-ran"]["value"] == "${{ jobs.quint.outputs.ran }}"
    && outputs["quint-specs"]["value"] == "${{ jobs.quint-parts.outputs.specs }}"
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

// GraphQL markPullRequestReadyForReview answers FORBIDDEN unless the App token also carries contents: write.
const APP_TOKENS: &[(&str, &[&str])] =
  &[("draft-ready.yml", &["contents", "pull-requests"]), ("ci-success.yml", &["statuses"])];

fn app_token(name: &str, doc: &Value) -> Check {
  let Some((_, scopes)) = APP_TOKENS.iter().find(|(file, _)| *file == name) else { return Ok(()) };
  let steps = doc["jobs"].as_object().into_iter().flat_map(|jobs| jobs.values());
  let steps: Vec<_> = steps
    .flat_map(|job| job["steps"].as_array().into_iter().flatten())
    .filter(|step| step["uses"].as_str().is_some_and(|uses| uses.starts_with("actions/create-github-app-token@")))
    .collect();
  if steps.is_empty() {
    return Err("missing app token step".into());
  }
  for step in steps {
    for scope in *scopes {
      if step["with"][format!("permission-{scope}")] != "write" {
        return Err(format!("app token lacks {scope}: write").into());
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
  cargo_make::gate_calls(&script)
}

fn validate(needs: Option<Value>) -> Check {
  mbt_gate_modes()?;
  let ci: Value = pr_signal_yaml::parse(&fs::read(".github/workflows/ci.yml")?)?;
  let caller: Value = pr_signal_yaml::parse(&fs::read(".github/workflows/main-pr-ci.yml")?)?;
  let jobs = ci["jobs"].as_object().ok_or("missing jobs")?;
  let kind =
    Layout::detect(jobs.contains_key("check"), jobs.contains_key("check-tests"), jobs.contains_key("check-lints"))
      .ok_or("invalid worker set")?;
  if matches!(kind, Layout::B2) {
    cargo_make::validate(&ci)?;
    base_syn(&ci)?;
  }
  crate::workflow_route::check()?;
  issue_readers(&ci, &caller)?;
  let selector = &ci["jobs"]["pr-ci-jobs"];
  let steps = selector["steps"].as_array().ok_or("missing CI selector steps")?;
  if selector.get("continue-on-error").is_some()
    || selector["timeout-minutes"] != SELECTOR_TIMEOUT_MINUTES
    || digest(&json!(&steps[steps.len().saturating_sub(4)..])) != DRAFT_READINESS
  {
    return Err("Draft routing changed in ci.yml".into());
  }
  main_cadence(&ci)?;
  quint_cadence(&ci)?;
  heavy_dispatch(&ci)?;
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
  for name in pinned_files() {
    if !Path::new(".github/workflows").join(name).is_file() {
      return Err(format!("missing {name}").into());
    }
  }
  parity(&ci)?;
  syn_scan::check()?;
  if let Some(data) = needs {
    for lane in ["tests", "lints"] {
      let raw = data[format!("check-{lane}")]["outputs"]["receipt"].as_str().ok_or("missing receipt")?;
      let record: Value = serde_json::from_str(raw)?;
      if record != lane_record(lane)? {
        return Err("incorrect producer or failed receipt".into());
      }
      let file = PathBuf::from(env::var("RUNNER_TEMP")?).join(format!("{lane}.json"));
      OpenOptions::new().write(true).create_new(true).open(file)?.write_all(raw.as_bytes())?;
    }
    check_tools::check_tools_receipt(&data, lane_record("tools")?)?;
  }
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
      main_push_concurrency(name, ci)?;
      continue;
    }
    let doc: Value = pr_signal_yaml::parse(text.as_bytes())?;
    if name == "ignored-tests.yml" {
      ignored_tests(&doc)?;
    }
    ready_job(name, &doc)?;
    main_push_concurrency(name, &doc)?;
    if name == "quint-net.yml" && digest(&doc) != QUINT_NET {
      return Err("quint-net.yml: the dispatch handoff or publication policy changed (#1349)".into());
    }
    if name == CARGO_MUTANTS_FILE && digest(&doc) != CARGO_MUTANTS_WORKFLOW {
      return Err(
        format!("{name}: the cargo-mutants shard matrix, baseline, aggregate or workflow contract changed").into(),
      );
    }
    if name == "pr-readiness.yml" {
      pr_readiness_contract(&doc)?;
    }
    if name == "ci-success.yml" {
      ci_success::check_workflow(&doc)?;
    }
    if matches!(name, "lean-verify.yml" | "pr-readiness-tests.yml") {
      ci_success::check_tag(name, &doc)?;
    }
    actions(&doc, policy).map_err(|e| format!("{name}: {e}"))?;
    app_token(name, &doc).map_err(|e| format!("{name}: {e}"))?;
    if name == "claude-review.yml" {
      claude_review::check(&doc)?;
    }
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

// ci.yml runs the heavy checks on main every hour, and a push to main runs only main-smoke.yml (#1217).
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
  let gates = &ci["jobs"]["fast-gates"];
  let smoke_shape = smoke["on"] == json!({ "push": { "branches": ["main"] } })
    && smoke.get("defaults").is_none()
    && jobs
      .as_object()
      .is_some_and(|names| names.len() == SMOKE_JOBS.len() && SMOKE_JOBS.iter().all(|name| names.contains_key(*name)))
    && SMOKE_JOBS.iter().all(|name| pooled(&jobs[*name]))
    && steps_match(&jobs["build"], SMOKE_BUILD)
    && jobs["fast-gates"]["steps"] == gates["steps"]
    && jobs["fast-gates"]["env"] == gates["env"];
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

// The mbt part of quint runs on every Ready pull request and gates merging; the hourly run on main runs every part.
fn quint_cadence(ci: &Value) -> Check {
  let jobs = &ci["jobs"];
  if jobs["quint-parts"]["if"] != QUINT_PARTS_IF
    || jobs["quint"]["if"] != QUINT_IF
    || jobs["quint"]["needs"] != "quint-parts"
    || jobs["quint-parts"].get("continue-on-error").is_some()
    || jobs["quint"].get("continue-on-error").is_some()
    || !steps_match(&jobs["quint"], QUINT_STEPS)
  {
    return Err(
      "ci.yml: quint-parts and quint must run on every Ready pull request and in the hourly run on main, and \
                may not continue on error (QUINT_PARTS_IF, QUINT_IF, QUINT_STEPS)"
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

// heavy-dispatch.yml starts the hourly heavy run of main from each completed Main Smoke run, since
// GitHub delivers this repository's cron late and rarely (#1349). Its triggers, shared group,
// permissions and steps are reviewed; the hourly route itself is pinned by the routing table.
fn heavy_dispatch(ci: &Value) -> Check {
  let error = || "heavy-dispatch.yml: the hourly heavy dispatch differs from the reviewed contract (#1349)";
  let raw = fs::read(".github/workflows/heavy-dispatch.yml").map_err(|_| error())?;
  let doc: Value = pr_signal_yaml::parse(&raw).map_err(|_| error())?;
  let jobs = doc["jobs"].as_object().ok_or_else(error)?;
  let (decide, dispatch, settle) = (&doc["jobs"]["decide"], &doc["jobs"]["dispatch"], &doc["jobs"]["settle"]);
  // One group with every waiting round kept: a round reads the run the round before it started.
  if doc["concurrency"] != json!({"group":"heavy-dispatch","queue":"max","cancel-in-progress":false}) {
    return Err(
      "heavy-dispatch.yml: the rounds must share the heavy-dispatch concurrency group with queue: max, or two rounds \
       started seconds apart both start an hourly run (#1349)"
        .into(),
    );
  }
  let only =
    |job: &Value, keys: &[&str]| job.as_object().is_some_and(|job| job.keys().all(|key| keys.contains(&key.as_str())));
  let pinned = doc["on"]
    == json!({"workflow_run":{"workflows":["Main Smoke"],"types":["completed"],"branches":["main"]},
      "schedule":[{"cron":"41 * * * *"}]})
    && doc["permissions"] == json!({})
    && doc.get("env").is_none()
    && doc.get("defaults").is_none()
    && jobs.len() == 5
    && decide["if"] == "${{ github.event_name == 'schedule' || github.event.workflow_run.event == 'push' }}"
    && decide["runs-on"] == "ubuntu-latest"
    && decide["permissions"] == json!({"actions":"read","contents":"read"})
    && decide["outputs"] == json!({"due":"${{ steps.due.outputs.due }}"})
    && only(decide, &["if", "runs-on", "timeout-minutes", "permissions", "outputs", "steps"])
    && steps_match(decide, HEAVY_DECIDE)
    && dispatch["needs"] == "decide"
    && dispatch["if"] == "${{ needs.decide.outputs.due == 'true' }}"
    && dispatch["runs-on"] == "ubuntu-latest"
    && dispatch["permissions"] == json!({"actions":"write"})
    && dispatch["outputs"]
      == json!({"started":"${{ steps.ci.outputs.started }}","quint":"${{ steps.quint.outputs.quint }}","ci":"${{ steps.ci.outputs.ci }}"})
    && only(dispatch, &["needs", "if", "runs-on", "timeout-minutes", "permissions", "outputs", "steps"])
    && steps_match(dispatch, HEAVY_DISPATCH)
    && digest(&doc["jobs"]["notify-quint"]) == HEAVY_NOTIFY[0]
    && digest(&doc["jobs"]["notify-ci"]) == HEAVY_NOTIFY[1]
    && settle["needs"] == "dispatch"
    && settle["if"] == "${{ !cancelled() && needs.dispatch.outputs.started == 'true' }}"
    && settle["runs-on"] == "ubuntu-latest"
    && settle["permissions"] == json!({"actions":"read","contents":"read"})
    && only(settle, &["needs", "if", "runs-on", "timeout-minutes", "permissions", "steps"])
    && steps_match(settle, HEAVY_SETTLE);
  if !pinned {
    return Err(error().into());
  }
  // The decision recognises the hourly run by its name, and the dispatch needs each workflow to accept it.
  let text = |value: &Value| value.as_str().map(|s| s.split_whitespace().collect::<Vec<_>>().join(" "));
  let expected = CI_RUN_NAME.split_whitespace().collect::<Vec<_>>().join(" ");
  if text(&ci["run-name"]).as_deref() != Some(expected.as_str()) {
    return Err("ci.yml: run-name differs from CI_RUN_NAME, which xtask heavy-due reads (#1349)".into());
  }
  let hourly = &ci["on"]["workflow_dispatch"]["inputs"]["hourly"];
  if hourly["type"] != "boolean" || hourly["default"] != false {
    return Err("ci.yml: the hourly dispatch input is missing or not a boolean that defaults to false (#1349)".into());
  }
  for name in ["lean-verify.yml", "quint-verify.yml"] {
    let doc: Value = pr_signal_yaml::parse(&fs::read(Path::new(".github/workflows").join(name))?)?;
    let inputs = doc["on"]["workflow_dispatch"]["inputs"].as_object();
    let required = inputs.into_iter().flatten().any(|(_, input)| input["required"] == true);
    if doc["on"].get("workflow_dispatch").is_none() || required {
      return Err(format!("{name}: heavy-dispatch.yml cannot dispatch it without inputs (#1349)").into());
    }
    // Quint Verify is dispatched without a spec, and only an empty spec selects the hourly shards.
    if name == "quint-verify.yml"
      && (doc["on"]["workflow_dispatch"]["inputs"]["spec"]["default"] != ""
        || text(&doc["jobs"]["quint-verify-hourly"]["if"]).as_deref() != Some(QUINT_VERIFY_HOURLY_IF))
    {
      return Err(
        "quint-verify.yml: a dispatch without a spec no longer starts the hourly shards, which heavy-dispatch.yml \
         relies on (#1349)"
          .into(),
      );
    }
  }
  if !Path::new(".github/workflows/quint-net.yml").is_file() {
    return Err("missing quint-net.yml".into());
  }
  let smoke: Value = pr_signal_yaml::parse(&fs::read(".github/workflows/main-smoke.yml")?)?;
  if smoke["name"] != "Main Smoke" {
    return Err("main-smoke.yml: heavy-dispatch.yml starts on a workflow named Main Smoke (#1349)".into());
  }
  Ok(())
}

// A push to main must never end as cancelled: GitHub keeps one pending run per concurrency group (#1217).
fn main_push_concurrency(name: &str, doc: &Value) -> Check {
  let on = &doc["on"];
  let pushes_main = match on {
    | Value::String(event) => event == "push",
    | Value::Array(events) => events.iter().any(|event| event == "push"),
    | _ => on.get("push").is_some_and(|push| push["branches"].as_array().is_none_or(|b| b.iter().any(|b| b == "main"))),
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
    if on != &json!({"push":{"branches":["main"]},"schedule":[{"cron":"47 2 * * *"}],"workflow_dispatch":null})
      || doc["permissions"] != json!({"contents":"read"})
      || doc.get("env").is_some()
      || doc.get("defaults").is_some()
      || doc["concurrency"]
        != json!({"group":"${{ github.event_name == 'push' && format('sonarqube-cloud-push-{0}', github.sha) || format('sonarqube-cloud-{0}', github.ref) }}","cancel-in-progress":false})
      || scan["env"] != json!({"HAS_TOKEN":"${{ secrets.SONAR_TOKEN != '' }}"})
      || !scan.as_object().is_some_and(|job| {
        job.keys().all(|key| matches!(key.as_str(), "runs-on" | "timeout-minutes" | "env" | "steps"))
      })
      || !steps_match(scan, SONAR)
    {
      return false;
    }
  } else if name == "quint-verify.yml" {
    // Quint Verify runs on main only: its two crons and a manual run (owner decision of 2026-12-19).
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
    if name == "ci.yml" && matches!(id.as_str(), "check" | "check-tests" | "check-lints" | "check-tools") {
      continue;
    }
    if name == "lean-verify.yml" && id == "veil-verify" {
      continue;
    }
    if expected.is_none() && crate::workflow_route::job_uses_hosted_runner_only(job) {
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

fn normalize(words: &[String]) -> Vec<String> {
  let mut out = vec![];
  let mut it = words.iter();
  while let Some(word) = it.next() {
    match word.as_str() {
      | "-j" => {
        it.next();
      },
      | "--locked" | "--quiet" => (),
      | value if value.strip_prefix("-j").is_some_and(|s| s.parse::<usize>().is_ok()) => (),
      | _ => out.push(word.clone()),
    }
  }
  out
}

// The isolated copy of check_pr.sh sees only recorders for build tools and script interpreters.
fn record(tool: &str, args: &[String]) -> Check {
  let first = args.first().map(String::as_str).unwrap_or("");
  let mut log = OpenOptions::new().append(true).open(env::var("WORKFLOW_CALLS")?)?;
  let mut cargo = args;
  match tool {
    | "git" if first == "grep" => return Err("no suppression comments".into()),
    | "git" => println!("{}", "0".repeat(40)),
    | "rustup" => println!("thumbv7em-none-eabihf"),
    | "jq" => println!("/bin/sh"),
    | "python3" => {
      if first.ends_with("select_check_pr_jobs.py") {
        println!("{}", SELECTED.join(" "));
      }
      if first.ends_with("check_workflows_check_pr.py") {
        return Err("not listed".into());
      }
      writeln!(log, "{first}")?;
      if !first.ends_with("mbt_test_selection.py") {
        return Ok(());
      }
      let Some(i) = args.iter().position(|s| s == "--") else { return Ok(()) };
      cargo = args.get(i + 2..).ok_or("invalid MBT wrapper")?;
    },
    | "cargo" => {
      if first == "tree" && !args.iter().any(|s| s == "--no-default-features" || s == "-i") {
        println!("fraktor-actor-adaptor-std");
      }
    },
    | _ => (),
  }
  if matches!(tool, "cargo" | "python3") {
    writeln!(log, "{}\tcargo {}", env::var("RUSTFLAGS").unwrap_or_default(), normalize(cargo).join(" "))?;
  }
  Ok(())
}

fn local_calls() -> Result<String, Box<dyn Error>> {
  let tmp = tempdir()?;
  let root = tmp.path();
  let scripts = root.join("scripts");
  let bin = root.join("bin");
  fs::create_dir(&scripts)?;
  fs::create_dir(&bin)?;
  fs::create_dir_all(root.join("crates/fraktor-actor"))?;
  fs::copy("scripts/check_pr.sh", scripts.join("check_pr.sh"))?;
  fs::copy("scripts/syn_check.sh", scripts.join("syn_check.sh"))?;
  for file in
    ["check_fast_gates.sh", "syn_check_at_base.sh", "select_formal_targets.py", "check_cargo_deny_licenses.py"]
  {
    fs::write(scripts.join(file), "")?;
  }
  for tool in ["git", "cargo", "python3", "jq", "rustup", "rustc", "arm-linux-gnueabi-gcc", "qemu-arm"] {
    let file = bin.join(tool);
    fs::write(&file, format!("#!/bin/sh\nexec \"$XTASK\" check-workflows --record {tool} \"$@\"\n"))?;
    #[cfg(unix)]
    fs::set_permissions(file, Permissions::from_mode(0o755))?;
  }
  let log = root.join("calls");
  fs::write(&log, "")?;
  let output = Command::new("bash")
    .args(["scripts/check_pr.sh", "--all"])
    .current_dir(root)
    .env_clear()
    .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
    .env("HOME", root)
    .env("CI", "true")
    .env("XTASK", env::current_exe()?)
    .env("WORKFLOW_CALLS", &log)
    .output()?;
  if !output.status.success() {
    return Err(format!("check_pr dry run failed: {}", String::from_utf8_lossy(&output.stderr)).into());
  }
  Ok(fs::read_to_string(log)?)
}

fn compare_line(line: &str, flags: &str, log: &str, scripts: bool) -> Check {
  let line = line.trim();
  if line.starts_with('#') {
    return Ok(());
  }
  if scripts {
    for (offset, interpreter) in line.match_indices("python3") {
      let rest = &line[offset + interpreter.len()..];
      if !rest.starts_with(char::is_whitespace) {
        continue;
      }
      let token = rest.split_whitespace().next().ok_or("missing script")?;
      let name = token.split([';', '|', '&', ')']).next().ok_or("missing script")?;
      if name.ends_with(".py") && name != "scripts/report_qnt_gaps.py" && !log.lines().any(|s| s == name) {
        return Err(format!("missing local script {name}").into());
      }
    }
  }
  if !line.contains("cargo ") {
    return Ok(());
  }
  let text = line.replace("$(", " ").replace(" 2>&1", " ");
  let words = shlex::split(&text).ok_or_else(|| format!("invalid cargo line {line}"))?;
  for (i, word) in words.iter().enumerate() {
    if word != "cargo" {
      continue;
    }
    let end = words[i..]
      .iter()
      .position(|w| matches!(w.as_str(), "|" | "||" | "&&" | ";" | ")" | ">" | "<"))
      .map_or(words.len(), |n| n + i);
    let mut command = normalize(&words[i..end]).join(" ");
    if command == "cargo fmt --check" {
      command = "cargo fmt --all -- --check".into()
    }
    if command
      == "cargo test --manifest-path scripts/issue-263/irq-model/Cargo.toml --target armv5te-unknown-linux-gnueabi"
    {
      continue;
    }
    let effective = words[..i]
      .iter()
      .rev()
      .take_while(|w| w.contains('='))
      .find_map(|w| w.strip_prefix("RUSTFLAGS="))
      .unwrap_or(flags);
    let expected = format!("{effective}\t{command}");
    if !log.lines().any(|call| matches_call(&expected, call)) {
      return Err(format!("missing local command {expected}").into());
    }
  }
  Ok(())
}

fn matches_call(expected: &str, call: &str) -> bool {
  let Some((flags, cmd)) = expected.split_once('\t') else { return false };
  let Some((actual, args)) = call.split_once('\t') else { return false };
  flags == actual
    && args.split_whitespace().count() == cmd.split_whitespace().count()
    && cmd.split_whitespace().zip(args.split_whitespace()).all(|(a, b)| a == b || a.contains('$'))
}

fn parity(ci: &Value) -> Check {
  let selected = Command::new("python3").args(["scripts/select_check_pr_jobs.py", "--scope", "all"]).output()?;
  let names = String::from_utf8(selected.stdout)?;
  if !selected.status.success()
    || names.split_whitespace().collect::<BTreeSet<_>>() != SELECTED.iter().copied().collect()
  {
    return Err("local job selector differs from workflow inventory".into());
  }
  let log = local_calls()?;
  for name in LOCAL.iter().chain(SELECTED).chain(["check-tests", "check-lints", "check-tools"].iter()) {
    let job = &ci["jobs"][*name];
    for step in job["steps"].as_array().into_iter().flatten() {
      let Some(run) = step["run"].as_str() else { continue };
      // Only the exact B2 steps already matched against the reviewed contract are CI-only.
      if matches!(*name, "check-tests" | "check-lints" | "check-tools" | "check")
        && ci["jobs"].get("check-tests").is_some()
        && run.starts_with("cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- ")
      {
        continue;
      }
      let flags = [step, job, ci].iter().find_map(|scope| scope["env"]["RUSTFLAGS"].as_str()).unwrap_or("");
      for line in run.replace("\\\n", " ").lines() {
        compare_line(line, flags, &log, SELECTED.contains(name) || *name == "no-std-reentry")?;
      }
    }
  }
  Ok(())
}

fn ignored_tests(doc: &Value) -> Check {
  let steps = doc["jobs"]["run"]["steps"].as_array().ok_or("ignored-tests.yml: missing run steps")?;
  for &(step, condition, command) in IGNORED_TESTS {
    let mut named = steps.iter().filter(|s| s["name"] == step);
    let Some(target) = named.next().filter(|s| s["run"] == command && named.next().is_none()) else {
      return Err(format!("ignored-tests.yml: {step} requires cargo test --no-fail-fast").into());
    };
    if target.get("if") != condition.map(Value::from).as_ref() {
      return Err(format!("ignored-tests.yml: {step} has an unexpected condition").into());
    }
    if target.get("continue-on-error").is_some() {
      return Err(format!("ignored-tests.yml: {step} must propagate failures").into());
    }
  }
  Ok(())
}
