// SPDX-License-Identifier: Apache-2.0
#[cfg(unix)]
use std::os::unix::fs::symlink;
use std::{
  fs,
  path::{Path, PathBuf},
  process::Command,
  sync::OnceLock,
};

use serde_json::{json, Value};
use workflows_domain::{contract::pinned_files, LINTS, TESTS};

const CI: &str = include_str!("../../../.github/workflows/ci.yml");
const CALLER: &str = include_str!("../../../.github/workflows/main-pr-ci.yml");
// A push to main still starts PR readiness tests, so the push-group scenarios mutate it (#1217).
const READINESS: &str = include_str!("../../../.github/workflows/pr-readiness-tests.yml");
const SMOKE: &str = include_str!("../../../.github/workflows/main-smoke.yml");
const MAKEFILE: &str = include_str!("../../../Makefile.toml");
const MAKERS_INSTALLER: &str = include_str!("../../../.github/actions/cargo-make/action.yml");
const MAKERS_RUN: &str = "        run: makers ci-check-workflows-download\n";
const DECLARED_FIXTURES: &str = "quint declared fixtures match the specs";
const DECLARED_FIXTURES_IF: &str =
  "${{ matrix.part == 'fixtures' || (github.event_name == 'pull_request' && matrix.part == 'mbt') }}";

fn xtask_binary() -> PathBuf {
  static BINARY: OnceLock<PathBuf> = OnceLock::new();
  BINARY
    .get_or_init(|| {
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
    .clone()
}

fn cli(root: &Path) -> Command {
  let mut command = Command::new(xtask_binary());
  command
    .current_dir(root)
    .arg("check-workflows")
    .env("RUNNER_TEMP", root)
    .env("GITHUB_EVENT_NAME", "merge_group")
    .env("GITHUB_RUN_ID", "321")
    .env("GITHUB_RUN_ATTEMPT", "1")
    .env("GITHUB_SHA", "a".repeat(40));
  command
}

fn producer(root: &Path, lane: &str) -> String {
  let dest = root.join(lane);
  fs::write(&dest, "").unwrap();
  let mut outcomes = json!({});
  for id in if lane == "tests" { TESTS } else { LINTS } {
    outcomes[*id] = json!({"outcome":"success"});
  }
  let mut cmd = cli(root);
  cmd.args(["--receipt", lane]).env("GITHUB_OUTPUT", &dest);
  let refused = cmd.env("CHECK_STEPS", "{}").output().unwrap();
  let first = if lane == "tests" { TESTS[0] } else { LINTS[0] };
  assert_eq!(
    (refused.status.code(), String::from_utf8_lossy(&refused.stderr).lines().next()),
    (Some(1), Some(format!("missing success for {first}").as_str())),
    "{lane} receipt must refuse a step without success"
  );
  assert!(cmd.env("CHECK_STEPS", outcomes.to_string()).status().unwrap().success());
  fs::read_to_string(dest).unwrap().trim().strip_prefix("receipt=").unwrap().to_owned()
}

fn mutate(s: &mut String, from: &str, to: &str) {
  assert!(s.contains(from), "{from}");
  *s = s.replacen(from, to, 1);
}

fn makers_case(case: &str, ci: &mut String, makefile: &mut String, installer: &mut String) -> &'static str {
  match case {
    | "make-script" => {
      mutate(makefile, "command = \"cargo\"", "command = \"cargo\"\nscript = [\"echo fallback\"]");
      "Makefile.toml: expected only the reviewed config and ci-check-workflows-download and cargo-mutants tasks"
    },
    | "make-core" => {
      mutate(makefile, "skip_core_tasks = true", "skip_core_tasks = false");
      "Makefile.toml: set skip_core_tasks = true"
    },
    | "make-workspace" => {
      mutate(makefile, "default_to_workspace = false", "default_to_workspace = true");
      "Makefile.toml: set default_to_workspace = false"
    },
    | "make-shell" | "make-no-command" => {
      let replacement = if case == "make-shell" { "command = \"sh\"\n" } else { "" };
      mutate(makefile, "command = \"cargo\"\n", replacement);
      "Makefile.toml: ci-check-workflows-download must run cargo"
    },
    | "make-rebound" | "make-substitution" | "make-dropped-flag" => {
      let (from, to) = match case {
        | "make-rebound" => ("\"check-workflows\", \"--download\"", "\"check-inventory\""),
        | "make-substitution" => ("\"--download\"", "\"${MODE}\""),
        | _ => ("\"--locked\", ", ""),
      };
      mutate(makefile, from, to);
      "Makefile.toml: ci-check-workflows-download must keep the reviewed ordered cargo arguments"
    },
    | "make-latest" => {
      mutate(installer, "6c3978a857c9507ec944b7300ad27b70bed06154", "v4.0.0");
      ".github/actions/cargo-make/action.yml: expected the reviewed makers installer"
    },
    | "make-working-directory" => {
      mutate(ci, "\njobs:\n", "\ndefaults:\n  run:\n    working-directory: tools/xtask\n\njobs:\n");
      "ci.yml: check-tests must run makers from the repository root with the default shell"
    },
    | "make-second-command" | "make-spacing" | "make-no-run" | "make-swallowed-failure" => {
      let replacement = match case {
        | "make-second-command" => {
          "        run: |\n          makers ci-check-workflows-download\n          echo fallback\n"
        },
        | "make-spacing" => "        run: makers  ci-check-workflows-download\n",
        | "make-no-run" => "        uses: ./.github/actions/cargo-make\n",
        | _ => "        continue-on-error: true\n        run: makers ci-check-workflows-download\n",
      };
      mutate(ci, MAKERS_RUN, replacement);
      "expected reviewed step: Download nextest archive"
    },
    | _ => panic!("unmapped makers state {case}"),
  }
}

fn replay(root: &Path, case: &str) -> bool {
  let mut ci = CI.to_owned();
  let mut caller = CALLER.to_owned();
  let mut readiness = READINESS.to_owned();
  let mut smoke = SMOKE.to_owned();
  let mut makefile = MAKEFILE.to_owned();
  let mut installer = MAKERS_INSTALLER.to_owned();
  let mut makers_fault = None;
  let mut cmd = cli(root);
  match case {
    | "valid" => (),
    | "missing" => mutate(&mut ci, "        run: cargo fmt --check\n", ""),
    | "cache" => mutate(&mut ci, "refs/heads/main' }}", "refs/heads/dev' }}"),
    | "tag" => mutate(&mut ci, "d23441a48e516b6c34aea4fa41551a30e30af803", "v6"),
    | "pr" => mutate(&mut ci, "\"fraktor-pr\"", "\"fraktor-mq\""),
    | "mq" => mutate(&mut ci, "\"fraktor-mq\"", "\"fraktor-pr\""),
    | "fork" => mutate(&mut ci, "head.repo.full_name == github.repository", "head.repo.full_name != github.repository"),
    | "gate" => mutate(&mut caller, "needs.ci.outputs.full-check", "needs.ci.outputs.quint-ran"),
    | "outputs" => mutate(&mut ci, "jobs.check.outputs.last-step-result", "jobs.check.result"),
    | "needs" => mutate(&mut ci, "    needs: pr-ci-jobs", "    needs: []"),
    | "guard" => mutate(&mut ci, "pr-ci-jobs\n    if: ${{ !cancelled()", "pr-ci-jobs\n    if: ${{ always()"),
    | "duplicate" => mutate(
      &mut ci,
      "      - name: cargo fmt",
      "      - name: cargo fmt\n        run: cargo fmt --check\n      - name: cargo fmt",
    ),
    | "skip" => mutate(&mut ci, "      - name: cargo clippy\n", "      - name: cargo clippy\n        if: false\n"),
    | "unguarded" => mutate(&mut readiness, "\nconcurrency:\n", "\nx-concurrency:\n"),
    | "unsharded" => mutate(
      &mut readiness,
      "format('pr-readiness-tests-push-{0}', github.sha)",
      "'pr-readiness-tests-push'",
    ),
    | "cancelling" => mutate(&mut readiness, "cancel-in-progress: false", "cancel-in-progress: true"),
    | "regrouped" => mutate(
      &mut readiness,
      "format('pr-readiness-tests-push-{0}', github.sha)",
      "format('pr-readiness-tests-main-{0}', github.sha)",
    ),
    | "heavy-push" => mutate(
      &mut ci,
      "  schedule:\n    - cron: '17 0-2,4-23 * * *'",
      "  push:\n    branches: [main]\n  schedule:\n    - cron: '17 0-2,4-23 * * *'",
    ),
    | "unscheduled" => mutate(&mut ci, "cron: '17 0-2,4-23 * * *'", "cron: '17 */6 * * *'"),
    | "bloated" => mutate(
      &mut smoke,
      "        run: cargo test --locked --workspace --no-run\n",
      "        run: cargo test --locked --workspace --no-run\n      - run: cargo test --locked --workspace\n",
    ),
    | "smoke-unsharded" => mutate(&mut smoke, "format('main-smoke-{0}', github.sha)", "'main-smoke'"),
    | "cm-workflow" => (),
    | "cancelled" | "late" | "lost" | "failed" | "reentrant" | "complete" => {
      let tests = producer(root, "tests");
      let lints = producer(root, "lints");
      let mut data = json!({"check-tests":{"result":"success","outputs":{"receipt":tests}},
 "check-lints":{"result":"success","outputs":{"receipt":lints}}});
      match case {
        | "cancelled" => data["check-tests"]["result"] = json!("cancelled"),
        | "late" => data["check-lints"]["result"] = json!("cancelled"),
        | "lost" => data["check-tests"]["outputs"] = json!({}),
        | "failed" => data["check-lints"]["result"] = json!("failure"),
        | "reentrant" => data["check-lints"]["outputs"]["receipt"] = json!(tests),
        | _ => (),
      }
      cmd.arg("--needs").env("CHECK_NEEDS", data.to_string());
    },
    | case if case.starts_with("make-") => {
      makers_fault = Some(makers_case(case, &mut ci, &mut makefile, &mut installer));
    },
    | _ => panic!("unmapped Quint state {case}"),
  }
  let actions = root.join(".github/actions/cargo-make");
  fs::create_dir_all(&actions).unwrap();
  fs::write(actions.join("action.yml"), installer).unwrap();
  fs::write(root.join("Makefile.toml"), makefile).unwrap();
  fs::write(root.join(".github/workflows/ci.yml"), ci).unwrap();
  fs::write(root.join(".github/workflows/main-pr-ci.yml"), caller).unwrap();
  for file in pinned_files() {
    if matches!(file, "ci.yml" | "main-pr-ci.yml") {
      continue;
    }
    fs::copy(
      Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.github/workflows").join(file),
      root.join(".github/workflows").join(file),
    )
    .unwrap();
  }
  if case == "cm-workflow" {
    let path = root.join(".github/workflows/cargo-mutants.yml");
    let original = fs::read_to_string(&path).unwrap();
    let changed = original.replacen("fail-fast: false", "fail-fast: true", 1);
    assert_ne!(original, changed);
    fs::write(path, changed).unwrap();
  }
  fs::write(root.join(".github/workflows/pr-readiness-tests.yml"), readiness).unwrap();
  fs::write(root.join(".github/workflows/main-smoke.yml"), smoke).unwrap();
  #[cfg(unix)]
  symlink(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts"), root.join("scripts")).unwrap();
  let result = cmd.output().unwrap();
  if !result.status.success() {
    eprintln!("{case}: {}", String::from_utf8_lossy(&result.stderr))
  }
  assert!(matches!(result.status.code(), Some(0 | 1)));
  let diagnostic = match case {
    | "unguarded" => Some("pr-readiness-tests.yml: a push to main starts it without a concurrency block (#1217)"),
    | "unsharded" => Some(
      "pr-readiness-tests.yml: the concurrency group of a push to main lacks github.sha, so a newer push replaces the pending \
       run (#1217)",
    ),
    | "cancelling" => {
      Some("pr-readiness-tests.yml: cancel-in-progress is not in MAIN_PUSH_CANCEL and can cancel a push run on main (#1217)")
    },
    | "regrouped" => {
      Some("pr-readiness-tests.yml: the concurrency group of a push to main differs from MAIN_PUSH_GROUPS (#1217)")
    },
    | "heavy-push" => Some("ci.yml: the heavy checks start on a push to main; only main-smoke.yml may (#1217)"),
    | "unscheduled" => Some("ci.yml: the heavy checks lack the hourly HEAVY_SCHEDULE and the daily PLATFORM_SCHEDULE (#1217)"),
    | "bloated" => Some("main-smoke.yml: the smoke test must run only the build and the fast gates, on the self-hosted fraktor-pr pool, on a push to main (#1217)"),
    | "smoke-unsharded" => Some(
      "main-smoke.yml: the concurrency group of a push to main lacks github.sha, so a newer push replaces the pending \
       run (#1217)",
    ),
    | "cm-workflow" => Some(
      "cargo-mutants.yml: the cargo-mutants shard matrix, baseline, aggregate or workflow contract changed",
    ),
    | _ => makers_fault,
  };
  if let Some(diagnostic) = diagnostic {
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(stderr.lines().any(|line| line == diagnostic), "{case} names its fault {diagnostic:?}: {stderr}");
  }
  result.status.success()
}

fn int(value: &Value) -> u64 {
  value["#bigint"].as_str().unwrap().parse().unwrap()
}

/// Writes the shard artifacts the trace's `cargo` input names, in the shape cargo-mutants 27.1.0
/// writes them, and runs the real aggregate with the trace's job results.
fn cargo_replay(root: &Path, cargo: &Value) -> (bool, String) {
  let shards_dir = root.join("cargo-mutants-shards");
  for artifact in cargo["artifacts"].as_array().unwrap() {
    let dir = shards_dir.join(format!("cargo-mutants-shard-{}", int(&artifact["dir"])));
    fs::create_dir_all(dir.join("mutants.out")).unwrap();
    fs::write(dir.join("shard.txt"), format!("{}/{}\n", int(&artifact["index"]), int(&artifact["count"]))).unwrap();
    fs::write(dir.join("exit-code.txt"), format!("{}\n", int(&artifact["exit"]))).unwrap();
    let mutant = |n: u64| json!({"name": format!("mutant {n}")});
    let listed: Vec<Value> = (0..int(&artifact["listed"])).map(mutant).collect();
    fs::write(dir.join("mutants.out/mutants.json"), Value::Array(listed).to_string()).unwrap();
    if artifact["outcomes"].as_bool().unwrap() {
      let entries: Vec<Value> =
        (0..int(&artifact["entries"])).map(|n| json!({"scenario": {"Mutant": mutant(n)}})).collect();
      let outcomes = json!({
        "outcomes": entries,
        "total_mutants": int(&artifact["total"]),
        "caught": int(&artifact["caught"]),
        "missed": int(&artifact["missed"]),
        "timeout": int(&artifact["timeout"]),
        "unviable": int(&artifact["unviable"]),
        "success": 0,
      });
      fs::write(dir.join("mutants.out/outcomes.json"), outcomes.to_string()).unwrap();
    }
  }
  let output = Command::new(xtask_binary())
    .args(["cargo-mutants", "aggregate"])
    .current_dir(root)
    .env_remove("GITHUB_STEP_SUMMARY")
    .env("CARGO_MUTANTS_BASELINE_RESULT", cargo["baseline"].as_str().unwrap())
    .env("CARGO_MUTANTS_SHARDS_RESULT", cargo["shards"].as_str().unwrap())
    .env("CARGO_MUTANTS_SHARDS", int(&cargo["expected"]).to_string())
    .env("CARGO_MUTANTS_SHARDS_DIR", &shards_dir)
    .output()
    .unwrap();
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert!(matches!(output.status.code(), Some(0 | 1)), "{stderr}");
  let fault = if output.status.success() { "none".to_owned() } else { stderr.lines().last().unwrap_or("").to_owned() };
  (output.status.success(), fault)
}

/// Runs the real baseline and plan steps with the trace's inputs, and returns whether the shards
/// may start and what was printed: the per-mutant timeout, or the one error line. The baseline runs
/// in an empty directory, so a filter it accepts fails only later, at the missing kernel manifest.
fn plan_replay(root: &Path, plan: &Value) -> (bool, String) {
  let mbt = plan["mbt"].as_bool().unwrap().to_string();
  let filter = match plan["filter"].as_str().unwrap() {
    | "option" => "--help",
    | "name" => "kernel",
    | _ => "",
  };
  let baseline = Command::new(xtask_binary())
    .args(["cargo-mutants", "baseline"])
    .current_dir(root)
    .env_remove("GITHUB_OUTPUT")
    .env("CARGO_MUTANTS_MBT", &mbt)
    .env("CARGO_MUTANTS_TEST_FILTER", filter)
    .output()
    .unwrap();
  let refused = String::from_utf8_lossy(&baseline.stderr).lines().last().unwrap_or("").to_owned();
  if refused.starts_with("cargo-mutants baseline:") {
    return (false, refused);
  }
  let output = Command::new(xtask_binary())
    .args(["cargo-mutants", "plan"])
    .current_dir(root)
    .env_remove("GITHUB_OUTPUT")
    .env("CARGO_MUTANTS_MBT", &mbt)
    .env("FRAKTOR_TEST_TIME_FACTOR", int(&plan["factor"]).to_string())
    .env("CARGO_MUTANTS_BASELINE_PASSED", int(&plan["passed"]).to_string())
    .env("CARGO_MUTANTS_BASELINE_SECS", int(&plan["secs"]).to_string())
    .env("CARGO_MUTANTS_MUTANTS", int(&plan["mutants"]).to_string())
    .env("CARGO_MUTANTS_SHARDS", int(&plan["shards"]).to_string())
    .output()
    .unwrap();
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert!(matches!(output.status.code(), Some(0 | 1)), "{stderr}");
  if output.status.success() {
    (true, String::from_utf8_lossy(&output.stdout).trim_end().to_owned())
  } else {
    (false, stderr.lines().last().unwrap_or("").to_owned())
  }
}

/// Replaces one state's `cargo` input with another state's, to show the replay diverges.
fn masked<'a>(states: &'a [Value], case: &str, mask: Option<(&str, &str)>, var: &str) -> &'a Value {
  let source = mask.filter(|(fault, _)| *fault == case).map_or(case, |(_, replacement)| replacement);
  &states.iter().find(|state| state["scenario"] == source).unwrap()[var]
}

fn compare(mask: Option<(&str, &str)>) -> Result<(), usize> {
  let trace: Value = serde_json::from_str(include_str!("workflows_policy.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 68);
  for (index, state) in states.iter().enumerate() {
    let case = state["scenario"].as_str().unwrap();
    let root = tempfile::tempdir().unwrap();
    fs::create_dir_all(root.path().join(".github/workflows")).unwrap();
    let (actual, observed, expected) = if case.starts_with("cm-") && case != "cm-workflow" {
      let (accepted, fault) = cargo_replay(root.path(), masked(states, case, mask, "cargo"));
      (accepted, Some(fault), state["fault"].as_str().unwrap().to_owned())
    } else if case.starts_with("cp-") {
      let (accepted, printed) = plan_replay(root.path(), masked(states, case, mask, "plan"));
      let expected = match state["planned"].as_str().unwrap() {
        | "none" => format!("timeout={}", int(&state["timeout"])),
        | fault => fault.to_owned(),
      };
      (accepted, Some(printed), expected)
    } else {
      let effective = mask.filter(|(fault, _)| *fault == case).map_or(case, |(_, replacement)| replacement);
      (replay(root.path(), effective), None, String::new())
    };
    if actual != state["accepted"].as_bool().unwrap() {
      return Err(index);
    }
    if observed.is_some_and(|observed| observed != expected) {
      return Err(index);
    }
  }
  Ok(())
}

fn selector(repo: &Path, script: &str, args: &[&str]) -> String {
  let output =
    Command::new("python3").current_dir(repo).arg(script).args(args).env_remove("GITHUB_OUTPUT").output().unwrap();
  assert_eq!(output.status.code(), Some(0), "{script} {args:?}: {}", String::from_utf8_lossy(&output.stderr));
  String::from_utf8(output.stdout).unwrap()
}

fn declared_fixture_routes() {
  let ci: Value = pr_signal_yaml::parse(CI.as_bytes()).unwrap();
  let steps = ci["jobs"]["quint"]["steps"].as_array().unwrap();
  let checks: Vec<_> = steps.iter().enumerate().filter(|(_, step)| step["name"] == DECLARED_FIXTURES).collect();
  let [(index, check)] = checks.as_slice() else {
    panic!("expected one declared fixture check in the Quint job, found {}", checks.len());
  };
  let setup = steps[..*index].iter().find(|step| step["uses"] == "./.github/actions/workspace-rust").unwrap();
  assert_eq!(setup["if"], "matrix.part == 'mbt' || matrix.part == 'fixtures'", "Rust setup for the fixture shards");
  assert_eq!(check["if"], DECLARED_FIXTURES_IF, "declared fixture event routing");
  assert_eq!(
    check["env"],
    json!({"QUINT_SHARD": "${{ matrix.shard }}", "QUINT_SHARDS": "${{ matrix.shards }}"}),
    "declared fixture shard arguments",
  );
  assert_eq!(
    check["run"],
    r#"cargo run --locked -j2 --manifest-path tools/xtask/Cargo.toml -p xtask -- quint-fixtures --check "--shard=$QUINT_SHARD/$QUINT_SHARDS""#,
    "required freshness command",
  );

  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
  for (event, base, input, part) in [
    ("pull_request", "main", Some("quint-fixtures/stream_byte_reader_le.json"), "mbt"),
    ("pull_request", "main", Some("tools/xtask/xtask/src/quint_fixtures.rs"), "mbt"),
    ("schedule", "", None, "fixtures"),
    ("workflow_dispatch", "", None, "fixtures"),
  ] {
    if let Some(path) = input {
      let selected =
        selector(&repo, "scripts/select_pr_ci_jobs.py", &["--event", event, "--base-ref", base, "--files", path]);
      let selected: Value = serde_json::from_str(&selected).unwrap();
      assert_eq!(selected["docs-only"].as_bool(), Some(false), "{path} must reach the Quint job");
    }
    let output = selector(&repo, "scripts/ci_quint_parts.py", &["--event", event, "--base-ref", base]);
    let matrix: Vec<Value> =
      serde_json::from_str(output.lines().find_map(|line| line.strip_prefix("matrix=")).unwrap()).unwrap();
    let shards: Vec<_> = matrix
      .iter()
      .filter(|entry| entry["part"] == part)
      .map(|entry| (entry["shard"].as_u64().unwrap(), entry["shards"].as_u64().unwrap()))
      .collect();
    assert_eq!(shards, [(1, 3), (2, 3), (3, 3)], "{event} {input:?} must check every {part} shard once");
    eprintln!("{event} {input:?}: {part} {shards:?}");
  }
}

#[test]
fn workflow_policy() {
  assert_eq!(compare(None), Ok(()));
  declared_fixture_routes();
}

#[test]
fn rejects_declared_fixture_workflow_drift() {
  let trace: Value = serde_json::from_str(include_str!("workflows_policy.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  let valid = &states[0];
  let root = tempfile::tempdir().unwrap();
  fs::create_dir_all(root.path().join(".github/workflows")).unwrap();
  assert_eq!(replay(root.path(), valid["scenario"].as_str().unwrap()), valid["accepted"], "valid Quint workflow");

  let marker = format!("      - name: {DECLARED_FIXTURES}\n");
  let next = "      # Keep this step last";
  let (before, tail) = CI.split_once(&marker).unwrap();
  let (body, after) = tail.split_once(next).unwrap();
  for (scenario, replacement) in [
    ("missing", String::new()),
    ("skip", format!("{marker}{}", body.replacen(DECLARED_FIXTURES_IF, "false", 1))),
    ("failed", format!("{marker}        continue-on-error: true\n{body}")),
  ] {
    let state = states.iter().find(|state| state["scenario"] == scenario).unwrap();
    fs::write(root.path().join(".github/workflows/ci.yml"), format!("{before}{replacement}{next}{after}")).unwrap();
    let output = cli(root.path()).output().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    let reason = format!("expected reviewed step: {DECLARED_FIXTURES}");
    assert_eq!(
      (output.status.code(), output.status.success(), stderr.lines().next()),
      (Some(1), state["accepted"].as_bool().unwrap(), Some(reason.as_str())),
      "{scenario} declared fixture check drift: {stderr}",
    );
    eprintln!("{scenario}: {reason}");
  }
}

#[test]
fn rejects_lost_cancellation() {
  assert_eq!(compare(Some(("cancelled", "complete"))), Err(13));
}

#[test]
fn rejects_rebound_makers_task() {
  assert_eq!(
    compare(Some(("make-rebound", "valid"))),
    Err(31),
    "state 31 must diverge if the replay accepts a rebound download task"
  );
}

#[test]
fn rejects_cargo_mutant_missed_as_accepted() {
  assert_eq!(
    compare(Some(("cm-missed", "cm-valid"))),
    Err(54),
    "state 54 must diverge if the aggregate accepts a missed mutant"
  );
}

#[test]
fn rejects_cargo_mutant_timeout_as_missed() {
  assert_eq!(
    compare(Some(("cm-timeout", "cm-missed"))),
    Err(53),
    "state 53 must diverge if the aggregate reports a timeout as missed"
  );
}

#[test]
fn rejects_cargo_mutant_plan_over_budget_started() {
  assert_eq!(
    compare(Some(("cp-over-budget", "cp-edge-fits"))),
    Err(57),
    "state 57 must diverge if the plan starts shards that need 600s x 168 mutants"
  );
}

#[test]
fn rejects_cargo_mutant_unfiltered_mbt_started() {
  assert_eq!(
    compare(Some(("cp-unfiltered-mbt", "cp-mbt-wait"))),
    Err(64),
    "state 64 must diverge if the baseline starts an MBT run over every ignored replay"
  );
}

#[test]
fn rejects_cargo_mutant_short_mbt_timeout() {
  assert_eq!(
    compare(Some(("cp-mbt-wait", "cp-edge-fits"))),
    Err(65),
    "state 65 must diverge if an MBT run gets a timeout below its 600s wait at factor 3"
  );
}

#[test]
fn rejects_cargo_mutant_failed_shard_unnamed() {
  assert_eq!(
    compare(Some(("cm-shard-failed-rerun", "cm-valid"))),
    Err(62),
    "state 62 must diverge if the aggregate accepts a shard artifact that recorded exit 1"
  );
}

#[test]
fn rejects_cargo_mutant_all_unviable_accepted() {
  assert_eq!(
    compare(Some(("cm-all-unviable", "cm-valid"))),
    Err(56),
    "state 56 must diverge if the aggregate accepts a run whose every mutant was unviable"
  );
}

#[test]
fn rejects_cargo_mutant_shards_job_result_ignored() {
  assert_eq!(
    compare(Some(("cm-shards-failure", "cm-valid"))),
    Err(43),
    "state 43 must diverge if the aggregate accepts complete artifacts from a failed shards job"
  );
}

#[test]
fn rejects_cargo_mutant_offset_shards_summed() {
  assert_eq!(
    compare(Some(("cm-offset", "cm-valid"))),
    Err(51),
    "state 51 must diverge if the aggregate sums a short and a long shard into a balanced total"
  );
}

#[test]
fn rejects_cargo_mutant_exit_code_ignored() {
  assert_eq!(
    compare(Some(("cm-exit-mismatch", "cm-valid"))),
    Err(52),
    "state 52 must diverge if the aggregate accepts exit 2 with no missed mutant"
  );
}

#[test]
fn rejects_ignored_test_fail_fast() {
  let trace: Value = serde_json::from_str(include_str!("workflows_policy.json")).unwrap();
  let valid = &trace["states"][0];
  let root = tempfile::tempdir().unwrap();
  fs::create_dir_all(root.path().join(".github/workflows")).unwrap();
  assert_eq!(replay(root.path(), valid["scenario"].as_str().unwrap()), valid["accepted"], "valid workflow");
  let path = root.path().join(".github/workflows/ignored-tests.yml");
  let original = fs::read_to_string(&path).unwrap();
  for step in ["workspace", "kernel source tests"] {
    let marker = format!("- name: {step}\n");
    let (before, after) = original.split_once(&marker).unwrap();
    let guard = "        if: ${{ !cancelled() }}\n";
    let unguarded = after.strip_prefix(guard).unwrap_or(after);
    let mut cases = vec![
      (after.replacen(" --no-fail-fast", "", 1), "requires cargo test --no-fail-fast"),
      (format!("        if: false\n{unguarded}"), "has an unexpected condition"),
      (format!("        continue-on-error: true\n{after}"), "must propagate failures"),
    ];
    if step == "kernel source tests" {
      cases.push((unguarded.to_owned(), "has an unexpected condition"));
    }
    for (changed, diagnostic) in cases {
      fs::write(&path, format!("{before}{marker}{changed}")).unwrap();
      let output = cli(root.path()).output().unwrap();
      let reason = format!("ignored-tests.yml: {step} {diagnostic}");
      assert_eq!(
        (output.status.code(), String::from_utf8_lossy(&output.stderr).lines().next()),
        (Some(1), Some(reason.as_str())),
      );
    }
  }
}

#[test]
fn rejects_draft_routing_drift() {
  let trace: Value = serde_json::from_str(include_str!("workflows_policy.json")).unwrap();
  let valid = &trace["states"][0];
  let root = tempfile::tempdir().unwrap();
  let workflows = root.path().join(".github/workflows");
  fs::create_dir_all(&workflows).unwrap();
  assert_eq!(replay(root.path(), valid["scenario"].as_str().unwrap()), valid["accepted"], "valid workflow");
  let timeout = "timeout-minutes: 10\n    permissions:\n      contents: read\n    outputs:\n      no-std-reentry:";
  let marker = "endsWith(github.event.workflow_run.display_title, ' Ready')";
  for (file, from, to) in [
    ("ci.yml", "  pr-ci-jobs:\n", "  pr-ci-jobs:\n    continue-on-error: true\n"),
    ("ci.yml", timeout, &timeout.replacen("10", "5", 1)),
    ("ci.yml", "-p pr-readiness-domain -p xtask-domain", "-p xtask-domain"),
    ("ci.yml", "--test pr_readiness", "--test workflows"),
    ("pr-readiness-tests.yml", "  push:\n    branches: [main]", "  push:"),
    ("requirements-trace.yml", "on:\n  pull_request:", "on:\n  push:\n  pull_request:"),
    ("ledger-domain-differential.yml", "  workflow_dispatch:", "  push:\n  workflow_dispatch:"),
    ("pr-readiness-tests.yml", "github.event.pull_request.draft == false", "true"),
    ("requirements-trace.yml", ", ready_for_review", ""),
    ("ledger-domain-differential.yml", "github.event.pull_request.draft == false", "true"),
    ("codeql.yml", "github.event.pull_request.draft == false", "true"),
    ("codspeed.yml", "(github.event.pull_request.draft == false &&", "(true &&"),
    ("labeler.yml", marker, "true"),
    ("security.yml", "PR #{0} {1}", "PR #{0} [{1}]"),
    ("quint-verify.yml", "PR #{0} {1}", "PR #{0} [{1}]"),
    ("security.yml", "&& 'Draft'", "&& 'Ready'"),
    ("quint-verify.yml", "&& 'Draft'", "&& 'Ready'"),
    ("quint-result-record.yml", marker, "true"),
    ("docs-ci.yml", " && github.run_attempt == '1') }}", ") }}"),
    ("docs-ci.yml", " && github.run_attempt == '1'\n            && 'false'", "\n            && 'false'"),
  ] {
    let path = workflows.join(file);
    let original = fs::read_to_string(&path).unwrap();
    let mut changed = original.clone();
    mutate(&mut changed, from, to);
    fs::write(&path, changed).unwrap();
    let output = cli(root.path()).output().unwrap();
    let reason = format!("Draft routing changed in {file}");
    assert_eq!(
      (output.status.code(), String::from_utf8_lossy(&output.stderr).lines().next()),
      (Some(1), Some(reason.as_str())),
      "{file} accepted {to} in place of {from}"
    );
    fs::write(path, original).unwrap();
  }
}

#[test]
fn rejects_increased_cargo_parallelism() {
  let trace: Value = serde_json::from_str(include_str!("workflows_policy.json")).unwrap();
  let valid = &trace["states"][0];
  let root = tempfile::tempdir().unwrap();
  fs::create_dir_all(root.path().join(".github/workflows")).unwrap();
  assert_eq!(replay(root.path(), valid["scenario"].as_str().unwrap()), valid["accepted"], "valid workflow");
  for (command, step) in [
    ("cargo clippy -j2 --locked --manifest-path tools/xtask/Cargo.toml", "Workflow replays"),
    ("cargo test -j2 --locked --manifest-path tools/syn-check/Cargo.toml", "syn-check tests"),
    ("cargo check -j2 -p fraktor-actor", "no-test-support verify (#440)"),
  ] {
    let changed = CI.replacen(command, &command.replace("-j2", "-j3"), 1);
    fs::write(root.path().join(".github/workflows/ci.yml"), changed).unwrap();
    let output = cli(root.path()).output().unwrap();
    let reason = format!("expected reviewed step: {step}");
    assert_eq!(
      (output.status.code(), String::from_utf8_lossy(&output.stderr).lines().next()),
      (Some(1), Some(reason.as_str())),
    );
  }
}
