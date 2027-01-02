// SPDX-License-Identifier: Apache-2.0
use std::{
  env, fs,
  os::unix::fs::symlink,
  path::Path,
  process::{id, Command},
  sync::atomic::{AtomicUsize, Ordering},
  thread,
};

use sha2::{Digest, Sha256};
use tempfile::tempdir;
use workflows_domain::{
  contract::{FIRST_SHARD_IF, TOOLS_STEP_IF, XTASK_TESTS_ELSEWHERE},
  LINTS, LINTS_BUILD, SINGLE, TESTS,
};

#[path = "workflows/docs_deploy.rs"]
mod docs_deploy;
#[path = "workflows/itf_cache_fetch.rs"]
mod itf_cache_fetch;
#[path = "workflows/itf_cache_publish.rs"]
mod itf_cache_publish;
#[path = "workflows/release_notes.rs"]
mod release_notes;
#[path = "workflows/replay_pool.rs"]
mod replay_pool;

const ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../..");

#[test]
fn publish_requires_both_success_and_evidence() {
  let output = env::temp_dir().join(format!("workflow-output-{}", id()));
  fs::File::create_new(&output).unwrap();
  for outcome in ["success", "skipped", "cancelled", "failure", ""] {
    for full in ["true", "false", ""] {
      fs::write(&output, "").unwrap();
      let result = Command::new(env!("CARGO_BIN_EXE_xtask"))
        .args(["check-workflows", "--publish"])
        .env("GITHUB_OUTPUT", &output)
        .env("VERIFY_OUTCOME", outcome)
        .env("FULL_CHECK", full)
        .output()
        .unwrap();
      let expected = outcome == "success" && full == "true";
      assert_eq!(result.status.success(), expected);
      assert_eq!(fs::read_to_string(&output).unwrap(), format!("full-check={expected}\n"));
    }
  }
  fs::remove_file(output).unwrap();
}

#[test]
fn tools_receipt_requires_the_selected_syn_check_tests() {
  let output = env::temp_dir().join(format!("workflow-receipt-{}", id()));
  fs::File::create_new(&output).unwrap();
  let plan = Command::new(env!("CARGO_BIN_EXE_xtask"))
    .current_dir(ROOT)
    .args(["matrix-plan", "--github-output", "/dev/null"])
    .env("CHECK_TOOLS_SHARDS", "1")
    .output()
    .unwrap();
  let plan = String::from_utf8(plan.stdout).unwrap();
  let owners = plan.lines().find_map(|line| line.strip_prefix("check-tools-owners=")).unwrap();
  let done = ["Draft", "Readiness", "Crates", "Domains", "Shards", "Workflow", "Replays"]
    .map(|id| (id.to_owned(), serde_json::json!({"outcome":"success"})));
  let steps = serde_json::Map::from_iter(done);
  let result = Command::new(env!("CARGO_BIN_EXE_xtask"))
    .args(["check-workflows", "--receipt", "tools-1"])
    .current_dir(ROOT)
    .env("GITHUB_OUTPUT", &output)
    .env("GITHUB_EVENT_NAME", "merge_group")
    .env("GITHUB_RUN_ID", "321")
    .env("GITHUB_RUN_ATTEMPT", "1")
    .env("GITHUB_SHA", "a".repeat(40))
    .env("CHECK_STEPS", serde_json::Value::Object(steps).to_string())
    .env("CHECK_TOOLS_OWNERS", owners)
    .output()
    .unwrap();
  assert_eq!(
    (result.status.code(), String::from_utf8_lossy(&result.stderr).lines().next()),
    (Some(1), Some("missing success for SynTests")),
  );
  assert_eq!(fs::read_to_string(&output).unwrap(), "");
  fs::remove_file(output).unwrap();
}

/// The receipt that `check` records of the shards names each join of the shards' evidence, and none can be left out
/// or fail.
#[test]
fn tests_receipt_requires_every_step_that_joins_the_shards() {
  let receipt = |steps: &serde_json::Value| {
    let files = tempdir().unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_xtask"))
      .args(["check-workflows", "--receipt", "tests"])
      .env("RUNNER_TEMP", files.path())
      .env("GITHUB_EVENT_NAME", "pull_request")
      .env("GITHUB_RUN_ID", "321")
      .env("GITHUB_RUN_ATTEMPT", "1")
      .env("GITHUB_SHA", "a".repeat(40))
      .env("CHECK_STEPS", steps.to_string())
      .output()
      .unwrap();
    let error = String::from_utf8_lossy(&result.stderr).lines().next().map(str::to_owned);
    (result.status.code(), error, fs::read_to_string(files.path().join("tests.json")).ok())
  };
  let success = serde_json::json!({"outcome": "success"});
  let all = serde_json::json!({"Inventory": success, "Nextest": success, "Replays": success});
  let (code, error, written) = receipt(&all);
  assert_eq!((code, error), (Some(0), None));
  let written: serde_json::Value = serde_json::from_str(&written.unwrap()).unwrap();
  assert_eq!(written["steps"], serde_json::json!(["Inventory", "Nextest", "Replays"]));
  for step in ["Inventory", "Nextest", "Replays"] {
    let mut missing = all.clone();
    missing.as_object_mut().unwrap().remove(step);
    let mut failed = all.clone();
    failed[step] = serde_json::json!({"outcome": "failure", "conclusion": "success"});
    for steps in [missing, failed] {
      assert_eq!(receipt(&steps), (Some(1), Some(format!("missing success for {step}")), None));
    }
  }
}

/// Builds both lane receipts as `event` and runs `check-verify` on them; returns exit code, stdout
/// and stderr.
fn verify_as(event: &str, reference: &str) -> (Option<i32>, String, String) {
  let dir = tempdir().unwrap();
  let xtask = |args: &[&str]| {
    let mut command = Command::new(env!("CARGO_BIN_EXE_xtask"));
    command
      .args(args)
      .current_dir(dir.path())
      .env("GITHUB_EVENT_NAME", event)
      .env("GITHUB_REF", reference)
      .env("GITHUB_RUN_ID", "321")
      .env("GITHUB_RUN_ATTEMPT", "1")
      .env("GITHUB_SHA", "a".repeat(40));
    command
  };
  // `check --needs` joins the two lint receipts into this one; `makers_mbt` verifies what it writes.
  let lints = [LINTS, LINTS_BUILD].concat();
  for (lane, ids) in [("tests", TESTS), ("lints", LINTS), ("lints-build", LINTS_BUILD)] {
    let output = dir.path().join(format!("{lane}.out"));
    fs::write(&output, "").unwrap();
    let steps: serde_json::Map<_, _> =
      ids.iter().map(|id| (id.to_string(), serde_json::json!({"outcome":"success"}))).collect();
    let result = xtask(&["check-workflows", "--receipt", lane])
      .env("GITHUB_OUTPUT", &output)
      .env("RUNNER_TEMP", dir.path())
      .env("CHECK_STEPS", serde_json::Value::Object(steps).to_string())
      .output()
      .unwrap();
    assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
    if lane == "tests" {
      continue;
    }
    let receipt = fs::read_to_string(&output).unwrap();
    let mut receipt: serde_json::Value =
      serde_json::from_str(receipt.trim().strip_prefix("receipt=").unwrap()).unwrap();
    assert_eq!((&receipt["lane"], &receipt["steps"]), (&serde_json::json!(lane), &serde_json::json!(ids)));
    if lane == "lints" {
      receipt["steps"] = serde_json::json!(lints);
      fs::write(dir.path().join("lints.json"), receipt.to_string()).unwrap();
    }
  }
  let verified = xtask(&["check-verify", "tests.json", "lints.json"]).output().unwrap();
  (
    verified.status.code(),
    String::from_utf8_lossy(&verified.stdout).into_owned(),
    String::from_utf8_lossy(&verified.stderr).into_owned(),
  )
}

#[test]
fn workflow_receipts_pass_the_check_verifier() {
  assert_eq!(
    verify_as("merge_group", "refs/heads/gh-readonly-queue/main/pr-1"),
    (Some(0), "check-result=success\nfull-check=true\ncache-write=false\n".into(), String::new()),
  );
}

/// ci.yml runs the heavy checks on main every hour, so its check job verifies evidence as
/// `schedule` (#1217).
#[test]
fn the_hourly_run_passes_the_check_verifier_and_may_write_the_cache() {
  assert_eq!(
    verify_as("schedule", "refs/heads/main"),
    (Some(0), "check-result=success\nfull-check=true\ncache-write=true\n".into(), String::new()),
  );
  assert_eq!(
    verify_as("schedule", "refs/heads/topic"),
    (Some(0), "check-result=success\nfull-check=true\ncache-write=false\n".into(), String::new()),
  );
}

#[test]
fn an_unknown_event_still_fails_the_check_verifier() {
  let (code, stdout, stderr) = verify_as("release", "refs/heads/main");
  assert_eq!((code, stdout.as_str(), stderr.lines().next()), (Some(1), "", Some("unsupported event")));
}

#[test]
fn only_xtask_checkers_run_as_cargo() {
  let script = include_str!("../../../../scripts/check_fast_gates.sh");
  let invocation = "makers ci-check-workflows-if-needed";
  let links = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- md-links";
  let veil = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- veil check";
  let domain_primitives =
    "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- domain-primitives check";
  let lean_layout = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- lean-layout";
  let lean_targets = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- lean-targets";
  let merge_group_split = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- merge-group-split";
  let mbt_replay_policy = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- mbt-replay-policy";
  let spec_kind = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- spec-kind .";
  let qnt_spec_lint = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- qnt-spec-lint .";
  let size_cap = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- itf-cache size-cap";
  let public_api = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- public-api-coverage";
  let goal_complete_gate =
    "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- goal-complete-gate --check-docs";
  let src_hygiene = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- src-hygiene";
  let lean_kernel_targets = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- lean-kernel-targets";
  let pekko_differences = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- pekko-differences";
  let lean_omega = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- lean-omega";
  let typed_context = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- typed-actor-context-tests";
  let install = "cargo install --locked --debug --path tools/xtask/xtask --bin xtask \\";
  let destination = "--root tools/xtask/target/ledger-scala-cases --target-dir tools/xtask/target";
  assert!(script.contains(&format!("{install}\n      {destination}\n")));
  let calls: Vec<_> = script
    .lines()
    .map(str::trim)
    .filter(|line| !line.starts_with('#') && (line.contains("cargo ") || line.contains("makers ")))
    .collect();
  assert_eq!(calls, [
    invocation,
    links,
    veil,
    domain_primitives,
    lean_layout,
    lean_targets,
    merge_group_split,
    mbt_replay_policy,
    spec_kind,
    qnt_spec_lint,
    size_cap,
    pekko_differences,
    goal_complete_gate,
    r"cargo test --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin xtask -- --exact \",
    &format!(r#"queue_task "public-api" "xtask public-api-coverage" {public_api}"#),
    &format!(r#"queue_task "md-links" "xtask md-links" {links}"#),
    &format!(r#"queue_task "veil" "xtask veil check" {veil}"#),
    &format!(r#"queue_task "domain-primitives" "xtask domain-primitives check" {domain_primitives}"#),
    &format!(r#"queue_task "lean-layout" "xtask lean-layout" {lean_layout}"#),
    &format!(r#"queue_task "lean-targets" "xtask lean-targets" {lean_targets}"#),
    &format!(r#"queue_task "merge-group-split" "xtask merge-group-split" {merge_group_split}"#),
    &format!(r#"queue_task "mbt" "xtask mbt-replay-policy" {mbt_replay_policy}"#),
    &format!(r#"queue_task "spec-kind" "xtask spec-kind" {spec_kind}"#),
    &format!(r#"queue_task "qnt-spec-lint" "xtask qnt-spec-lint" {qnt_spec_lint}"#),
    &format!(r#"queue_task "itf-cache-size-cap" "xtask itf-cache size-cap" {size_cap}"#),
    &format!(r#"queue_task "workflows" "xtask check-workflows" {invocation}"#),
    "cargo test --locked --manifest-path tools/xtask/Cargo.toml -p xtask --test ledger_scala_cases_corpus -- --ignored",
    pekko_differences,
    goal_complete_gate,
    src_hygiene,
    typed_context,
    lean_kernel_targets,
    lean_omega,
    "cargo --version",
    install,
    r#"cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- fast-gates-run "${runner_args[@]+"${runner_args[@]}"}" < "$task_manifest""#,
  ]);
}

const RECEIPT: &str =
  "        run: cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- check-workflows --receipt tests\n";
const SYN_SCAN: &str = "exec cargo run -j \"${CARGO_BUILD_JOBS:-2}\" --quiet --release --locked \\\n  --manifest-path \
                        tools/syn-check/Cargo.toml -- --format text --workspace";
const SYN_CHECK_TESTS: &str =
  "      - name: syn-check tests\n        id: SynTests\n        if: ${{ matrix.shard == \
                               fromJSON(needs.matrix-plan.outputs.check-tools-owners).SynTests }}\n        run: python3 \
                               scripts/mbt_test_selection.py --job check run --step \"syn-check tests\" -- \
                               cargo test --locked --manifest-path tools/syn-check/Cargo.toml\n";

const KERNEL_LOOM: &str = "      - name: kernel loom tests (#1915)\n        run: RUSTFLAGS=\"--cfg loom\" cargo test --locked \
                           --release --manifest-path tools/kernel-loom-tests/Cargo.toml -- --test-threads=1\n";
const PORT_TEST: &str =
  "      - name: cargo test (port contracts with tokio)\n        id: Port\n        if: ${{ matrix.shard == 1 }}\n        run: \
   python3 scripts/mbt_test_selection.py --job check run --step \"cargo test (port contracts with tokio)\" -- cargo test \
   --locked -p fraktor-actor --features tokio --test port_contract\n";

/// Shared steps have the same digest after removing the split job's `id` and shard condition.
/// Dropping any one trigger rule of `check-tests-workspace` starts its shards where they must not
/// run, or hides them where they must, so each one is refused.
#[test]
fn every_trigger_rule_of_the_workspace_shards_is_required() {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let root = copy_workflow_repo(&repo);
  let path = root.path().join(".github/workflows/ci.yml");
  let original = fs::read_to_string(&path).unwrap();
  let start = original.find("\n  check-tests-workspace:\n").unwrap();
  let end = start + original[start..].find("draft) && needs.matrix-plan.result").unwrap();
  let condition = &original[start..end];
  for (rule, from, to) in [
    ("merge_group", " && github.event_name != 'merge_group'", ""),
    (
      "workflow_dispatch",
      " && (github.event_name != 'workflow_dispatch' || inputs.jobs == 'all' || inputs.jobs == 'check')",
      "",
    ),
    ("docs-only=true", " && needs.pr-ci-jobs.outputs.docs-only != 'true'", ""),
    ("schedule", " && needs.schedule-gate.outputs.defer != 'true'", ""),
    (
      "nightly schedule",
      "(needs.schedule-gate.result == 'success'",
      "github.event.schedule == '17 3 * * *' || (needs.schedule-gate.result == 'success'",
    ),
    ("Draft PR", " && github.event.pull_request.", " && !github.event.pull_request."),
  ] {
    assert_eq!(condition.matches(from).count(), 1, "{rule}");
    let changed = condition.replacen(from, to, 1);
    fs::write(&path, format!("{}{changed}{}", &original[..start], &original[end..])).unwrap();
    let output =
      Command::new(env!("CARGO_BIN_EXE_xtask")).current_dir(root.path()).arg("check-workflows").output().unwrap();
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success() && error.contains("layout=false"), "{rule}: {error}");
  }
}

#[test]
fn single_layout_digests_match_the_split_steps() {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let ci: serde_json::Value = pr_signal_yaml::parse(&fs::read(repo.join(".github/workflows/ci.yml")).unwrap()).unwrap();
  let mut split = vec![];
  for job in
    ["check-tests", "check-tests-workspace", "check-loom", "check-lints", "check-lints-build", "check-tools", "check"]
  {
    for step in ci["jobs"][job]["steps"].as_array().unwrap() {
      let mut step = step.clone();
      if let Some((action, _)) = step["uses"].as_str().and_then(|s| s.split_once('@')) {
        step["uses"] = serde_json::json!(action);
      }
      let label = step["name"].as_str().or(step["uses"].as_str()).unwrap().to_owned();
      step.as_object_mut().unwrap().remove("id");
      if matches!(job, "check-tests-workspace" | "check-tools")
        && step["if"].as_str().is_some_and(|cond| cond == FIRST_SHARD_IF || TOOLS_STEP_IF.contains(&cond))
      {
        step.as_object_mut().unwrap().remove("if");
      }
      split.push((label, format!("{:x}", Sha256::digest(step.to_string()))));
    }
  }
  let distinct = [
    "Swatinem/rust-cache",
    "cargo test",
    "no-test-support verify (#440)",
    "lock discipline trial (#1286,",
    "kernel loom tests (#1915)",
    "Replay draft decisions",
    "Workflow replays",
    "tool domain and correspondence tests (#1920)",
    "quint shards domain (#2620)",
    "syn-check tests",
    "MBT replays are selected",
  ];
  let mut checked = vec![];
  for (name, hash) in SINGLE {
    if distinct.contains(name) {
      continue;
    }
    let found =
      split.iter().find(|(label, _)| label == name).or_else(|| split.iter().find(|(label, _)| label.starts_with(name)));
    assert_eq!(found.map(|(_, digest)| digest.as_str()), Some(*hash), "{name}");
    checked.push(*name);
  }
  assert_eq!(checked.len(), SINGLE.len() - distinct.len());
}

/// Both layouts install the pinned quint before `Workflow replays`, whose quint-connect replays
/// spawn the bare `quint`, so no layout depends on a quint of the runner image (#1819).
#[test]
fn both_layouts_install_the_pinned_quint_before_the_replays() {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let ci: serde_json::Value = pr_signal_yaml::parse(&fs::read(repo.join(".github/workflows/ci.yml")).unwrap()).unwrap();
  let tools_steps: Vec<String> = ci["jobs"]["check-tools"]["steps"]
    .as_array()
    .unwrap()
    .iter()
    .map(|step| {
      if let Some(name) = step["name"].as_str() {
        name.to_owned()
      } else {
        let uses = step["uses"].as_str().unwrap();
        uses.split_once('@').map_or(uses, |(a, _)| a).to_owned()
      }
    })
    .collect();
  let single_steps: Vec<String> = SINGLE.iter().map(|(s, _)| (*s).to_owned()).collect();
  for (layout, steps) in [("check-tools", &tools_steps), ("SINGLE", &single_steps)] {
    let position = |name: &str| steps.iter().position(|step| step == name);
    let replays = position("Workflow replays").unwrap_or_else(|| panic!("{layout}: no Workflow replays"));
    for install in ["actions/setup-node", "npm ci", "./.github/actions/quint-evaluator"] {
      assert!(position(install).is_some_and(|at| at < replays), "{layout}: {install} must precede Workflow replays");
    }
  }
}

/// The fast gates command that runs `ledger_scala_cases_corpus`, the one target outside `Workflow
/// replays` (#1805).
const CORPUS: &str = XTASK_TESTS_ELSEWHERE[0].2;

/// Lets `cargo metadata` read the xtask workspace from `root`, with the path dependency it reaches
/// outside it.
fn link_xtask_workspace(repo: &Path, root: &Path) {
  fs::create_dir_all(root.join("tools")).unwrap();
  for dir in ["tools/xtask", "tools/quint-shards-domain"] {
    symlink(repo.join(dir), root.join(dir)).unwrap();
  }
}

/// The error line `xtask xtask-tests` prints for one target of a workspace no required step runs.
fn unrun_in(manifest: &str, package: &str, kind: &str, name: &str) -> String {
  format!(
    "{package} {kind} target {name} runs in no required step: run it with --manifest-path {manifest} in a plain step \
     of the check-tests job and in scripts/check_pr.sh (#1805)"
  )
}

/// The same line for a target of the `tools/xtask` workspace.
fn unrun(package: &str, kind: &str, name: &str) -> String {
  unrun_in("tools/xtask/Cargo.toml", package, kind, name)
}

const XTASK_TESTS_NAMED: [&str; 8] =
  ["workflows", "cargo_mutants", "coverage_mbt", "md_links", "release", "routes", "scope_select_parity", "trees"];
const XTASK_BINS: [&str; 8] =
  ["xtask", "clippy-public-docs", "coverage", "pr-readiness", "release", "signal-policy", "quint-shim", "mbt-evidence"];

/// Every test target of every member of the xtask workspace runs in a required step. A target left
/// out of the xtask steps of `check-tools` or the fast gates fails the check by name, and so
/// does every target of a line written in a form that runs fewer targets than it names, which the
/// check cannot resolve (#1805).
#[test]
fn every_xtask_workspace_target_runs_in_a_required_step() {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let root = tempdir().unwrap();
  let ci = ".github/workflows/ci.yml";
  let gates = "scripts/check_fast_gates.sh";
  for file in [ci, gates] {
    fs::create_dir_all(root.path().join(file).parent().unwrap()).unwrap();
    fs::copy(repo.join(file), root.path().join(file)).unwrap();
  }
  link_xtask_workspace(&repo, root.path());
  let run = || Command::new(env!("CARGO_BIN_EXE_xtask")).arg("xtask-tests").arg("--root").arg(root.path()).output();
  let baseline = run().unwrap();
  let rows = String::from_utf8(baseline.stdout).unwrap();
  assert!(baseline.status.success(), "{}", String::from_utf8_lossy(&baseline.stderr));
  let named = XTASK_TESTS_NAMED.iter().map(|name| format!("xtask\ttest\t{name}\tnamed"));
  let bins = XTASK_BINS.iter().map(|name| format!("xtask\tbin\t{name}\tnamed"));
  let members = [
    "pr_readiness",
    "workflows-domain\ttest\tpolicy",
    "pr-signal-yaml\tlib\tpr_signal_yaml",
    "check-domain\ttest\tdecisions",
    "xtask-domain\ttest\tselection_graph_test",
    "ledger-scala-cases-domain\tlib\tledger_scala_cases_domain",
    "workflow-verify\ttest\tworkflows_policy_mbt",
  ]
  .map(|row| if row.contains('\t') { format!("{row}\tnamed") } else { format!("xtask\ttest\t{row}\tnamed") });
  for row in named.chain(bins).chain(members).chain(["xtask\ttest\tledger_scala_cases_corpus\telsewhere".into()]) {
    assert!(rows.lines().any(|line| line == row), "{row}: {rows}");
  }
  assert!(!rows.contains("\tunrun"), "{rows}");
  let xtask_tests = || XTASK_TESTS_NAMED.iter().map(|name| unrun("xtask", "test", name)).collect::<Vec<_>>();
  let xtask_bins = || XTASK_BINS.iter().map(|name| unrun("xtask", "bin", name)).collect::<Vec<_>>();
  let domains = || {
    vec![
      unrun("check-domain", "test", "decisions"),
      unrun("pr-signal-yaml", "lib", "pr_signal_yaml"),
      unrun("workflows-domain", "test", "policy"),
      unrun("xtask-domain", "test", "selection_graph_test"),
    ]
  };
  let members_line = "-p check-domain -p claude-review-domain";
  let xtask_line = "-p xtask --test workflows --test cargo_mutants";
  let domain = "tools/xtask/draft-ready-domain/Cargo.toml";
  let domain_line = format!("          cargo test --locked --manifest-path {domain}\n");
  let domain_targets = || {
    vec![
      unrun_in(domain, "draft-ready-domain", "lib", "draft_ready_domain"),
      unrun_in(domain, "draft-ready-domain", "test", "admission"),
    ]
  };
  // A step that does not read as a plain script runs nothing, so all of its targets are named.
  let step = || [xtask_tests(), domains(), domain_targets()].concat();
  let readiness = || vec![unrun("xtask", "test", "pr_readiness")];
  let shards_domain = "tools/quint-shards-domain/Cargo.toml";
  let shards_domain_targets =
    || vec![unrun_in(shards_domain, "quint-shards-domain", "test", "quint_shards_replay_test")];
  // `Workflow replays` runs the root package, the other xtask steps the rest of the workspace.
  let root_step = || vec![unrun("workflow-verify", "lib", "workflow_verify")];
  let both_steps = || [step(), readiness(), root_step()].concat();
  let clippy = "          cargo clippy --locked --manifest-path tools/xtask/Cargo.toml --workspace --all-targets";
  let check = "          cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- xtask-tests\n";
  let tools_shards = "        shard: ${{ fromJSON(needs.matrix-plan.outputs.check-tools-shards-json) }}\n";
  let quint = "PATH=\"$PWD/node_modules/.bin:$PATH\" cargo test";
  for (file, from, to, expected) in [
    (ci, domain_line.as_str(), "", domain_targets()),
    (ci, clippy, &format!("          set +e\n{clippy}"), step()),
    (ci, check, &format!("          exit 0\n{check}"), root_step()),
    (ci, &domain_line, &format!("          if false; then\n{domain_line}          fi\n"), step()),
    (ci, &domain_line, &format!("          cat > /dev/null <<'EOF'\n{domain_line}          EOF\n"), step()),
    (ci, quint, "PATH=/tmp/fake cargo test", readiness()),
    (ci, &domain_line, &domain_line.replacen("cargo", "RUSTFLAGS=--cfg=skip cargo", 1), step()),
    (
      ci,
      &domain_line,
      &domain_line.replacen("cargo", "CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUNNER=true cargo", 1),
      step(),
    ),
    // The shards of `tool-replays` run the root package only together, each with its own number.
    (ci, "-- tool-replays --shard \"${{ matrix.shard }}/", "-- tool-replays --shard \"1/", root_step()),
    (ci, "-- tool-replays --shard", "-- replay-pool --shard", root_step()),
    (
      ci,
      "        id: Workflow\n",
      "        id: Workflow\n        if: ${{ github.event_name == 'schedule' }}\n",
      root_step(),
    ),
    // The MBT selection wrapper counts only as itself, for its own step.
    (ci, "--step \"quint shards domain (#2620)\" -- cargo test", "--step \"Other\" -- cargo test", shards_domain_targets()),
    (
      ci,
      "python3 scripts/mbt_test_selection.py --job check run --step \"quint shards domain (#2620)\"",
      "python3 scripts/other.py --job check run --step \"quint shards domain (#2620)\"",
      shards_domain_targets(),
    ),
    (
      ci,
      "        id: Readiness\n        if: ${{ matrix.shard == fromJSON(needs.matrix-plan.outputs.check-tools-owners).Readiness }}\n",
      "        id: Readiness\n        if: ${{ matrix.shard == 1 }}\n",
      readiness(),
    ),
    (
      ci,
      "        id: Crates\n        if: ${{ matrix.shard == fromJSON(needs.matrix-plan.outputs.check-tools-owners).Crates }}\n",
      "        id: Crates\n        if: ${{ matrix.shard == 2 }}\n",
      step(),
    ),
    // A shard condition counts only under the matrix that has one job for each shard.
    (ci, tools_shards, "        shard: [1, 2]\n", both_steps()),
    (ci, tools_shards, &format!("{tools_shards}        exclude:\n          - shard: 2\n"), both_steps()),
    (
      ci,
      "      CHECK_TIMEOUT_MINUTES: ${{ needs.matrix-plan.outputs.check-tools-shard-count == '1' && 60 || 30 }}\n",
      "      CHECK_TIMEOUT_MINUTES: 30\n      RUSTFLAGS: --cfg=skip\n",
      both_steps(),
    ),
    (ci, " --test routes", "", vec![unrun("xtask", "test", "routes")]),
    (ci, "-p xtask --test pr_readiness", "-p xtask --bin xtask", readiness()),
    (gates, CORPUS, ":", vec![unrun("xtask", "test", "ledger_scala_cases_corpus")]),
    (ci, " --bin coverage", "", vec![unrun("xtask", "bin", "coverage")]),
    (ci, " -p workflows-domain", "", vec![
      unrun("workflows-domain", "lib", "workflows_domain"),
      unrun("workflows-domain", "test", "policy"),
    ]),
    // Forms that run fewer targets than they name resolve to nothing, so every target of the line
    // is unrun.
    (ci, "-p xtask --test workflows", "-p xtask --test=workflows", xtask_tests()),
    (ci, "-p xtask --bin xtask", "-p xtask --bin=xtask", xtask_bins()),
    (ci, xtask_line, &format!("--no-run {xtask_line}"), xtask_tests()),
    (ci, " --test trees\n", " --test trees -- --ignored\n", xtask_tests()),
    (ci, " --test trees\n", " --test trees || true\n", xtask_tests()),
    (ci, " --test trees\n", " --test trees workflow\n", xtask_tests()),
    (ci, members_line, &format!("--workspace --exclude xtask {members_line}"), domains()),
  ] {
    let path = root.path().join(file);
    let original = fs::read_to_string(&path).unwrap();
    assert!(original.contains(from), "{from}");
    fs::write(&path, original.replacen(from, to, 1)).unwrap();
    let output = run().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    assert_eq!(output.status.code(), Some(1), "{to}: {stderr}");
    for line in &expected {
      assert!(stderr.lines().any(|error| error == line), "{to}: missing {line} in {stderr}");
    }
    assert!(stderr.lines().all(|error| error.contains(" runs in no required step: ")), "{to}: {stderr}");
    fs::write(path, original).unwrap();
  }
}

/// A root `[[test]]` with the file of an xtask test counts only when the bare `cargo test` really
/// runs it: not with `test = false`, and not with `required-features`, which no resolved line
/// enables (#1805).
#[test]
fn a_root_test_that_cargo_skips_runs_nothing() {
  for (extra, expected) in [("", "root"), ("test = false\n", "unrun"), ("required-features = [\"slow\"]\n", "unrun")] {
    let root = tempdir().unwrap();
    let write = |path: &str, text: &str| {
      let file = root.path().join(path);
      fs::create_dir_all(file.parent().unwrap()).unwrap();
      fs::write(file, text).unwrap();
    };
    let package = |name: &str| format!("[package]\nname = \"{name}\"\nversion = \"0.0.0\"\nedition = \"2021\"\n");
    write(
      "tools/xtask/Cargo.toml",
      &format!(
        "[workspace]\nmembers = [\"xtask\"]\n\n{}\n[features]\nslow = []\n\n[[test]]\nname = \"probe\"\npath = \
         \"xtask/tests/probe.rs\"\n{extra}",
        package("workflow-verify")
      ),
    );
    write("tools/xtask/src/lib.rs", "");
    write("tools/xtask/xtask/Cargo.toml", &package("xtask"));
    write("tools/xtask/xtask/src/main.rs", "fn main() {}\n");
    write("tools/xtask/xtask/tests/probe.rs", "");
    write("scripts/check_fast_gates.sh", "");
    let manifest = "--manifest-path tools/xtask/Cargo.toml";
    let run = format!("cargo test -j2 --locked {manifest}\ncargo test -j2 --locked {manifest} -p xtask --bin xtask\n");
    let step = serde_json::json!({"jobs": {"check-tests": {"steps": [{"name": "Workflow replays", "run": run}]}}});
    write(".github/workflows/ci.yml", &step.to_string());
    let output =
      Command::new(env!("CARGO_BIN_EXE_xtask")).arg("xtask-tests").arg("--root").arg(root.path()).output().unwrap();
    let rows = String::from_utf8_lossy(&output.stdout);
    assert!(rows.lines().any(|row| row == format!("xtask\ttest\tprobe\t{expected}")), "{extra}: {rows}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    let probe = unrun("xtask", "test", "probe");
    assert_eq!(
      (output.status.success(), stderr.lines().any(|line| line == probe)),
      (expected == "root", expected == "unrun"),
      "{extra}: {stderr}"
    );
  }
}

/// The step line that runs the `xtask` binary of the repository `scan` builds.
const XBIN: &str = "cargo test -j2 --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin xtask\n";

/// Runs `xtask xtask-tests` on a repository with the root xtask workspace, whose root package a
/// bare `cargo test` runs, the extra files, and the extra step lines.
fn scan(files: &[(&str, &str)], lines: &str) -> (bool, String, String) {
  let root = tempdir().unwrap();
  let write = |path: &str, text: &str| {
    let file = root.path().join(path);
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(file, text).unwrap();
  };
  let package = |name: &str| format!("[package]\nname = \"{name}\"\nversion = \"0.0.0\"\nedition = \"2021\"\n");
  write("tools/xtask/Cargo.toml", &format!("[workspace]\nmembers = [\"xtask\"]\n\n{}", package("workflow-verify")));
  write("tools/xtask/src/lib.rs", "");
  write("tools/xtask/xtask/Cargo.toml", &package("xtask"));
  write("tools/xtask/xtask/src/main.rs", "fn main() {}\n");
  write("scripts/check_fast_gates.sh", "");
  for (path, text) in files {
    write(path, &text.replace("{package}", &package("dr")));
  }
  let manifest = "--manifest-path tools/xtask/Cargo.toml";
  let run = format!("cargo test -j2 --locked {manifest}\n{lines}");
  let step = serde_json::json!({"jobs": {"check-tests": {"steps": [{"name": "Workflow replays", "run": run}]}}});
  write(".github/workflows/ci.yml", &step.to_string());
  let output =
    Command::new(env!("CARGO_BIN_EXE_xtask")).arg("xtask-tests").arg("--root").arg(root.path()).output().unwrap();
  let text = |bytes: Vec<u8>| String::from_utf8(bytes).unwrap();
  (output.status.success(), text(output.stdout), text(output.stderr))
}

/// The check scans `tools/xtask` for workspaces: a new one outside `tests` fails by name until a
/// step runs it, a new target of a workspace whose step names its targets fails by name, and a
/// manifest under `tests` is an input of a test, which the check never reads (#1805).
#[test]
fn every_workspace_under_tools_xtask_counts_unless_it_is_a_test_input() {
  let dr = "tools/xtask/dr/Cargo.toml";
  let workspace = [
    ("tools/xtask/dr/Cargo.toml", "{package}\n[workspace]\n"),
    ("tools/xtask/dr/src/main.rs", "fn main() {}\n"),
    ("tools/xtask/dr/tests/a.rs", ""),
    ("tools/xtask/dr/tests/b.rs", ""),
  ];
  let bin = format!("{XBIN}cargo test -j2 --locked --manifest-path {dr} --bin dr --test a\n");
  let both = format!("{XBIN}cargo test -j2 --locked --manifest-path {dr} --bin dr --test a --test b\n");
  // The `xtask` binary named under the manifest of another workspace is not run.
  let elsewhere = format!(
    "cargo test -j2 --locked --manifest-path {dr} --bin dr --test a --test b\ncargo test -j2 --locked --manifest-path \
     {dr} -p xtask --bin xtask\n"
  );
  let unrun_dr = |kind, name| unrun_in(dr, "dr", kind, name);
  // A workspace whose default members leave its root package out: a bare `cargo test` runs only
  // `sub`.
  let members = [
    ("tools/xtask/dr/Cargo.toml", "{package}\n[workspace]\nmembers = [\"sub\"]\ndefault-members = [\"sub\"]\n"),
    ("tools/xtask/dr/src/lib.rs", ""),
    ("tools/xtask/dr/sub/Cargo.toml", "[package]\nname = \"sub\"\nversion = \"0.0.0\"\nedition = \"2021\"\n"),
    ("tools/xtask/dr/sub/src/lib.rs", ""),
  ];
  let bare = format!("{XBIN}cargo test -j2 --locked --manifest-path {dr}\n");
  let library = [
    ("tools/xtask/dr/Cargo.toml", "{package}\n[workspace]\n"),
    ("tools/xtask/dr/src/lib.rs", ""),
    ("tools/xtask/dr/tests/t.rs", ""),
  ];
  let lib = format!("{XBIN}cargo test -j2 --locked --manifest-path {dr} -p dr --lib\n");
  let test = format!("{XBIN}cargo test -j2 --locked --manifest-path {dr} -p dr --test t\n");
  let lib_and_test = format!("{lib}cargo test -j2 --locked --manifest-path {dr} -p dr --test t\n");
  for (files, lines, passed, errors) in [
    (&workspace[..], XBIN, false, vec![unrun_dr("bin", "dr"), unrun_dr("test", "a"), unrun_dr("test", "b")]),
    (&workspace[..], bin.as_str(), false, vec![unrun_dr("test", "b")]),
    (&workspace[..], both.as_str(), true, vec![]),
    (&workspace[..], elsewhere.as_str(), false, vec![unrun("xtask", "bin", "xtask")]),
    (&members[..], bare.as_str(), false, vec![unrun_dr("lib", "dr")]),
    (&library[..], lib.as_str(), false, vec![unrun_dr("test", "t")]),
    (&library[..], test.as_str(), false, vec![unrun_dr("lib", "dr")]),
    (&library[..], lib_and_test.as_str(), true, vec![]),
    (&[("tools/xtask/xtask/tests/data/broken/Cargo.toml", "not a manifest [")][..], XBIN, true, vec![]),
    (
      &[("tools/xtask/tests/dr/Cargo.toml", "{package}\n[workspace]\n"), ("tools/xtask/tests/dr/src/lib.rs", "")][..],
      XBIN,
      true,
      vec![],
    ),
  ] {
    let (success, stdout, stderr) = scan(files, lines);
    assert_eq!((success, stderr.lines().map(str::to_owned).collect::<Vec<_>>()), (passed, errors), "{lines}: {stdout}");
  }
}

/// Scanning `tools/` catches a new workspace outside `tools/xtask`, catches a new target added to a
/// workspace run in another required job (`kernel-no-std`, `check-lints`, `no-std-reentry`,
/// `embedded-link-check`), accepts the exact loom command form, and fails closed on unreadable
/// steps (#1920).
#[test]
fn tools_wide_scan_catches_new_workspaces_and_targets_in_other_jobs() {
  let run_with = |files: &[(&str, &str)], jobs: serde_json::Value| -> (bool, String, String) {
    let root = tempdir().unwrap();
    let write = |path: &str, text: &str| {
      let file = root.path().join(path);
      fs::create_dir_all(file.parent().unwrap()).unwrap();
      fs::write(file, text).unwrap();
    };
    let package = |name: &str| format!("[package]\nname = \"{name}\"\nversion = \"0.0.0\"\nedition = \"2021\"\n");
    write("tools/xtask/Cargo.toml", &format!("[workspace]\nmembers = [\"xtask\"]\n\n{}", package("workflow-verify")));
    write("tools/xtask/src/lib.rs", "");
    write("tools/xtask/xtask/Cargo.toml", &package("xtask"));
    write("tools/xtask/xtask/src/main.rs", "fn main() {}\n");
    write("scripts/check_fast_gates.sh", "");
    for (path, text) in files {
      write(path, text);
    }
    let ci = serde_json::json!({"jobs": jobs});
    write(".github/workflows/ci.yml", &ci.to_string());
    let output =
      Command::new(env!("CARGO_BIN_EXE_xtask")).arg("xtask-tests").arg("--root").arg(root.path()).output().unwrap();
    let text = |bytes: Vec<u8>| String::from_utf8(bytes).unwrap();
    (output.status.success(), text(output.stdout), text(output.stderr))
  };
  let base_run = format!("cargo test -j2 --locked --manifest-path tools/xtask/Cargo.toml\n{XBIN}");
  let pkg =
    |name: &str| format!("[package]\nname = \"{name}\"\nversion = \"0.0.0\"\nedition = \"2021\"\n[workspace]\n");

  // (a) A new workspace under tools/ outside tests/ fails by name; one under tests/ stays out by
  // rule.
  let new_ws = [
    ("tools/new-tool/Cargo.toml", pkg("new-tool")),
    ("tools/new-tool/src/lib.rs", String::new()),
    ("tools/new-tool/tests/fixture/Cargo.toml", pkg("fixture")),
    ("tools/new-tool/tests/fixture/src/lib.rs", String::new()),
  ];
  let new_ws_refs: Vec<(&str, &str)> = new_ws.iter().map(|(p, t)| (*p, t.as_str())).collect();
  let (ok, stdout, stderr) = run_with(
    &new_ws_refs,
    serde_json::json!({"check-tests": {"steps": [{"name": "Workflow replays", "run": base_run}]}}),
  );
  assert!(!ok, "{stdout}");
  assert_eq!(stderr.lines().collect::<Vec<_>>(), vec![unrun_in(
    "tools/new-tool/Cargo.toml",
    "new-tool",
    "lib",
    "new_tool"
  )]);

  // (b) A workspace run in another required job (kernel-no-std) passes with --lib, and adding a new
  // integration test target to it fails by name.
  let other_ws = [
    ("tools/other/Cargo.toml", pkg("other")),
    ("tools/other/src/lib.rs", String::new()),
    ("tools/other/tests/added.rs", String::new()),
  ];
  let other_refs: Vec<(&str, &str)> = other_ws.iter().map(|(p, t)| (*p, t.as_str())).collect();
  let kernel_lib_only =
    "cargo test -j2 --locked --manifest-path tools/other/Cargo.toml --lib --no-default-features --features test-support";
  let (ok, stdout, stderr) = run_with(
    &other_refs[..2],
    serde_json::json!({
      "check-tests": {"steps": [{"name": "Workflow replays", "run": base_run}]},
      "kernel-no-std": {"steps": [{"name": "kernel lib", "run": kernel_lib_only}]}
    }),
  );
  assert!(ok, "{stdout}\n{stderr}");
  let (ok, stdout, stderr) = run_with(
    &other_refs,
    serde_json::json!({
      "check-tests": {"steps": [{"name": "Workflow replays", "run": base_run}]},
      "kernel-no-std": {"steps": [{"name": "kernel lib", "run": kernel_lib_only}]}
    }),
  );
  assert!(!ok, "{stdout}");
  assert_eq!(stderr.lines().collect::<Vec<_>>(), vec![unrun_in("tools/other/Cargo.toml", "other", "test", "added")]);

  // (c) An unreadable step in another required job fails closed and names every target.
  let (ok, stdout, stderr) = run_with(
    &other_refs[..2],
    serde_json::json!({
      "check-tests": {"steps": [{"name": "Workflow replays", "run": base_run}]},
      "check-lints": {"steps": [{"name": "broken", "run": format!("set +e\n{kernel_lib_only}\n")}]}
    }),
  );
  assert!(!ok, "{stdout}");
  assert_eq!(stderr.lines().collect::<Vec<_>>(), vec![unrun_in("tools/other/Cargo.toml", "other", "lib", "other")]);

  // (d) The exact loom command form passes ([lib] test = false skipped); --ignored or another
  // RUSTFLAGS fails closed.
  let loom_manifest = format!("{}\n[lib]\ntest = false\n", pkg("loom-tool"));
  let loom_files = [
    ("tools/loom-tool/Cargo.toml", loom_manifest.as_str()),
    ("tools/loom-tool/src/lib.rs", ""),
    ("tools/loom-tool/tests/model.rs", ""),
  ];
  let loom_cmd =
    "RUSTFLAGS=\"--cfg loom\" cargo test -j2 --locked --release --manifest-path tools/loom-tool/Cargo.toml -- --test-threads=1";
  let (ok, stdout, stderr) = run_with(
    &loom_files,
    serde_json::json!({"check-tests": {"steps": [
      {"name": "Workflow replays", "run": base_run}
    ]}, "check-loom": {"steps": [{"name": "kernel loom tests", "run": loom_cmd}]}}),
  );
  assert!(ok, "{stdout}\n{stderr}");
  for bad_cmd in [loom_cmd.replace("--test-threads=1", "--ignored"), loom_cmd.replace("\"--cfg loom\"", "--cfg=skip")] {
    let (ok, stdout, stderr) = run_with(
      &loom_files,
      serde_json::json!({"check-tests": {"steps": [
        {"name": "Workflow replays", "run": base_run}
      ]}, "check-loom": {"steps": [{"name": "kernel loom tests", "run": bad_cmd}]}}),
    );
    assert!(!ok, "{stdout}");
    assert_eq!(stderr.lines().collect::<Vec<_>>(), vec![unrun_in(
      "tools/loom-tool/Cargo.toml",
      "loom-tool",
      "test",
      "model"
    )]);
  }

  // (e) Link-check jobs credit only the exact (package, kind, target) built by check.py; adding an
  // extra binary or test target fails by name.
  let link_files = [
    ("tools/embedded-link-check/Cargo.toml", pkg("embedded-link-check")),
    ("tools/embedded-link-check/src/main.rs", "fn main() {}\n".into()),
    ("tools/embedded-link-check/tests/extra.rs", String::new()),
  ];
  let link_refs: Vec<(&str, &str)> = link_files.iter().map(|(p, t)| (*p, t.as_str())).collect();
  let link_job = serde_json::json!({"steps": [{
    "name": "embedded link check",
    "run": "python3 tools/embedded-link-check/check_test.py\npython3 tools/embedded-link-check/check.py\n"
  }]});
  let (ok, stdout, stderr) = run_with(
    &link_refs[..2],
    serde_json::json!({
      "check-tests": {"steps": [{"name": "Workflow replays", "run": base_run}]},
      "kernel-no-std": link_job
    }),
  );
  assert!(ok, "{stdout}\n{stderr}");
  let (ok, stdout, stderr) = run_with(
    &link_refs,
    serde_json::json!({
      "check-tests": {"steps": [{"name": "Workflow replays", "run": base_run}]},
      "kernel-no-std": link_job
    }),
  );
  assert!(!ok, "{stdout}");
  assert_eq!(stderr.lines().collect::<Vec<_>>(), vec![unrun_in(
    "tools/embedded-link-check/Cargo.toml",
    "embedded-link-check",
    "test",
    "extra"
  )]);
  let extra_bin = [
    ("tools/embedded-link-check/Cargo.toml", pkg("embedded-link-check")),
    ("tools/embedded-link-check/src/main.rs", "fn main() {}\n".into()),
    ("tools/embedded-link-check/src/bin/extra.rs", "fn main() {}\n".into()),
  ];
  let extra_bin_refs: Vec<(&str, &str)> = extra_bin.iter().map(|(p, t)| (*p, t.as_str())).collect();
  let (ok, stdout, stderr) = run_with(
    &extra_bin_refs,
    serde_json::json!({
      "check-tests": {"steps": [{"name": "Workflow replays", "run": base_run}]},
      "kernel-no-std": link_job
    }),
  );
  assert!(!ok, "{stdout}");
  assert_eq!(stderr.lines().collect::<Vec<_>>(), vec![unrun_in(
    "tools/embedded-link-check/Cargo.toml",
    "embedded-link-check",
    "bin",
    "extra"
  )]);
  let host_extra_bin = [
    ("tools/execution-host-link-check/real-kernel/Cargo.toml", pkg("real-kernel-user")),
    ("tools/execution-host-link-check/real-kernel/src/bin/start.rs", "fn main() {}\n".into()),
    ("tools/execution-host-link-check/real-kernel/src/bin/extra.rs", "fn main() {}\n".into()),
  ];
  let host_refs: Vec<(&str, &str)> = host_extra_bin.iter().map(|(p, t)| (*p, t.as_str())).collect();
  let host_job = serde_json::json!({"steps": [{
    "name": "execution host link check (#946)",
    "shell": "bash",
    "run": "python3 tools/execution-host-link-check/check_test.py\npython3 tools/execution-host-link-check/check.py\n"
  }]});
  let (ok, stdout, stderr) = run_with(
    &host_refs[..2],
    serde_json::json!({
      "check-tests": {"steps": [{"name": "Workflow replays", "run": base_run}]},
      "kernel-no-std": host_job,
      "execution-host-link-check": host_job
    }),
  );
  assert!(ok, "{stdout}\n{stderr}");
  let (ok, stdout, stderr) = run_with(
    &host_refs,
    serde_json::json!({
      "check-tests": {"steps": [{"name": "Workflow replays", "run": base_run}]},
      "kernel-no-std": host_job,
      "execution-host-link-check": host_job
    }),
  );
  assert!(!ok, "{stdout}");
  assert_eq!(stderr.lines().collect::<Vec<_>>(), vec![unrun_in(
    "tools/execution-host-link-check/real-kernel/Cargo.toml",
    "real-kernel-user",
    "bin",
    "extra"
  )]);
}

/// Disabling or neutering the macOS `execution-host-link-check` job's step in `ci.yml` must fail
/// `xtask xtask-tests` even when the Linux step in `kernel-no-std` is intact (#2187).
#[test]
fn disabling_macos_execution_host_link_check_fails_xtask_tests() {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let root = tempdir().unwrap();
  let ci = ".github/workflows/ci.yml";
  let gates = "scripts/check_fast_gates.sh";
  for file in [ci, gates] {
    fs::create_dir_all(root.path().join(file).parent().unwrap()).unwrap();
    fs::copy(repo.join(file), root.path().join(file)).unwrap();
  }
  link_xtask_workspace(&repo, root.path());
  let real_kernel = root.path().join("tools/execution-host-link-check/real-kernel");
  fs::create_dir_all(real_kernel.join("src/bin")).unwrap();
  fs::write(
    real_kernel.join("Cargo.toml"),
    "[package]\nname = \"real-kernel-user\"\nversion = \"0.0.0\"\nedition = \"2021\"\n[workspace]\n",
  )
  .unwrap();
  fs::write(real_kernel.join("src/bin/start.rs"), "fn main() {}\n").unwrap();

  let run = || Command::new(env!("CARGO_BIN_EXE_xtask")).arg("xtask-tests").arg("--root").arg(root.path()).output();
  let baseline = run().unwrap();
  assert!(baseline.status.success(), "{}", String::from_utf8_lossy(&baseline.stderr));

  let ci_path = root.path().join(ci);
  let original = fs::read_to_string(&ci_path).unwrap();
  let macos_step_header = "      - name: execution host link check (#946)\n        shell: bash\n";
  let macos_check_line =
    "          python3 tools/execution-host-link-check/check.py ${ALSO_LINK:+--also-link-target \"$ALSO_LINK\"}\n";
  let expected = unrun_in("tools/execution-host-link-check/real-kernel/Cargo.toml", "real-kernel-user", "bin", "start");

  for (label, from, to) in [
    (
      "continue-on-error: true",
      macos_step_header,
      "      - name: execution host link check (#946)\n        continue-on-error: true\n        shell: bash\n",
    ),
    (
      "if: ${{ false }}",
      macos_step_header,
      "      - name: execution host link check (#946)\n        if: ${{ false }}\n        shell: bash\n",
    ),
    (
      "check.py || true",
      macos_check_line,
      "          python3 tools/execution-host-link-check/check.py ${ALSO_LINK:+--also-link-target \"$ALSO_LINK\"} || true\n",
    ),
    (
      "commented out check.py",
      macos_check_line,
      "          # python3 tools/execution-host-link-check/check.py ${ALSO_LINK:+--also-link-target \"$ALSO_LINK\"}\n",
    ),
  ] {
    assert_eq!(original.matches(from).count(), 1, "{label}: pattern must match macOS job uniquely");
    fs::write(&ci_path, original.replacen(from, to, 1)).unwrap();
    let output = run().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    assert_eq!(output.status.code(), Some(1), "{label}: expected failure, got {stderr}");
    assert!(stderr.lines().any(|line| line == expected), "{label}: missing {expected} in {stderr}");
    fs::write(&ci_path, &original).unwrap();
  }
}

/// A crate under `tools/` that belongs to the repository's root Cargo workspace (`Cargo.toml`) is
/// covered by the root workspace test step and must not pull root-workspace crates into
/// `xtask-tests`, while a standalone workspace under `tools/` still fails by name when unrun
/// (#1920, #2046).
#[test]
fn root_workspace_members_under_tools_are_skipped_while_standalone_workspaces_still_fail() {
  let root_member = [
    ("Cargo.toml", "[workspace]\nmembers = [\"crates/app\", \"tools/root-member\"]\n"),
    ("crates/app/Cargo.toml", "[package]\nname = \"app\"\nversion = \"0.0.0\"\nedition = \"2021\"\n"),
    ("crates/app/src/lib.rs", ""),
    ("tools/root-member/Cargo.toml", "[package]\nname = \"root-member\"\nversion = \"0.0.0\"\nedition = \"2021\"\n"),
    ("tools/root-member/src/lib.rs", ""),
  ];
  let (ok, stdout, stderr) = scan(&root_member, XBIN);
  assert!(ok, "{stdout}\n{stderr}");
  assert!(stderr.is_empty(), "{stderr}");
  assert!(!stdout.contains("app\t"), "{stdout}");
  assert!(!stdout.contains("root-member\t"), "{stdout}");

  let mut with_standalone = root_member.to_vec();
  with_standalone.extend([
    (
      "tools/standalone/Cargo.toml",
      "[package]\nname = \"standalone\"\nversion = \"0.0.0\"\nedition = \"2021\"\n[workspace]\n",
    ),
    ("tools/standalone/src/lib.rs", ""),
  ]);
  let (ok, stdout, stderr) = scan(&with_standalone, XBIN);
  assert!(!ok, "{stdout}");
  assert_eq!(stderr.lines().collect::<Vec<_>>(), vec![unrun_in(
    "tools/standalone/Cargo.toml",
    "standalone",
    "lib",
    "standalone"
  )]);
}

const ITF_MBT_CADENCE: &str = "ci.yml: itf-mbt must run cached ITF MBT replay on every Ready pull request with zero \
                               Node.js/quint setup, replay-pool on every shard, and trace evidence \
                               verification (ITF_MBT_IF, itf_mbt_job_structural)";
const ITF_MBT_MATRIX: &str = "ci.yml: itf-mbt must take its matrix from matrix-plan, and itf-mbt-gate must require every \
                              shard of it";
const WORKSPACE_MATRIX: &str = "ci.yml: check-tests-workspace must take its matrix from matrix-plan, and \
                                check must require every shard of it";
const TOOLS_MATRIX: &str = "ci.yml: check-tools must take its matrix from matrix-plan, and check-tools-gate must require \
                            every shard of it";
const MATRIX_PLAN: &str = "ci.yml: matrix-plan must run `xtask matrix-plan` once with the repository variable of each \
                           planned matrix, beside pr-ci-jobs under the other conditions of the full check, and give its \
                           outputs";
const ITF_CACHE_CADENCE: &str = "ci.yml: itf-cache-verify must run the full 1:1 itf-cache verify whenever itf-mbt \
                                 runs (ITF_MBT_IF, itf_cache_verify_job_structural)";
const QUINT_CADENCE: &str = "ci.yml: quint-parts and quint must run live quint-connect MBT on schedule and \
                             workflow_dispatch only, and may not continue on error (QUINT_PARTS_IF, QUINT_IF, \
                             quint_job_structural)";
const PR_READINESS_CONTRACT: &str = "pr-readiness.yml: the reviewed merge group trigger and job contract changed";
const READINESS_SPLIT: &str = "pr-readiness.yml: every run without a reviewed group of its own must share the fixed group pr-readiness with one waiting run, or runs pile up (#2510)";
const READINESS_REPLACED: &str = "pr-readiness.yml: a run that no other run stands in for must keep its own group, or a run in pr-readiness replaces it while it waits (#2510)";
const READINESS_CANCELS: &str =
  "pr-readiness.yml: cancel-in-progress must be false, or steady events cancel every run before it publishes (#2510)";
const READINESS_SILENT: &str = "pr-readiness.yml: no job or step may have an unreviewed if or a continue-on-error, or a run that reads nothing replaces a waiting run that would have read (#2510)";
const READINESS_LONG: &str = "pr-readiness.yml: every job must keep its reviewed timeout-minutes (trusted-build 10, reconcile 10, merge-group 10), because a hung job holds the queue of every pull request (#2510)";
const CI_SUCCESS_CONTRACT: &str =
  "ci-success.yml: the reviewed CI Success trigger, trusted-build, App token or publish contract changed (#1269)";
const QUINT_HOURLY: &str = "quint-verify.yml: the hourly shards may not continue on error (QUINT_VERIFY_HOURLY_STEPS)";

/// The cache of `check` in `ci.yml` and the step after it.
const CHECK_SETUP: &str = "      - uses: Swatinem/rust-cache@d1527c8f67ef9af357290475d4af4b0fab8f12e0 # v2
        with:
          shared-key: check-xtask
          cache-targets: false
          save-if: ${{ (github.event_name == 'schedule' || github.event_name == 'workflow_dispatch' && inputs.hourly && github.triggering_actor == 'github-actions[bot]') && github.ref == 'refs/heads/main' }}
          workspaces: tools/xtask
      - uses: ./.github/actions/cargo-build-jobs
";
const CHECK_CACHE: &str =
  "expected check to cache only the registry of tools/xtask, before cargo-build-jobs";
/// How a step of `ci.yml` starts xtask.
const XTASK: &str = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask --";

#[test]
fn workflow_and_local_drift_are_rejected() {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let root = copy_workflow_repo(&repo);
  let script = "scripts/check_pr.sh";
  let ci = ".github/workflows/ci.yml";
  let draft = ".github/workflows/draft-ready.yml";
  let quint = ".github/workflows/quint-verify.yml";
  let lean = ".github/workflows/lean-verify.yml";
  let syn = "scripts/syn_check.sh";
  let run_in =
    |dir: &Path| Command::new(env!("CARGO_BIN_EXE_xtask")).current_dir(dir).arg("check-workflows").output().unwrap();
  let baseline = run_in(root.path());
  assert!(baseline.status.success(), "{}", String::from_utf8_lossy(&baseline.stderr));
  let sonar = ".github/workflows/sonarqube-cloud.yml";
  let workflow = fs::read_to_string(repo.join(sonar)).unwrap();
  let revision = workflow.split_once("sonarqube-scan-action@").unwrap().1.split_whitespace().next().unwrap();
  let contract = "runner or event contract changed in sonarqube-cloud.yml";
  let step = |name| format!("expected reviewed step: {name}\n{contract}");
  let cases = [
    (
      lean,
      "github.event.action == 'synchronize'",
      "github.event_name == 'workflow_dispatch'",
      "lean-verify.yml: keep full runs in separate workflow groups",
    ),
    (
      lean,
      "    name: Detect Lean Changes\n",
      "    name: Detect Lean Changes\n    concurrency: lean-verify-full\n",
      "lean-verify.yml: keep full runs in separate workflow groups",
    ),
    (
      lean,
      "      cancel-in-progress: false",
      "      cancel-in-progress: true",
      "lean-verify.yml: keep every waiting full proof",
    ),
    (sonar, "  schedule:", "  pull_request:\n  schedule:", contract),
    (
      sonar,
      "  schedule:",
      "  push:\n    branches: [main]\n  schedule:",
      "sonarqube-cloud.yml: the concurrency group of a push to main lacks github.sha, so a newer push replaces the \
       pending run (#1217)",
    ),
    (sonar, "47 2 * * *", "0 0 * * *", contract),
    (sonar, "ubuntu-latest", "self-hosted", contract),
    (sonar, "contents: read", "contents: write", contract),
    (sonar, "jobs:", "env:\n  SONAR_TOKEN: ${{ secrets.SONAR_TOKEN }}\njobs:", contract),
    (sonar, "    env:", "    env:\n      SONAR_TOKEN: ${{ secrets.SONAR_TOKEN }}", contract),
    (sonar, "    runs-on:", "    container: example/image:latest\n    runs-on:", contract),
    (
      sonar,
      "        with:",
      "        env:\n          EXTRA: ${{ secrets.SONAR_TOKEN }}\n        with:",
      &step("actions/checkout"),
    ),
    (sonar, "cancel-in-progress: false", "cancel-in-progress: true", contract),
    (sonar, "format('sonarqube-cloud-{0}', github.ref)", "format('sonarqube-cloud-{0}', github.sha)", contract),
    (sonar, "    runs-on:", "    continue-on-error: true\n    runs-on:", contract),
    (sonar, "github.ref != 'refs/heads/main'", "false", &step("Skip other refs")),
    (
      sonar,
      "github.ref == 'refs/heads/main' && env.HAS_TOKEN != 'true' && github.event_name ==",
      "env.HAS_TOKEN != 'true' && github.event_name ==",
      &step("Require token for dispatch"),
    ),
    (sonar, "    runs-on:", "    permissions: write-all\n    runs-on:", contract),
    (sonar, "secrets.SONAR_TOKEN != ''", "true", contract),
    (
      ".github/workflows/cargo-mutants.yml",
      "fail-fast: false",
      "fail-fast: true",
      "cargo-mutants.yml: the cargo-mutants shard matrix, baseline, aggregate or workflow contract changed",
    ),
    (
      ".github/workflows/cargo-mutants.yml",
      "max-parallel: 8",
      "max-parallel: 64",
      "cargo-mutants.yml: the cargo-mutants shard matrix, baseline, aggregate or workflow contract changed",
    ),
    (
      ".github/workflows/cargo-mutants.yml",
      "          CARGO_MUTANTS_SHARDS_RESULT: ${{ needs.shards.result }}\n",
      "",
      "cargo-mutants.yml: the cargo-mutants shard matrix, baseline, aggregate or workflow contract changed",
    ),
    (
      "Makefile.toml",
      "[tasks.ci-cargo-mutants-shard]\ncommand = \"cargo\"\n",
      "[tasks.ci-cargo-mutants-shard]\n",
      "Makefile.toml: ci-cargo-mutants-shard must run cargo",
    ),
    (
      "Makefile.toml",
      "\"cargo-mutants\", \"aggregate\"",
      "\"cargo-mutants\", \"shard\"",
      "Makefile.toml: ci-cargo-mutants-aggregate must keep the reviewed ordered cargo arguments",
    ),
    (sonar, "exit 1", "exit 0", &step("Require token for dispatch")),
    (sonar, "::notice::Skipping", "::error::Skipping", &step("Skip automatic analysis")),
    (sonar, "fetch-depth: 0", "fetch-depth: 1", &step("actions/checkout")),
    (sonar, "persist-credentials: false", "persist-credentials: true", &step("actions/checkout")),
    (sonar, "origin refs/heads/main", "origin HEAD", &step("Read current main")),
    (sonar, "steps.main.outputs.sha == github.sha", "true", &step("SonarSource/sonarqube-scan-action")),
    (
      sonar,
      revision,
      "v9",
      "sonarqube-cloud.yml: invalid pin or cache policy for SonarSource/sonarqube-scan-action@v9",
    ),
    // Quint Verify back on a pull request or merge group, or off its hourly cron.
    (
      quint,
      "on:\n  schedule:\n",
      "on:\n  pull_request:\n    types: [opened, synchronize, reopened, ready_for_review]\n  schedule:\n",
      "runner or event contract changed in quint-verify.yml",
    ),
    (
      quint,
      "on:\n  schedule:\n",
      "on:\n  merge_group:\n    types: [checks_requested]\n  schedule:\n",
      "runner or event contract changed in quint-verify.yml",
    ),
    (quint, "    - cron: \"37 */3 * * 0-5\"\n", "", "runner or event contract changed in quint-verify.yml"),
    // The MBT step made optional or skipped on a pull request while the part still reports quint-ran.
    (
      ci,
      "      - name: quint-connect MBT\n",
      "      - name: quint-connect MBT\n        continue-on-error: true\n",
      QUINT_CADENCE,
    ),
    (
      ci,
      "      - name: quint-connect MBT\n        if: ${{ matrix.part == 'mbt' }}\n",
      "      - name: quint-connect MBT\n        if: ${{ matrix.part == 'mbt' && github.event_name != 'pull_request' }}\n",
      QUINT_CADENCE,
    ),
    (
      ci,
      "      - name: Verify MBT trace evidence (#1982)\n",
      "      - name: Verify MBT trace evidence (#1982)\n        continue-on-error: true\n",
      ITF_MBT_CADENCE,
    ),
    (
      ci,
      "        run: cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- mbt-trace-evidence \
       --evidence \"$RUNNER_TEMP/mbt-trace-evidence.jsonl\" --root . --job quint --shard \
       \"$QUINT_SHARD/$QUINT_SHARDS\" --lists \"$RUNNER_TEMP/mbt-test-lists\"\n",
      "        run: cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- mbt-trace-evidence \
       --evidence \"$RUNNER_TEMP/mbt-trace-evidence.jsonl\" --root . --job quint --shard \
       \"$QUINT_SHARD/$QUINT_SHARDS\" --lists \"$RUNNER_TEMP/mbt-test-lists\" || true\n",
      QUINT_CADENCE,
    ),
    (
      ci,
      "        run: cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- mbt-trace-evidence \
       --evidence \"$RUNNER_TEMP/mbt-trace-evidence.jsonl\" --root . --job quint --shard \
       \"$QUINT_SHARD/$QUINT_SHARDS\" --lists \"$RUNNER_TEMP/mbt-test-lists\"\n",
      "        run: cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- mbt-trace-evidence \
       --evidence \"$RUNNER_TEMP/mbt-trace-evidence.jsonl\" --root . --job quint --shard \
       \"$QUINT_SHARD/$QUINT_SHARDS\" --lists \"$RUNNER_TEMP/mbt-test-lists\"; true\n",
      QUINT_CADENCE,
    ),
    (
      ci,
      "        run: cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin quint-shim -- \
       --install node_modules/.bin\n",
      "        run: cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin quint-shim -- \
       --install node_modules/.bin || true\n",
      QUINT_CADENCE,
    ),
    (
      ci,
      "        run: PATH=\"$PWD/node_modules/.bin:$PATH\" cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- replay-pool\n",
      "        run: PATH=\"$PWD/node_modules/.bin:$PATH\" cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- replay-pool || true\n",
      QUINT_CADENCE,
    ),
    (
      ci,
      "        run: cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- quint-fixtures --check \
       \"--shard=$QUINT_SHARD/$QUINT_SHARDS\"\n",
      "        run: cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- quint-fixtures --check \
       \"--shard=$QUINT_SHARD/$QUINT_SHARDS\" || true\n",
      QUINT_CADENCE,
    ),
    (
      ci,
      "          FRAKTOR_MBT_TRACE_EVIDENCE: ${{ runner.temp }}/mbt-trace-evidence.jsonl\n",
      "",
      ITF_MBT_CADENCE,
    ),
    // Each shard of itf-mbt must run (#3430), with the replay, the selection check and the evidence
    // check of its own suites.
    (
      ci,
      "        shard: ${{ fromJSON(needs.matrix-plan.outputs.itf-mbt-shards-json) }}\n",
      "        shard: [1, 2, 3, 4]\n",
      ITF_MBT_MATRIX,
    ),
    (
      ci,
      "      fail-fast: false\n      matrix:\n        shard: ${{ fromJSON(needs.matrix-plan.outputs.itf-mbt-shards-json) }}\n",
      "      fail-fast: true\n      matrix:\n        shard: ${{ fromJSON(needs.matrix-plan.outputs.itf-mbt-shards-json) }}\n",
      ITF_MBT_MATRIX,
    ),
    (
      ci,
      "-- replay-pool --shard \"${{ matrix.shard }}/${{ needs.matrix-plan.outputs.itf-mbt-shard-count }}\"\n",
      "-- replay-pool --shard \"1/4\"\n",
      ITF_MBT_CADENCE,
    ),
    (
      ci,
      "-- replay-pool --shard \"${{ matrix.shard }}/${{ needs.matrix-plan.outputs.itf-mbt-shard-count }}\" --check-selection\n",
      "-- replay-pool --shard \"1/4\" --check-selection\n",
      ITF_MBT_CADENCE,
    ),
    (
      ci,
      "--root . --job quint --shard \"${{ matrix.shard }}/${{ needs.matrix-plan.outputs.itf-mbt-shard-count }}\" --lists",
      "--root . --job quint --shard \"1/4\" --lists",
      ITF_MBT_CADENCE,
    ),
    // One shard has the time of the four.
    (
      ci,
      "    timeout-minutes: ${{ needs.matrix-plan.outputs.itf-mbt-shard-count == '1' && 60 || 30 }}\n",
      "    timeout-minutes: 30\n",
      ITF_MBT_CADENCE,
    ),
    // A plan that waits for the selector, or that a Draft starts.
    (
      ci,
      "  matrix-plan:\n    needs: [schedule-gate]\n",
      "  matrix-plan:\n    needs: [pr-ci-jobs, schedule-gate]\n",
      MATRIX_PLAN,
    ),
    (
      ci,
      " && !(github.event_name == 'pull_request' && github.event.pull_request.draft) }}\n    # Rendered by `xtask \
       workflow-route render gate` from the routing table (#1319).\n    runs-on: ubuntu-latest\n    timeout-minutes: 10\n    \
       permissions:\n      contents: read\n    outputs:\n      check-tests-workspace-shard-count",
      " }}\n    # Rendered by `xtask workflow-route render gate` from the routing table (#1319).\n    runs-on: \
       ubuntu-latest\n    timeout-minutes: 10\n    permissions:\n      contents: read\n    outputs:\n      \
       check-tests-workspace-shard-count",
      MATRIX_PLAN,
    ),
    // A plan that does not read the variable, or does not give what it planned.
    (ci, "          ITF_MBT_SHARDS: ${{ vars.ITF_MBT_SHARDS }}\n", "          ITF_MBT_SHARDS: '4'\n", MATRIX_PLAN),
    (
      ci,
      "      itf-mbt-shard-count: ${{ steps.plan.outputs.itf-mbt-shard-count }}\n",
      "      itf-mbt-shard-count: 4\n",
      MATRIX_PLAN,
    ),
    // A matrix that starts without a plan, a gate that a failed shard does not stop, and a gate that
    // does not compare the matrix with the plan.
    (
      ci,
      " && !github.event.pull_request.draft && needs.matrix-plan.result == 'success' }}\n",
      " && !github.event.pull_request.draft }}\n",
      ITF_MBT_CADENCE,
    ),
    (
      ci,
      "    if: ${{ !cancelled() && needs.itf-mbt.result == 'success' }}\n",
      "    if: ${{ !cancelled() }}\n",
      ITF_MBT_MATRIX,
    ),
    (
      ci,
      "          SHARDS_JSON: ${{ needs.matrix-plan.outputs.itf-mbt-shards-json }}\n",
      "          SHARDS_JSON: '[1,2,3,4]'\n",
      ITF_MBT_MATRIX,
    ),
    (
      ci,
      " && jobs.itf-mbt-gate.outputs.result == 'success' && 'true'",
      " && 'true'",
      "layout=false",
    ),
    (ci, "jobs.itf-cache-verify.outputs.ran == 'true' && ", "", "layout=false"),
    // The cache is verified in full whenever itf-mbt replays it, and a failure is not hidden.
    (
      ci,
      "itf-cache verify --require-full-coverage\n",
      "itf-cache verify --require-full-coverage || true\n",
      ITF_CACHE_CADENCE,
    ),
    (
      ci,
      "      - name: Verify ITF trace cache (1:1 coverage)\n",
      "      - name: Verify ITF trace cache (1:1 coverage)\n        if: ${{ !cancelled() }}\n",
      ITF_CACHE_CADENCE,
    ),
    (
      ci,
      "      - name: Verify ITF trace cache (1:1 coverage)\n",
      "      - name: Verify ITF trace cache (1:1 coverage)\n        continue-on-error: true\n",
      ITF_CACHE_CADENCE,
    ),
    (
      ci,
      "  itf-cache-verify:\n    needs: [pr-ci-jobs]\n    if: ${{ !cancelled() && ",
      "  itf-cache-verify:\n    needs: [pr-ci-jobs]\n    if: ${{ !cancelled() && needs.pr-ci-jobs.outputs.quint-pr-checks != 'false' && ",
      ITF_CACHE_CADENCE,
    ),
    // Another commit's cache says nothing about the traces that itf-mbt replays.
    (
      ci,
      "      - uses: ./.github/actions/workspace-rust\n      # A runner of GitHub gets no key, so this asks the public mirror alone (#4205).\n",
      "        with:\n          ref: main\n      - uses: ./.github/actions/workspace-rust\n      # A runner of GitHub gets no key, so this asks the public mirror alone (#4205).\n",
      ITF_CACHE_CADENCE,
    ),
    // itf-mbt must never pull in Node.js or weaken cache mode.
    (
      ci,
      "          FRAKTOR_MBT_MODE: cache\n",
      "          FRAKTOR_MBT_MODE: live\n",
      ITF_MBT_CADENCE,
    ),
    (
      ci,
      "        run: cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- itf-cache verify --require-full-coverage\n",
      "        run: cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- itf-cache verify\n",
      "ci.yml: itf-cache-verify: its command that reads the traces changed (TraceJob::reading_command)",
    ),
    (
      ci,
      "          FRAKTOR_MBT_MODE: live\n",
      "          FRAKTOR_MBT_MODE: cache\n",
      QUINT_CADENCE,
    ),
    // The hourly specs part given a spec list instead of checking every spec with no argument.
    (
      ci,
      "        run: bash scripts/quint-check-specs.sh\n",
      "        run: bash scripts/quint-check-specs.sh crates/actor/kernel/specs/impl/child_order_impl.qnt\n",
      QUINT_CADENCE,
    ),
    (
      ci,
      "        with:\n          fetch-depth: 2\n      - uses: ./.github/actions/workspace-rust\n",
      "      - uses: ./.github/actions/workspace-rust\n",
      ITF_MBT_CADENCE,
    ),
    // The specs part calls `cargo metadata` and must have workspace-rust prepared (#2184).
    (
      ci,
      "      - uses: ./.github/actions/workspace-rust\n        if: matrix.part == 'mbt' || matrix.part == 'fixtures' \
       || matrix.part == 'specs'\n",
      "      - uses: ./.github/actions/workspace-rust\n        if: matrix.part == 'mbt' || matrix.part == \
       'fixtures'\n",
      QUINT_CADENCE,
    ),
    // The hourly Apalache shards made optional.
    (
      quint,
      "    name: Quint Verify (hourly ${{ matrix.shard }}/24)\n",
      "    name: Quint Verify (hourly ${{ matrix.shard }}/24)\n    continue-on-error: true\n",
      QUINT_HOURLY,
    ),
    (
      quint,
      "          base-ref: ''\n          working-directory: .\n",
      "          base-ref: ''\n          working-directory: .\n        continue-on-error: true\n",
      QUINT_HOURLY,
    ),
    // quint-parts and quint must stay off pull_request and merge_group; itf-mbt must stay on pull_request.
    (
      ci,
      "  itf-mbt:\n    needs: [pr-ci-jobs, matrix-plan]\n    # Without a number of shards there is no matrix: matrix-plan has failed, and so has the run.\n    if: ${{ !cancelled() && github.event_name == 'pull_request'",
      "  itf-mbt:\n    needs: [pr-ci-jobs, matrix-plan]\n    if: ${{ !cancelled() && github.event_name == 'schedule'",
      ITF_MBT_CADENCE,
    ),
    (ci, "github.event_name != 'pull_request' && github.event_name != 'merge_group' && needs.quint-parts.result", "needs.quint-parts.result", QUINT_CADENCE),
    (
      ci,
      "    name: quint (${{ matrix.label }})\n",
      "    name: quint (${{ matrix.label }})\n    continue-on-error: true\n",
      "ci.yml: job quint must not set continue-on-error",
    ),
    (
      ci,
      "\njobs:\n",
      "\njobs:\n  future-job:\n    runs-on: ubuntu-latest\n    continue-on-error: false\n",
      "ci.yml: job future-job must not set continue-on-error",
    ),
    (
      ".github/workflows/main-pr-ci.yml",
      r#"if [[ "$ITF_MBT_RAN" != true ]]; then"#,
      r#"if [[ "$ITF_MBT_RAN" == false ]]; then"#,
      "gate=false",
    ),
    (
      ".github/workflows/main-pr-ci.yml",
      r#"if [[ "$QUINT_PR_CHECKS_NEEDED" != false && "$QUINT_PR_CHECKS_RAN" != true ]]; then"#,
      r#"if [[ "$QUINT_PR_CHECKS_NEEDED" == true && "$QUINT_PR_CHECKS_RAN" == false ]]; then"#,
      "gate=false",
    ),
    (
      ".github/workflows/main-pr-ci.yml",
      r#"if [[ "$EVENT" == pull_request && "$PR_CI_HOSTED_PLATFORM_CHECKS_MODE" == off ]]; then"#,
      r#"if [[ "$PR_CI_HOSTED_PLATFORM_CHECKS_MODE" == off ]]; then"#,
      "gate=false",
    ),
    (
      ".github/workflows/main-pr-ci.yml",
      "printf '::warning::%s\\n' \"$hosted_reason\"",
      "printf '%s\\n' \"$hosted_reason\"",
      "gate=false",
    ),
    (
      ci,
      "python3 scripts/mbt_test_selection.py --job no-std-reentry check",
      "python3 scripts/mbt_test_selection.py --job no-std-reentry check && python3 scripts/check_workflows.py",
      "missing local script scripts/check_workflows.py",
    ),
    (ci, "timeout-minutes: 54", "timeout-minutes: 55", "layout=false"),
    // Each shard builds its part and leaves the evidence of it; check joins all parts.
    (ci, " --shard-inventory \"$RUNNER_TEMP/cargo-inventory-${{ matrix.shard }}.json\"", "", "layout=false"),
    (ci, "check-run --workspace-shard \"${{ matrix.shard }}/", "check-run --workspace-shard \"1/", "layout=false"),
    (ci, "            ${{ runner.temp }}/cargo-inventory-${{ matrix.shard }}.json\n", "", "layout=false"),
    (
      ci,
      "          name: check-tests-shard-${{ matrix.shard }}\n",
      "          name: check-tests-shard-1\n",
      "layout=false",
    ),
    (
      ci,
      "cargo-inventory-${{ matrix.shard }}.json\n          if-no-files-found: error\n",
      "cargo-inventory-${{ matrix.shard }}.json\n          if-no-files-found: ignore\n",
      "layout=false",
    ),
    (
      ci,
      "      - name: Upload shard report and Cargo inventory\n",
      "      - name: Upload shard report and Cargo inventory\n        if: ${{ matrix.shard == 1 }}\n",
      "layout=false",
    ),
    (
      ci,
      "        shard: ${{ fromJSON(needs.matrix-plan.outputs.check-tests-workspace-shards-json) }}\n",
      "        shard: [1]\n",
      WORKSPACE_MATRIX,
    ),
    (
      ci,
      "          TESTS_RESULT: ${{ needs.check-tests-workspace.result }}\n",
      "          TESTS_RESULT: success\n",
      WORKSPACE_MATRIX,
    ),
    // check requires every shard itself, before it reads what the shards uploaded.
    (
      ci,
      "          SHARDS_JSON: ${{ needs.matrix-plan.outputs.check-tests-workspace-shards-json }}\n",
      "          SHARDS_JSON: \"[1]\"\n",
      WORKSPACE_MATRIX,
    ),
    (
      ci,
      "      - name: Require every check-tests-workspace shard\n",
      "      - name: Require every check-tests-workspace shard\n        if: ${{ github.event_name == 'schedule' }}\n",
      WORKSPACE_MATRIX,
    ),
    (
      ci,
      "      - name: Require every check-tests-workspace shard\n",
      "      - name: Require every check-tests-workspace shard\n        continue-on-error: true\n",
      WORKSPACE_MATRIX,
    ),
    (ci, "    needs: [check-tests-workspace, check-loom, ", "    needs: [check-loom, ", WORKSPACE_MATRIX),
    (
      ci,
      "        shard: ${{ fromJSON(needs.matrix-plan.outputs.check-tools-shards-json) }}\n",
      "        shard: [1, 2]\n",
      TOOLS_MATRIX,
    ),
    (
      ci,
      "          TESTS_RESULT: ${{ needs.check-tools.result }}\n",
      "          TESTS_RESULT: success\n",
      TOOLS_MATRIX,
    ),
    (ci, "matrix-plan, check-tools, check-tools-gate, ", "matrix-plan, check-tools, ", "layout=false"),
    (ci, "      check-tools-owners: ${{ steps.plan.outputs.check-tools-owners }}\n", "", MATRIX_PLAN),
    // The joins get the number of the plan, never one of their own.
    (
      ci,
      "\"$RUNNER_TEMP/cargo-inventory.json\" \"$RUNNER_TEMP/check-tests-shards\" \"${{ needs.matrix-plan.outputs.check-tests-workspace-shard-count }}\"",
      "\"$RUNNER_TEMP/cargo-inventory.json\" \"$RUNNER_TEMP/check-tests-shards\" \"1\"",
      "layout=false",
    ),
    (
      ci,
      "\"$RUNNER_TEMP/mbt-test-lists/workspace.json\" \"$RUNNER_TEMP/check-tests-shards\" \"${{ needs.matrix-plan.outputs.check-tests-workspace-shard-count }}\"",
      "\"$RUNNER_TEMP/mbt-test-lists/workspace.json\" \"$RUNNER_TEMP/check-tests-shards\" \"1\"",
      "layout=false",
    ),
    (
      ci,
      "check-run --merge-shards --inventory \"$RUNNER_TEMP/cargo-inventory.json\"",
      "check-run --merge-shards",
      "layout=false",
    ),
    (ci, "          pattern: check-tests-shard-*\n", "          pattern: check-tests-shard-1\n", "layout=false"),
    (ci, "      - name: check-inventory\n        id: Inventory\n", "      - name: check-inventory\n        id: Inventory\n        if: ${{ always() }}\n", "layout=false"),
    // check joins what the shards uploaded, so it gets no setup that only a shard needs.
    (
      ci,
      CHECK_SETUP,
      &*format!("{CHECK_SETUP}      - uses: astral-sh/setup-uv@d0cc045d04ccac9d8b7881df0226f9e82c39688e # v6\n"),
      "check uses astral-sh/setup-uv, which none of its steps needs",
    ),
    (
      ci,
      CHECK_SETUP,
      &*format!("{CHECK_SETUP}      - run: makers ci-check-workflows-download\n"),
      "expected reviewed step: ./.github/actions/cargo-make",
    ),
    (
      ci,
      CHECK_SETUP,
      &*format!("{CHECK_SETUP}      - run: {XTASK} check-workflows --download\n"),
      "check runs --download, which only the test shards need",
    ),
    (
      ci,
      CHECK_SETUP,
      &*format!("{CHECK_SETUP}      - run: {XTASK} install-nextest nextest.tar.gz nextest-bin\n"),
      "check runs install-nextest, which only the test shards need",
    ),
    // Its cache holds the registry of tools/xtask, never the root workspace or a target directory.
    (
      ci,
      CHECK_SETUP,
      &*CHECK_SETUP.replace("          workspaces: tools/xtask\n", ""),
      "check caches the workspaces [] and builds {\"tools/xtask\"}",
    ),
    (
      ci,
      CHECK_SETUP,
      &*CHECK_SETUP.replace("workspaces: tools/xtask\n", "workspaces: |\n            .\n            tools/xtask\n"),
      "check caches the workspaces [\".\", \"tools/xtask\"] and builds {\"tools/xtask\"}",
    ),
    (
      ci,
      CHECK_SETUP,
      &*CHECK_SETUP.replace("cache-targets: false", "cache-targets: true"),
      CHECK_CACHE,
    ),
    (
      ci,
      CHECK_SETUP,
      &*CHECK_SETUP.replace("shared-key: check-xtask", "key: check"),
      CHECK_CACHE,
    ),
    (ci, CHECK_SETUP, "      - uses: ./.github/actions/cargo-build-jobs\n", CHECK_CACHE),
    (
      ci,
      CHECK_SETUP,
      &*CHECK_SETUP.replace("        with:\n", "        if: ${{ github.ref == 'refs/heads/main' }}\n        with:\n"),
      CHECK_CACHE,
    ),
    (
      ci,
      CHECK_SETUP,
      &*format!("      - uses: ./.github/actions/cargo-build-jobs\n{CHECK_SETUP}"),
      CHECK_CACHE,
    ),
    (ci, CHECK_SETUP, &*format!("{CHECK_SETUP}{CHECK_SETUP}"), CHECK_CACHE),
    // What check-tests and check verify stays required, and no default shell or directory changes it.
    (
      ci,
      "\n  check-tests:\n",
      "\n  check-tests:\n    defaults: { run: { shell: \"true {0}\" } }\n",
      "layout=false",
    ),
    (
      ci,
      "\n  check:\n",
      "\n  check:\n    defaults: { run: { working-directory: tools } }\n",
      "ci.yml: check must run makers from the repository root with the default shell",
    ),
    (
      ci,
      " --job check check --scope product\n",
      " --job check check --scope tools\n",
      "expected reviewed step: MBT replays are selected (--scope product)",
    ),
    (ci, "-- check-workflows --receipt tests\n", "-- check-workflows --receipt lints\n", "layout=false"),
    (
      ci,
      "        run: python3 scripts/mbt_test_selection.py --job check check --scope product\n",
      "        if: ${{ github.event_name == 'schedule' }}\n        run: python3 scripts/mbt_test_selection.py --job check check --scope product\n",
      "expected reviewed step: MBT replays are selected (--scope product)",
    ),
    (ci, "        id: Nextest\n", "        id: Nextest\n        continue-on-error: true\n", "layout=false"),
    (ci, "        id: Nextest\n", "        id: Nextest\n        if: ${{ false }}\n", "layout=false"),
    (ci, "        id: Inventory\n", "        id: Inventory\n        if: ${{ false }}\n", "layout=false"),
    (
      ci,
      "      - name: Record tests evidence\n",
      "      - run: 'true'\n      - name: Record tests evidence\n",
      "expected reviewed step: Record tests evidence",
    ),
    // check waits for every job that it asks for, and no condition lets it stay out.
    (ci, "check-tests-workspace, check-loom, check-tests, ", "check-tests-workspace, check-tests, ", "layout=false"),
    (ci, "check-loom, check-tests, check-lints, ", "check-loom, check-lints, ", "layout=false"),
    (ci, "check-tests, check-lints, check-lints-build, ", "check-tests, check-lints-build, ", "layout=false"),
    (ci, "check-tests, check-lints, check-lints-build, ", "check-tests, check-lints, ", "layout=false"),
    (ci, KERNEL_LOOM, "", "expected reviewed step: kernel loom tests (#1915)"),
    // check-tests runs the checks of a pull request that need no shard, with the values of the event.
    (
      ci,
      "          PR_NUMBER: ${{ github.event.pull_request.number }}\n          GROUP_BASE",
      "          PR_NUMBER: '1'\n          GROUP_BASE",
      "expected reviewed step: Ignored tests name no issue this PR closes (#1557)",
    ),
    (
      ci,
      "          GH_TOKEN: ${{ github.token }}\n          EVENT: ${{ github.event_name }}\n",
      "          EVENT: ${{ github.event_name }}\n",
      "expected reviewed step: Ignored tests name no issue this PR closes (#1557)",
    ),
    (
      ci,
      "          BASE_SHA: ${{ github.event.pull_request.base.sha }}\n",
      "          BASE_SHA: ${{ github.event.pull_request.head.sha }}\n",
      "expected reviewed step: Verify PR test merge parents",
    ),
    (
      ci,
      "          python3 scripts/report_qnt_gaps.py --base \"$MBT_BASE_SHA\" --fetch-base \"${merge_parent[@]}\" | tee -a \"$GITHUB_STEP_SUMMARY\"\n          python3 scripts/report_qnt_gaps_test.py\n",
      "          python3 scripts/report_qnt_gaps_test.py\n",
      "expected reviewed step: Report Quint and MBT gaps",
    ),
    (
      ci,
      "  check-tests:\n    # A pull_request that changes only Markdown runs docs-check instead\n",
      "  check-tests:\n    continue-on-error: true\n    # A pull_request that changes only Markdown runs docs-check instead\n",
      "ci.yml: job check-tests must not set continue-on-error",
    ),
    (
      ci,
      "        if: ${{ github.event_name == 'pull_request' && github.base_ref == 'main' }}\n",
      "        if: ${{ github.event_name == 'merge_group' }}\n",
      "expected reviewed step: Verify PR test merge parents",
    ),
    (
      ci,
      "          bash scripts/verify_pr_test_merge.sh \"$GITHUB_SHA\"",
      "          bash scripts/verify_pr_test_merge.sh \"$HEAD_SHA\"",
      "expected reviewed step: Verify PR test merge parents",
    ),
    (
      ci,
      "          python3 scripts/check_ignored_tests.py --annotate \"${args[@]}\"\n",
      "          python3 scripts/check_ignored_tests.py --annotate \"${args[@]}\" || true\n",
      "expected reviewed step: Ignored tests name no issue this PR closes (#1557)",
    ),
    (
      ci,
      "          python3 scripts/report_qnt_gaps_test.py\n",
      "",
      "expected reviewed step: Report Quint and MBT gaps",
    ),
    (
      ci,
      KERNEL_LOOM,
      &*format!("{KERNEL_LOOM}        continue-on-error: true\n"),
      "expected reviewed step: kernel loom tests (#1915)",
    ),
    (ci, "  check-loom:\n", "  check-loom:\n    env: { RUSTFLAGS: --cap-lints=allow }\n", "layout=false"),
    (
      ci,
      "  check-loom:\n    needs: [pr-ci-jobs, schedule-gate]\n",
      "  check-loom:\n    needs: [pr-ci-jobs]\n",
      "layout=false",
    ),
    // The feature tests of shard 1 and the lists that prove what they selected.
    (ci, PORT_TEST, "", "expected reviewed step: cargo test (port contracts with tokio)"),
    (
      ci,
      PORT_TEST,
      &*format!("{PORT_TEST}        continue-on-error: true\n"),
      "layout=false",
    ),
    (
      ci,
      "        id: Tracing\n        if: ${{ matrix.shard == 1 }}\n",
      "        id: Tracing\n        if: ${{ matrix.shard == 3 }}\n",
      "expected reviewed step: cargo test (tracing logger)",
    ),
    (
      ci,
      "run: cargo test --locked -p fraktor-edge --features client,gateway",
      "run: cargo test --locked -p fraktor-edge --features client",
      "expected reviewed step: cargo test (edge client and gateway)",
    ),
    (
      ci,
      "          name: check-tests-feature-lists\n          path: ${{ runner.temp }}/mbt-test-lists\n          if-no-files-found: error\n",
      "          name: check-tests-feature-lists\n          path: ${{ runner.temp }}/mbt-test-lists\n          if-no-files-found: ignore\n",
      "layout=false",
    ),
    (
      ci,
      "          name: check-tests-feature-lists\n          path: ${{ runner.temp }}/mbt-test-lists\n      - name: Download workspace",
      "          name: check-tests-feature-lists\n          path: ${{ runner.temp }}/other\n      - name: Download workspace",
      "layout=false",
    ),
    (ci, " -p xtask --test workflows", "", "layout=false"),
    (ci, "-p xtask --test workflows", "-p xtask --test workflows || true", "layout=false"),
    (ci, " -p ledger-scala-cases-domain", "", "layout=false"),
    (ci, "-p ledger-scala-cases-domain", "-p ledger-scala-cases-domain || true", "layout=false"),
    (
      script,
      r#"cargo test -j "$jobs" --locked --manifest-path tools/xtask/Cargo.toml -p ledger-scala-cases-domain"#,
      ":",
      "missing local command",
    ),
    (
      ci,
      "run: python3 scripts/mbt_test_selection.py --job check run --step \"syn-check tests\" -- cargo test",
      "run: cargo test",
      "layout=false",
    ),
    (ci, "--step \"syn-check tests\"", "--step \"syn-check\"", "layout=false"),
    (ci, SYN_CHECK_TESTS, "", "layout=false"),
    (ci, "          bash scripts/syn_check.sh\n", "", "expected reviewed step: syn checker\n"),
    (ci, "run: bash scripts/syn_check.sh", "run: echo skipped", "expected reviewed step: syn checker (docs-only)"),
    (syn, "exec cargo run", "exit 1\nexec cargo run", "check_pr dry run failed"),
    (syn, "-- --format text", "-- --rules mod-file --format text", "scripts/syn_check.sh: the syn-check scan narrows its rules"),
    (syn, "--workspace", "crates/*", "scripts/syn_check.sh: the syn-check scan must cover every crates/* directory and examples"),
    (syn, SYN_SCAN, &*format!("{} || true", &SYN_SCAN[5..]), "scripts/syn_check.sh: a failed syn-check scan exited 0"),
    // Shapes that narrow only the real scan: one failure status, a fixed list, CI, Cargo.lock.
    (
      syn,
      SYN_SCAN,
      &*format!("{} || {{ status=$?; [ \"$status\" -eq 1 ] || exit \"$status\"; }}", &SYN_SCAN[5..]),
      "scripts/syn_check.sh: a failed syn-check scan exited 0; return the scan status 1 (CI unset, cargo exit 1)",
    ),
    (
      syn,
      "--workspace",
      "crates/actor/bundle crates/stream/bundle examples",
      "scripts/syn_check.sh: the syn-check scan must cover every crates/* directory and examples, missing",
    ),
    (
      syn,
      "-- --format text",
      "-- ${CI:+--rules mod-file} --format text",
      "scripts/syn_check.sh: the syn-check scan narrows its rules with --rules (CI=true, cargo exit 1)",
    ),
    (
      syn,
      "-- --format text",
      "-- $([ -f Cargo.lock ] && echo --rules mod-file) --format text",
      "scripts/syn_check.sh: the syn-check scan narrows its rules with --rules (CI unset, cargo exit 1)",
    ),
    (
      syn,
      "-- --format text",
      "-- ${GITHUB_ACTIONS:+--rules mod-file} --format text",
      "scripts/syn_check.sh: differs from the reviewed script; review the change and update SYN_CHECK_SCRIPT",
    ),
    (
      syn,
      "--workspace",
      "$(for m in crates/*/*/Cargo.toml; do c=${m%/Cargo.toml}; \
       [[ $c == crates/actor-testkit-typed/bundle ]] || echo \"$c\"; done) examples",
      "scripts/syn_check.sh: the syn-check scan must cover every crates/* directory and examples, missing \
       crates/actor-testkit-typed/bundle, unexpected none",
    ),
    (
      syn,
      SYN_SCAN,
      &*format!("{} || true\ncargo --version", &SYN_SCAN[5..]),
      "scripts/syn_check.sh: a failed syn-check scan exited 0; return the scan status 1 (CI unset, cargo exit 1)",
    ),
    (
      syn,
      "--workspace",
      "crates/actor*/* crates/stream*/* examples",
      "scripts/syn_check.sh: the syn-check scan must cover every crates/* directory and examples, missing \
       crates/cluster-sharding/domain, crates/cluster/domain",
    ),
    (syn, "--workspace\n", "--workspace\n# reviewed\n", "scripts/syn_check.sh: differs from the reviewed script"),
    (ci, RECEIPT, &*format!("{RECEIPT}      - run: \"true\"\n"), "layout=false"),
    (ci, "elapsed * 2 > limit", "elapsed > limit", "layout=false"),
    (ci, "git rev-list --first-parent", "git rev-list", "layout=false"),
    (ci, "  check:\n", "  missing-check:\n", "invalid worker set"),
    (ci, "  check:\n", "  surprise: { runs-on: ubuntu-latest }\n  check:\n", "layout=false"),
    (
      ci,
      "    runs-on: ubuntu-latest\n    timeout-minutes: 5\n    permissions:\n      contents: read\n    outputs:\n      matrix:",
      "    runs-on: [self-hosted, linux, fraktor, fraktor-pr]\n    timeout-minutes: 5\n    permissions:\n      contents: \
       read\n    outputs:\n      matrix:",
      "ci.yml: job quint-parts can take a self-hosted runner without a row in the workflow routing table (#1319)",
    ),
    (".github/workflows/main-pr-ci.yml", "reopened, ready_for_review", "reopened", "invalid main PR gate triggers"),
    (
      ".github/workflows/main-pr-ci.yml",
      "      issues: read\n      pull-requests: read\n    uses: ./.github/workflows/ci.yml",
      "      pull-requests: read\n    uses: ./.github/workflows/ci.yml",
      "main-pr-ci.yml: job ci lacks issues: read for lock-issues",
    ),
    (
      ci,
      "          GH_TOKEN: ${{ github.token }}\n          GH_REPO: ${{ github.repository }}\n",
      "          GH_REPO: ${{ github.repository }}\n",
      "job check-lints runs lock-issues without issues: read and GH_TOKEN",
    ),
    (
      ci,
      "Cargo.toml -- lock-issues .",
      "Cargo.toml -- --help",
      "lock-issues runs in jobs {\"merge-group-preflight\"}, expected {\"check-lints\", \"merge-group-preflight\"}",
    ),
    (
      ".github/workflows/scorecard.yml",
      "format('scorecard-push-{0}', github.sha)",
      "format('scorecard-push-{0}', github.ref)",
      "scorecard.yml: the concurrency group of a push to main lacks github.sha",
    ),
    (
      ".github/workflows/pr-readiness-tests.yml",
      "cancel-in-progress: false",
      "cancel-in-progress: ${{ github.event_name == 'push' }}",
      "pr-readiness-tests.yml: cancel-in-progress is not in MAIN_PUSH_CANCEL",
    ),
    (
      ".github/workflows/line-count.yml",
      "concurrency:\n  group: >-\n    ${{ github.event_name == 'push' && format('line-count-push-{0}', github.sha)\n      || \
       format('line-count-{0}', github.ref) }}\n  cancel-in-progress: false\n",
      "",
      "line-count.yml: a push to main starts it without a concurrency block",
    ),
    (
      "Makefile.toml",
      "[tasks.ci-line-count]\ncommand = \"cargo\"",
      "[tasks.ci-line-count]\ncommand = \"sh\"",
      "Makefile.toml: ci-line-count must run cargo",
    ),
    (
      "Makefile.toml",
      "\"line-count\", \"--\", \"${RUNNER_TEMP}/loc.json\"",
      "\"check-inventory\", \"--\", \"${RUNNER_TEMP}/loc.json\"",
      "Makefile.toml: ci-line-count must keep the reviewed ordered cargo arguments",
    ),
    (
      ".github/workflows/line-count.yml",
      "      - uses: ./.github/actions/cargo-make\n      - name: Count lines and write step summary\n",
      "      - name: Count lines and write step summary\n",
      "line-count.yml: line-count must run one bare uses: ./.github/actions/cargo-make before its first makers step",
    ),
    (
      ".github/workflows/line-count.yml",
      "        run: makers ci-line-count\n",
      "        run: makers ci-check-workflows-download\n",
      "expected reviewed step: Count lines and write step summary",
    ),
    (
      ".github/workflows/line-count.yml",
      "        run: makers ci-line-count-badges\n",
      "        run: makers ci-line-count\n",
      "expected reviewed step: Render badges",
    ),
    (
      ".github/workflows/docs-ci.yml",
      "format('docs-ci-push-main-{0}', github.sha)",
      "format('docs-ci-main-{0}', github.sha)",
      "docs-ci.yml: the concurrency group of a push to main differs from MAIN_PUSH_GROUPS",
    ),
    // windows, the macOS link row and id-allocator's armv5te test need GitHub's runners, so they run only in the daily
    // PLATFORM_SCHEDULE run on main (#1217); EVENTS pins each gate.
    (
      ci,
      " && (github.event_name != 'schedule' && !inputs.hourly || github.event.schedule == '17 3 * * *') && \
       !(github.event_name == 'pull_request' && vars.PR_CI_HOSTED_PLATFORM_CHECKS_MODE == 'off') }}\n    runs-on: \
       windows-latest",
      " && !(github.event_name == 'pull_request' && vars.PR_CI_HOSTED_PLATFORM_CHECKS_MODE == 'off') }}\n    runs-on: \
       windows-latest",
      "routing=false",
    ),
    // A pull request runs the windows job, so its std_io step has a guard of its own (#3861).
    (
      ci,
      "        if: ${{ github.event_name == 'schedule' && github.event.schedule == '17 3 * * *' }}\n",
      "",
      "ci.yml: the std_io tests on Windows must run only in the daily PLATFORM_SCHEDULE run (#1217)",
    ),
    (
      ci,
      "        if: ${{ github.event_name == 'schedule' && github.event.schedule == '17 3 * * *' }}\n",
      "        if: ${{ github.event_name == 'schedule' && github.event.schedule == '17 3 * * *' || github.event_name == \
       'pull_request' }}\n",
      "ci.yml: the std_io tests on Windows must run only in the daily PLATFORM_SCHEDULE run (#1217)",
    ),
    (
      ci,
      "inputs.jobs == 'id-allocator') && needs.pr-ci-jobs.outputs.docs-only != 'true' && (github.event_name != \
       'schedule' && !inputs.hourly || github.event.schedule == '17 3 * * *') && !(github.event_name == 'pull_request' \
       && vars.PR_CI_HOSTED_PLATFORM_CHECKS_MODE == 'off') }}",
      "inputs.jobs == 'id-allocator') && needs.pr-ci-jobs.outputs.docs-only != 'true' && !(github.event_name == \
       'pull_request' && vars.PR_CI_HOSTED_PLATFORM_CHECKS_MODE == 'off') }}",
      "routing=false",
    ),
    // PR_CI_HOSTED_PLATFORM_CHECKS_MODE must guard all 4 hosted platform jobs strictly on pull_request
    // and must never leak onto core/self-hosted jobs such as kernel-no-std.
    (
      ci,
      "inputs.jobs == 'no-std-reentry') && !(github.event_name == 'pull_request' && \
       vars.PR_CI_HOSTED_PLATFORM_CHECKS_MODE == 'off') }}",
      "inputs.jobs == 'no-std-reentry') }}",
      "routing=false",
    ),
    (
      ci,
      "inputs.jobs == 'windows') && needs.pr-ci-jobs.outputs.docs-only != 'true' && (github.event_name != 'schedule' \
       && !inputs.hourly || github.event.schedule == '17 3 * * *') && !(github.event_name == 'pull_request' && \
       vars.PR_CI_HOSTED_PLATFORM_CHECKS_MODE == 'off') }}",
      "inputs.jobs == 'windows') && needs.pr-ci-jobs.outputs.docs-only != 'true' && (github.event_name != 'schedule' \
       && !inputs.hourly || github.event.schedule == '17 3 * * *') && !(vars.PR_CI_HOSTED_PLATFORM_CHECKS_MODE == \
       'off') }}",
      "routing=false",
    ),
    (
      ci,
      "inputs.jobs == 'no-std-reentry') && needs.pr-ci-jobs.outputs.no-std-reentry != 'false'",
      "inputs.jobs == 'no-std-reentry') && !(github.event_name == 'pull_request' && \
       vars.PR_CI_HOSTED_PLATFORM_CHECKS_MODE == 'off') && needs.pr-ci-jobs.outputs.no-std-reentry != 'false'",
      "routing=false",
    ),
    (
      ci,
      "    runs-on: macos-15-intel\n",
      "    runs-on: macos-14\n",
      "can take a self-hosted runner without a row in the workflow routing table",
    ),
    (
      ci,
      "inputs.jobs == 'execution-host-link-check') && needs.pr-ci-jobs.outputs.execution-host-link-check != 'false' && \
       (github.event_name != 'schedule' && !inputs.hourly || github.event.schedule == '17 3 * * *') &&",
      "inputs.jobs == 'execution-host-link-check') && needs.pr-ci-jobs.outputs.execution-host-link-check != 'false' &&",
      "routing=false",
    ),
    // Consolidated kernel-no-std short-checks contract (#2187): turning any or all `||` into `&&`,
    // replacing a step's `run` with `true` or empty, or swapping execution/embedded checks must fail.
    (
      ci,
      "(needs.pr-ci-jobs.outputs.kernel-no-std != 'false' || needs.pr-ci-jobs.outputs.execution-host-link-check != \
       'false' || needs.pr-ci-jobs.outputs.embedded-link-check != 'false' || \
       needs.pr-ci-jobs.outputs.condition-one-coverage != 'false')",
      "(needs.pr-ci-jobs.outputs.kernel-no-std != 'false' && needs.pr-ci-jobs.outputs.execution-host-link-check != \
       'false' && needs.pr-ci-jobs.outputs.embedded-link-check != 'false' && \
       needs.pr-ci-jobs.outputs.condition-one-coverage != 'false')",
      "layout=false",
    ),
    (
      ci,
      "needs.pr-ci-jobs.outputs.kernel-no-std != 'false' || needs.pr-ci-jobs.outputs.execution-host-link-check != 'false'",
      "needs.pr-ci-jobs.outputs.kernel-no-std != 'false' && needs.pr-ci-jobs.outputs.execution-host-link-check != 'false'",
      "layout=false",
    ),
    (
      ci,
      "run: cargo test --locked --manifest-path tools/kernel-source-tests/Cargo.toml -p kernel-test-host",
      "run: \"true\"",
      "layout=false",
    ),
    (
      ci,
      "run: python3 scripts/mbt_test_selection.py --job kernel-no-std check",
      "run: \"\"",
      "layout=false",
    ),
    (
      ci,
      "        id: execution_host_link\n        if: ${{ !cancelled() && \
       needs.pr-ci-jobs.outputs.execution-host-link-check != 'false' }}\n        timeout-minutes: 5\n        run: |\n          python3 \
       tools/execution-host-link-check/check_test.py\n          python3 \
       tools/execution-host-link-check/check.py\n      # Where an embedded binary's `library_extension!` \
       registrations land (#1013, #852).\n      - name: embedded link check (#1013)\n        id: embedded_link\n        \
       if: ${{ !cancelled() && needs.pr-ci-jobs.outputs.embedded-link-check != 'false' }}\n        timeout-minutes: 5\n        run: |\n          \
       python3 tools/embedded-link-check/check_test.py\n          python3 tools/embedded-link-check/check.py",
      "        id: execution_host_link\n        if: ${{ !cancelled() && \
       needs.pr-ci-jobs.outputs.execution-host-link-check != 'false' }}\n        timeout-minutes: 5\n        run: |\n          python3 \
       tools/embedded-link-check/check_test.py\n          python3 tools/embedded-link-check/check.py\n      # Where an \
       embedded binary's `library_extension!` registrations land (#1013, #852).\n      - name: embedded link check \
       (#1013)\n        id: embedded_link\n        if: ${{ !cancelled() && \
       needs.pr-ci-jobs.outputs.embedded-link-check != 'false' }}\n        timeout-minutes: 5\n        run: |\n          python3 \
       tools/execution-host-link-check/check_test.py\n          python3 tools/execution-host-link-check/check.py",
      "layout=false",
    ),
    (
      ci,
      "      # Build scripts run in this job; never leave the token in git config (#2187).\n      - uses: \
       actions/checkout@d23441a48e516b6c34aea4fa41551a30e30af803 # v6\n        with:\n          persist-credentials: \
       false\n",
      "      # Build scripts run in this job; never leave the token in git config (#2187).\n      - uses: \
       actions/checkout@d23441a48e516b6c34aea4fa41551a30e30af803 # v6\n",
      "layout=false",
    ),
    (
      ci,
      "      - name: Count the clones per message with coverage\n",
      "      - name: Count the clones per message\n",
      "layout=false",
    ),
    (ci, "    - cron: '17 3 * * *'\n", "", "ci.yml: the heavy checks lack the hourly HEAVY_SCHEDULE and the daily PLATFORM_SCHEDULE (#1217)"),
    // Lean Verify proves main hourly, never on a push (#1217).
    (
      ".github/workflows/lean-verify.yml",
      "  workflow_dispatch:\n",
      "  push:\n    branches: [main]\n  workflow_dispatch:\n",
      "lean-verify.yml: the concurrency group of a push to main differs from MAIN_PUSH_GROUPS",
    ),
    (
      ".github/workflows/lean-verify.yml",
      "cron: \"57 */3 * * *\"",
      "cron: \"0 18 * * 0\"",
      "runner or event contract changed in lean-verify.yml",
    ),
    // CodeQL, CodSpeed and Security run on main on schedules only (#1217): a push trigger added back is rejected.
    (
      ".github/workflows/codeql.yml",
      "\non:\n  pull_request:\n",
      "\non:\n  push:\n    branches: [main]\n  pull_request:\n",
      "codeql.yml: the concurrency group of a push to main differs from MAIN_PUSH_GROUPS",
    ),
    (
      ".github/workflows/codspeed.yml",
      "\non:\n  pull_request:\n",
      "\non:\n  push:\n    branches: [main]\n  pull_request:\n",
      "codspeed.yml: the concurrency group of a push to main differs from MAIN_PUSH_GROUPS",
    ),
    (
      ".github/workflows/security.yml",
      "\non:\n  pull_request:\n",
      "\non:\n  push:\n    branches: [main]\n  pull_request:\n",
      "security.yml: the concurrency group of a push to main differs from MAIN_PUSH_GROUPS",
    ),
    (
      ".github/workflows/quint-net.yml",
      "\non:\n",
      "\non: [push]\nx-on:\n",
      "quint-net.yml: a push to main starts it without a concurrency block",
    ),
    (
      ci,
      "  schedule:\n    - cron: '17 0,6,9,12,15,18,21 * * *'",
      "  push:\n    branches: [main]\n  schedule:\n    - cron: '17 0,6,9,12,15,18,21 * * *'",
      "ci.yml: the heavy checks start on a push to main; only main-smoke.yml may (#1217)",
    ),
    (ci, "cron: '17 0,6,9,12,15,18,21 * * *'", "cron: '17 */6 * * *'", "ci.yml: the heavy checks lack the hourly HEAVY_SCHEDULE and the daily PLATFORM_SCHEDULE (#1217)"),
    // The hourly run on main takes the self-hosted fraktor-pr pool (#1217): the routing table renders every scheduled
    // leg (#1319).
    (
      ci,
      "        || (github.event_name == 'schedule' || github.event_name == 'workflow_dispatch' && inputs.hourly && \
       github.ref == 'refs/heads/main' && github.triggering_actor == 'github-actions[bot]')\n        && fromJSON('[\"self-hosted\", \"linux\", \"fraktor\", \"fraktor-pr\"]')\n",
      "",
      "ci.yml: job check-tests-workspace runs-on is not the heavy route of the workflow routing table (#1319)",
    ),
    (
      ci,
      "        || (github.event_name == 'schedule' || github.event_name == 'workflow_dispatch' && inputs.hourly && \
       github.ref == 'refs/heads/main' && github.triggering_actor == 'github-actions[bot]')\n        && fromJSON('[\"self-hosted\", \"linux\", \"fraktor\", \"fraktor-pr\"]')\n        \
       || github.event_name == 'workflow_dispatch'",
      "        || github.event_name == 'workflow_dispatch'",
      "ci.yml: job quint runs-on is not the quint route of the workflow routing table (#1319)",
    ),
    (
      ".github/workflows/main-smoke.yml",
      "format('main-smoke-{0}', github.sha)",
      "'main-smoke'",
      "main-smoke.yml: the concurrency group of a push to main lacks github.sha",
    ),
    (
      ".github/workflows/main-smoke.yml",
      "\n  fast-gates:\n",
      "\n  quint:\n    runs-on: ubuntu-latest\n    steps:\n      - run: \"true\"\n\n  fast-gates:\n",
      "main-smoke.yml: the smoke test must run only the build and the fast gates, on the self-hosted fraktor-pr pool, on a push to main (#1217)",
    ),
    (
      ".github/workflows/main-smoke.yml",
      "        run: cargo test --locked --workspace --no-run\n",
      "        run: cargo test --locked --workspace --no-run\n      - run: cargo test --locked --workspace\n",
      "main-smoke.yml: the smoke test must run only the build and the fast gates, on the self-hosted fraktor-pr pool, on a push to main (#1217)",
    ),
    (
      ".github/workflows/main-smoke.yml",
      "        run: cargo test --locked --workspace --no-run\n",
      "        run: cargo build --locked --workspace --all-targets\n",
      "main-smoke.yml: the smoke test must run only the build and the fast gates, on the self-hosted fraktor-pr pool, on a push to main (#1217)",
    ),
    (
      ".github/workflows/main-smoke.yml",
      "    env:\n      # Nobody debugs these test binaries, and line tables match ci.yml's test build.\n      CARGO_PROFILE_TEST_DEBUG: line-tables-only\n",
      "",
      "main-smoke.yml: the smoke test must run only the build and the fast gates, on the self-hosted fraktor-pr pool, on a push to main (#1217)",
    ),
    (
      ".github/workflows/main-smoke.yml",
      "      - uses: ./.github/actions/cargo-build-jobs\n",
      "",
      "main-smoke.yml: the smoke test must run only the build and the fast gates, on the self-hosted fraktor-pr pool, on a push to main (#1217)",
    ),
    (
      ".github/workflows/main-smoke.yml",
      "      - uses: Swatinem/rust-cache@d1527c8f67ef9af357290475d4af4b0fab8f12e0 # v2\n        with:\n          save-if: ${{ github.event_name == 'push' && github.ref == 'refs/heads/main' }}\n      - uses: ./.github/actions/cargo-build-jobs\n",
      "      - uses: ./.github/actions/cargo-build-jobs\n      - uses: Swatinem/rust-cache@d1527c8f67ef9af357290475d4af4b0fab8f12e0 # v2\n        with:\n          save-if: ${{ github.event_name == 'push' && github.ref == 'refs/heads/main' }}\n",
      "main-smoke.yml: the smoke test must run only the build and the fast gates, on the self-hosted fraktor-pr pool, on a push to main (#1217)",
    ),
    (
      ".github/workflows/main-smoke.yml",
      "      - name: check:aislop\n",
      "      - run: cargo test --locked --workspace\n      - name: check:aislop\n",
      "main-smoke.yml: the smoke test must run only the build and the fast gates, on the self-hosted fraktor-pr pool, on a push to main (#1217)",
    ),
    // The smoke test never takes GitHub's runners, nor a pool other than fraktor-pr (#1217).
    (
      ".github/workflows/main-smoke.yml",
      "  build:\n    runs-on: [self-hosted, linux, fraktor, fraktor-pr]",
      "  build:\n    runs-on: ubuntu-latest",
      "main-smoke.yml: the smoke test must run only the build and the fast gates, on the self-hosted fraktor-pr pool, on a push to main (#1217)",
    ),
    (
      ".github/workflows/main-smoke.yml",
      "  fast-gates:\n    runs-on: [self-hosted, linux, fraktor, fraktor-pr]",
      "  fast-gates:\n    runs-on: ubuntu-latest",
      "main-smoke.yml: the smoke test must run only the build and the fast gates, on the self-hosted fraktor-pr pool, on a push to main (#1217)",
    ),
    (
      ".github/workflows/main-smoke.yml",
      "  build:\n    runs-on: [self-hosted, linux, fraktor, fraktor-pr]",
      "  build:\n    runs-on: [self-hosted, linux, fraktor-mq]",
      "main-smoke.yml: the smoke test must run only the build and the fast gates, on the self-hosted fraktor-pr pool, on a push to main (#1217)",
    ),
    (".github/workflows/main-smoke.yml", "on:\n  push:\n    branches: [main]\n", "on:\n  workflow_dispatch:\n", "main-smoke.yml: the smoke test must run only the build and the fast gates, on the self-hosted fraktor-pr pool, on a push to main (#1217)"),
    (".github/workflows/main-smoke.yml", "on:\n  push:\n    branches: [main]\n", "on:\n  push:\n    branches: [main]\n  pull_request:\n", "main-smoke.yml: the smoke test must run only the build and the fast gates, on the self-hosted fraktor-pr pool, on a push to main (#1217)"),
    (".github/workflows/main-smoke.yml", "    branches: [main]\n", "    branches: [main, release]\n", "main-smoke.yml: the smoke test must run only the build and the fast gates, on the self-hosted fraktor-pr pool, on a push to main (#1217)"),
    (".github/workflows/main-smoke.yml", "\njobs:\n", "\ndefaults:\n  run:\n    working-directory: tools/xtask\n\njobs:\n", "main-smoke.yml: the smoke test must run only the build and the fast gates, on the self-hosted fraktor-pr pool, on a push to main (#1217)"),
    (
      ".github/workflows/pr-readiness.yml",
      "format('pr-readiness-run-{0}', github.run_id)",
      "'pr-readiness'",
      READINESS_REPLACED,
    ),
    (
      ".github/workflows/lib-bump-version.yml",
      "format('lib-bump-version-push-{0}', github.sha)",
      "'lib-bump-version-push'",
      "lib-bump-version.yml: the concurrency group of a push to main lacks github.sha",
    ),
    (
      ".github/workflows/lib-release.yml",
      "  push:\n    tags:\n      - 'v*.*.*'\n",
      "  push:\n    branches: [main]\n    tags:\n      - 'v*.*.*'\n",
      "lib-release.yml: the concurrency group of a push to main lacks github.sha",
    ),
    // PR readiness must keep the merge group trigger, skip reconcile there, and publish only there.
    (
      ".github/workflows/pr-readiness.yml",
      "  merge_group:\n    types: [checks_requested]\n",
      "",
      PR_READINESS_CONTRACT,
    ),
    (
      ".github/workflows/pr-readiness.yml",
      "  merge_group:\n    types: [checks_requested]\n",
      "  merge_group:\n    types: [opened]\n",
      PR_READINESS_CONTRACT,
    ),
    (
      ".github/workflows/pr-readiness.yml",
      "  reconcile:\n    if: ${{ github.event_name != 'merge_group' }}\n",
      "  reconcile:\n",
      PR_READINESS_CONTRACT,
    ),
    (
      ".github/workflows/pr-readiness.yml",
      "  merge-group:\n    if: ${{ github.event_name == 'merge_group' }}\n",
      "  merge-group:\n",
      PR_READINESS_CONTRACT,
    ),
    (
      ".github/workflows/pr-readiness.yml",
      "  merge-group:\n    if: ${{ github.event_name == 'merge_group' }}\n",
      "  merge-group:\n    if: ${{ github.event_name == 'pull_request' }}\n",
      READINESS_SILENT,
    ),
    (
      ".github/workflows/pr-readiness.yml",
      "    if: ${{ github.event_name == 'merge_group' }}\n    env:\n      BINARY: pr-readiness-${{ github.run_id }}-${{ needs.trusted-build.outputs.attempt }}-${{ needs.trusted-build.outputs.main }}\n    needs: trusted-build\n    runs-on: [self-hosted, linux, X64, fraktor-light]\n    timeout-minutes: 10\n    permissions:\n      contents: read\n      pull-requests: read\n      statuses: write\n",
      "    if: ${{ github.event_name == 'merge_group' }}\n    env:\n      BINARY: pr-readiness-${{ github.run_id }}-${{ needs.trusted-build.outputs.attempt }}-${{ needs.trusted-build.outputs.main }}\n    needs: trusted-build\n    runs-on: [self-hosted, linux, X64, fraktor-light]\n    timeout-minutes: 10\n    permissions:\n      contents: read\n      pull-requests: read\n      statuses: read\n",
      PR_READINESS_CONTRACT,
    ),
    // The merge-group job runs the binary only after verifying its digest, like reconcile.
    (
      ".github/workflows/pr-readiness.yml",
      "      - run: echo \"$DIGEST  $BINARY\" | sha256sum --check --strict -\n        env:\n          DIGEST: ${{ needs.trusted-build.outputs.digest }}\n      - run: chmod +x \"./$BINARY\"\n      - run: '\"./$BINARY\" merge-group'",
      "      - run: chmod +x \"./$BINARY\"\n      - run: '\"./$BINARY\" merge-group'",
      PR_READINESS_CONTRACT,
    ),
    // PR Readiness keeps one shared queue beside the push and merge_group groups (#2510).
    (
      ".github/workflows/pr-readiness.yml",
      "      || 'pr-readiness' }}",
      "      || format('pr-readiness-run-{0}', github.run_id) }}",
      READINESS_SPLIT,
    ),
    (
      ".github/workflows/pr-readiness.yml",
      "      || 'pr-readiness' }}",
      "      || github.event_name == 'schedule' && 'pr-readiness-schedule' || 'pr-readiness' }}",
      READINESS_SPLIT,
    ),
    (
      ".github/workflows/pr-readiness.yml",
      "      || 'pr-readiness' }}\n",
      "      || 'pr-readiness' }}\n  queue: max\n",
      READINESS_SPLIT,
    ),
    (
      ".github/workflows/pr-readiness.yml",
      "  reconcile:\n",
      "  reconcile:\n    concurrency: pr-readiness-writer\n",
      READINESS_SPLIT,
    ),
    (
      ".github/workflows/pr-readiness.yml",
      "${{ github.event_name == 'push' && format('pr-readiness-push-{0}', github.sha)\n      || ",
      "${{ ",
      READINESS_REPLACED,
    ),
    (
      ".github/workflows/pr-readiness.yml",
      "github.event_name == 'merge_group' && format('pr-readiness-run-{0}', github.run_id)\n      || ",
      "",
      READINESS_REPLACED,
    ),
    (
      ".github/workflows/pr-readiness.yml",
      "  cancel-in-progress: false\n",
      "  cancel-in-progress: ${{ github.event_name == 'schedule' }}\n",
      READINESS_CANCELS,
    ),
    (
      ".github/workflows/pr-readiness.yml",
      "  trusted-build:\n",
      "  trusted-build:\n    if: github.event.workflow_run.conclusion != 'skipped'\n",
      READINESS_SILENT,
    ),
    (
      ".github/workflows/pr-readiness.yml",
      "  reconcile:\n    if: ${{ github.event_name != 'merge_group' }}\n",
      "  reconcile:\n    if: ${{ github.event_name == 'push' }}\n",
      READINESS_SILENT,
    ),
    (
      ".github/workflows/pr-readiness.yml",
      "  reconcile:\n",
      "  reconcile:\n    continue-on-error: true\n",
      READINESS_SILENT,
    ),
    (
      ".github/workflows/pr-readiness.yml",
      "      - run: '\"./$BINARY\" reconcile'\n",
      "      - run: '\"./$BINARY\" reconcile'\n        if: github.event.workflow_run.conclusion == 'success'\n",
      READINESS_SILENT,
    ),
    (
      ".github/workflows/pr-readiness.yml",
      "      - run: '\"./$BINARY\" reconcile'\n",
      "      - run: '\"./$BINARY\" reconcile'\n        continue-on-error: true\n",
      READINESS_SILENT,
    ),
    (
      ".github/workflows/pr-readiness.yml",
      "    runs-on: [self-hosted, linux, X64, fraktor-light]\n    timeout-minutes: 10\n    permissions:\n      contents: read\n    steps:\n",
      "    runs-on: [self-hosted, linux, X64, fraktor-light]\n    timeout-minutes: 60\n    permissions:\n      contents: read\n    steps:\n",
      READINESS_LONG,
    ),
    (
      ".github/workflows/merge-line.yml",
      "  group: merge-line\n",
      "  group: PR-Readiness\n",
      "merge-line.yml: the concurrency group pr-readiness belongs to pr-readiness.yml, whose waiting run it would replace (#2510)",
    ),
    (
      ".github/workflows/merge-line.yml",
      "  group: merge-line\n",
      "  group: CI-Success\n",
      "merge-line.yml: the concurrency group ci-success belongs to ci-success.yml, whose waiting run it would replace (#2510)",
    ),
    // A control-plane job takes exactly the light pool, and no pull request starts its workflow (#3094).
    (
      ".github/workflows/draft-ready.yml",
      "    runs-on: [self-hosted, linux, X64, fraktor-light]\n",
      "    runs-on: ubuntu-latest\n",
      "draft-ready.yml: job promote must run on [\"self-hosted\", \"linux\", \"X64\", \"fraktor-light\"] (#3094)",
    ),
    (
      ".github/workflows/merge-group-sweep.yml",
      "    runs-on: [self-hosted, linux, X64, fraktor-light]\n",
      "    runs-on: [self-hosted, linux, fraktor-mq]\n",
      "merge-group-sweep.yml: job sweep must run on [\"self-hosted\", \"linux\", \"X64\", \"fraktor-light\"] (#3094)",
    ),
    (
      ".github/workflows/merge-line.yml",
      "on:\n  check_suite:\n",
      "on:\n  pull_request:\n  check_suite:\n",
      "merge-line.yml: pull_request must not start a job on the fraktor-light pool (#3094)",
    ),
    (
      ".github/workflows/draft-ready.yml",
      "on:\n  workflow_run:\n",
      "on:\n  pull_request_target:\n  workflow_run:\n",
      "draft-ready.yml: pull_request_target must not start a job on the fraktor-light pool (#3094)",
    ),
    // Any other job on the light pool needs its own review.
    (
      ".github/workflows/pr-review-signal.yml",
      "    runs-on: ubuntu-latest\n",
      "    runs-on: [self-hosted, linux, X64, fraktor-light]\n",
      "runner or event contract changed in pr-review-signal.yml",
    ),
    // CI Success and PR readiness follow PR Review Signal by its workflow name, so renaming the signal fails.
    (
      ".github/workflows/pr-review-signal.yml",
      "name: PR Review Signal\n",
      "name: PR Review Signals\n",
      CI_SUCCESS_CONTRACT,
    ),
    // CI Success watches all four workflows, mints the App token with statuses: write, and verifies the trusted binary.
    (
      ".github/workflows/ci-success.yml",
      "workflows: [Main PR CI, Lean Verify, PR readiness tests, PR Review Signal]",
      "workflows: [Main PR CI, PR readiness tests, PR Review Signal]",
      CI_SUCCESS_CONTRACT,
    ),
    // CI Success keeps one shared queue that skips no job or step and hides no failure (#2211).
    (
      ".github/workflows/ci-success.yml",
      "  group: ci-success\n",
      "  group: ${{ format('ci-success-run-{0}', github.run_id) }}\n",
      "ci-success.yml: every run without a reviewed group of its own must share the fixed group ci-success with one waiting run, or runs pile up (#2510)",
    ),
    (
      ".github/workflows/ci-success.yml",
      "  group: ci-success\n",
      "  group: ${{ format('ci-success-{0}', github.event.workflow_run.head_sha) }}\n",
      "ci-success.yml: every run without a reviewed group of its own must share the fixed group ci-success with one waiting run, or runs pile up (#2510)",
    ),
    (
      ".github/workflows/ci-success.yml",
      "  group: ci-success\n",
      "  group: ci-success\n  queue: max\n",
      "ci-success.yml: every run without a reviewed group of its own must share the fixed group ci-success with one waiting run, or runs pile up (#2510)",
    ),
    (
      ".github/workflows/ci-success.yml",
      "  publish:\n",
      "  publish:\n    concurrency: ci-success-publish\n",
      "ci-success.yml: every run without a reviewed group of its own must share the fixed group ci-success with one waiting run, or runs pile up (#2510)",
    ),
    (
      ".github/workflows/ci-success.yml",
      "  cancel-in-progress: false\n",
      "  cancel-in-progress: true\n",
      "ci-success.yml: cancel-in-progress must be false, or steady events cancel every run before it publishes (#2510)",
    ),
    (
      ".github/workflows/ci-success.yml",
      "  trusted-build:\n",
      "  trusted-build:\n    if: github.event.workflow_run.conclusion != 'skipped'\n",
      "ci-success.yml: no job or step may have an unreviewed if or a continue-on-error, or a run that reads nothing replaces a waiting run that would have read (#2510)",
    ),
    (
      ".github/workflows/ci-success.yml",
      "  publish:\n",
      "  publish:\n    if: github.event.workflow_run.conclusion != 'skipped'\n",
      "ci-success.yml: no job or step may have an unreviewed if or a continue-on-error, or a run that reads nothing replaces a waiting run that would have read (#2510)",
    ),
    (
      ".github/workflows/ci-success.yml",
      "    timeout-minutes: 4\n",
      "    timeout-minutes: 10\n",
      "ci-success.yml: every job must keep its reviewed timeout-minutes (trusted-build 4, publish 10), because a hung job holds the queue of every pull request (#2510)",
    ),
    (
      ".github/workflows/ci-success.yml",
      "    timeout-minutes: 10\n",
      "",
      "ci-success.yml: every job must keep its reviewed timeout-minutes (trusted-build 4, publish 10), because a hung job holds the queue of every pull request (#2510)",
    ),
    (
      ".github/workflows/ci-success.yml",
      "    timeout-minutes: 10\n",
      "    timeout-minutes: 360\n",
      "ci-success.yml: every job must keep its reviewed timeout-minutes (trusted-build 4, publish 10), because a hung job holds the queue of every pull request (#2510)",
    ),
    (
      ".github/workflows/ci-success.yml",
      "      - run: '\"./$BINARY\" ci-success'\n",
      "      - run: '\"./$BINARY\" ci-success'\n        if: github.event.workflow_run.conclusion == 'success'\n",
      "ci-success.yml: no job or step may have an unreviewed if or a continue-on-error, or a run that reads nothing replaces a waiting run that would have read (#2510)",
    ),
    (
      ".github/workflows/ci-success.yml",
      "      - run: cargo build --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin pr-readiness\n",
      "      - run: cargo build --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin pr-readiness\n        if: github.event.workflow_run.conclusion == 'success'\n",
      "ci-success.yml: no job or step may have an unreviewed if or a continue-on-error, or a run that reads nothing replaces a waiting run that would have read (#2510)",
    ),
    (
      ".github/workflows/ci-success.yml",
      "      - run: '\"./$BINARY\" ci-success'\n",
      "      - run: '\"./$BINARY\" ci-success'\n        continue-on-error: true\n",
      "ci-success.yml: no job or step may have an unreviewed if or a continue-on-error, or a run that reads nothing replaces a waiting run that would have read (#2510)",
    ),
    (
      ".github/workflows/ci-success.yml",
      "  publish:\n",
      "  publish:\n    continue-on-error: true\n",
      "ci-success.yml: no job or step may have an unreviewed if or a continue-on-error, or a run that reads nothing replaces a waiting run that would have read (#2510)",
    ),
    (
      ".github/workflows/ci-success.yml",
      "          permission-statuses: write\n",
      "          permission-statuses: read\n",
      CI_SUCCESS_CONTRACT,
    ),
    (
      ".github/workflows/ci-success.yml",
      "          GH_TOKEN: ${{ steps.app.outputs.token }}\n",
      "          GH_TOKEN: ${{ github.token }}\n",
      CI_SUCCESS_CONTRACT,
    ),
    (
      ".github/workflows/ci-success.yml",
      "      - run: echo \"$DIGEST  $BINARY\" | sha256sum --check --strict -\n        env:\n          DIGEST: ${{ needs.trusted-build.outputs.digest }}\n      - run: chmod +x \"./$BINARY\"\n",
      "      - run: chmod +x \"./$BINARY\"\n",
      CI_SUCCESS_CONTRACT,
    ),
    (
      ".github/workflows/lean-verify.yml",
      "    if: github.event_name == 'pull_request' && github.event.pull_request.draft == false\n",
      "    if: github.event_name == 'pull_request'\n",
      "lean-verify.yml: the reviewed ci-success-tag job contract changed (#1269)",
    ),
    (
      ".github/workflows/pr-readiness-tests.yml",
      "    name: \"CI Success tag #${{ github.event.pull_request.number }}\"\n",
      "    name: \"CI Success tag\"\n",
      "pr-readiness-tests.yml: the reviewed ci-success-tag job contract changed (#1269)",
    ),
    (
      ".github/workflows/pr-readiness.yml",
      "  cancel-in-progress: false",
      "  cancel-in-progress: true",
      READINESS_CANCELS,
    ),
    (lean, "timeout-minutes: 45", "timeout-minutes: 20", "lean-verify.yml: Lean proofs timeout-minutes must be 45"),
    (
      lean,
      "    timeout-minutes: 45\n",
      "    timeout-minutes: 45\n    continue-on-error: true\n",
      "lean-verify.yml: Lean proofs job keys changed",
    ),
    (
      lean,
      "    timeout-minutes: 45\n",
      "    timeout-minutes: 45\n    env:\n      LEAN_NUM_THREADS: 64\n",
      "lean-verify.yml: Lean proofs job keys changed",
    ),
    (
      lean,
      "probe --store /opt/lean-layer1",
      "probe --store /tmp/lean-layer1",
      "expected reviewed step: Use the runner host's Lean Layer 1",
    ),
    (
      lean,
      "threads --github-env",
      "threads --cpu-max /dev/null --github-env",
      "expected reviewed step: Cap Lean threads to the CPU quota",
    ),
    (
      lean,
      "Cache Lean Layer 1 (dependencies)\n        if: steps.layer1.outputs.hit != 'true'",
      "Cache Lean Layer 1 (dependencies)\n        if: always()",
      "expected reviewed step: Cache Lean Layer 1 (dependencies)",
    ),
    (
      lean,
      "Fetch the Mathlib cache\n        if: steps.layer1.outputs.hit != 'true'\n",
      "Fetch the Mathlib cache\n",
      "expected reviewed step: Fetch the Mathlib cache",
    ),
    (
      lean,
      "      - uses: actions/upload-artifact@",
      "      - run: \"true\"\n      - uses: actions/upload-artifact@",
      "lean-verify.yml: Lean proofs steps changed",
    ),
    (
      lean,
      "    if: github.event_name == 'schedule' || github.event_name == 'workflow_dispatch'\n",
      "    if: github.event_name == 'pull_request' || github.event_name == 'schedule'\n",
      "lean-verify.yml: job veil-verify must have `if: github.event_name == 'schedule' || github.event_name == \
       'workflow_dispatch'`, so a Draft takes no runner",
    ),
    (
      lean,
      "    runs-on: ubuntu-24.04\n",
      "    runs-on: ubuntu-latest\n",
      "lean-verify.yml: veil-verify runs-on must be ubuntu-24.04 (never a heavy-queue host) (#1353)",
    ),
    (
      lean,
      "    runs-on: ubuntu-24.04\n",
      "    runs-on: [self-hosted, linux, fraktor-lean]\n",
      "lean-verify.yml: job veil-verify can take a self-hosted runner without a row in the workflow routing table (#1319)",
    ),
    (
      lean,
      "    name: Veil spec checks\n",
      "    name: Veil spec checks\n    continue-on-error: true\n",
      "lean-verify.yml: veil-verify job keys changed (#1353)",
    ),
    (
      lean,
      "    needs: [changes, verify]\n",
      "    needs: [changes, verify, veil-verify]\n",
      "runner or event contract changed in lean-verify.yml",
    ),
    (
      lean,
      "        run: cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- veil hourly\n",
      "        run: echo veil=true >> \"$GITHUB_OUTPUT\"\n",
      "lean-verify.yml: veil-verify must decide hourly eligibility with `xtask veil hourly` (#1353)",
    ),
    (
      lean,
      "      - name: Veil spec checks\n        if: steps.hourly.outputs.veil == 'true'\n",
      "      - name: Veil spec checks\n",
      "lean-verify.yml: veil-verify steps after hourly must guard on `steps.hourly.outputs.veil == 'true'` (#1353)",
    ),
    (
      lean,
      "        run: cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- veil run",
      "        run: cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- veil run --trust-smt",
      "lean-verify.yml: veil-verify must never pass --trust-smt (#1353)",
    ),
    (
      lean,
      "        run: cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- veil run",
      "        run: cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- veil check",
      "lean-verify.yml: veil-verify steps changed (#1353)",
    ),
    (ci, "inputs.hourly && github.triggering_actor == 'github-actions[bot]'", "inputs.hourly", "invalid pin or cache policy for Swatinem/rust-cache@"),
    (ci, " && github.ref == 'refs/heads/main' && github.triggering_actor == 'github-actions[bot]'", " && github.ref == 'refs/heads/main'", "ci.yml: job check-tests-workspace runs-on is not the heavy route of the workflow routing table (#1319)"),
    (
      ci,
      "    # Rendered by `xtask workflow-route render gate` from the routing table (#1319).\n    runs-on: ubuntu-latest\n",
      "    runs-on: [self-hosted, linux, fraktor, fraktor-pr]\n",
      "ci.yml: job check-tests runs-on is not the gate route of the workflow routing table (#1319)",
    ),
    (ci, " && github.ref == 'refs/heads/main' && github.triggering_actor", " && github.triggering_actor", "ci.yml: job check-tests-workspace runs-on is not the heavy route of the workflow routing table (#1319)"),
    (ci, "github.event_name != 'schedule' && !inputs.hourly ||", "github.event_name != 'schedule' ||", "routing=false"),
    (".github/workflows/heavy-dispatch.yml", "  group: heavy-dispatch\n", "  group: ${{ format('heavy-dispatch-{0}', github.run_id) }}\n", "heavy-dispatch.yml: the rounds must share the heavy-dispatch concurrency group with queue: max, or two rounds started seconds apart both start an hourly run (#1349)"),
    (".github/workflows/heavy-dispatch.yml", "  queue: max\n", "", "heavy-dispatch.yml: the rounds must share the heavy-dispatch concurrency group with queue: max, or two rounds started seconds apart both start an hourly run (#1349)"),
    (".github/workflows/heavy-dispatch.yml", "quint=$(gh workflow run quint-verify.yml --ref main)", "quint=$(gh workflow run ci.yml --ref main -f hourly=true)", "heavy-dispatch.yml: the hourly heavy dispatch differs from the reviewed contract (#1349)"),
    (".github/workflows/heavy-dispatch.yml", "needs.dispatch.outputs.quint }}", "needs.dispatch.outputs.ci }}", "heavy-dispatch.yml: the hourly heavy dispatch differs from the reviewed contract (#1349)"),
    (".github/workflows/heavy-dispatch.yml", "gh workflow run quint-net.yml", "gh workflow run ci.yml", "heavy-dispatch.yml: the hourly heavy dispatch differs from the reviewed contract (#1349)"),
    (".github/workflows/quint-net.yml", "github.actor == 'github-actions[bot]'", "true", "quint-net.yml: the dispatch handoff or publication policy changed (#1349)"),
    (".github/workflows/quint-net.yml", "github.actor == 'github-actions[bot]'", "github.triggering_actor == 'github-actions[bot]'", "quint-net.yml: the dispatch handoff or publication policy changed (#1349)"),
    (".github/workflows/quint-net.yml", "quint-net watch", "quint-net identify", "quint-net.yml: the dispatch handoff or publication policy changed (#1349)"),
    (".github/workflows/quint-net.yml", "quint-net publish", "python3 scripts/quint_net_report.py", "quint-net.yml: the dispatch handoff or publication policy changed (#1349)"),
    (".github/workflows/quint-net.yml", "      - Fuzz\n", "", "quint-net.yml: the dispatch handoff or publication policy changed (#1349)"),
    (".github/workflows/quint-net.yml", "      - Lean Verify\n", "      - Lean Verify\n      - Labeler\n", "quint-net.yml: the dispatch handoff or publication policy changed (#1349)"),
    (".github/workflows/quint-net.yml", "      issues: read\n", "      issues: write\n", "quint-net.yml: the dispatch handoff or publication policy changed (#1349)"),
    (".github/workflows/quint-net.yml", "      - name: Print the issues that", "      - if: false\n        name: Print the issues that", "quint-net.yml: the dispatch handoff or publication policy changed (#1349)"),
    (".github/workflows/quint-net.yml", "quint-net rehearse", "quint-net sweep", "quint-net.yml: the dispatch handoff or publication policy changed (#1349)"),
    (".github/workflows/quint-net.yml", "quint-net sweep", "quint-net publish", "quint-net.yml: the dispatch handoff or publication policy changed (#1349)"),
    (".github/workflows/quint-net.yml", "cron: '29 * * * *'", "cron: '29 3 * * *'", "quint-net.yml: the dispatch handoff or publication policy changed (#1349)"),
    (".github/workflows/quint-net.yml", "github.event.workflow_run.conclusion == 'success'", "github.event.workflow_run.conclusion != 'failure'", "quint-net.yml: the dispatch handoff or publication policy changed (#1349)"),
    (".github/workflows/quint-net.yml", "      queue: max\n", "", "quint-net.yml: the dispatch handoff or publication policy changed (#1349)"),
    (".github/workflows/quint-net.yml", "    timeout-minutes: 15\n", "    timeout-minutes: 30\n", "quint-net.yml: the dispatch handoff or publication policy changed (#1349)"),
    (".github/workflows/quint-net.yml", "      - id: result\n", "      - id: result\n        if: false\n", "quint-net.yml: the dispatch handoff or publication policy changed (#1349)"),
    (".github/workflows/heavy-dispatch.yml", "    needs: dispatch\n", "    needs: decide\n", "heavy-dispatch.yml: the hourly heavy dispatch differs from the reviewed contract (#1349)"),
    (".github/workflows/heavy-dispatch.yml", "-p xtask -- heavy-due settle\n", "-p xtask -- heavy-due\n", "heavy-dispatch.yml: the hourly heavy dispatch differs from the reviewed contract (#1349)"),
    (".github/workflows/heavy-dispatch.yml", "gh workflow run ci.yml --ref main -f hourly=true", "gh workflow run ci.yml --ref main", "heavy-dispatch.yml: the hourly heavy dispatch differs from the reviewed contract (#1349)"),
    (".github/workflows/heavy-dispatch.yml", "    branches: [main]\n", "", "heavy-dispatch.yml: the hourly heavy dispatch differs from the reviewed contract (#1349)"),
    (".github/workflows/heavy-dispatch.yml", "      actions: write\n", "      actions: write\n      contents: write\n", "heavy-dispatch.yml: the hourly heavy dispatch differs from the reviewed contract (#1349)"),
    (".github/workflows/heavy-dispatch.yml", "    permissions:\n      actions: read\n", "    permissions:\n      actions: write\n", "heavy-dispatch.yml: the hourly heavy dispatch differs from the reviewed contract (#1349)"),
    (".github/workflows/heavy-dispatch.yml", "  schedule:\n    - cron: '11 */3 * * *'\n", "", "heavy-dispatch.yml: the hourly heavy dispatch differs from the reviewed contract (#1349)"),
    (".github/workflows/heavy-dispatch.yml", "    if: ${{ needs.decide.outputs.ci == 'true' || needs.decide.outputs.lean == 'true' || needs.decide.outputs.quint == 'true' }}\n", "", "heavy-dispatch.yml: the hourly heavy dispatch differs from the reviewed contract (#1349)"),
    (".github/workflows/heavy-dispatch.yml", "        if: ${{ !cancelled() && needs.decide.outputs.lean == 'true' }}\n", "        if: ${{ !cancelled() && needs.decide.outputs.ci == 'true' }}\n", "heavy-dispatch.yml: the hourly heavy dispatch differs from the reviewed contract (#1349)"),
    (".github/workflows/heavy-dispatch.yml", "        shell: bash\n", "        shell: sh\n", "heavy-dispatch.yml: the hourly heavy dispatch differs from the reviewed contract (#1349)"),
    (".github/workflows/heavy-dispatch.yml", "          gh workflow run lean-verify.yml --ref main\n", "          gh workflow run lean-verify.yml --ref main\n          echo \"$GH_TOKEN\"\n", "heavy-dispatch.yml: the hourly heavy dispatch differs from the reviewed contract (#1349)"),
    (".github/workflows/heavy-dispatch.yml", "          echo \"attempted=true\" >> \"$GITHUB_OUTPUT\"\n          gh workflow run lean-verify.yml --ref main\n", "          gh workflow run lean-verify.yml --ref main\n          echo \"attempted=true\" >> \"$GITHUB_OUTPUT\"\n", "heavy-dispatch.yml: the hourly heavy dispatch differs from the reviewed contract (#1349)"),
    (ci, "format('CI hourly {0}', github.sha)", "format('CI Hourly {0}', github.sha)", "ci.yml: run-name differs from CI_RUN_NAME, which xtask heavy-due reads (#1349)"),
    (ci, "        type: boolean\n        default: false\n", "        type: boolean\n        default: true\n", "ci.yml: the hourly dispatch input is missing or not a boolean that defaults to false (#1349)"),
    (".github/workflows/lean-verify.yml", "  workflow_dispatch:\n", "", "lean-verify.yml: heavy-dispatch.yml cannot dispatch it without inputs (#1349)"),
    (ci, "  check-lints:\n", "  check-lints:\n    name: lints\n", "ci.yml: the heavy job `check-lints` is missing or renamed, which heavy-dispatch.yml and xtask heavy-due match (#2173)"),
    (".github/workflows/lean-verify.yml", "    name: Lean proofs\n", "    name: Lean\n", "lean-verify.yml: the heavy job `Lean proofs` is missing or renamed, which heavy-dispatch.yml and xtask heavy-due match (#2173)"),
    (quint, "    name: Quint Verify (hourly ${{ matrix.shard }}/24)\n", "    name: Quint Verify (${{ matrix.shard }}/24)\n", "quint-verify.yml: the heavy job `Quint Verify (hourly ` is missing or renamed, which heavy-dispatch.yml and xtask heavy-due match (#2173)"),
    (".github/workflows/main-smoke.yml", "name: Main Smoke\n", "name: Main smoke\n", "main-smoke.yml: heavy-dispatch.yml starts on a workflow named Main Smoke (#1349)"),
    (quint, "        required: false\n        default: \"\"\n", "        required: false\n        default: \"all\"\n", "quint-verify.yml: a dispatch without a spec no longer starts the hourly shards, which heavy-dispatch.yml relies on (#1349)"),
    (quint, "      || github.event_name == 'workflow_dispatch' && inputs.spec == '')\n", "      )\n", "quint-verify.yml: a dispatch without a spec no longer starts the hourly shards, which heavy-dispatch.yml relies on (#1349)"),
    (
      quint,
      r#""linux", "fraktor-mq""#,
      r#""linux", "fraktor-pr""#,
      "quint-verify.yml: job quint-verify-pr runs-on is not the heavy route of the workflow routing table (#1319)",
    ),
    (
      ".github/workflows/fuzz.yml",
      "permissions:\n  contents: read\n",
      "permissions:\n  contents: read\n  actions: write\n",
      "fuzz.yml: UnauthorizedHeavyDispatch: top-level `permissions` must not grant `actions: write` or `write-all` (#2189)",
    ),
    (draft, "          permission-contents: write\n", "", "draft-ready.yml: app token lacks contents: write"),
    (draft, "          permission-pull-requests: write\n", "", "draft-ready.yml: app token lacks pull-requests: write"),
    (draft, "permission-contents: write", "permission-contents: read", "app token lacks contents: write"),
    (
      draft,
      "permission-administration: read",
      "permission-administration: write",
      "draft-ready.yml: runners-app token lacks administration: read",
    ),
    (draft, "actions/create-github-app-token@", "actions/other-token@", "draft-ready.yml: missing app token step"),
    (
      draft,
      "      - name: Build from main\n        timeout-minutes: 2\n",
      "      - name: Build from main\n",
      "draft-ready.yml: job promote step 3 (Build from main) needs timeout-minutes from 1 to 5 (#2249)",
    ),
    (
      draft,
      "      - name: Reconcile drafts\n",
      "      - name: Added step\n        run: echo added\n      - name: Reconcile drafts\n",
      "draft-ready.yml: job promote step 6 (Added step) needs timeout-minutes from 1 to 5 (#2249)",
    ),
    (
      draft,
      "        timeout-minutes: 4\n",
      "        timeout-minutes: 6\n",
      "draft-ready.yml: job promote step 6 (Reconcile drafts) needs timeout-minutes from 1 to 5 (#2249)",
    ),
    (
      draft,
      "    timeout-minutes: 6\n",
      "    timeout-minutes: 7\n",
      "draft-ready.yml: job promote needs timeout-minutes from 1 to 6 (#2249)",
    ),
    (
      draft,
      "      - name: Reconcile drafts\n",
      "      - parallel:\n          - run: echo inner\n        timeout-minutes: 1\n      - name: Reconcile drafts\n",
      "draft-ready.yml: job promote step 6 must not use parallel (#2249)",
    ),
    (
      draft,
      "      - name: Reconcile drafts\n",
      "      - run: echo added\n        background: true\n        timeout-minutes: 1\n      - name: Reconcile drafts\n",
      "draft-ready.yml: job promote step 6 must not use background (#2249)",
    ),
    (
      draft,
      "      - name: Reconcile drafts\n",
      "      - wait: app\n        timeout-minutes: 1\n      - name: Reconcile drafts\n",
      "draft-ready.yml: job promote step 6 must not use wait (#2249)",
    ),
    (
      draft,
      "      - name: Reconcile drafts\n",
      "      - wait-all: true\n        timeout-minutes: 1\n      - name: Reconcile drafts\n",
      "draft-ready.yml: job promote step 6 must not use wait-all (#2249)",
    ),
    (
      draft,
      "      - name: Reconcile drafts\n",
      "      - cancel: app\n        timeout-minutes: 1\n      - name: Reconcile drafts\n",
      "draft-ready.yml: job promote step 6 must not use cancel (#2249)",
    ),
    (
      draft,
      "        timeout-minutes: 4\n",
      "        timeout-minutes: ${{ 2 }}\n",
      "draft-ready.yml: job promote step 6 (Reconcile drafts) needs timeout-minutes from 1 to 5 (#2249)",
    ),
    (
      draft,
      "jobs:\n",
      "jobs:\n  follow-up:\n    needs: promote\n    runs-on: ubuntu-latest\n    timeout-minutes: 6\n    steps:\n      - run: echo added\n        timeout-minutes: 1\n",
      "draft-ready.yml: promote must be the only job (#2249)",
    ),
    (
      draft,
      "    timeout-minutes: 6\n",
      "",
      "draft-ready.yml: job promote needs timeout-minutes from 1 to 6 (#2249)",
    ),
    (
      script,
      "clippy_public_docs -p fraktor-actor-kernel --all-targets -- -D warnings",
      ":",
      "missing local command",
    ),
    (
      script,
      r#"RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-actor-port"#,
      r#"cargo check -j "$jobs" -p fraktor-actor-port"#,
      "missing local command",
    ),
    (script, "-C instrument-coverage", "-C debug-assertions", "missing local command"),
    (script, "scripts/condition_one_coverage.py", "scripts/other.py", "missing local script"),
    (
      ci,
      "          targets: thumbv6m-none-eabi thumbv7em-none-eabihf thumbv8m.main-none-eabihf wasm32-unknown-unknown\n",
      "          targets: thumbv6m-none-eabi thumbv7em-none-eabihf thumbv8m.main-none-eabihf\n",
      "layout=false",
    ),
    (
      ci,
      "          targets: thumbv6m-none-eabi thumbv7em-none-eabihf thumbv8m.main-none-eabihf wasm32-unknown-unknown\n",
      "          targets: thumbv7em-none-eabihf thumbv8m.main-none-eabihf wasm32-unknown-unknown\n",
      "layout=false",
    ),
    (
      ci,
      "          targets: thumbv6m-none-eabi thumbv7em-none-eabihf thumbv8m.main-none-eabihf wasm32-unknown-unknown\n",
      "          targets: thumbv6m-none-eabi thumbv7em-none-eabihf wasm32-unknown-unknown\n",
      "layout=false",
    ),
    (
      ci,
      "        run: cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- wasm32-check\n",
      "        run: cargo run -j16 --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- wasm32-check\n",
      "expected reviewed step: wasm32 compile gate (#1711)",
    ),
    (
      ci,
      "        run: cargo test --locked --manifest-path tools/kernel-source-tests/Cargo.toml -p kernel-test-host\n",
      "        run: cargo test --jobs=16 --locked --manifest-path tools/kernel-source-tests/Cargo.toml -p kernel-test-host\n",
      "job kernel-no-std must inherit CARGO_BUILD_JOBS without inline -j/--jobs overrides",
    ),
    (
      ci,
      "          cargo check --locked --manifest-path tools/no-std-reentry-verify/Cargo.toml --target thumbv7em-none-eabihf\n",
      "          CARGO_BUILD_JOBS=32 cargo check --locked --manifest-path tools/no-std-reentry-verify/Cargo.toml --target thumbv7em-none-eabihf\n",
      "job no-std-reentry must inherit CARGO_BUILD_JOBS without inline -j/--jobs overrides",
    ),
    (
      ci,
      "      - name: wasm32 compile gate (#1711)\n",
      "      - name: wasm32 compile gate (#1711)\n        continue-on-error: true\n",
      "layout=false",
    ),
    (ci, "          targets: wasm32-unknown-unknown\n", "", "layout=false"),
    (
      ci,
      "          targets: wasm32-unknown-unknown\n      # Only the Cargo registry is cached.",
      "      # Only the Cargo registry is cached.",
      "layout=false",
    ),
    (
      ci,
      "      - name: syn checker\n        shell: bash\n        env:\n          GH_TOKEN: ${{ github.token }}\n          GH_REPO: ${{ github.repository }}\n        run: |\n          bash scripts/syn_check.sh\n",
      "      - name: Compile workspace tests (--no-run)\n        run: cargo test --locked --workspace --no-run\n      - name: syn checker\n        shell: bash\n        env:\n          GH_TOKEN: ${{ github.token }}\n          GH_REPO: ${{ github.repository }}\n        run: |\n          bash scripts/syn_check.sh\n",
      "layout=false",
    ),
    (
      ci,
      "  merge-group-tests:\n    needs: pr-ci-jobs\n",
      "  merge-group-tests:\n    needs: [pr-ci-jobs, fast-gates]\n",
      "layout=false",
    ),
    (
      ci,
      "  merge-group-tests:\n    needs: pr-ci-jobs\n",
      "  merge-group-tests:\n    needs: [pr-ci-jobs, merge-group-preflight]\n",
      "layout=false",
    ),
    (
      ci,
      " }}\n    strategy:\n      fail-fast: true\n",
      " && needs.merge-group-preflight.result == 'success' }}\n    strategy:\n      fail-fast: true\n",
      "layout=false",
    ),
    // A failure of a job that runs beside the others in a merge group must reach the gate.
    (
      ci,
      "  merge-group-tests:\n    needs: pr-ci-jobs\n",
      "  merge-group-tests:\n    needs: pr-ci-jobs\n    continue-on-error: true\n",
      "ci.yml: job merge-group-tests must not set continue-on-error",
    ),
    (
      ci,
      "  merge-group-preflight:\n    needs: pr-ci-jobs\n",
      "  merge-group-preflight:\n    needs: pr-ci-jobs\n    continue-on-error: true\n",
      "ci.yml: job merge-group-preflight must not set continue-on-error",
    ),
    (
      ci,
      "  fast-gates:\n    needs: [pr-ci-jobs, schedule-gate]\n",
      "  fast-gates:\n    needs: [pr-ci-jobs, schedule-gate]\n    continue-on-error: true\n",
      "ci.yml: job fast-gates must not set continue-on-error",
    ),
    (
      ci,
      "  fast-gates-aislop:\n    needs: [pr-ci-jobs, schedule-gate]\n",
      "  fast-gates-aislop:\n    needs: [pr-ci-jobs, schedule-gate]\n    continue-on-error: true\n",
      "ci.yml: job fast-gates-aislop must not set continue-on-error",
    ),
    // Fraktor CI Gate reads both halves of the fast gates from one output.
    (
      ci,
      "jobs.fast-gates.outputs.last-step-result == 'success' && jobs.fast-gates-aislop.outputs.last-step-result == 'success' && ",
      "jobs.fast-gates.outputs.last-step-result == 'success' && ",
      "layout=false",
    ),
    // main-smoke.yml repeats both halves of the fast gates.
    (
      ci,
      "          test -x node_modules/.bin/quint\n",
      "",
      "main-smoke.yml: the smoke test must run only the build and the fast gates, on the self-hosted fraktor-pr pool, on a push to main (#1217)",
    ),
    (
      ci,
      "      - *verify_group\n      - name: Ignored tests name no issue this PR closes (#1557)\n",
      "      - *verify_group\n      - name: Ignored tests name no issue this PR closes (#1557)\n        continue-on-error: true\n",
      "layout=false",
    ),
    // The matrix, the arguments of each shard, and the gate read one number of shards.
    (
      ci,
      "        shard: ${{ fromJSON(needs.pr-ci-jobs.outputs.merge-group-shards-json) }}\n",
      "        shard: [1, 2, 3, 4]\n",
      "layout=false",
    ),
    (
      ci,
      "--merge-group-shard \"${{ matrix.shard }}/${{ needs.pr-ci-jobs.outputs.merge-group-shard-count }}\"",
      "--merge-group-shard \"${{ matrix.shard }}/2\"",
      "layout=false",
    ),
    // A number of shards that is not allowed must fail pr-ci-jobs and start no matrix.
    (ci, "        id: shards\n", "        id: shards\n        continue-on-error: true\n", "layout=false"),
    (
      ci,
      "          MERGE_GROUP_TEST_SHARDS: ${{ vars.MERGE_GROUP_TEST_SHARDS }}\n",
      "          MERGE_GROUP_TEST_SHARDS: '4'\n",
      "layout=false",
    ),
    (ci, " && needs.pr-ci-jobs.result == 'success' }}\n", " }}\n", "layout=false"),
    // One failed, cancelled or skipped shard must keep the gate job from its verdict.
    (
      ci,
      "    needs: [pr-ci-jobs, merge-group-tests]\n    if: ${{ !cancelled() && github.event_name == 'merge_group' && needs.pr-ci-jobs.outputs.docs-only != 'true' && needs.merge-group-tests.result == 'success' }}\n",
      "    needs: [pr-ci-jobs, merge-group-tests]\n    if: ${{ !cancelled() && github.event_name == 'merge_group' && needs.pr-ci-jobs.outputs.docs-only != 'true' }}\n",
      "layout=false",
    ),
    (
      ci,
      "          TESTS_RESULT: ${{ needs.merge-group-tests.result }}\n",
      "          TESTS_RESULT: success\n",
      "layout=false",
    ),
    (
      ci,
      "        value: ${{ jobs.merge-group-tests-gate.outputs.result }}\n",
      "        value: success\n",
      "layout=false",
    ),
    // Without the base commit the scope step cannot read the diff and always answers `full`.
    (
      ci,
      "      - *verify_group\n      - uses: Swatinem/rust-cache@d1527c8f67ef9af357290475d4af4b0fab8f12e0 # v2\n        with:\n          key: check-tests-",
      "      - uses: Swatinem/rust-cache@d1527c8f67ef9af357290475d4af4b0fab8f12e0 # v2\n        with:\n          key: check-tests-",
      "layout=false",
    ),
    (
      ci,
      "          SCOPE_MODE: ${{ steps.scope.outputs.scope-mode }}\n",
      "          SCOPE_MODE: ${{ needs.merge-group-preflight.outputs.scope-mode }}\n",
      "layout=false",
    ),
    (
      ci,
      "      - name: Compute merge group test scope\n        id: scope\n",
      "      - name: Compute merge group test scope\n        id: scope\n        continue-on-error: true\n",
      "layout=false",
    ),
    (
      script,
      "  cargo run -j \"$jobs\" --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- wasm32-check\n",
      "  :\n",
      "missing local command",
    ),
  ];
  let next = AtomicUsize::new(0);
  let workers = thread::available_parallelism().map_or(4, |n| n.get().clamp(1, 8));
  thread::scope(|scope| {
    for _ in 0..workers {
      scope.spawn(|| {
        let worker_root = copy_workflow_repo(&repo);
        loop {
          let idx = next.fetch_add(1, Ordering::Relaxed);
          let Some(&(file, from, to, reason)) = cases.get(idx) else {
            break;
          };
          let target = worker_root.path().join(file);
          let original = fs::read_to_string(&target).unwrap();
          assert!(original.contains(from), "{from}");
          fs::write(&target, original.replacen(from, to, 1)).unwrap();
          let output = run_in(worker_root.path());
          let error = String::from_utf8_lossy(&output.stderr);
          if file == sonar {
            assert_eq!(error, format!("{reason}\ninvalid diff or incomplete verification\n"));
          }
          assert!(!output.status.success() && error.contains(reason), "{from}: {error}");
          fs::write(target, original).unwrap();
        }
      });
    }
  });
  let target = root.path().join(ci);
  let original = fs::read_to_string(&target).unwrap();
  let suppression = "      # Suppression comments are forbidden (#1044).";
  assert!(original.contains(SYN_CHECK_TESTS) && original.contains(suppression));
  let moved =
    original.replacen(SYN_CHECK_TESTS, "", 1).replacen(suppression, &format!("{SYN_CHECK_TESTS}{suppression}"), 1);
  fs::write(&target, moved).unwrap();
  let output = run_in(root.path());
  let error = String::from_utf8_lossy(&output.stderr);
  assert!(!output.status.success() && error.contains("layout=false"), "{error}");
  fs::write(target, original).unwrap();
}

/// Main PR CI, Lean Verify and Docs CI take no runner for a Draft, so each of their jobs keeps its
/// guard, without an exception for a re-run, and a new job needs a row.
#[test]
fn a_job_that_a_draft_may_start_is_rejected() {
  const GUARD: &str = "github.event_name != 'pull_request' || github.event.pull_request.draft == false";
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let root = copy_workflow_repo(&repo);
  let bare = format!("    if: {GUARD}\n");
  let wrapped = format!("    if: ${{{{ {GUARD} }}}}\n");
  let rerun = format!("    if: {GUARD} || github.run_attempt != '1'\n");
  let grouped = format!(" && ({GUARD})");
  let new_job = "jobs:\n  light:\n    runs-on: ubuntu-latest\n    steps:\n      - run: 'true'\n";
  let lean_gate = " && github.event.pull_request.draft == false) }}";
  for (file, job, from, to) in [
    ("main-pr-ci.yml", "ci", wrapped.as_str(), ""),
    ("main-pr-ci.yml", "gate", &grouped, ""),
    ("lean-verify.yml", "changes", &bare, ""),
    ("lean-verify.yml", "changes", &bare, &rerun),
    ("lean-verify.yml", "gate", lean_gate, ") }}"),
    ("docs-ci.yml", "detect-doc-changes", &bare, ""),
    ("docs-ci.yml", "detect-doc-changes", &bare, &rerun),
    ("docs-ci.yml", "gate", &grouped, ""),
    ("main-pr-ci.yml", "light", "jobs:\n", new_job),
    ("lean-verify.yml", "light", "jobs:\n", new_job),
    ("docs-ci.yml", "light", "jobs:\n", new_job),
  ] {
    let path = root.path().join(".github/workflows").join(file);
    let original = fs::read_to_string(&path).unwrap();
    assert_eq!(original.matches(from).count(), 1, "{file}: {from}");
    fs::write(&path, original.replace(from, to)).unwrap();
    let output =
      Command::new(env!("CARGO_BIN_EXE_xtask")).current_dir(root.path()).arg("check-workflows").output().unwrap();
    let error = String::from_utf8_lossy(&output.stderr);
    let reason = if job == "light" {
      format!("{file}: job light has no row in DRAFT_IDLE")
    } else {
      format!("{file}: job {job} must have `if: ")
    };
    assert!(!output.status.success() && error.starts_with(&reason), "{file} {job} with {to:?}: {error}");
    fs::write(path, original).unwrap();
  }
}

fn copy_workflow_repo(repo: &Path) -> tempfile::TempDir {
  let root = tempdir().unwrap();
  let dir = root.path().join(".github/workflows");
  fs::create_dir_all(&dir).unwrap();
  for entry in fs::read_dir(repo.join(".github/workflows")).unwrap() {
    let entry = entry.unwrap();
    if entry.path().is_file() {
      fs::copy(entry.path(), dir.join(entry.file_name())).unwrap();
    }
  }
  for action in ["cargo-make", "itf-cache-fetch"] {
    fs::create_dir_all(root.path().join(".github/actions").join(action)).unwrap();
  }
  for file in
    ["Makefile.toml", ".github/actions/cargo-make/action.yml", ".github/actions/itf-cache-fetch/action.yml"]
  {
    fs::copy(repo.join(file), root.path().join(file)).unwrap();
  }
  fs::create_dir(root.path().join("scripts")).unwrap();
  symlink(repo.join("scripts/select_check_pr_jobs.py"), root.path().join("scripts/select_check_pr_jobs.py")).unwrap();
  for file in ["scripts/check_pr.sh", "scripts/syn_check.sh", "scripts/check_fast_gates.sh", "Cargo.toml", "Cargo.lock"]
  {
    fs::copy(repo.join(file), root.path().join(file)).unwrap();
  }
  for path in ["crates", "examples", "tools"] {
    symlink(repo.join(path), root.path().join(path)).unwrap();
  }
  root
}

fn mutate_lint_step(
  base_ci: &serde_json::Value,
  id: &str,
  mutate: impl FnOnce(&mut serde_json::Value),
) -> serde_json::Value {
  let mut ci = base_ci.clone();
  let step = ["check-lints", "check-lints-build"]
    .into_iter()
    .find_map(|job| {
      let steps = ci["jobs"][job]["steps"].as_array()?;
      Some((job, steps.iter().position(|s| s["id"] == id)?))
    })
    .map(|(job, at)| &mut ci["jobs"][job]["steps"][at])
    .unwrap_or_else(|| panic!("missing step {id}"));
  mutate(step);
  ci
}

fn assert_lint_mutation_rejected(
  root: &Path,
  base_ci: &serde_json::Value,
  id: &str,
  label: &str,
  mutate: impl FnOnce(&mut serde_json::Value),
) {
  let ci_path = root.join(".github/workflows/ci.yml");
  fs::write(&ci_path, mutate_lint_step(base_ci, id, mutate).to_string()).unwrap();
  let output = Command::new(env!("CARGO_BIN_EXE_xtask")).current_dir(root).arg("check-workflows").output().unwrap();
  let stderr = String::from_utf8_lossy(&output.stderr);
  // Without its command, `Architecture` reads no trace, and the rule about the fetch comes first (#4205).
  let named = if (id, label) == ("Architecture", "noop run") {
    stderr.contains("ci.yml: check-lints: its command that reads the traces changed")
  } else {
    stderr.contains(&format!("expected reviewed step: {id}")) && stderr.contains("layout=false")
  };
  assert!(!output.status.success() && named, "{id} ({label}): {stderr}");
}

#[derive(Clone, Copy)]
enum LintMutation {
  NoopRun,
  RemoveEnv,
  SetRustflags(&'static str),
  ReplaceRun(&'static str, &'static str),
  PrependRun(&'static str),
  AppendRun(&'static str),
  SetShell(&'static str),
  SetWorkdir(&'static str),
}

fn apply_lint_mutation(step: &mut serde_json::Value, mutation: LintMutation) {
  match mutation {
    | LintMutation::NoopRun => {
      step["run"] = serde_json::json!(":");
    },
    | LintMutation::RemoveEnv => {
      step.as_object_mut().unwrap().remove("env");
    },
    | LintMutation::SetRustflags(val) => {
      step["env"]["RUSTFLAGS"] = serde_json::json!(val);
    },
    | LintMutation::ReplaceRun(from, to) => {
      let run = step["run"].as_str().unwrap().to_owned();
      assert!(run.contains(from), "{from}");
      step["run"] = serde_json::json!(run.replacen(from, to, 1));
    },
    | LintMutation::PrependRun(prefix) => {
      step["run"] = serde_json::json!(format!("{prefix}{}", step["run"].as_str().unwrap()));
    },
    | LintMutation::AppendRun(suffix) => {
      step["run"] = serde_json::json!(format!("{}{suffix}", step["run"].as_str().unwrap().trim()));
    },
    | LintMutation::SetShell(shell) => {
      step["shell"] = serde_json::json!(shell);
    },
    | LintMutation::SetWorkdir(dir) => {
      step["working-directory"] = serde_json::json!(dir);
    },
  }
}

#[test]
fn check_lints_rejects_missing_commands_and_attributes() {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let root = copy_workflow_repo(&repo);
  let ci_path = root.path().join(".github/workflows/ci.yml");
  let base_ci: serde_json::Value = pr_signal_yaml::parse(&fs::read(&ci_path).unwrap()).unwrap();

  let mut cases: Vec<(&'static str, &'static str, LintMutation)> = [
    "Thumb",
    "Blocking",
    "Clippy",
    "KernelClippy",
    "Architecture",
    "Dependencies",
    "Hosts",
    "Manifest",
    "Suppression",
    "BaseSyn",
  ]
  .into_iter()
  .map(|id| (id, "noop run", LintMutation::NoopRun))
  .collect();
  cases.extend([
    ("Thumb", "missing env", LintMutation::RemoveEnv),
    ("Thumb", "empty RUSTFLAGS", LintMutation::SetRustflags("")),
    (
      "Thumb",
      "dropped port check",
      LintMutation::ReplaceRun("cargo check -p fraktor-actor-port --target thumbv7em-none-eabihf", ""),
    ),
    (
      "Thumb",
      "dropped domain crates",
      LintMutation::ReplaceRun("cargo check -p 'fraktor-actor-*domain' --target thumbv7em-none-eabihf", ""),
    ),
    ("Thumb", "unquoted glob", LintMutation::ReplaceRun("'fraktor-actor-*domain'", "fraktor-actor-*domain")),
    ("Thumb", "typed glob matches less", LintMutation::ReplaceRun("'fraktor-actor-typed*'", "fraktor-actor-typed")),
    (
      "Thumb",
      "typed default features stay on",
      LintMutation::ReplaceRun("'fraktor-actor-typed*' --no-default-features", "'fraktor-actor-typed*'"),
    ),
    ("Thumb", "set +e bypass", LintMutation::PrependRun("set +e\n")),
    ("Blocking", "or true bypass", LintMutation::AppendRun(" || true")),
    (
      "Clippy",
      "dropped tokio clippy",
      LintMutation::ReplaceRun("--features tokio --test port_contract -- -D warnings", "--features tokio"),
    ),
    (
      "KernelClippy",
      "dropped blocking-api clippy",
      LintMutation::ReplaceRun("--features test-support,blocking-api -- -D warnings", "--features test-support"),
    ),
    (
      "Dependencies",
      "dropped crate-boundary",
      LintMutation::ReplaceRun(
        "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- crate-boundary",
        ":",
      ),
    ),
    ("Architecture", "unexpected working-directory", LintMutation::SetWorkdir("/tmp")),
    (
      "Architecture",
      "tests that are only built",
      LintMutation::ReplaceRun("actor-architecture/Cargo.toml", "actor-architecture/Cargo.toml --no-run"),
    ),
    (
      "Hosts",
      "dropped hosts script",
      LintMutation::ReplaceRun("python3 scripts/check_execution_host_definers.py", ":"),
    ),
    (
      "Manifest",
      "dropped manifest script",
      LintMutation::ReplaceRun("python3 scripts/check_kernel_source_tests_manifest.py", ":"),
    ),
    ("Suppression", "wrong shell", LintMutation::SetShell("sh")),
    ("Suppression", "dropped exit 1", LintMutation::ReplaceRun("exit 1", ":")),
    ("BaseSyn", "wrong shell", LintMutation::SetShell("sh")),
    ("BaseSyn", "dropped driver exec", LintMutation::ReplaceRun("bash \"$driver\" \"$base\"", ":")),
  ]);
  let next = AtomicUsize::new(0);
  let workers = thread::available_parallelism().map_or(4, |n| n.get().clamp(1, 8));
  thread::scope(|scope| {
    for _ in 0..workers {
      scope.spawn(|| {
        let worker_root = copy_workflow_repo(&repo);
        loop {
          let idx = next.fetch_add(1, Ordering::Relaxed);
          let Some(&(id, label, mutation)) = cases.get(idx) else {
            break;
          };
          assert_lint_mutation_rejected(worker_root.path(), &base_ci, id, label, |step| {
            apply_lint_mutation(step, mutation);
          });
        }
      });
    }
  });

  // Structural check accepts benign comment edits without whole-step digests (#1983).
  let commented = mutate_lint_step(&base_ci, "Thumb", |step| {
    step["run"] = serde_json::json!(format!("# structural comment\n{}", step["run"].as_str().unwrap()));
  });
  fs::write(&ci_path, commented.to_string()).unwrap();
  let output =
    Command::new(env!("CARGO_BIN_EXE_xtask")).current_dir(root.path()).arg("check-workflows").output().unwrap();
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
}

/// A lint step that moves into the other job is rejected, also when it still runs there: the audit
/// reads `syn checker` from `check-lints`, and each receipt lists the steps of its own job.
#[test]
fn a_lint_step_stays_in_its_job() {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let root = copy_workflow_repo(&repo);
  let ci_path = root.path().join(".github/workflows/ci.yml");
  let ci: serde_json::Value = pr_signal_yaml::parse(&fs::read(&ci_path).unwrap()).unwrap();
  for (from, to, id, reason) in [
    (
      "check-lints",
      "check-lints-build",
      "Syn",
      "job check-lints-build runs lock-issues without issues: read and GH_TOKEN",
    ),
    ("check-lints", "check-lints-build", "BaseSyn", "ci.yml: BaseSyn must pin BASE_SHA to github.sha on schedule"),
    ("check-lints-build", "check-lints", "Clippy", "layout=false"),
    ("check-lints-build", "check-lints", "Docs", "layout=false"),
  ] {
    for copied in [false, true] {
      let mut moved = ci.clone();
      let steps = moved["jobs"][from]["steps"].as_array_mut().unwrap();
      let at = steps.iter().position(|step| step["id"] == id).unwrap();
      let step = if copied { steps[at].clone() } else { steps.remove(at) };
      let target = moved["jobs"][to]["steps"].as_array_mut().unwrap();
      target.insert(target.len() - 1, step);
      fs::write(&ci_path, moved.to_string()).unwrap();
      let output =
        Command::new(env!("CARGO_BIN_EXE_xtask")).current_dir(root.path()).arg("check-workflows").output().unwrap();
      let error = String::from_utf8_lossy(&output.stderr);
      let reason = if copied && id != "Syn" { "layout=false" } else { reason };
      assert!(!output.status.success() && error.contains(reason), "{id} to {to} (copied: {copied}): {error}");
    }
  }
}

#[test]
fn the_lint_jobs_reject_remote_rust_cache() {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let root = copy_workflow_repo(&repo);
  let ci_path = root.path().join(".github/workflows/ci.yml");
  let base: serde_json::Value = pr_signal_yaml::parse(&fs::read(&ci_path).unwrap()).unwrap();
  for job in ["check-lints", "check-lints-build"] {
    let mut ci = base.clone();
    ci["jobs"][job]["steps"].as_array_mut().unwrap().insert(
      3,
      serde_json::json!({
        "uses": "Swatinem/rust-cache@d1527c8f67ef9af357290475d4af4b0fab8f12e0",
        "with": {
          "key": format!("{job}-${{{{ runner.arch }}}}"),
          "save-if": "${{ github.event_name == 'schedule' && github.ref == 'refs/heads/main' }}"
        }
      }),
    );
    fs::write(&ci_path, ci.to_string()).unwrap();
    let output =
      Command::new(env!("CARGO_BIN_EXE_xtask")).current_dir(root.path()).arg("check-workflows").output().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
      !output.status.success()
        && stderr.contains(&format!("expected {job} to omit Swatinem/rust-cache (#2175)"))
        && stderr.contains("layout=false"),
      "expected {job} rust-cache rejection, got: {stderr}"
    );
  }
}

#[test]
fn the_sccache_pilot_stays_in_four_jobs_with_named_optional_secrets() {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let root = copy_workflow_repo(&repo);
  let read = |name: &str| -> serde_json::Value {
    pr_signal_yaml::parse(&fs::read(root.path().join(".github/workflows").join(name)).unwrap()).unwrap()
  };
  let (ci, caller) = (read("ci.yml"), read("main-pr-ci.yml"));
  let steps = |doc: &serde_json::Value, job: &str| -> Vec<serde_json::Value> {
    doc["jobs"][job]["steps"].as_array().unwrap().clone()
  };
  let at = |steps: &[serde_json::Value]| steps.iter().position(|step| step["id"] == "sccache").unwrap();
  let rejected = |ci: &serde_json::Value, caller: &serde_json::Value, reason: &str| {
    for (name, doc) in [("ci.yml", ci), ("main-pr-ci.yml", caller)] {
      fs::write(root.path().join(".github/workflows").join(name), doc.to_string()).unwrap();
    }
    let output =
      Command::new(env!("CARGO_BIN_EXE_xtask")).current_dir(root.path()).arg("check-workflows").output().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success() && stderr.contains(reason), "expected {reason:?}, got: {stderr}");
  };

  let mut other_job = ci.clone();
  let mut lints = steps(&ci, "check-lints-build");
  let start = lints[at(&lints)].clone();
  other_job["jobs"]["check-tools"]["steps"].as_array_mut().unwrap().push(start);
  rejected(&other_job, &caller, "job check-tools is not in the sccache pilot");

  let mut literal = ci.clone();
  let index = at(&lints);
  literal["jobs"]["check-lints-build"]["steps"][index]["with"]["access-key-id"] = serde_json::json!("literal");
  rejected(&literal, &caller, "job check-lints-build: the ./.github/actions/sccache-s3 step changed");

  let mut late = ci.clone();
  let start = lints.remove(index);
  let clippy = lints.iter().position(|step| step["id"] == "Clippy").unwrap();
  lints.insert(clippy + 1, start);
  late["jobs"]["check-lints-build"]["steps"] = serde_json::json!(lints);
  rejected(&late, &caller, "job check-lints-build: ./.github/actions/sccache-s3 must come before the first Cargo command");

  let mut early = ci.clone();
  let mut kernel = steps(&ci, "kernel-no-std");
  let index = at(&kernel);
  kernel.swap(index - 1, index);
  early["jobs"]["kernel-no-std"]["steps"] = serde_json::json!(kernel);
  rejected(&early, &caller, "job kernel-no-std: ./.github/actions/sccache-s3 must come after Swatinem/rust-cache");

  // no-std-reentry keeps no target directory in rust-cache, so without sccache it compiles all.
  let mut uncached = ci.clone();
  let reentry = uncached["jobs"]["no-std-reentry"]["steps"].as_array_mut().unwrap();
  let restores = |step: &&serde_json::Value| step["with"]["cache-targets"] == false;
  assert_eq!(reentry.iter().filter(restores).count(), 1, "no-std-reentry restores its target directories");
  reentry.retain(|step| step["id"] != "sccache");
  rejected(&uncached, &caller, "job no-std-reentry lacks ./.github/actions/sccache-s3");

  let mut silent = ci.clone();
  let kernel = silent["jobs"]["kernel-no-std"]["steps"].as_array_mut().unwrap();
  kernel.retain(|step| step["name"] != "sccache statistics");
  rejected(&silent, &caller, "job kernel-no-std must print sccache --show-stats without failing");

  let mut required = ci.clone();
  required["on"]["workflow_call"]["secrets"]["SCCACHE_S3_ACCESS_KEY_ID"]["required"] = serde_json::json!(true);
  rejected(&required, &caller, "workflow_call must declare SCCACHE_S3_ACCESS_KEY_ID with required: false");

  let mut unpassed = caller.clone();
  unpassed["jobs"]["ci"]["secrets"].as_object_mut().unwrap().remove("SCCACHE_S3_SECRET_ACCESS_KEY");
  rejected(&ci, &unpassed, "main-pr-ci.yml: job ci must pass SCCACHE_S3_SECRET_ACCESS_KEY");
}

#[test]
fn workflow_selection_uses_real_git_and_cli() {
  let root = tempdir().unwrap();
  let output = Command::new("bash")
    .current_dir(root.path())
    .env_clear()
    .env("HOME", root.path())
    .env("PATH", env::var_os("PATH").unwrap())
    .env("REPO", Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.."))
    .env("REAL_CARGO", env!("CARGO"))
    .env("XTASK", env!("CARGO_BIN_EXE_xtask"))
    .args(["-ec", r#"
      git init -q -b main
      mkdir -p scripts docs/design tools/xtask/{xtask/src,workflows-domain/src} .git/bin .github/workflows
      cp "$REPO"/scripts/{check_fast_gates.sh,select_fast_gates*.py,local_rust_pause_guard.py} scripts/
      # Cargo.lock also selects Python. Its real selector checks these paths against the Git index.
      PYTHONPATH=scripts python3 -B - <<'PY'
from pathlib import Path
from select_fast_gates_inputs import EXTRA_TESTS, LEDGER_NODES_TESTS, RUN_ELSEWHERE, SLOW_TEST_INPUTS
for name in (*EXTRA_TESTS, *LEDGER_NODES_TESTS, *RUN_ELSEWHERE, *SLOW_TEST_INPUTS):
    path = Path(name)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch()
PY
      touch docs/design/issue-206-file-origin.tsv
      mkdir -p ledger/domain-primitives crates/demo-domain/src tools/lean/product/Seed tools/lean/targets
      printf '[workspace]\nmembers = ["crates/demo-domain"]\nresolver = "2"\n' > Cargo.toml
      printf '[package]\nname = "demo-domain"\nversion = "0.1.0"\nedition = "2021"\n' > crates/demo-domain/Cargo.toml
      printf 'pub mod seed;\n' > crates/demo-domain/src/lib.rs
      printf 'pub struct Seed;\n' > crates/demo-domain/src/seed.rs
      touch tools/lean/{lakefile.lean,lean-toolchain,lake-manifest.json}
      printf 'import Seed.Spec\nimport Seed.Proofs\n' > tools/lean/product/Seed.lean
      printf 'namespace Seed.Spec\ndef ok : Bool := true\nend Seed.Spec\n' > tools/lean/product/Seed/Spec.lean
      printf 'namespace Seed.Proofs\ntheorem ok_refines : True := trivial\nend Seed.Proofs\n' > tools/lean/product/Seed/Proofs.lean
      printf 'import Seed.Proofs\n#print axioms Seed.Proofs.ok_refines\n' > tools/lean/product/Seed/Axioms.lean
      printf '{"rust_paths":["crates/demo-domain/src/seed.rs"],"lean_paths":["tools/lean/product/Seed.lean","tools/lean/product/Seed/*"],"axioms_file":"product/Seed/Axioms.lean","src_dir":"product","extract":null}\n' > tools/lean/targets/Seed.json
      printf '{"name":"Seed","rust":{"file":"crates/demo-domain/src/seed.rs","type":"demo_domain::Seed"},"constraint":"seed","lean_predicate":{"file":"tools/lean/product/Seed/Spec.lean","symbol":"Seed.Spec.ok"},"correspondence_theorem":{"file":"tools/lean/product/Seed/Proofs.lean","symbol":"Seed.Proofs.ok_refines"}}\n' > ledger/domain-primitives/seed.json
      printf '{"exceptions":[],"migration_debt":[]}\n' > scripts/lean-kernel-targets-baseline.json
      echo 'jobs: {}' > .github/workflows/ci.yml
      echo 'jobs: {}' > .github/workflows/main-pr-ci.yml
      cp "$REPO/.github/workflows/lean-verify.yml" .github/workflows/
      files=(tools/xtask/{xtask/src/check_workflows.rs,workflows-domain/src/lib.rs,workflows-domain/src/contract.rs,Cargo.lock})
      touch "${files[@]}"
      cp "$REPO/Makefile.toml" .
      git add .
      git -c user.name=Test -c user.email=test@example.invalid commit -qm base
      git switch -qc topic
      export PATH="$PWD/.git/bin:$PATH"
      # Cargo.lock selects the ledger gate too. Skip its warm-up and run the built CLI for validation.
      mkdir -p pekko/.git
      printf '%s\n' '#!/bin/sh' '[ "$1" = --list ] && { echo "    run"; exit 0; }' '[ "$#" -eq 1 ] && [ "$1" = --version ] && exit 0' \
        '[ "$1" = install ] && exit 0' '[ "$1" = test ] && exit 0' '[ "$1" = metadata ] && exec "$REAL_CARGO" "$@"' '[ "$1" = run ] || exit 1' \
        'while [ "$1" != -- ]; do shift; done' 'shift' '[ "$1" = public-api-coverage ] && exit 0' \
        '[ "$1" = goal-complete-gate ] && exit 0' '[ "$1" = src-hygiene ] && exit 0' \
        '[ "$1" = pekko-differences ] && exit 0' '[ "$1" = merge-group-split ] && exit 0' '[ "$1" = spec-kind ] && exit 0' \
        '[ "$1" = qnt-spec-lint ] && exit 0' '[ "$1" = typed-actor-context-tests ] && exit 0' 'exec "$XTASK" "$@"' > .git/bin/cargo
      printf '%s\n' '#!/bin/sh' 'exit 0' > .git/bin/uv
      chmod +x .git/bin/{cargo,uv}
      # Only a real validation of the malformed fixture can produce this diagnostic.
      must_validate() {
        if bash scripts/check_fast_gates.sh --skip-aislop "$@" >.git/log 2>&1; then exit 1; fi
        grep -q 'invalid worker set' .git/log || { cat .git/log; exit 1; }
      }
      touch unrelated.rs
      bash scripts/check_fast_gates.sh --skip-aislop
      rm unrelated.rs
      echo changed >> "${files[0]}"
      must_validate
      git restore "${files[0]}"
      for gates in "$(GITHUB_ACTIONS=true python3 scripts/select_fast_gates.py --skip-aislop)" "$(python3 scripts/select_fast_gates.py --all)"; do
        if "$XTASK" check-workflows --if-needed --gates "$gates" >.git/log 2>&1; then exit 1; fi
        grep -q "invalid worker set" .git/log
      done
      for file in "${files[@]}" Makefile.toml; do
        echo '# changed' >> "$file"
        must_validate
        git restore "$file"
      done
      file="${files[0]}"
      echo '# changed' >> "$file"
      bash scripts/check_fast_gates.sh --docs-only
      git add "$file"
      : > "$file"
      must_validate
      git restore --staged "$file"
      touch tools/xtask/new.rs
      must_validate
      git add tools/xtask/new.rs
      git -c user.name=Test -c user.email=test@example.invalid commit -qm changed
      must_validate
      git update-ref refs/remotes/origin/main HEAD
      bash scripts/check_fast_gates.sh --skip-aislop
      if GIT_DIR=missing "$XTASK" check-workflows --if-needed --gates '' >.git/log 2>&1; then exit 1; fi
      grep -q 'invalid worker set' .git/log
    "#])
    .output()
    .unwrap();
  assert!(
    output.status.success(),
    "{}{}",
    String::from_utf8_lossy(&output.stdout),
    String::from_utf8_lossy(&output.stderr)
  );
}

#[test]
fn check_workflows_reports_workflow_python_debt_warnings_and_gha_annotation() {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let local = Command::new(env!("CARGO_BIN_EXE_xtask"))
    .current_dir(&repo)
    .arg("check-workflows")
    .env_remove("GITHUB_ACTIONS")
    .output()
    .unwrap();
  let local_stdout = String::from_utf8_lossy(&local.stdout);
  let local_stderr = String::from_utf8_lossy(&local.stderr);
  assert!(local.status.success(), "local check-workflows failed:\n{local_stderr}");
  assert!(local_stdout.is_empty(), "non-GHA stdout must remain empty:\n{local_stdout}");
  assert!(
    local_stderr.contains("warning[workflow-python-debt]: .github/workflows/ci.yml:"),
    "expected ci.yml python debt warnings on stderr:\n{local_stderr}"
  );
  assert!(
    local_stderr.contains("warnings by rule: workflow-python-debt="),
    "expected warnings by rule summary on stderr:\n{local_stderr}"
  );
  assert!(
    !local_stderr.contains("warning[workflow-python-debt]: .github/workflows/codeql.yml:"),
    "codeql.yml globs must not trigger false positives:\n{local_stderr}"
  );

  let gha = Command::new(env!("CARGO_BIN_EXE_xtask"))
    .current_dir(&repo)
    .arg("check-workflows")
    .env("GITHUB_ACTIONS", "true")
    .output()
    .unwrap();
  let gha_stdout = String::from_utf8_lossy(&gha.stdout);
  let gha_stderr = String::from_utf8_lossy(&gha.stderr);
  assert!(gha.status.success(), "GHA check-workflows failed:\n{gha_stderr}");
  assert!(
    gha_stdout.lines().filter(|line| line.starts_with("::warning title=Workflow Python debt (#2164)::")).count() == 1,
    "expected exactly one GitHub Actions ::warning summary annotation on stdout:\n{gha_stdout}"
  );
}
