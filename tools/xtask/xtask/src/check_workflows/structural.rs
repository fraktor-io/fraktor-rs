// SPDX-License-Identifier: Apache-2.0
//! Structural workflow contract validators for `ci.yml` and `main-pr-ci.yml` (#1983, #2070).
use std::collections::BTreeSet;

use serde_json::{json, Map, Value};
use workflows_domain::{
  contract::{FIRST_SHARD_IF, LIGHT_RUNNER},
  job_with_continue_on_error, Job, LINTS, SELECT,
};
use xtask_domain::audit::{CONDITION_ONE_STEP, EMBEDDED_LINK_STEP, EXECUTION_HOST_LINUX_STEP, KERNEL_NO_STD_STEP};

use super::{
  cargo_jobs::{has_inline_cargo_jobs_override, job_uses_cargo_build_jobs, CARGO_BUILD_JOBS_ACTION},
  check_tests_setup, matrix_plan, Check,
};

pub(super) fn check_ci_job_continue_on_error(jobs: &Map<String, Value>) -> Check {
  let job_keys: Vec<_> = jobs.iter().map(|(name, job)| (name, job.get("continue-on-error").is_some())).collect();
  if let Some(name) = job_with_continue_on_error(&job_keys) {
    return Err(format!("ci.yml: job {name} must not set continue-on-error").into());
  }
  Ok(())
}

fn has_step_run(job: &Value, needle: &str) -> bool {
  job["steps"]
    .as_array()
    .is_some_and(|steps| steps.iter().any(|step| step["run"].as_str().is_some_and(|run| run.contains(needle))))
}

/// `check` joins the inventories of all shards before it reads their reports.
const MERGE_INVENTORIES: &str =
  "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- check-inventory --merge-shards \
   \"$RUNNER_TEMP/cargo-inventory.json\" \"$RUNNER_TEMP/check-tests-shards\" \
   \"${{ needs.matrix-plan.outputs.check-tests-workspace-shard-count }}\"";
const MERGE_REPORTS: &str = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- check-run \
                             --merge-shards --inventory \"$RUNNER_TEMP/cargo-inventory.json\" \
                             \"$RUNNER_TEMP/mbt-test-lists/workspace.json\" \
                             \"$RUNNER_TEMP/check-tests-shards\" \
                             \"${{ needs.matrix-plan.outputs.check-tests-workspace-shard-count }}\"";

fn joins_shard_evidence(steps: &[Value]) -> bool {
  let download_idx = steps.iter().position(|step| {
    step.get("if").is_none()
      && step["uses"].as_str().is_some_and(|u| u.starts_with("actions/download-artifact@"))
      && step["with"] == json!({"pattern": "check-tests-shard-*", "path": "${{ runner.temp }}/check-tests-shards"})
  });
  let inventory_idx = steps
    .iter()
    .position(|step| step["id"] == "Inventory" && step.get("if").is_none() && step["run"] == MERGE_INVENTORIES);
  let nextest_idx =
    steps.iter().position(|step| step["id"] == "Nextest" && step.get("if").is_none() && step["run"] == MERGE_REPORTS);
  let lists_idx = steps.iter().position(|step| {
    step.get("if").is_none()
      && step["uses"].as_str().is_some_and(|u| u.starts_with("actions/download-artifact@"))
      && step["with"] == json!({"name": FEATURE_LISTS, "path": FEATURE_LISTS_PATH})
  });
  matches!((download_idx, inventory_idx, nextest_idx), (Some(d), Some(i), Some(n)) if d < i && i < n)
    && matches!((lists_idx, position_of(steps, "Replays")), (Some(l), Some(r)) if l < r)
}

fn position_of(steps: &[Value], id: &str) -> Option<usize> {
  steps.iter().position(|step| step["id"] == id)
}

/// The artifact with the MBT selection lists of the feature tests, and the directory that both
/// `mbt_test_selection.py run` on shard 1 and `mbt_test_selection.py check` in `check` use.
const FEATURE_LISTS: &str = "check-tests-feature-lists";
const FEATURE_LISTS_PATH: &str = "${{ runner.temp }}/mbt-test-lists";

/// The feature test steps of shard 1 of `check-tests-workspace`, as id, name and command.
const FEATURE_TESTS: [(&str, &str, &str); 3] = [
  (
    "Port",
    "cargo test (port contracts with tokio)",
    "python3 scripts/mbt_test_selection.py --job check run --step \"cargo test (port contracts with tokio)\" -- cargo test \
     --locked -p fraktor-actor --features tokio --test port_contract",
  ),
  (
    "Tracing",
    "cargo test (tracing logger)",
    "python3 scripts/mbt_test_selection.py --job check run --step \"cargo test (tracing logger)\" -- cargo test --locked \
     -p fraktor-actor -p fraktor-actor-adaptor-std --features tracing --lib --test slf4j_logger_spec --test \
     tracing_logger_callsite_limit_test --test tracing_logger_marker_replay_test --test tracing_logger_message_mbt_test \
     --test tracing_logger_test",
  ),
  (
    "Edge",
    "cargo test (edge client and gateway)",
    "cargo test --locked -p fraktor-edge --features client,gateway",
  ),
];

/// Shard 1 runs every feature test after its part of the workspace tests and then uploads the
/// selection lists. Each step equals the reviewed mapping, so no extra key can hide a failure.
fn feature_tests_on_shard_1(steps: &[Value], shard_idx: Option<usize>) -> bool {
  let shard_1 = FIRST_SHARD_IF;
  let mut previous = shard_idx;
  for (id, name, run) in FEATURE_TESTS {
    let at = steps.iter().position(|step| *step == json!({"id": id, "name": name, "if": shard_1, "run": run}));
    if at.is_none() || at <= previous {
      eprintln!("expected reviewed step: {name}");
      return false;
    }
    previous = at;
  }
  let upload = steps.iter().position(|step| {
    step["if"] == shard_1
      && step["uses"].as_str().is_some_and(|u| u.starts_with("actions/upload-artifact@"))
      && step["with"]
        == json!({
          "name": FEATURE_LISTS, "path": FEATURE_LISTS_PATH, "if-no-files-found": "error", "retention-days": 1
        })
  });
  previous.is_some() && upload > previous
}

/// `check-loom` runs beside `check-tests-workspace`; `check` requires its success.
pub(super) fn check_loom_structural(job: &Value) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  let reviewed = json!({
    "name": "kernel loom tests (#1915)",
    "run": "RUSTFLAGS=\"--cfg loom\" cargo test --locked --release --manifest-path tools/kernel-loom-tests/Cargo.toml -- --test-threads=1",
  });
  if steps.last() != Some(&reviewed) {
    eprintln!("expected reviewed step: kernel loom tests (#1915)");
    return false;
  }
  let keys: BTreeSet<_> = job.as_object().into_iter().flatten().map(|(key, _)| key.as_str()).collect();
  keys == BTreeSet::from(["needs", "if", "runs-on", "timeout-minutes", "permissions", "steps"])
    && job["needs"] == json!(["pr-ci-jobs", "schedule-gate"])
    && job["if"] == SELECT
    && job["permissions"] == json!({"contents":"read"})
    && steps.iter().all(|step| step.get("continue-on-error").is_none())
    && job_uses_cargo_build_jobs("check-loom", job, None, None)
}

/// One check of a pull request that needs no test shard.
struct PullRequestCheck {
  name:      &'static str,
  condition: Option<&'static str>,
  /// What the script reads from the event.
  env:       &'static [(&'static str, &'static str)],
  /// The lines that decide, in their order.
  lines:     &'static [&'static str],
}

const PULL_REQUEST_CHECKS: [PullRequestCheck; 3] = [
  PullRequestCheck {
    name:      "Verify PR test merge parents",
    condition: Some("${{ github.event_name == 'pull_request' && github.base_ref == 'main' }}"),
    env:       &[
      ("BASE_SHA", "${{ github.event.pull_request.base.sha }}"),
      ("HEAD_SHA", "${{ github.event.pull_request.head.sha }}"),
    ],
    lines:     &[
      "bash scripts/verify_pr_test_merge.sh \"$GITHUB_SHA\" \"$GITHUB_BASE_REF\" \"$BASE_SHA\" \"$HEAD_SHA\"",
      "bash scripts/verify_pr_test_merge_test.sh",
    ],
  },
  PullRequestCheck {
    name:      "Ignored tests name no issue this PR closes (#1557)",
    condition: Some("${{ github.event_name == 'pull_request' || github.event_name == 'merge_group' }}"),
    env:       &[
      ("GH_TOKEN", "${{ github.token }}"),
      ("EVENT", "${{ github.event_name }}"),
      ("PR_NUMBER", "${{ github.event.pull_request.number }}"),
      ("GROUP_BASE", "${{ github.event.merge_group.base_sha }}"),
      ("GROUP_HEAD", "${{ github.event.merge_group.head_sha }}"),
      ("GROUP_REF", "${{ github.event.merge_group.head_ref }}"),
    ],
    lines:     &[
      "  args=(pr --repo \"$GITHUB_REPOSITORY\" --number \"$PR_NUMBER\")",
      "python3 scripts/check_ignored_tests.py --annotate \"${args[@]}\"",
    ],
  },
  PullRequestCheck {
    name:      "Report Quint and MBT gaps",
    condition: None,
    env:       &[],
    lines:     &[
      "python3 scripts/report_qnt_gaps.py --base \"$MBT_BASE_SHA\" --fetch-base \"${merge_parent[@]}\" | tee -a \
       \"$GITHUB_STEP_SUMMARY\"",
      "python3 scripts/report_qnt_gaps_test.py",
    ],
  },
];

impl PullRequestCheck {
  fn is(&self, step: &Value) -> bool {
    let env: Map<String, Value> = self.env.iter().map(|(key, value)| ((*key).to_owned(), json!(value))).collect();
    let mut lines = step["run"].as_str().unwrap_or_default().lines();
    step["name"] == self.name
      && step["if"].as_str() == self.condition
      && step["shell"] == "bash"
      && step["env"].as_object().cloned().unwrap_or_default() == env
      && step.get("continue-on-error").is_none()
      && self.lines.iter().all(|line| lines.any(|found| found == *line))
  }
}

/// `check-tests` holds the checks of a pull request that read no result of a test. It compiles
/// nothing and runs beside the shards, under the condition of `check-loom`.
pub(super) fn check_tests_structural(job: &Value) -> bool {
  let Some([checkout, checks @ ..]) = job["steps"].as_array().map(Vec::as_slice) else { return false };
  for check in &PULL_REQUEST_CHECKS {
    if !checks.iter().any(|step| check.is(step)) {
      eprintln!("expected reviewed step: {}", check.name);
      return false;
    }
  }
  let keys: BTreeSet<_> = job.as_object().into_iter().flatten().map(|(key, _)| key.as_str()).collect();
  keys == BTreeSet::from(["needs", "if", "runs-on", "timeout-minutes", "permissions", "steps"])
    && job["needs"] == json!(["pr-ci-jobs", "schedule-gate"])
    && job["if"] == SELECT
    && job["permissions"] == json!({"contents":"read","issues":"read","pull-requests":"read"})
    && checkout["uses"].as_str().is_some_and(|uses| uses.starts_with("actions/checkout@"))
    && checks.len() == PULL_REQUEST_CHECKS.len()
}

/// The steps with which `check` joins what the shards of `check-tests-workspace` uploaded. They
/// stand together, behind the step that refuses a job without success and before the one that
/// verifies the evidence. Only the report of candidates may fail without failing the job.
const JOIN_STEPS: [&str; 8] = [
  "Require every check-tests-workspace shard",
  "Download feature test selection lists",
  "Download workspace nextest shard reports",
  "check-inventory",
  "check-run",
  "MBT replays are selected",
  CANDIDATES,
  "Record tests evidence",
];
const CANDIDATES: &str = "Report candidate MBT replay selection";
const VALIDATE_NEEDS: &str = "Validate workflow and dependencies";

/// The jobs in front of `check`. It asks for the success of the first four by name
/// (`workflows_domain::check_needs`).
const CHECK_NEEDS: [&str; 9] = [
  "check-tests-workspace",
  "check-loom",
  "check-tests",
  "check-lints",
  "matrix-plan",
  "check-tools",
  "check-tools-gate",
  "pr-ci-jobs",
  "schedule-gate",
];

/// `check` with the steps that `steps_match` compares with `CHECK`, or nothing when the steps
/// that join the shards are not as reviewed. `check_tests_setup` checks the two steps that set up
/// Cargo, and `matrix_plan` the first of `JOIN_STEPS`.
pub(super) fn check_without_join(job: &Value) -> Option<Value> {
  let steps = job["steps"].as_array()?;
  let start = steps.iter().position(|step| step["name"] == VALIDATE_NEEDS)? + 1;
  let join = steps.get(start..start + JOIN_STEPS.len())?;
  if let Some((_, name)) = join.iter().zip(JOIN_STEPS).find(|(step, name)| step["name"] != *name) {
    eprintln!("expected reviewed step: {name}");
    return None;
  }
  let replays = json!({
    "id": "Replays",
    "name": "MBT replays are selected",
    "run": "python3 scripts/mbt_test_selection.py --job check check --scope product"
  });
  if join[5] != replays {
    eprintln!("expected reviewed step: MBT replays are selected (--scope product)");
    return None;
  }
  let record = json!({
    "env": {"CHECK_STEPS": "${{ toJSON(steps) }}"},
    "id": "receipt",
    "name": "Record tests evidence",
    "run": "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- check-workflows --receipt tests"
  });
  let fails = |step: &Value| step["name"] == CANDIDATES || step.get("continue-on-error").is_none();
  let accepted = join[7] == record
    && join.iter().all(fails)
    && joins_shard_evidence(join)
    && job["needs"] == json!(CHECK_NEEDS)
    && job["if"] == SELECT
    && job["permissions"] == json!({"contents":"read"})
    && job["strategy"].is_null()
    && job["defaults"].is_null()
    && job_uses_cargo_build_jobs("check", job, None, None)
    && check_tests_setup::only_used_setup(steps);
  let cargo_setup = |step: &Value| {
    step["uses"] == CARGO_BUILD_JOBS_ACTION
      || step["uses"].as_str().is_some_and(|uses| uses.starts_with("Swatinem/rust-cache@"))
  };
  let rest = steps[..start].iter().filter(|step| !cargo_setup(step)).chain(&steps[start + JOIN_STEPS.len()..]);
  accepted.then(|| json!({ "steps": rest.cloned().collect::<Vec<_>>() }))
}

fn cargo_lines_inherit_build_jobs(run: &str) -> bool {
  let mut saw_cargo = false;
  for line in run.lines().map(str::trim) {
    if line.starts_with("cargo test ") || line.starts_with("cargo check ") {
      saw_cargo = true;
    }
  }
  saw_cargo && !has_inline_cargo_jobs_override(run)
}

fn check_lints_parallelism(steps: &[Value]) -> bool {
  for (id, label) in [("Lock", "lock discipline trial (#1286,"), ("Support", "no-test-support verify (#440)")] {
    let ok = steps.iter().any(|s| s["id"] == id && s["run"].as_str().is_some_and(cargo_lines_inherit_build_jobs));
    if !ok {
      eprintln!("expected reviewed step: {label}");
      return false;
    }
  }
  true
}

fn check_lints_unique_and_unskipped(steps: &[Value]) -> bool {
  let mut ids = BTreeSet::new();
  let mut names = BTreeSet::new();
  for step in steps {
    if let Some(id) = step["id"].as_str() {
      if !ids.insert(id) {
        return false;
      }
      if LINTS.contains(&id) && id != "Syn" && step.get("if").is_some() {
        return false;
      }
    }
    if let Some(name) = step["name"].as_str() {
      if !names.insert(name) {
        return false;
      }
    }
    if step.get("continue-on-error").is_some() && step["name"].as_str() != Some("PR public API additions") {
      return false;
    }
  }
  LINTS.iter().all(|id| ids.contains(*id)) && ids.contains("receipt")
}

struct LintStepContract {
  id: &'static str,
  shell: Option<&'static str>,
  env: &'static [(&'static str, Option<&'static str>)],
  commands: &'static [&'static str],
}

const LINT_STEP_CONTRACTS: &[LintStepContract] = &[
  LintStepContract {
    id:       "Dependencies",
    shell:    None,
    env:      &[],
    commands: &[
      "python3 scripts/check_crate_dependencies_test.py",
      "python3 scripts/check_crate_dependencies.py",
      "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- crate-boundary",
    ],
  },
  LintStepContract {
    id:       "Architecture",
    shell:    None,
    env:      &[],
    commands: &["cargo test --locked --manifest-path tools/actor-architecture/Cargo.toml"],
  },
  LintStepContract {
    id:       "Hosts",
    shell:    None,
    env:      &[],
    commands: &[
      "python3 scripts/check_execution_host_definers_test.py",
      "python3 scripts/check_execution_host_definers.py",
    ],
  },
  LintStepContract {
    id:       "Manifest",
    shell:    None,
    env:      &[],
    commands: &[
      "python3 scripts/check_kernel_source_tests_manifest_test.py",
      "python3 scripts/check_kernel_source_tests_manifest.py",
    ],
  },
  LintStepContract {
    id:       "Clippy",
    shell:    None,
    env:      &[],
    commands: &[
      "cargo run --quiet --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin clippy-public-docs -- clippy --workspace --all-targets -- -D warnings",
      "cargo run --quiet --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin clippy-public-docs -- clippy --locked -p fraktor-actor --features tokio --test port_contract -- -D warnings",
      "cargo run --quiet --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin clippy-public-docs -- clippy --locked -p fraktor-actor -p fraktor-actor-adaptor-std --features tracing --lib --test slf4j_logger_spec --test tracing_logger_callsite_limit_test --test tracing_logger_marker_replay_test --test tracing_logger_message_mbt_test --test tracing_logger_test -- -D warnings",
    ],
  },
  LintStepContract {
    id:       "KernelClippy",
    shell:    None,
    env:      &[],
    commands: &[
      "cargo run --quiet --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin clippy-public-docs -- clippy -p fraktor-actor-kernel --all-targets -- -D warnings",
      "cargo run --quiet --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin clippy-public-docs -- clippy -p fraktor-actor-kernel --all-targets --features test-support -- -D warnings",
      "cargo run --quiet --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin clippy-public-docs -- clippy -p fraktor-actor-kernel --all-targets --features test-support,blocking-api -- -D warnings",
    ],
  },
  LintStepContract {
    id:       "Thumb",
    shell:    None,
    env:      &[("RUSTFLAGS", Some("-D warnings"))],
    commands: &[
      "cargo check -p fraktor-actor-port --target thumbv7em-none-eabihf",
      "cargo check -p 'fraktor-actor-*domain' --target thumbv7em-none-eabihf",
      "cargo check -p fraktor-actor-kernel --target thumbv7em-none-eabihf",
      "cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf",
      "cargo check -p 'fraktor-actor-typed*' --no-default-features --target thumbv7em-none-eabihf",
      "cargo check -p fraktor-examples --no-default-features --target thumbv7em-none-eabihf",
    ],
  },
  LintStepContract {
    id:       "Blocking",
    shell:    None,
    env:      &[],
    commands: &["cargo check -p fraktor-actor-kernel --features blocking-api --target thumbv7em-none-eabihf"],
  },
  LintStepContract {
    id:       "Suppression",
    shell:    Some("bash"),
    env:      &[],
    commands: &[
      "if git grep -n -I -i -E '(//[/!]?|/\\*[*!]?)[[:space:]]*syn-check:|^[[:space:]]*(\\*[[:space:]]*)?syn-check:' -- 'crates/*.rs' 'crates/**/*.rs'; then",
      "exit 1",
    ],
  },
  LintStepContract {
    id:       "BaseSyn",
    shell:    Some("bash"),
    env:      &[("BASE_SHA", None)],
    commands: &[
      "base=\"$BASE_SHA\"",
      "driver=\"$RUNNER_TEMP/syn_check_at_base.sh\"",
      "git show \"${base}:scripts/syn_check_at_base.sh\" > \"$driver\"",
      "bash \"$driver\" \"$base\"",
    ],
  },
];

fn normalized_command_lines(run: &str) -> Vec<String> {
  run
    .replace("\\\r\n", " ")
    .replace("\\\n", " ")
    .lines()
    .map(str::trim)
    .filter(|line| !line.is_empty() && !line.starts_with('#'))
    .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
    .collect()
}

fn disables_errexit(line: &str) -> bool {
  let tokens: Vec<&str> = line.split_whitespace().collect();
  tokens == ["exit", "0"]
    || (tokens.first() == Some(&"set") && (tokens.contains(&"+e") || tokens.windows(2).any(|w| w == ["+o", "errexit"])))
}

fn matches_lint_contract(step: &Value, contract: &LintStepContract) -> bool {
  if step.get("working-directory").is_some() {
    return false;
  }
  if let Some(shell) = contract.shell {
    if step["shell"] != shell {
      return false;
    }
  }
  let env_ok = contract.env.iter().all(|(key, expected)| match expected {
    | Some(value) => step["env"][*key] == *value,
    | None => step["env"][*key].as_str().is_some_and(|v| !v.trim().is_empty()),
  });
  let Some(run) = step["run"].as_str() else { return false };
  let lines = normalized_command_lines(run);
  env_ok
    && !lines.iter().any(|line| disables_errexit(line))
    && contract.commands.iter().all(|cmd| lines.iter().any(|line| line == cmd))
}

fn check_lints_contracts(steps: &[Value], rust_idx: Option<usize>) -> bool {
  let Some(rust_idx) = rust_idx else { return false };
  for contract in LINT_STEP_CONTRACTS {
    let idx = steps.iter().position(|s| s["id"] == contract.id);
    let ok = idx.is_some_and(|i| i > rust_idx && i + 1 < steps.len() && matches_lint_contract(&steps[i], contract));
    if !ok {
      eprintln!("expected reviewed step: {}", contract.id);
      return false;
    }
  }
  true
}

fn check_lints_steps(steps: &[Value]) -> bool {
  let checkout_idx = steps.iter().position(|s| s["uses"].as_str().is_some_and(|u| u.starts_with("actions/checkout@")));
  let rust_idx = steps.iter().position(|s| {
    s["uses"] == "./.github/actions/workspace-rust"
      && s["with"]["targets"].as_str().is_some_and(|t| {
        const REQUIRED: &[&str] = &[
          "thumbv6m-none-eabi",
          "thumbv7em-none-eabihf",
          "thumbv8m.main-none-eabihf",
          "wasm32-unknown-unknown",
        ];
        REQUIRED.iter().all(|req| t.split_whitespace().any(|triple| triple == *req))
      })
  });
  let wasm32_cmd = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- wasm32-check";
  let wasm32_idx = steps
    .iter()
    .position(|s| s["name"] == "wasm32 compile gate (#1711)" && s["run"] == wasm32_cmd && s.get("if").is_none());
  if wasm32_idx.is_none() {
    eprintln!("expected reviewed step: wasm32 compile gate (#1711)");
    return false;
  }
  let uses_remote_rust_cache = steps
    .iter()
    .any(|s| s["uses"].as_str().is_some_and(|u| u.to_ascii_lowercase().starts_with("swatinem/rust-cache@")));
  if uses_remote_rust_cache {
    eprintln!("expected check-lints to omit Swatinem/rust-cache (#2175)");
    return false;
  }
  if !check_lints_contracts(steps, rust_idx) || !check_lints_parallelism(steps) {
    return false;
  }
  let syn_ok = steps.iter().any(|s| {
    s["id"] == "Syn"
      && s["name"] == "syn checker"
      && s["if"] == "${{ !cancelled() }}"
      && s["run"].as_str().is_some_and(|run| run.contains("bash scripts/syn_check.sh") && run.contains("lock-issues ."))
  });
  if !syn_ok {
    eprintln!("expected reviewed step: syn checker");
    return false;
  }
  let fmt_ok = steps.iter().any(|s| s["id"] == "Fmt" && s["run"] == "cargo fmt --check");
  let tree_ok = steps.iter().any(|s| {
    s["name"] == "no-test-support dependency tree (#440)"
      && s["run"].as_str().is_some_and(|run| run.contains("cargo tree --locked -e features -i fraktor-actor"))
  });
  let docs_ok = steps.iter().any(|s| {
    s["id"] == "Docs"
      && s["run"] == "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- check-workflows --doctests"
  });
  let receipt_ok = steps.last().is_some_and(|s| {
    s["id"] == "receipt"
      && s["env"]["CHECK_STEPS"] == "${{ toJSON(steps) }}"
      && s["run"]
        == "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- check-workflows --receipt lints"
  });
  let ordered = match (checkout_idx, rust_idx, wasm32_idx) {
    | (Some(c), Some(r), Some(w)) => c < r && r < w && w + 1 < steps.len(),
    | _ => false,
  };
  check_lints_unique_and_unskipped(steps) && ordered && fmt_ok && tree_ok && docs_ok && receipt_ok
}

pub(super) fn check_lints_structural(job: &Value) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  job["needs"] == json!(["pr-ci-jobs", "schedule-gate"])
    && job["if"] == SELECT
    && job["permissions"] == json!({"contents":"read","issues":"read","pull-requests":"read"})
    && job["timeout-minutes"] == 54
    && job["env"]["CHECK_TIMEOUT_MINUTES"] == 54
    && job["env"]["CARGO_PROFILE_TEST_DEBUG"] == "line-tables-only"
    && job["strategy"].is_null()
    && job["outputs"]["receipt"] == "${{ steps.receipt.outputs.receipt }}"
    && check_lints_steps(steps)
    && job_uses_cargo_build_jobs("check-lints", job, None, None)
    && has_step_run(job, "elapsed * 2 > limit")
    && has_step_run(job, "git rev-list --first-parent")
}

/// Each shard builds and runs its own part of the split, never a part of a build of everything.
const RUN_WORKSPACE_SHARD: &str =
  "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- check-run --workspace-shard \
   \"${{ matrix.shard }}/${{ needs.matrix-plan.outputs.check-tests-workspace-shard-count }}\" --shard-report \
   \"$RUNNER_TEMP/shard-${{ matrix.shard }}.json\" --shard-inventory \"$RUNNER_TEMP/cargo-inventory-${{ matrix.shard }}.json\"";

/// `matrix_plan` checks the matrix itself.
pub(super) fn check_tests_workspace_structural(job: &Value) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  let shard_idx = steps.iter().position(|step| step.get("if").is_none() && step["run"] == RUN_WORKSPACE_SHARD);
  let upload_idx = steps.iter().position(|step| {
    step.get("if").is_none()
      && step["uses"].as_str().is_some_and(|u| u.starts_with("actions/upload-artifact@"))
      && step["with"]
        == json!({
          "name": "check-tests-shard-${{ matrix.shard }}",
          "path": "${{ runner.temp }}/shard-${{ matrix.shard }}.json\n\
                   ${{ runner.temp }}/cargo-inventory-${{ matrix.shard }}.json\n",
          "if-no-files-found": "error",
          "retention-days": 1
        })
  });
  job["needs"] == json!(["pr-ci-jobs", "schedule-gate", "matrix-plan"])
    && matrix_plan::needs_plan(job, SELECT)
    && job["permissions"] == json!({"contents":"read"})
    && no_step_continues_on_error(job)
    && matches!((shard_idx, upload_idx), (Some(shard), Some(upload)) if shard < upload)
    && feature_tests_on_shard_1(steps, shard_idx)
    && job_uses_cargo_build_jobs("check-tests-workspace", job, None, None)
}

/// The result of all shards comes from the one job that reads all of them.
pub(super) const MERGE_GROUP_TESTS_RESULT: &str = "${{ jobs.merge-group-tests-gate.outputs.result }}";
const MERGE_GROUP_TESTS_GATE_IF: &str = "${{ !cancelled() && github.event_name == 'merge_group' && needs.pr-ci-jobs.outputs.docs-only != 'true' && needs.merge-group-tests.result == 'success' }}";
const SHARD_COUNT: &str = "${{ needs.pr-ci-jobs.outputs.merge-group-shard-count }}";
const SHARDS_JSON: &str = "${{ needs.pr-ci-jobs.outputs.merge-group-shards-json }}";

/// The matrix and the arguments of each shard come from one step of `pr-ci-jobs`, which fails its
/// job on a number of shards that is not allowed. `merge_group_shards_mbt` runs both scripts.
fn merge_group_shards_structural(jobs: &Value) -> bool {
  let (plan, tests, gate) = (&jobs["pr-ci-jobs"], &jobs["merge-group-tests"], &jobs["merge-group-tests-gate"]);
  let plan_step = plan["steps"].as_array().is_some_and(|steps| {
    let steps: Vec<_> = steps.iter().filter(|step| step["id"] == "shards").collect();
    matches!(steps.as_slice(), [step] if step["if"] == "github.event_name == 'merge_group'"
      && step.get("continue-on-error").is_none()
      && step["env"] == json!({"MERGE_GROUP_TEST_SHARDS": "${{ vars.MERGE_GROUP_TEST_SHARDS }}"}))
  });
  let gate_step = gate["steps"].as_array().is_some_and(|steps| {
    matches!(steps.as_slice(), [step] if step["id"] == "verdict"
      && step.get("if").is_none()
      && step["env"]
        == json!({
          "TESTS_RESULT": "${{ needs.merge-group-tests.result }}",
          "SHARD_COUNT": SHARD_COUNT,
          "SHARDS_JSON": SHARDS_JSON
        }))
  });
  let outputs = &plan["outputs"];
  plan_step
    && plan.get("continue-on-error").is_none()
    && outputs["merge-group-shard-count"] == "${{ steps.shards.outputs.merge-group-shard-count }}"
    && outputs["merge-group-shards-json"] == "${{ steps.shards.outputs.merge-group-shards-json }}"
    && tests["strategy"]
      == json!({
        "fail-fast": true,
        "matrix": {"shard": "${{ fromJSON(needs.pr-ci-jobs.outputs.merge-group-shards-json) }}"}
      })
    && has_step_run(tests, &format!("check-run --merge-group-shard \"${{{{ matrix.shard }}}}/{SHARD_COUNT}\" "))
    && gate_step
    && gate["needs"] == json!(["pr-ci-jobs", "merge-group-tests"])
    && gate["if"] == MERGE_GROUP_TESTS_GATE_IF
    && gate["permissions"] == json!({})
    && gate["outputs"] == json!({"result": "${{ steps.verdict.outputs.result }}"})
    && no_step_continues_on_error(gate)
}

/// Each shard computes its own test scope: the parents step fetches the group's base first, because
/// in a shallow checkout `merge-group-scope` cannot read the diff and always answers `full`, and
/// the shard then reads the scope of the step before it.
fn merge_group_tests_scope_themselves(tests: &Value) -> bool {
  let Some(steps) = tests["steps"].as_array() else { return false };
  let only = |found: &dyn Fn(&Value) -> bool| {
    let mut hits = steps.iter().enumerate().filter(|(_, step)| found(step)).map(|(at, _)| at);
    hits.next().filter(|_| hits.next().is_none())
  };
  let parents = only(&|step| {
    step["name"] == "Verify merge group parents"
      && step["run"].as_str().is_some_and(|run| run.contains("git fetch --no-tags --depth=100 origin"))
  });
  let scope = only(&|step| {
    step["id"] == "scope"
      && step.get("if").is_none()
      && step["env"]
        == json!({
          "BASE_SHA": "${{ github.event.merge_group.base_sha }}",
          "HEAD_SHA": "${{ github.event.merge_group.head_sha }}"
        })
      && step["run"].as_str()
        == Some(
          "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- merge-group-scope --base \"$BASE_SHA\" \
           --head \"$HEAD_SHA\" --github-output \"$GITHUB_OUTPUT\"",
        )
  });
  let shard = only(&|step| {
    step["id"] == "run"
      && step.get("if").is_none()
      && step["env"]
        == json!({
          "SCOPE_MODE": "${{ steps.scope.outputs.scope-mode }}",
          "SCOPE_PACKAGES": "${{ steps.scope.outputs.scope-packages }}"
        })
      && step["run"].as_str().is_some_and(|run| run.contains("check-run --merge-group-shard"))
  });
  matches!((parents, scope, shard), (Some(parents), Some(scope), Some(shard)) if parents < scope && scope < shard)
    && no_step_continues_on_error(tests)
}

/// No step hides its failure from the result of its job.
pub(super) fn no_step_continues_on_error(job: &Value) -> bool {
  job["steps"].as_array().is_some_and(|steps| steps.iter().all(|step| step.get("continue-on-error").is_none()))
}

pub(super) fn merge_group_pipeline_structural(jobs: &Value) -> bool {
  let pre = &jobs["merge-group-preflight"];
  let tests = &jobs["merge-group-tests"];
  let pre_ok = pre["needs"] == "pr-ci-jobs"
    && pre["if"].as_str().is_some_and(|cond| {
      cond.contains("!cancelled()")
        && cond.contains("github.event_name == 'merge_group'")
        && cond.contains("needs.pr-ci-jobs.outputs.docs-only != 'true'")
    })
    && pre["permissions"] == json!({"contents":"read","issues":"read","pull-requests":"read"})
    && pre["outputs"]["last-step-result"] == "${{ steps.workflow_replays.outcome }}"
    && has_step_run(pre, "scripts/check_ignored_tests.py")
    && !has_step_run(pre, "cargo test --locked --workspace --no-run")
    && has_step_run(pre, "scripts/syn_check.sh")
    && has_step_run(pre, "check-workflows")
    && has_step_run(pre, "xtask-tests")
    && no_step_continues_on_error(pre)
    && job_uses_cargo_build_jobs("merge-group-preflight", pre, Some("3"), None);
  let tests_ok = tests["needs"] == "pr-ci-jobs"
    && tests["if"].as_str().is_some_and(|cond| {
      cond.contains("!cancelled()")
        && cond.contains("github.event_name == 'merge_group'")
        && cond.contains("needs.pr-ci-jobs.outputs.docs-only != 'true'")
        && cond.contains("needs.pr-ci-jobs.result == 'success'")
        && !cond.contains("needs.fast-gates")
        && !cond.contains("needs.merge-group-preflight")
    })
    && tests["permissions"] == json!({"contents":"read"})
    && merge_group_shards_structural(jobs)
    && merge_group_tests_scope_themselves(tests)
    && job_uses_cargo_build_jobs("merge-group-tests", tests, Some("3"), None);
  pre_ok && tests_ok
}

/// `DRAFT_IDLE` compares the `if` of the gate.
pub(super) fn gate_structural(caller: &Value) -> bool {
  let gate = &caller["jobs"]["gate"];
  let Some(steps) = gate["steps"].as_array() else { return false };
  let [step] = steps.as_slice() else { return false };
  let env = &step["env"];
  let Some(run) = step["run"].as_str() else { return false };
  caller["jobs"]["ci"]["uses"] == "./.github/workflows/ci.yml"
    && gate["name"] == "Fraktor CI Gate"
    && gate["needs"] == "ci"
    && gate["runs-on"] == crate::workflow_route::render(Job::Light)
    && gate["permissions"] == json!({"pull-requests":"read"})
    && gate["continue-on-error"].is_null()
    && env["CI_RESULT"] == "${{ needs.ci.result }}"
    && env["CHECK_RESULT"] == "${{ needs.ci.outputs.check-result }}"
    && env["FAST_GATES_RESULT"] == "${{ needs.ci.outputs.fast-gates-result }}"
    && env["MERGE_GROUP_PREFLIGHT_RESULT"] == "${{ needs.ci.outputs.merge-group-preflight-result }}"
    && env["MERGE_GROUP_TESTS_RESULT"] == "${{ needs.ci.outputs.merge-group-tests-result }}"
    && env["DOCS_ONLY"] == "${{ needs.ci.outputs.docs-only }}"
    && env["DOCS_CHECK_RESULT"] == "${{ needs.ci.outputs.docs-check-result }}"
    && env["FULL_CHECK"] == "${{ needs.ci.outputs.full-check }}"
    && env["ITF_MBT_RAN"] == "${{ needs.ci.outputs.itf-mbt-ran }}"
    && env["QUINT_PR_CHECKS_NEEDED"] == "${{ needs.ci.outputs.quint-pr-checks-needed }}"
    && env["QUINT_PR_CHECKS_RAN"] == "${{ needs.ci.outputs.quint-pr-checks-ran }}"
    && env.get("PR_CI_QUINT_MBT_MODE").is_none()
    && env["PR_CI_HOSTED_PLATFORM_CHECKS_MODE"] == "${{ vars.PR_CI_HOSTED_PLATFORM_CHECKS_MODE }}"
    && run.contains("MERGE_GROUP_PREFLIGHT_RESULT")
    && run.contains("MERGE_GROUP_TESTS_RESULT")
    && run.contains("FAST_GATES_RESULT")
    && run.contains("DOCS_CHECK_RESULT")
    && !run.contains("PR_CI_QUINT_MBT_MODE")
    && run.contains("if [[ \"$EVENT\" == pull_request && \"$PR_CI_HOSTED_PLATFORM_CHECKS_MODE\" == off ]]; then")
    && run.contains("PR_CI_HOSTED_PLATFORM_CHECKS_MODE=off:")
    && run.matches("printf '::warning::%s\\n' \"$hosted_reason\"").count() == 2
    && run.contains("if [[ \"$ITF_MBT_RAN\" != true ]]; then")
    && run.contains("if [[ \"$QUINT_PR_CHECKS_NEEDED\" != false && \"$QUINT_PR_CHECKS_RAN\" != true ]]; then")
}

const KERNEL_NO_STD_IF: &str = "${{ !cancelled() && github.event_name != 'merge_group' && (github.event_name != 'workflow_dispatch' || inputs.jobs == 'all' || inputs.jobs == 'kernel-no-std') && (needs.pr-ci-jobs.outputs.kernel-no-std != 'false' || needs.pr-ci-jobs.outputs.execution-host-link-check != 'false' || needs.pr-ci-jobs.outputs.embedded-link-check != 'false' || needs.pr-ci-jobs.outputs.condition-one-coverage != 'false') && (github.event_name != 'schedule' || (needs.schedule-gate.result == 'success' && needs.schedule-gate.outputs.defer != 'true')) && !(github.event_name == 'pull_request' && github.event.pull_request.draft) }}";

fn non_empty_lines(run: &str) -> Vec<&str> {
  run.lines().map(str::trim).filter(|line| !line.is_empty() && !line.starts_with('#')).collect()
}

pub(super) fn kernel_no_std_structural(job: &Value) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  if job.get("env").is_some() {
    return false;
  }
  if job["if"].as_str() != Some(KERNEL_NO_STD_IF) {
    return false;
  }
  let checkout_idx = steps.iter().position(|s| {
    s["uses"].as_str().is_some_and(|u| u.starts_with("actions/checkout@"))
      && s["with"]["persist-credentials"] == false
  });
  let rust_idx = steps.iter().position(|s| {
    s["uses"] == "./.github/actions/workspace-rust"
      && s["with"]["targets"].as_str().is_some_and(|t| t.contains("thumbv7em-none-eabihf"))
      && s["with"]["components"].as_str().is_some_and(|c| c.contains("llvm-tools"))
  });
  let first_run_idx = steps.iter().position(|s| s.get("run").is_some());
  if !checkout_idx.zip(rust_idx).is_some_and(|(co, r)| co < r && first_run_idx.is_none_or(|c| r < c)) {
    return false;
  }
  // RUSTFLAGS and CARGO_TARGET_DIR may appear only on the coverage build step.
  let env_isolated = steps.iter().all(|s| {
    let id = s["id"].as_str().unwrap_or("");
    let env_obj = s["env"].as_object();
    let sets_cov_env = env_obj.is_some_and(|m| m.contains_key("RUSTFLAGS") || m.contains_key("CARGO_TARGET_DIR"));
    if id == "coverage_build" {
      s["env"]["RUSTFLAGS"] == "-C instrument-coverage" && s["env"]["CARGO_TARGET_DIR"] == "target/kernel-coverage"
    } else {
      !sets_cov_env
    }
  });
  if !env_isolated {
    return false;
  }
  let step_ok = |id: &str, name: Option<&str>, cond: &str, check_run: &dyn Fn(&Value, &str) -> bool| {
    steps.iter().any(|s| {
      s["id"] == id
        && name.is_none_or(|expected| s["name"] == expected)
        && s["if"] == cond
        && s.get("continue-on-error").is_none()
        && s["timeout-minutes"].as_u64().is_some_and(|t| t > 0)
        && s["run"].as_str().is_some_and(|run| check_run(s, run))
    })
  };
  let k_if = "${{ !cancelled() && needs.pr-ci-jobs.outputs.kernel-no-std != 'false' }}";
  let h_if = "${{ !cancelled() && needs.pr-ci-jobs.outputs.execution-host-link-check != 'false' }}";
  let e_if = "${{ !cancelled() && needs.pr-ci-jobs.outputs.embedded-link-check != 'false' }}";
  let cb_if = "${{ !cancelled() && needs.pr-ci-jobs.outputs.condition-one-coverage != 'false' }}";
  let c_if = "${{ !cancelled() && needs.pr-ci-jobs.outputs.condition-one-coverage != 'false' && steps.coverage_build.outcome == 'success' }}";
  let exact_cmd = |expected: &'static str| move |_: &Value, run: &str| run.trim() == expected;
  let exact_lines = |expected: &'static [&'static str]| move |_: &Value, run: &str| non_empty_lines(run) == expected;
  let coverage_cmd = |expected: &'static str| {
    move |step: &Value, run: &str| {
      step["env"]["COVERAGE_BINARY"] == "${{ steps.coverage_build.outputs.binary }}" && run.trim() == expected
    }
  };
  let coverage_build_ok = |_: &Value, run: &str| {
    run.contains(
      "cargo test --locked --manifest-path tools/kernel-source-tests/Cargo.toml --lib --no-default-features \
       --features test-support,blocking-api --no-run --message-format=json",
    ) && run.contains("test -x \"$binary\"")
      && run.contains("echo \"binary=$binary\" >> \"$GITHUB_OUTPUT\"")
  };
  let steps_ok = step_ok(
    "kernel_no_std_tests",
    None,
    k_if,
    &exact_cmd(
      "cargo test --locked --manifest-path tools/kernel-source-tests/Cargo.toml --lib --no-default-features \
       --features test-support",
    ),
  ) && step_ok(
    "kernel_test_host",
    None,
    k_if,
    &exact_cmd("cargo test --locked --manifest-path tools/kernel-source-tests/Cargo.toml -p kernel-test-host"),
  ) && step_ok(
    "kernel_blocking_tests",
    Some(KERNEL_NO_STD_STEP),
    k_if,
    &exact_cmd(
      "python3 scripts/mbt_test_selection.py --job kernel-no-std run --step \"kernel unit tests with the blocking \
       waits (#950)\" -- cargo test --locked --manifest-path tools/kernel-source-tests/Cargo.toml --lib \
       --no-default-features --features test-support,blocking-api",
    ),
  ) && step_ok(
    "kernel_mbt_replays",
    None,
    k_if,
    &exact_cmd("python3 scripts/mbt_test_selection.py --job kernel-no-std check"),
  ) && step_ok(
    "execution_host_link",
    Some(EXECUTION_HOST_LINUX_STEP),
    h_if,
    &exact_lines(&[
      "python3 tools/execution-host-link-check/check_test.py",
      "python3 tools/execution-host-link-check/check.py",
    ]),
  ) && step_ok(
    "embedded_link",
    Some(EMBEDDED_LINK_STEP),
    e_if,
    &exact_lines(&[
      "python3 tools/embedded-link-check/check_test.py",
      "python3 tools/embedded-link-check/check.py",
    ]),
  ) && step_ok("coverage_build", None, cb_if, &coverage_build_ok)
    && step_ok(
      "condition_one",
      Some(CONDITION_ONE_STEP),
      c_if,
      &coverage_cmd(
        "python3 scripts/condition_one_coverage.py --binary \"$COVERAGE_BINARY\" --out \
         \"$RUNNER_TEMP/kernel-coverage-profiles/condition-one\"",
      ),
    );
  let last_ok = steps.last().is_some_and(|s| {
    s["id"] == "verify_short_checks"
      && s["if"] == "${{ !cancelled() }}"
      && s.get("continue-on-error").is_none()
      && s["timeout-minutes"].as_u64().is_some_and(|t| t > 0)
      && s["env"]["CHECK_STEPS"] == "${{ toJSON(steps) }}"
      && s["env"]["SEL_KERNEL_NO_STD"] == "${{ needs.pr-ci-jobs.outputs.kernel-no-std }}"
      && s["env"]["SEL_EXECUTION_HOST_LINK"] == "${{ needs.pr-ci-jobs.outputs.execution-host-link-check }}"
      && s["env"]["SEL_EMBEDDED_LINK"] == "${{ needs.pr-ci-jobs.outputs.embedded-link-check }}"
      && s["env"]["SEL_CONDITION_ONE"] == "${{ needs.pr-ci-jobs.outputs.condition-one-coverage }}"
      && s["run"]
        == "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- check-workflows --verify-short-checks"
  });
  steps_ok && last_ok
}

pub(super) fn ci_events_structural(jobs: &serde_json::Map<String, Value>) -> bool {
  let skipped_on_merge_group = [
    "no-std-reentry",
    "wasm-browser-runtime",
    "kernel-no-std",
    "id-allocator",
    "execution-host-link-check",
    "windows",
    "quint-parts",
    "quint",
  ];
  let daily_guard = "(github.event_name != 'schedule' && !inputs.hourly || github.event.schedule == '17 3 * * *')";
  let hosted_guard = "!(github.event_name == 'pull_request' && vars.PR_CI_HOSTED_PLATFORM_CHECKS_MODE == 'off')";
  let hosted_platform_jobs = ["execution-host-link-check", "windows", "wasm-browser-runtime", "id-allocator"];
  let mg_ok = skipped_on_merge_group.iter().all(|id| {
    jobs.get(*id).and_then(|j| j["if"].as_str()).is_some_and(|cond| cond.contains("github.event_name != 'merge_group'"))
  });
  let daily_ok = ["windows", "id-allocator", "execution-host-link-check"]
    .iter()
    .all(|id| jobs.get(*id).and_then(|j| j["if"].as_str()).is_some_and(|cond| cond.contains(daily_guard)));
  let hosted_ok = hosted_platform_jobs
    .iter()
    .all(|id| jobs.get(*id).and_then(|j| j["if"].as_str()).is_some_and(|cond| cond.contains(hosted_guard)));
  let hosted_scoped_only_to_four = jobs.iter().all(|(id, j)| {
    hosted_platform_jobs.contains(&id.as_str())
      || !j["if"].as_str().is_some_and(|cond| cond.contains("PR_CI_HOSTED_PLATFORM_CHECKS_MODE"))
  });
  let macos_ok = jobs
    .get("execution-host-link-check")
    .is_some_and(|j| j["runs-on"] == "macos-15-intel" && j.get("strategy").is_none());
  mg_ok && daily_ok && hosted_ok && hosted_scoped_only_to_four && macos_ok
}

/// Structural contract for `lean-verify.yml`'s `veil-verify` job (#1353, #1983).
/// Pins routing (`ubuntu-24.04`, never self-hosted), condition (hourly `schedule` or
/// `workflow_dispatch`, gated by `xtask veil hourly`), isolation from `Lean Verify Gate`, and
/// thin-wrapper steps (`xtask veil run` without `--trust-smt`).
pub(super) fn veil_verify_structural(doc: &Value) -> Result<(), String> {
  let jobs = &doc["jobs"];
  let gate_needs = &jobs["gate"]["needs"];
  if gate_needs.as_array().is_some_and(|needs| needs.iter().any(|n| n == "veil-verify"))
    || gate_needs.as_str() == Some("veil-verify")
  {
    return Err("veil-verify must not be part of Lean Verify Gate (#1353)".into());
  }
  let job = &jobs["veil-verify"];
  let reviewed = ["name", "if", "runs-on", "timeout-minutes", "steps"];
  if job["name"] != "Veil spec checks"
    || !job.as_object().is_some_and(|keys| keys.keys().all(|k| reviewed.contains(&k.as_str())))
  {
    return Err("veil-verify job keys changed (#1353)".into());
  }
  if job["if"] != "github.event_name == 'schedule' || github.event_name == 'workflow_dispatch'" {
    return Err("veil-verify condition must run only on schedule and workflow_dispatch (#1353)".into());
  }
  if job["runs-on"] != "ubuntu-24.04" {
    return Err("veil-verify runs-on must be ubuntu-24.04 (never a heavy-queue host) (#1353)".into());
  }
  if job["timeout-minutes"] != 45 {
    return Err("veil-verify timeout-minutes must be 45 (#1353)".into());
  }
  veil_verify_steps(job)
}

fn veil_verify_steps(job: &Value) -> Result<(), String> {
  let steps = job["steps"].as_array().ok_or("veil-verify missing steps (#1353)")?;
  if steps.iter().any(|s| s.get("continue-on-error").is_some()) {
    return Err("veil-verify steps must not continue-on-error (#1353)".into());
  }
  if steps.iter().any(|s| s["run"].as_str().is_some_and(|r| r.contains("--trust-smt"))) {
    return Err("veil-verify must never pass --trust-smt (#1353)".into());
  }
  let hourly_cmd = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- veil hourly";
  let run_cmd = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- veil run";
  let hourly_idx = steps
    .iter()
    .position(|s| s["id"] == "hourly" && s["run"] == hourly_cmd && s.get("if").is_none())
    .ok_or("veil-verify must decide hourly eligibility with `xtask veil hourly` (#1353)")?;
  let before = &steps[..hourly_idx];
  let after = &steps[hourly_idx + 1..];
  let has_checkout = before.iter().any(|s| s["uses"].as_str().is_some_and(|u| u.starts_with("actions/checkout@")));
  let has_rust = before.iter().any(|s| s["uses"] == "./.github/actions/workspace-rust");
  if !has_checkout || !has_rust {
    return Err("veil-verify must check out and configure Rust before `xtask veil hourly` (#1353)".into());
  }
  if after.is_empty() || !after.iter().all(|s| s["if"] == "steps.hourly.outputs.veil == 'true'") {
    return Err("veil-verify steps after hourly must guard on `steps.hourly.outputs.veil == 'true'` (#1353)".into());
  }
  let has_node = after.iter().any(|s| s["uses"].as_str().is_some_and(|u| u.starts_with("actions/setup-node@")));
  let has_npm = after.iter().any(|s| s["run"] == "npm ci");
  let has_cache = after.iter().any(|s| {
    s["uses"].as_str().is_some_and(|u| u.starts_with("actions/cache@"))
      && s["with"]["path"].as_str().is_some_and(|p| p.contains("~/.elan") && p.contains("~/.quint/veil"))
  });
  let has_elan =
    after.iter().any(|s| s["run"].as_str().is_some_and(|r| r.contains("elan-init") && r.contains("sha256sum --check")));
  let ends_with_run = after.last().is_some_and(|s| s["run"] == run_cmd);
  if !has_node || !has_npm || !has_cache || !has_elan || !ends_with_run {
    return Err("veil-verify steps changed (#1353)".into());
  }
  Ok(())
}

/// Structural contract for `mq-concurrency.yml` (#2104, #2118, #1983).
/// Enforces default-branch-only `workflow_run` + `schedule` + `workflow_dispatch` triggers (never
/// `merge_group` or `pull_request_target`), coalescing concurrency group, pinned `refs/heads/main`
/// checkout, same-repo `workflow_run` guard, and least-privilege per-mode App token scopes.
pub(super) fn mq_concurrency_structural(
  doc: &Value,
  merge_line_name: &str,
  main_smoke_name: &str,
) -> Result<(), String> {
  let on = &doc["on"];
  if on.get("merge_group").is_some() || on.get("pull_request_target").is_some() {
    return Err("mq-concurrency.yml must never trigger on merge_group or pull_request_target (#2118)".into());
  }
  let expected_on = json!({
    "workflow_run": {
      "workflows": [merge_line_name, main_smoke_name],
      "types": ["completed"],
      "branches": ["main"]
    },
    "schedule": [{"cron": "*/5 * * * *"}],
    "workflow_dispatch": null
  });
  if on != &expected_on {
    return Err(
      "mq-concurrency.yml triggers must stay default-branch workflow_run + schedule + workflow_dispatch (#2118)".into(),
    );
  }
  if doc["permissions"] != json!({}) || doc.get("concurrency").is_some() {
    return Err(
      "mq-concurrency.yml top-level permissions changed or top-level concurrency re-added (use job-level concurrency so skipped/cancelled runs never displace a pending tuner, #2118, #2176)"
        .into(),
    );
  }
  mq_concurrency_tune_job(&doc["jobs"]["tune"])
}

fn mq_concurrency_tune_job(job: &Value) -> Result<(), String> {
  let cond = job["if"].as_str().unwrap_or("");
  if job["runs-on"] != json!(LIGHT_RUNNER)
    || job["permissions"] != json!({"contents": "read"})
    || job["concurrency"] != json!({"group": "mq-concurrency", "cancel-in-progress": false})
    || !cond.contains("github.ref == 'refs/heads/main'")
    || !cond.contains("github.repository == 'fraktor-io/fraktor-rs'")
    || !cond.contains("github.event.workflow_run.head_repository.full_name == github.repository")
    || !cond.contains("github.event.workflow_run.conclusion != 'cancelled'")
  {
    return Err(
      "mq-concurrency.yml tune job runner, permissions, concurrency, or main/same-repo/cancelled guard changed (#2118, #2176)"
        .into(),
    );
  }
  let steps = job["steps"].as_array().ok_or("mq-concurrency.yml tune job missing steps (#2118)")?;
  let checkout = steps
    .iter()
    .find(|s| s["uses"].as_str().is_some_and(|u| u.starts_with("actions/checkout@")))
    .ok_or("mq-concurrency.yml missing actions/checkout step (#2118)")?;
  if checkout["with"]["ref"] != "refs/heads/main" || checkout["with"]["persist-credentials"] != false {
    return Err(
      "mq-concurrency.yml checkout must pin ref: refs/heads/main with persist-credentials: false (#2118)".into(),
    );
  }
  let shadow =
    steps.iter().find(|s| s["id"] == "app_shadow").ok_or("mq-concurrency.yml missing app_shadow token step (#2118)")?;
  let act =
    steps.iter().find(|s| s["id"] == "app_act").ok_or("mq-concurrency.yml missing app_act token step (#2118)")?;
  if shadow["with"]["permission-administration"] != "read"
    || shadow["with"]["permission-actions"] != "read"
    || shadow["env"].as_object().is_some_and(|m| m.keys().any(|k| k.starts_with("INPUT_PERMISSION-")))
  {
    return Err("mq-concurrency.yml app_shadow token scopes drifted from read-only least privilege (#2118)".into());
  }
  if act["with"]["permission-administration"] != "write"
    || act["with"]["permission-actions"] != "read"
    || act["env"]["INPUT_PERMISSION-ACTIONS-VARIABLES"] != "write"
  {
    return Err("mq-concurrency.yml app_act token scopes drifted from least privilege (#2118)".into());
  }
  Ok(())
}

/// Structural contract for `main-smoke.yml`'s `build` job (#1217, #1344, #1983).
/// Enforces `line-tables-only` debuginfo, `Swatinem/rust-cache` before `./.github/actions/cargo-build-jobs`
/// so `CARGO_BUILD_JOBS` does not fragment cache keys across runner core counts, and exact
/// `cargo test --locked --workspace --no-run`.
pub(super) fn smoke_build_structural(job: &Value) -> bool {
  if job["env"] != json!({ "CARGO_PROFILE_TEST_DEBUG": "line-tables-only" }) {
    return false;
  }
  if !job_uses_cargo_build_jobs("build", job, None, None) {
    return false;
  }
  let Some(steps) = job["steps"].as_array() else { return false };
  if steps.len() != 5 {
    return false;
  }
  let exact_keys = |step: &Value, expected: &[&str]| {
    step
      .as_object()
      .is_some_and(|map| map.len() == expected.len() && expected.iter().all(|key| map.contains_key(*key)))
  };
  let checkout_ok = exact_keys(&steps[0], &["uses", "with"])
    && steps[0]["uses"].as_str().is_some_and(|u| u.starts_with("actions/checkout@"))
    && steps[0]["with"] == json!({ "persist-credentials": false });
  let rust_ok =
    exact_keys(&steps[1], &["uses"]) && steps[1]["uses"] == "./.github/actions/workspace-rust";
  let cache_ok = exact_keys(&steps[2], &["uses", "with"])
    && steps[2]["uses"].as_str().is_some_and(|u| u.starts_with("Swatinem/rust-cache@"))
    && steps[2]["with"]
      == json!({ "save-if": "${{ github.event_name == 'push' && github.ref == 'refs/heads/main' }}" });
  let jobs_ok =
    exact_keys(&steps[3], &["uses"]) && steps[3]["uses"] == "./.github/actions/cargo-build-jobs";
  let build_ok = exact_keys(&steps[4], &["name", "run"])
    && steps[4]["name"] == "cargo test --no-run"
    && steps[4]["run"] == "cargo test --locked --workspace --no-run";
  checkout_ok && rust_ok && cache_ok && jobs_ok && build_ok
}
