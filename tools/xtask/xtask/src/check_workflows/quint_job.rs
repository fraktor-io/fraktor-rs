// SPDX-License-Identifier: Apache-2.0
//! Structural contract for `ci.yml`'s `quint` job (#1982, #1983).
use serde_json::Value;

const EVIDENCE_PATH: &str = "${{ runner.temp }}/mbt-trace-evidence.jsonl";
const REPO_ROOT_EXPR: &str = "${{ github.workspace }}";
const SPECS_CMD: &str = "bash scripts/quint-check-specs.sh";
const MUTANTS_CLONES_CMD: &str = "python3 scripts/quint_condition_one_mutants.py";
const MUTANTS_TERM_CMD: &str = "python3 scripts/quint_actor_termination_mutants.py";
const PR_SPECS_CMD: &str =
  "cargo run --locked --manifest-path tools/xtask/Cargo.toml --bin quint-pr-specs -- --base HEAD^1";
const TOOL_RUNS_CMD: &str =
  "cargo run --locked --manifest-path tools/xtask/Cargo.toml --bin quint-tool-runs -- --event \"$GITHUB_EVENT_NAME\"";
const RUN_FIXTURES_CMD: &str = "python3 scripts/quint_fixture_checks.py";
const DECLARED_FIXTURES_CMD: &str = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- quint-fixtures --check \"--shard=$QUINT_SHARD/$QUINT_SHARDS\"";
const INSTALL_SHIM_CMD: &str =
  "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin quint-shim -- --install node_modules/.bin";
const TYPED_DELIVERY_CMD: &str = "PATH=\"$PWD/node_modules/.bin:$PATH\" python3 scripts/mbt_test_selection.py --job quint run --step \"Typed delivery MBT\" -- cargo test --locked -p fraktor-testkit-typed --test reliable_delivery_spec -- --ignored";
const QUINT_MBT_CMD: &str = "PATH=\"$PWD/node_modules/.bin:$PATH\" python3 scripts/quint_mbt_checks.py";
const SELECTION_CHECK_CMD: &str = "python3 scripts/quint_mbt_checks.py --check-selection";
const VERIFY_EVIDENCE_CMD: &str = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- mbt-trace-evidence --evidence \"$RUNNER_TEMP/mbt-trace-evidence.jsonl\" --root . --job quint --shard \"$QUINT_SHARD/$QUINT_SHARDS\" --lists \"$RUNNER_TEMP/mbt-test-lists\"";
const RAN_OUTPUT_CMD: &str = "echo \"ran=true\" | tee -a \"$GITHUB_OUTPUT\"";

/// Enforces the `quint` job's reviewed steps, ordering, env bindings, and fail-closed
/// invariants without whole-step YAML SHA-256 digests (#1983).
pub(super) fn quint_job_structural(job: &Value) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  if !super::cargo_jobs::job_uses_cargo_build_jobs(
    "quint",
    job,
    None,
    Some("matrix.part == 'mbt' || matrix.part == 'fixtures'"),
  ) {
    return false;
  }
  let no_hidden_continue = steps.iter().all(|step| {
    step.get("continue-on-error").is_none() || step["name"].as_str() == Some("Report candidate MBT replay selection")
  });
  let checkout_idx = steps
    .iter()
    .position(|s| s["uses"].as_str().is_some_and(|u| u.starts_with("actions/checkout@")) && s["with"]["fetch-depth"] == 2);
  let rust_idx = steps.iter().position(|s| {
    s["uses"] == "./.github/actions/workspace-rust"
      && s["if"] == "matrix.part == 'mbt' || matrix.part == 'fixtures' || matrix.part == 'specs'"
  });
  let node_idx = steps.iter().position(|s| s["uses"].as_str().is_some_and(|u| u.starts_with("actions/setup-node@")));
  let npm_idx = steps.iter().position(|s| s["name"] == "npm ci" && s["run"] == "npm ci");
  let evaluator_idx = steps.iter().position(|s| s["uses"] == "./.github/actions/quint-evaluator");
  let setup_ok =
    matches!((checkout_idx, rust_idx, node_idx, npm_idx, evaluator_idx), (Some(c), Some(r), Some(n), Some(i), Some(e)) if c < r && n < i && i < e);
  let specs_ok = steps.iter().any(|s| {
    s["name"] == "quint typecheck, test, and a short run"
      && s["if"] == "${{ matrix.part == 'specs' }}"
      && exact_single_command(s, SPECS_CMD)
  });
  let mutants_ok = steps.iter().any(|s| {
    s["name"] == "quint mutants of condition_one_clones.qnt"
      && s["if"] == "${{ matrix.part == 'mutants' }}"
      && exact_single_command(s, MUTANTS_CLONES_CMD)
  }) && steps.iter().any(|s| {
    s["name"] == "quint mutants of actor_termination.qnt"
      && s["if"] == "${{ matrix.part == 'mutants' }}"
      && exact_single_command(s, MUTANTS_TERM_CMD)
  });
  let pr_specs_ok = steps.iter().any(|s| {
    s["name"] == "quint typecheck, test, and a short run of the changed specs"
      && s["if"] == "${{ github.event_name == 'pull_request' && matrix.part == 'mbt' && matrix.shard == 2 }}"
      && exact_single_command(s, PR_SPECS_CMD)
  });
  let tool_runs_ok = steps.iter().any(|s| {
    s["name"] == "quint runs of the tools specs"
      && s["if"] == "${{ matrix.part == 'mbt' && matrix.shard == 2 }}"
      && s.get("env").is_none()
      && exact_single_command(s, TOOL_RUNS_CMD)
  });
  let fixtures_ok = steps.iter().any(|s| {
    s["name"] == "quint run fixtures match the specs"
      && s["if"] == "${{ matrix.part == 'fixtures' }}"
      && exact_single_command(s, RUN_FIXTURES_CMD)
  }) && steps.iter().any(|s| {
    s["name"] == "quint declared fixtures match the specs"
      && s["if"] == "${{ matrix.part == 'fixtures' || (github.event_name == 'pull_request' && matrix.part == 'mbt') }}"
      && s["env"]["QUINT_SHARD"] == "${{ matrix.shard }}"
      && s["env"]["QUINT_SHARDS"] == "${{ matrix.shards }}"
      && exact_single_command(s, DECLARED_FIXTURES_CMD)
  });
  let ran_last = steps.last().is_some_and(|s| {
    s["name"] == "Report that the part ran"
      && s["id"] == "ran"
      && s.get("if").is_none()
      && exact_single_command(s, RAN_OUTPUT_CMD)
  });
  no_hidden_continue
    && setup_ok
    && specs_ok
    && mutants_ok
    && mbt_steps_ok(steps)
    && pr_specs_ok
    && tool_runs_ok
    && fixtures_ok
    && ran_last
}

/// Requires an exact single-command invocation of a fixed entry point with GitHub Actions'
/// default fail-fast shell and repository root working directory, rejecting shell-level failure
/// suppression such as `|| true`, `|| :`, `; true`, `&& true`, pipes, or extra lines (#1983).
fn exact_single_command(step: &Value, expected: &str) -> bool {
  if step.get("working-directory").is_some() || step.get("shell").is_some() {
    return false;
  }
  let Some(run) = step["run"].as_str() else { return false };
  let normalized = run.replace("\\\r\n", " ").replace("\\\n", " ");
  let lines: Vec<String> = normalized
    .lines()
    .map(str::trim)
    .filter(|line| !line.is_empty())
    .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
    .collect();
  lines.len() == 1 && lines[0] == expected
}

fn has_trace_evidence_env(step: &Value) -> bool {
  step["env"]["FRAKTOR_MBT_TRACE_EVIDENCE"] == EVIDENCE_PATH && step["env"]["FRAKTOR_REPO_ROOT"] == REPO_ROOT_EXPR
}

fn mbt_steps_ok(steps: &[Value]) -> bool {
  let shim_idx = steps.iter().position(|s| {
    s["name"] == "Install the quint shim for the MBT part"
      && s["if"] == "${{ matrix.part == 'mbt' }}"
      && exact_single_command(s, INSTALL_SHIM_CMD)
  });
  let delivery_idx = steps.iter().position(|s| {
    s["name"] == "Typed delivery MBT"
      && s["if"] == "${{ matrix.part == 'mbt' && matrix.shard == 1 }}"
      && has_trace_evidence_env(s)
      && exact_single_command(s, TYPED_DELIVERY_CMD)
  });
  let mbt_idx = steps.iter().position(|s| {
    s["name"] == "quint-connect MBT"
      && s["if"] == "${{ matrix.part == 'mbt' }}"
      && s["env"]["QUINT_SHARD"] == "${{ matrix.shard }}"
      && s["env"]["QUINT_SHARDS"] == "${{ matrix.shards }}"
      && has_trace_evidence_env(s)
      && exact_single_command(s, QUINT_MBT_CMD)
  });
  let selection_idx = steps.iter().position(|s| {
    s["name"] == "MBT replays are selected"
      && s["if"] == "${{ !cancelled() && matrix.part == 'mbt' }}"
      && exact_single_command(s, SELECTION_CHECK_CMD)
  });
  let evidence_idx = steps.iter().position(|s| {
    s["name"] == "Verify MBT trace evidence (#1982)"
      && s["if"] == "${{ matrix.part == 'mbt' }}"
      && s["env"]["QUINT_SHARD"] == "${{ matrix.shard }}"
      && s["env"]["QUINT_SHARDS"] == "${{ matrix.shards }}"
      && exact_single_command(s, VERIFY_EVIDENCE_CMD)
  });
  matches!(
    (shim_idx, delivery_idx, mbt_idx, selection_idx, evidence_idx),
    (Some(s), Some(d), Some(m), Some(sel), Some(ev)) if s < d && d < m && m < sel && m < ev && ev + 1 < steps.len()
  )
}

#[cfg(test)]
mod tests {
  use serde_json::json;

  use super::*;

  #[test]
  fn exact_single_command_rejects_shell_failure_suppression_and_overrides() {
    let expected = "cargo run --locked -j2 --manifest-path tools/xtask/Cargo.toml -p xtask -- mbt-trace-evidence";
    assert!(exact_single_command(&json!({ "run": expected }), expected));
    assert!(exact_single_command(
      &json!({ "run": "cargo run --locked -j2 \\\n  --manifest-path tools/xtask/Cargo.toml -p xtask -- mbt-trace-evidence\n" }),
      expected
    ));

    for suppressed in [
      format!("{expected} || true"),
      format!("{expected} || :"),
      format!("{expected}; true"),
      format!("{expected} && true"),
      format!("{expected} | cat"),
      format!("set +e\n{expected}"),
      format!("{expected}\ntrue"),
    ] {
      assert!(!exact_single_command(&json!({ "run": suppressed }), expected), "must reject {suppressed}");
    }
    assert!(!exact_single_command(&json!({ "run": expected, "shell": "sh" }), expected));
    assert!(!exact_single_command(&json!({ "run": expected, "working-directory": "tmp" }), expected));
  }
}
