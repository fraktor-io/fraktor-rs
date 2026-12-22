// SPDX-License-Identifier: Apache-2.0
//! Structural contract for `ci.yml`'s `quint` job (#1982, #1983).
use serde_json::Value;

const EVIDENCE_PATH: &str = "${{ runner.temp }}/mbt-trace-evidence.jsonl";
const REPO_ROOT_EXPR: &str = "${{ github.workspace }}";

/// Enforces the `quint` job's reviewed steps, ordering, env bindings, and fail-closed
/// invariants without whole-step YAML SHA-256 digests (#1983).
pub(super) fn quint_job_structural(job: &Value) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  let no_hidden_continue = steps.iter().all(|step| {
    step.get("continue-on-error").is_none() || step["name"].as_str() == Some("Report candidate MBT replay selection")
  });
  let checkout_ok = steps
    .iter()
    .any(|s| s["uses"].as_str().is_some_and(|u| u.starts_with("actions/checkout@")) && s["with"]["fetch-depth"] == 2);
  let specs_ok = steps.iter().any(|s| {
    s["name"] == "quint typecheck, test, and a short run"
      && s["if"] == "${{ matrix.part == 'specs' }}"
      && s["run"] == "bash scripts/quint-check-specs.sh"
  });
  let mutants_ok = steps.iter().any(|s| {
    s["name"] == "quint mutants of condition_one_clones.qnt"
      && s["if"] == "${{ matrix.part == 'mutants' }}"
      && s["run"] == "python3 scripts/quint_condition_one_mutants.py"
  }) && steps.iter().any(|s| {
    s["name"] == "quint mutants of actor_termination.qnt"
      && s["if"] == "${{ matrix.part == 'mutants' }}"
      && s["run"] == "python3 scripts/quint_actor_termination_mutants.py"
  });
  let pr_specs_ok = steps.iter().any(|s| {
    s["name"] == "quint typecheck, test, and a short run of the changed specs"
      && s["if"] == "${{ github.event_name == 'pull_request' && matrix.part == 'mbt' && matrix.shard == 2 }}"
      && s["run"] == "cargo run --locked --manifest-path tools/xtask/Cargo.toml --bin quint-pr-specs -- --base HEAD^1"
  });
  let fixtures_ok = steps.iter().any(|s| {
    s["name"] == "quint run fixtures match the specs"
      && s["if"] == "${{ matrix.part == 'fixtures' }}"
      && s["run"] == "python3 scripts/quint_fixture_checks.py"
  }) && steps.iter().any(|s| {
    s["name"] == "quint declared fixtures match the specs"
      && s["if"] == "${{ matrix.part == 'fixtures' || (github.event_name == 'pull_request' && matrix.part == 'mbt') }}"
      && s["run"]
        .as_str()
        .is_some_and(|r| r.contains("quint-fixtures --check") && r.contains("--shard=$QUINT_SHARD/$QUINT_SHARDS"))
  });
  let ran_last = steps.last().is_some_and(|s| {
    s["name"] == "Report that the part ran"
      && s["id"] == "ran"
      && s.get("if").is_none()
      && s["run"] == "echo \"ran=true\" | tee -a \"$GITHUB_OUTPUT\""
  });
  no_hidden_continue
    && checkout_ok
    && specs_ok
    && mutants_ok
    && mbt_steps_ok(steps)
    && pr_specs_ok
    && fixtures_ok
    && ran_last
}

fn has_trace_evidence_env(step: &Value) -> bool {
  step["env"]["FRAKTOR_MBT_TRACE_EVIDENCE"] == EVIDENCE_PATH && step["env"]["FRAKTOR_REPO_ROOT"] == REPO_ROOT_EXPR
}

fn mbt_steps_ok(steps: &[Value]) -> bool {
  let shim_idx = steps.iter().position(|s| {
    s["name"] == "Install the quint shim for the MBT part"
      && s["if"] == "${{ matrix.part == 'mbt' }}"
      && s["run"].as_str().is_some_and(|r| r.contains("--bin quint-shim -- --install node_modules/.bin"))
  });
  let delivery_idx = steps.iter().position(|s| {
    s["name"] == "Typed delivery MBT"
      && s["if"] == "${{ matrix.part == 'mbt' && matrix.shard == 1 }}"
      && has_trace_evidence_env(s)
      && s["run"].as_str().is_some_and(|r| r.contains("reliable_delivery_spec"))
  });
  let mbt_idx = steps.iter().position(|s| {
    s["name"] == "quint-connect MBT"
      && s["if"] == "${{ matrix.part == 'mbt' }}"
      && s["env"]["QUINT_SHARD"] == "${{ matrix.shard }}"
      && s["env"]["QUINT_SHARDS"] == "${{ matrix.shards }}"
      && has_trace_evidence_env(s)
      && s["run"] == "PATH=\"$PWD/node_modules/.bin:$PATH\" python3 scripts/quint_mbt_checks.py"
  });
  let selection_idx = steps.iter().position(|s| {
    s["name"] == "MBT replays are selected"
      && s["if"] == "${{ !cancelled() && matrix.part == 'mbt' }}"
      && s["run"] == "python3 scripts/quint_mbt_checks.py --check-selection"
  });
  let evidence_idx = steps.iter().position(|s| {
    s["name"] == "Verify MBT trace evidence (#1982)"
      && s["if"] == "${{ matrix.part == 'mbt' }}"
      && s["env"]["QUINT_SHARD"] == "${{ matrix.shard }}"
      && s["env"]["QUINT_SHARDS"] == "${{ matrix.shards }}"
      && s["run"].as_str().is_some_and(|r| {
        r.contains("mbt-trace-evidence")
          && r.contains("--evidence \"$RUNNER_TEMP/mbt-trace-evidence.jsonl\"")
          && r.contains("--root .")
          && r.contains("--job quint")
          && r.contains("--shard \"$QUINT_SHARD/$QUINT_SHARDS\"")
          && r.contains("--lists \"$RUNNER_TEMP/mbt-test-lists\"")
      })
  });
  matches!(
    (shim_idx, delivery_idx, mbt_idx, selection_idx, evidence_idx),
    (Some(s), Some(d), Some(m), Some(sel), Some(ev)) if s < d && d < m && m < sel && m < ev && ev + 1 < steps.len()
  )
}
