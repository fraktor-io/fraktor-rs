// SPDX-License-Identifier: Apache-2.0
//! Structural contract for `ci.yml`'s `quint` job (#1982, #1983).
use serde_json::{json, Value};

const EVIDENCE_PATH: &str = "${{ runner.temp }}/mbt-trace-evidence.jsonl";
const REPO_ROOT_EXPR: &str = "${{ github.workspace }}";
const SPECS_CMD: &str = "bash scripts/quint-check-specs.sh";
const MUTANTS_CLONES_CMD: &str = "python3 scripts/quint_condition_one_mutants.py";
const MUTANTS_TERM_CMD: &str = "python3 scripts/quint_actor_termination_mutants.py";
const RUN_FIXTURES_CMD: &str = "python3 scripts/quint_fixture_checks.py";
const PR_SPECS_CMD: &str =
  "cargo run --locked --manifest-path tools/xtask/Cargo.toml --bin quint-pr-specs -- --base HEAD^1";
const PR_DECLARED_FIXTURES_CMD: &str =
  "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- quint-fixtures --check";
const DECLARED_FIXTURES_CMD: &str = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- quint-fixtures --check \"--shard=$QUINT_SHARD/$QUINT_SHARDS\"";
const INSTALL_SHIM_CMD: &str =
  "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin quint-shim -- --install node_modules/.bin";
const QUINT_MBT_CMD: &str = "PATH=\"$PWD/node_modules/.bin:$PATH\" cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- replay-pool";
const SELECTION_CHECK_CMD: &str =
  "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- replay-pool --check-selection";
const VERIFY_EVIDENCE_CMD: &str = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- mbt-trace-evidence --evidence \"$RUNNER_TEMP/mbt-trace-evidence.jsonl\" --root . --job quint --shard \"$QUINT_SHARD/$QUINT_SHARDS\" --lists \"$RUNNER_TEMP/mbt-test-lists\"";
const QUINT_PARTS_CMD: &str = "python3 scripts/ci_quint_parts.py --event \"$EVENT\" --base-ref \"$BASE_REF\" --merge-group-base \"$MERGE_GROUP_BASE\"";
const ITF_CACHE_VERIFY_CMD: &str =
  "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- itf-cache verify --require-full-coverage";
const ITF_MBT_REPLAY_CMD: &str =
  "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- replay-pool --shard \"${{ matrix.shard }}/4\"";
const ITF_MBT_SELECTION_CMD: &str = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- replay-pool --shard \"${{ matrix.shard }}/4\" --check-selection";
const ITF_MBT_EVIDENCE_CMD: &str = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- mbt-trace-evidence --evidence \"$RUNNER_TEMP/mbt-trace-evidence.jsonl\" --root . --job quint --shard \"${{ matrix.shard }}/4\" --lists \"$RUNNER_TEMP/mbt-test-lists\"";
/// `true` only when `itf-cache-verify` and all four shards ran through their last step. Otherwise
/// the text names each of the five.
pub(super) const ITF_MBT_RAN: &str = "${{ jobs.itf-cache-verify.outputs.ran == 'true' && jobs.itf-mbt.outputs.shard-1-ran == 'true' && jobs.itf-mbt.outputs.shard-2-ran == 'true' && jobs.itf-mbt.outputs.shard-3-ran == 'true' && jobs.itf-mbt.outputs.shard-4-ran == 'true' && 'true' || format('cache {0}, shard 1 {1}, shard 2 {2}, shard 3 {3}, shard 4 {4}', jobs.itf-cache-verify.outputs.ran, jobs.itf-mbt.outputs.shard-1-ran, jobs.itf-mbt.outputs.shard-2-ran, jobs.itf-mbt.outputs.shard-3-ran, jobs.itf-mbt.outputs.shard-4-ran) }}";
const RAN_OUTPUT_CMD: &str = "echo \"ran=true\" | tee -a \"$GITHUB_OUTPUT\"";

/// Enforces `quint-parts`'s outputs and plumbing into `scripts/ci_quint_parts.py`.
pub(super) fn quint_parts_structural(job: &Value) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  let outputs = &job["outputs"];
  let outputs_ok = outputs["matrix"] == "${{ steps.choose.outputs.matrix }}"
    && outputs["specs"] == "${{ steps.choose.outputs.specs }}"
    && outputs.get("skip-mbt").is_none();
  let choose_ok = steps.iter().any(|s| {
    s["id"] == "choose"
      && s.get("if").is_none()
      && s.get("continue-on-error").is_none()
      && s["env"]["EVENT"] == "${{ github.event_name }}"
      && s["env"]["BASE_REF"] == "${{ github.base_ref }}"
      && s["env"]["MERGE_GROUP_BASE"] == "${{ github.event.merge_group.base_sha }}"
      && s["env"].get("PR_CI_QUINT_MBT_MODE").is_none()
      && exact_single_command(s, QUINT_PARTS_CMD)
  });
  outputs_ok && choose_ok
}

/// Enforces the `itf-cache-verify` job: the mandatory 1:1 `itf-cache verify
/// --require-full-coverage` of the traces that `itf-mbt` replays, and `Report that itf-cache-verify
/// ran` last.
pub(super) fn itf_cache_verify_job_structural(job: &Value) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  let [checkout, rust, verify, ran] = steps.as_slice() else { return false };
  job.get("strategy").is_none()
    && job["runs-on"] == "ubuntu-latest"
    && job["outputs"] == json!({ "ran": "${{ steps.ran.outputs.ran }}" })
    && steps.iter().all(|step| step.get("continue-on-error").is_none() && step.get("if").is_none())
    && checkout["uses"].as_str().is_some_and(|uses| uses.starts_with("actions/checkout@"))
    && checkout.get("with").is_none()
    && rust["uses"] == "./.github/actions/workspace-rust"
    && verify["name"] == "Verify ITF trace cache (1:1 coverage)"
    && exact_single_command(verify, ITF_CACHE_VERIFY_CMD)
    && ran["name"] == "Report that itf-cache-verify ran"
    && ran["id"] == "ran"
    && exact_single_command(ran, RAN_OUTPUT_CMD)
}

/// Enforces the `itf-mbt` job's fast cached ITF replay on `pull_request` (#2879 Phase 3):
/// zero Node.js / quint CLI setup, `FRAKTOR_MBT_MODE=cache`, and `Report that itf-mbt ran` last.
/// Its four shards (#3430) each run `replay-pool --shard`, `--check-selection` and
/// `mbt-trace-evidence` for their own suites, and report under a name of their own.
pub(super) fn itf_mbt_job_structural(job: &Value) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  if !super::cargo_jobs::job_uses_cargo_build_jobs("itf-mbt", job, None, None) {
    return false;
  }
  let no_hidden_continue = steps.iter().all(|step| step.get("continue-on-error").is_none());
  let no_node_or_quint = steps.iter().all(|s| {
    let uses = s["uses"].as_str().unwrap_or("");
    let run = s["run"].as_str().unwrap_or("");
    !uses.starts_with("actions/setup-node@")
      && uses != "./.github/actions/quint-evaluator"
      && !run.contains("npm ci")
      && !run.contains("quint-shim")
  });
  let checkout_idx = steps
    .iter()
    .position(|s| s["uses"].as_str().is_some_and(|u| u.starts_with("actions/checkout@")) && s["with"]["fetch-depth"] == 2);
  let rust_idx = steps.iter().position(|s| s["uses"] == "./.github/actions/workspace-rust" && s.get("if").is_none());
  let replay_idx = steps.iter().position(|s| {
    s["name"] == "Cached ITF MBT replay"
      && s.get("if").is_none()
      && s["env"]["FRAKTOR_MBT_MODE"] == "cache"
      && has_trace_evidence_env(s)
      && exact_single_command(s, ITF_MBT_REPLAY_CMD)
  });
  let selection_idx = steps.iter().position(|s| {
    s["name"] == "MBT replays are selected"
      && s["if"] == "${{ !cancelled() }}"
      && exact_single_command(s, ITF_MBT_SELECTION_CMD)
  });
  let evidence_idx = steps.iter().position(|s| {
    s["name"] == "Verify MBT trace evidence (#1982)"
      && s.get("if").is_none()
      && exact_single_command(s, ITF_MBT_EVIDENCE_CMD)
  });
  let ran_last = steps.last().is_some_and(|s| {
    s["name"] == "Report that itf-mbt ran"
      && s["id"] == "ran"
      && s.get("if").is_none()
      && exact_single_command(s, RAN_OUTPUT_CMD)
  });
  let order_ok = matches!(
    (checkout_idx, rust_idx, replay_idx, selection_idx, evidence_idx),
    (Some(c), Some(r), Some(rp), Some(sel), Some(ev))
      if c < r && r < rp && rp < sel && sel < ev && ev + 1 < steps.len()
  );
  job["strategy"] == json!({ "fail-fast": false, "matrix": { "shard": [1, 2, 3, 4] } })
    && job["outputs"]
      == json!({
        "shard-1-ran": "${{ matrix.shard == 1 && steps.ran.outputs.ran || '' }}",
        "shard-2-ran": "${{ matrix.shard == 2 && steps.ran.outputs.ran || '' }}",
        "shard-3-ran": "${{ matrix.shard == 3 && steps.ran.outputs.ran || '' }}",
        "shard-4-ran": "${{ matrix.shard == 4 && steps.ran.outputs.ran || '' }}"
      })
    && no_hidden_continue
    && no_node_or_quint
    && order_ok
    && ran_last
}

/// Enforces the `quint-pr-checks` job's changed-spec and declared-fixture verification on
/// `pull_request` when spec/fixture inputs change (#2879 Phase 3).
pub(super) fn quint_pr_checks_job_structural(job: &Value) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  let no_hidden_continue = steps.iter().all(|step| step.get("continue-on-error").is_none());
  let checkout_idx = steps
    .iter()
    .position(|s| s["uses"].as_str().is_some_and(|u| u.starts_with("actions/checkout@")) && s["with"]["fetch-depth"] == 2);
  let rust_idx = steps.iter().position(|s| s["uses"] == "./.github/actions/workspace-rust" && s.get("if").is_none());
  let node_idx = steps.iter().position(|s| s["uses"].as_str().is_some_and(|u| u.starts_with("actions/setup-node@")));
  let npm_idx = steps.iter().position(|s| s["name"] == "npm ci" && s["run"] == "npm ci");
  let evaluator_idx = steps.iter().position(|s| s["uses"] == "./.github/actions/quint-evaluator");
  let pr_specs_idx = steps.iter().position(|s| {
    s["name"] == "quint typecheck, test, and a short run of the changed specs"
      && s.get("if").is_none()
      && exact_single_command(s, PR_SPECS_CMD)
  });
  let fixtures_idx = steps.iter().position(|s| {
    s["name"] == "quint declared fixtures match the specs"
      && s.get("if").is_none()
      && exact_single_command(s, PR_DECLARED_FIXTURES_CMD)
  });
  let ran_last = steps.last().is_some_and(|s| {
    s["name"] == "Report that quint-pr-checks ran"
      && s["id"] == "ran"
      && s.get("if").is_none()
      && exact_single_command(s, RAN_OUTPUT_CMD)
  });
  job["runs-on"] == "ubuntu-latest"
    && job["outputs"]["ran"] == "${{ steps.ran.outputs.ran }}"
    && no_hidden_continue
    && matches!(
      (checkout_idx, rust_idx, node_idx, npm_idx, evaluator_idx, pr_specs_idx, fixtures_idx),
      (Some(c), Some(r), Some(n), Some(i), Some(e), Some(ps), Some(f))
        if c < r && n < i && i < e && e < ps && ps < f && f + 1 < steps.len()
    )
    && ran_last
}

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
  let fixtures_ok = steps.iter().any(|s| {
    s["name"] == "quint run fixtures match the specs"
      && s["if"] == "${{ matrix.part == 'fixtures' }}"
      && exact_single_command(s, RUN_FIXTURES_CMD)
  }) && steps.iter().any(|s| {
    s["name"] == "quint declared fixtures match the specs"
      && s["if"] == "${{ matrix.part == 'fixtures' }}"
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
  let mbt_idx = steps.iter().position(|s| {
    s["name"] == "quint-connect MBT"
      && s["if"] == "${{ matrix.part == 'mbt' }}"
      && s["env"]["FRAKTOR_MBT_MODE"] == "live"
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
    (shim_idx, mbt_idx, selection_idx, evidence_idx),
    (Some(s), Some(m), Some(sel), Some(ev)) if s < m && m < sel && m < ev && ev + 1 < steps.len()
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
