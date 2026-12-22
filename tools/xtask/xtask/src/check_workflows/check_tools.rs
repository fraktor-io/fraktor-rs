// SPDX-License-Identifier: Apache-2.0
use serde_json::{json, Value};
use tools_check_domain::{check_gate_verdict, GateVerdict, JobOutcome};
use workflows_domain::{SELECT_TOOLS, TOOLS};

use super::{cargo_jobs::job_uses_cargo_build_jobs, Check};

pub(super) fn check_tools_needs(data: &Value) -> Check {
  let parse_outcome = |v: &Value| match v.as_str() {
    | Some("success") => JobOutcome::Success,
    | Some("skipped") => JobOutcome::Skipped,
    | Some("cancelled") => JobOutcome::Cancelled,
    | _ => JobOutcome::Failure,
  };
  let tests = &data["check-tests"]["result"];
  let lints = &data["check-lints"]["result"];
  let tools = &data["check-tools"]["result"];
  let tools_required = data["pr-ci-jobs"]["outputs"]["run-check-tools"].as_str() != Some("false");
  if check_gate_verdict(parse_outcome(tests), parse_outcome(lints), tools_required, parse_outcome(tools))
    != GateVerdict::Pass
  {
    return Err(
      format!(
        "invalid check-tools gate verdict: tests={} lints={} tools={} tools_required={}",
        tests, lints, tools, tools_required
      )
      .into(),
    );
  }
  Ok(())
}

pub(super) fn check_tools_receipt(data: &Value, expected: Value) -> Check {
  let tools_required = data["pr-ci-jobs"]["outputs"]["run-check-tools"].as_str() != Some("false");
  if tools_required || data["check-tools"]["result"] == "success" {
    let raw = data["check-tools"]["outputs"]["receipt"].as_str().ok_or("missing tools receipt")?;
    let record: Value = serde_json::from_str(raw)?;
    if record != expected {
      return Err(receipt_mismatch("tools", &record, &expected).into());
    }
  }
  Ok(())
}

/// Describes a rejected receipt. A receipt that differs only in its attempt comes from
/// `gh run rerun --failed`, which keeps the receipts of the jobs that passed.
pub(super) fn receipt_mismatch(lane: &str, record: &Value, expected: &Value) -> String {
  let mut message = format!("incorrect producer or failed {lane} receipt");
  let mut renewed = record.clone();
  if let Some(attempt) = renewed.get_mut("attempt") {
    *attempt = expected["attempt"].clone();
  }
  if renewed == *expected {
    message.push_str(&format!(
      ": it was recorded in attempt {} of this run, not attempt {}; rerun all jobs with `gh run rerun {}`, because \
       `--failed` does not renew the receipts of the jobs that passed",
      record["attempt"], expected["attempt"], expected["run"]
    ));
  }
  message
}

pub(super) fn check_tools_job(job: &Value) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  let find_pos = |pred: &dyn Fn(&Value) -> bool| steps.iter().position(pred);
  let has_uses = |prefix: &str| {
    find_pos(&|s| s["uses"].as_str().is_some_and(|u| u == prefix || u.starts_with(&format!("{prefix}@"))))
  };
  let Some(workflow_idx) = find_pos(&|s| s["id"] == "Workflow" && s["name"] == "Workflow replays") else {
    return false;
  };
  let prereqs_before_workflow = has_uses("actions/setup-node").is_some_and(|i| i < workflow_idx)
    && find_pos(&|s| {
      s["uses"] == "./.github/actions/workspace-rust"
        && s["with"]["targets"]
          .as_str()
          .is_some_and(|t| t.split_whitespace().any(|triple| triple == "wasm32-unknown-unknown"))
    })
    .is_some_and(|i| i < workflow_idx)
    && find_pos(&|s| s["name"] == "npm ci" && s["run"] == "npm ci").is_some_and(|i| i < workflow_idx)
    && has_uses("./.github/actions/cargo-make").is_some_and(|i| i < workflow_idx)
    && has_uses("./.github/actions/quint-evaluator").is_some_and(|i| i < workflow_idx);
  let draft_ok = steps.iter().any(|s| {
    s["id"] == "Draft"
      && s["name"] == "Replay draft decisions"
      && s["run"].as_str().is_some_and(|run| {
        !run.contains("|| true")
          && run.contains(r#"scripts/mbt_test_selection.py --job check run --step "Replay draft decisions" -- cargo test"#)
          && run.contains("--manifest-path tools/xtask/draft-ready/Cargo.toml")
      })
  });
  let workflow_ok = steps[workflow_idx]["run"].as_str().is_some_and(|run| {
    !run.contains("|| true")
      && run.contains("xtask-tests")
      && run.contains(r#"scripts/mbt_test_selection.py --job check run --step "Workflow replays" -- cargo test"#)
      && run.contains(" -p xtask --test workflows")
      && run.contains(" -p ledger-scala-cases-domain")
  });
  let shards_ok = steps.iter().any(|s| {
    s["id"] == "Shards"
      && s["name"] == "quint shards domain (#2620)"
      && s["run"].as_str().is_some_and(|run| {
        !run.contains("|| true")
          && run.starts_with(r#"python3 scripts/mbt_test_selection.py --job check run --step "quint shards domain (#2620)" -- cargo test"#)
          && run.contains("--manifest-path tools/quint-shards-domain/Cargo.toml")
      })
  });
  let syn_tests_ok = steps.iter().any(|s| {
    s["id"] == "SynTests"
      && s["name"] == "syn-check tests"
      && s["run"].as_str().is_some_and(|run| {
        !run.contains("|| true")
          && run.starts_with(r#"python3 scripts/mbt_test_selection.py --job check run --step "syn-check tests" -- cargo test"#)
          && run.contains("--manifest-path tools/syn-check/Cargo.toml")
      })
  });
  let has_all_tool_ids = TOOLS.iter().all(|id| steps.iter().any(|s| s["id"] == *id));
  let replays_ok = steps.iter().any(|s| {
    s["id"] == "Replays"
      && s["if"] == "${{ !cancelled() }}"
      && s["run"] == "python3 scripts/mbt_test_selection.py --job check check --scope tools"
  });
  let receipt_ok = steps.last().is_some_and(|s| {
    s["id"] == "receipt"
      && s["env"]["CHECK_STEPS"] == "${{ toJSON(steps) }}"
      && s["run"] == "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- check-workflows --receipt tools"
  });
  job["needs"] == json!(["pr-ci-jobs", "schedule-gate"])
    && job["if"] == SELECT_TOOLS
    && job["permissions"] == json!({"contents":"read"})
    && job["timeout-minutes"] == 30
    && job["env"]["CHECK_TIMEOUT_MINUTES"] == 30
    && job["env"]["CARGO_PROFILE_TEST_DEBUG"] == "line-tables-only"
    && job["continue-on-error"].is_null()
    && job["strategy"].is_null()
    && job["outputs"]["receipt"] == "${{ steps.receipt.outputs.receipt }}"
    && prereqs_before_workflow
    && job_uses_cargo_build_jobs("check-tools", job, None, None)
    && draft_ok
    && workflow_ok
    && shards_ok
    && syn_tests_ok
    && has_all_tool_ids
    && replays_ok
    && receipt_ok
}

#[cfg(test)]
#[path = "check_tools_test.rs"]
mod tests;
