// SPDX-License-Identifier: Apache-2.0
use std::collections::BTreeSet;

use serde_json::{json, Value};
use tools_check_domain::{check_gate_verdict, GateVerdict, JobOutcome};
use workflows_domain::{contract::TOOLS_SHARD_IF, SELECT_TOOLS, TOOLS_SHARDS};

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

pub(super) fn check_tools_receipts(data: &Value, expected: [Value; 2]) -> Check {
  let tools_required = data["pr-ci-jobs"]["outputs"]["run-check-tools"].as_str() != Some("false");
  if tools_required || data["check-tools"]["result"] == "success" {
    for (shard, expected) in (1..).zip(expected) {
      let raw = data["check-tools"]["outputs"][format!("receipt-{shard}")]
        .as_str()
        .filter(|raw| !raw.is_empty())
        .ok_or_else(|| format!("missing tools receipt of shard {shard}"))?;
      let record: Value = serde_json::from_str(raw)?;
      if record != expected {
        return Err(receipt_mismatch(&format!("tools-{shard}"), &record, &expected).into());
      }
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

/// One step that a single shard runs. Each command must start a line of its script.
struct ShardStep {
  shard:    usize,
  id:       &'static str,
  name:     &'static str,
  commands: &'static [&'static str],
}

const SHARD_STEPS: &[ShardStep] = &[
  ShardStep {
    shard:    1,
    id:       "Draft",
    name:     "Replay draft decisions",
    commands: &[
      r#"python3 scripts/mbt_test_selection.py --job check run --step "Replay draft decisions" -- cargo test --locked --manifest-path tools/xtask/draft-ready/Cargo.toml"#,
    ],
  },
  ShardStep {
    shard:    1,
    id:       "Workflow",
    name:     "Workflow replays",
    commands: &[
      "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- xtask-tests",
      r#"PATH="$PWD/node_modules/.bin:$PATH" python3 scripts/mbt_test_selection.py --job check run --step "Workflow replays" -- cargo test --locked --manifest-path tools/xtask/Cargo.toml"#,
    ],
  },
  ShardStep {
    shard:    2,
    id:       "Crates",
    name:     "xtask CLI and domain tests",
    commands: &[
      "cargo clippy --locked --manifest-path tools/xtask/Cargo.toml --workspace --all-targets -- -D warnings",
      r#"PATH="$PWD/node_modules/.bin:$PATH" cargo test --locked --manifest-path tools/xtask/Cargo.toml -p xtask --test workflows"#,
      "cargo test --locked --manifest-path tools/xtask/Cargo.toml -p ledger-scala-cases-domain",
    ],
  },
  ShardStep {
    shard:    2,
    id:       "Shards",
    name:     "quint shards domain (#2620)",
    commands: &[
      r#"python3 scripts/mbt_test_selection.py --job check run --step "quint shards domain (#2620)" -- cargo test --locked --manifest-path tools/quint-shards-domain/Cargo.toml"#,
    ],
  },
  ShardStep {
    shard:    2,
    id:       "SynTests",
    name:     "syn-check tests",
    commands: &[
      r#"python3 scripts/mbt_test_selection.py --job check run --step "syn-check tests" -- cargo test --locked --manifest-path tools/syn-check/Cargo.toml"#,
    ],
  },
];

/// The replays of the manifests that shard 2 tests. `mbt_test_selection.py` gives every other
/// manifest to shard 1, so a replay that neither shard runs fails there.
const REPLAYS_COMMAND: &str = "python3 scripts/mbt_test_selection.py --job check check --scope tools --shard \"${{ \
                               matrix.shard }}/2\" --unit-owner tools/xtask/xtask/Cargo.toml=2 --unit-owner \
                               tools/quint-shards-domain/Cargo.toml=2 --unit-owner tools/syn-check/Cargo.toml=2";

fn has_shard_step(steps: &[Value], expected: &ShardStep) -> bool {
  steps.iter().any(|step| {
    step["id"] == expected.id
      && step["name"] == expected.name
      && step["if"] == TOOLS_SHARD_IF[expected.shard - 1]
      && step["run"].as_str().is_some_and(|run| {
        !run.contains("|| true")
          && expected.commands.iter().all(|command| run.lines().any(|line| line.trim().starts_with(command)))
      })
  })
}

/// The workspaces that the steps of one shard name with `--manifest-path`.
fn built_workspaces(steps: &[Value], shard: usize) -> BTreeSet<&str> {
  steps
    .iter()
    .filter(|step| step["if"] != TOOLS_SHARD_IF[2 - shard])
    .filter_map(|step| step["run"].as_str())
    .flat_map(|run| run.split_whitespace().skip_while(|word| *word != "--manifest-path"))
    .filter_map(|word| word.strip_suffix("/Cargo.toml"))
    .collect()
}

/// One registry-only cache per shard, for exactly the workspaces that the shard builds. It comes
/// before `cargo-build-jobs`, whose `CARGO_BUILD_JOBS` would split the key by the number of cores.
fn has_registry_cache(steps: &[Value], shard: usize, jobs_at: Option<usize>) -> bool {
  let mut caches = steps.iter().enumerate().filter(|(_, step)| {
    step["uses"].as_str().is_some_and(|uses| uses.starts_with("Swatinem/rust-cache@"))
      && step["if"] == TOOLS_SHARD_IF[shard - 1]
  });
  let (Some((at, cache)), None) = (caches.next(), caches.next()) else { return false };
  let listed: Vec<_> = cache["with"]["workspaces"].as_str().unwrap_or_default().split_whitespace().collect();
  let built = built_workspaces(steps, shard);
  if listed.len() != built.len() || listed.iter().copied().collect::<BTreeSet<_>>() != built {
    eprintln!("check-tools shard {shard} caches the workspaces {listed:?} and builds {built:?}");
    return false;
  }
  jobs_at.is_none_or(|jobs_at| at < jobs_at)
    && cache["with"]["shared-key"] == format!("check-tools-{shard}")
    && cache["with"]["cache-targets"] == false
}

pub(super) fn check_tools_job(job: &Value) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  let position = |pred: &dyn Fn(&Value) -> bool| steps.iter().position(pred);
  let every_shard_uses = |action: &str| {
    position(&|s| s.get("if").is_none() && s["uses"].as_str().is_some_and(|u| u.split('@').next() == Some(action)))
  };
  let Some(replays_at) = position(&|s| s["id"] == "Workflow" || s["id"] == "Crates") else { return false };
  let jobs_at = every_shard_uses("./.github/actions/cargo-build-jobs");
  let wasm_rust = position(&|s| {
    s["uses"] == "./.github/actions/workspace-rust"
      && s.get("if").is_none()
      && s["with"]["targets"].as_str().is_some_and(|t| t.split_whitespace().any(|t| t == "wasm32-unknown-unknown"))
  });
  let prereqs_before_replays = [
    every_shard_uses("actions/setup-node"),
    wasm_rust,
    position(&|s| s["name"] == "npm ci" && s["run"] == "npm ci" && s.get("if").is_none()),
    every_shard_uses("./.github/actions/cargo-make"),
    every_shard_uses("./.github/actions/quint-evaluator"),
  ]
  .into_iter()
  .all(|at| at.is_some_and(|at| at < replays_at));
  let has_all_tool_ids = TOOLS_SHARDS.iter().copied().flatten().all(|id| steps.iter().any(|step| step["id"] == *id));
  let replays_ok =
    steps.iter().any(|s| s["id"] == "Replays" && s["if"] == "${{ !cancelled() }}" && s["run"] == REPLAYS_COMMAND);
  let receipt_ok = steps.last().is_some_and(|s| {
    s["id"] == "receipt"
      && s.get("if").is_none()
      && s["env"]["CHECK_STEPS"] == "${{ toJSON(steps) }}"
      && s["run"]
        == "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- check-workflows --receipt \
            \"tools-${{ matrix.shard }}\""
  });
  job["needs"] == json!(["pr-ci-jobs", "schedule-gate"])
    && job["if"] == SELECT_TOOLS
    && job["permissions"] == json!({"contents":"read"})
    && job["timeout-minutes"] == 30
    && job["env"]["CHECK_TIMEOUT_MINUTES"] == 30
    && job["env"]["CARGO_PROFILE_TEST_DEBUG"] == "line-tables-only"
    && job["strategy"] == json!({ "fail-fast": false, "matrix": { "shard": [1, 2] } })
    && job["outputs"]
      == json!({
        "receipt-1": "${{ matrix.shard == 1 && steps.receipt.outputs.receipt || '' }}",
        "receipt-2": "${{ matrix.shard == 2 && steps.receipt.outputs.receipt || '' }}"
      })
    && prereqs_before_replays
    && job_uses_cargo_build_jobs("check-tools", job, None, None)
    && SHARD_STEPS.iter().all(|step| has_shard_step(steps, step))
    && has_all_tool_ids
    && [1, 2].into_iter().all(|shard| has_registry_cache(steps, shard, jobs_at))
    && replays_ok
    && receipt_ok
}

#[cfg(test)]
#[path = "check_tools_test.rs"]
mod tests;
