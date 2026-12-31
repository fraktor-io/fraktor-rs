// SPDX-License-Identifier: Apache-2.0
use std::{
  collections::{BTreeMap, BTreeSet},
  error::Error,
  ops::RangeInclusive,
};

use check_domain::matrix_plan::MatrixSize;
use serde_json::{json, Value};
use tools_check_domain::{check_gate_verdict, joined_outcome, GateVerdict, JobOutcome};
use workflows_domain::{
  contract::{TOOLS_REPLAYS, TOOLS_STEPS, TOOLS_STEP_IF},
  SELECT_TOOLS,
};

use super::{cargo_jobs::job_uses_cargo_build_jobs, matrix_plan, Check};

/// The shards of the largest matrix. Each of them needs an output for its receipt.
pub(super) fn most_shards() -> RangeInclusive<u32> {
  1..=MatrixSize::Sixteen.number()
}

/// The shard of each of `TOOLS_STEPS`, as `matrix-plan` gave it to the workflow.
pub(super) struct Owners(BTreeMap<&'static str, u32>);

impl Owners {
  /// Refuses an answer that does not name every step, or that names an unknown one. A step without
  /// an owner would run on no shard.
  pub(super) fn parse(text: &str) -> Result<Self, Box<dyn Error>> {
    let mut named: BTreeMap<String, u32> =
      serde_json::from_str(text).map_err(|error| format!("check-tools-owners: {error}"))?;
    let mut owners = BTreeMap::new();
    for step in TOOLS_STEPS {
      let shard = named.remove(step).ok_or_else(|| format!("check-tools-owners: no shard runs {step}"))?;
      owners.insert(step, shard);
    }
    match named.keys().next() {
      | Some(step) => Err(format!("check-tools-owners: unknown step {step}").into()),
      | None => Ok(Self(owners)),
    }
  }

  /// What the receipt of `shard` lists: its own steps, and the one that every shard runs.
  pub(super) fn steps(&self, shard: u32) -> Vec<&'static str> {
    let own = TOOLS_STEPS.into_iter().filter(|step| self.0[step] == shard);
    own.chain([TOOLS_REPLAYS]).collect()
  }

  /// The first step that none of the `shards` runs.
  fn unowned(&self, shards: u32) -> Option<&'static str> {
    TOOLS_STEPS.into_iter().find(|step| !(1..=shards).contains(&self.0[step]))
  }
}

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
  let gate = &data["check-tools-gate"]["result"];
  let tools_required = data["pr-ci-jobs"]["outputs"]["run-check-tools"].as_str() != Some("false");
  let joined = joined_outcome(parse_outcome(tools), parse_outcome(gate));
  if check_gate_verdict(parse_outcome(tests), parse_outcome(lints), tools_required, joined) != GateVerdict::Pass {
    return Err(
      format!(
        "invalid check-tools gate verdict: tests={tests} lints={lints} tools={tools} tools_gate={gate} \
         tools_required={tools_required}"
      )
      .into(),
    );
  }
  Ok(())
}

/// Requires the receipt of every shard of the plan. `expected` gives that of a shard with its
/// steps.
pub(super) fn check_tools_receipts(
  data: &Value,
  expected: impl Fn(&str, &[&str]) -> Result<Value, Box<dyn Error>>,
) -> Check {
  let tools_required = data["pr-ci-jobs"]["outputs"]["run-check-tools"].as_str() != Some("false");
  if tools_required || data["check-tools"]["result"] == "success" {
    let plan = &data["matrix-plan"]["outputs"];
    let count = plan["check-tools-shard-count"].as_str().unwrap_or_default();
    let size = MatrixSize::ALL.into_iter().find(|size| size.number().to_string() == count);
    let shards = size.ok_or_else(|| format!("matrix-plan gives check-tools {count:?} shards"))?.number();
    let owners = Owners::parse(plan["check-tools-owners"].as_str().unwrap_or_default())?;
    if let Some(step) = owners.unowned(shards) {
      return Err(format!("check-tools-owners: none of the {shards} shards runs {step}").into());
    }
    for shard in 1..=shards {
      let expected = expected(&format!("tools-{shard}"), &owners.steps(shard))?;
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

/// One of `TOOLS_STEPS`. Each command must start a line of its script.
struct ShardStep {
  id:       &'static str,
  name:     &'static str,
  commands: &'static [&'static str],
}

const SHARD_STEPS: [ShardStep; TOOLS_STEPS.len()] = [
  ShardStep {
    id:       "Draft",
    name:     "Replay draft decisions",
    commands: &[
      r#"python3 scripts/mbt_test_selection.py --job check run --step "Replay draft decisions" -- cargo test --locked --manifest-path tools/xtask/draft-ready/Cargo.toml"#,
    ],
  },
  ShardStep {
    id:       "Workflow",
    name:     "Workflow replays",
    commands: &[
      "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- xtask-tests",
      r#"PATH="$PWD/node_modules/.bin:$PATH" python3 scripts/mbt_test_selection.py --job check run --step "Workflow replays" -- cargo test --locked --manifest-path tools/xtask/Cargo.toml"#,
    ],
  },
  ShardStep {
    id:       "Crates",
    name:     "xtask CLI and domain tests",
    commands: &[
      "cargo clippy --locked --manifest-path tools/xtask/Cargo.toml --workspace --all-targets -- -D warnings",
      r#"PATH="$PWD/node_modules/.bin:$PATH" cargo test --locked --manifest-path tools/xtask/Cargo.toml -p xtask --test workflows"#,
      "cargo test --locked --manifest-path tools/xtask/Cargo.toml -p ledger-scala-cases-domain",
    ],
  },
  ShardStep {
    id:       "Domains",
    name:     "tool domain and correspondence tests (#1920)",
    commands: &[
      "cargo test --locked --manifest-path tools/lean/correspondence/Cargo.toml",
      "cargo test --locked --manifest-path tools/ledger-domain/Cargo.toml",
      "cargo test --locked --manifest-path tools/module-file-domain/Cargo.toml",
    ],
  },
  ShardStep {
    id:       "Shards",
    name:     "quint shards domain (#2620)",
    commands: &[
      r#"python3 scripts/mbt_test_selection.py --job check run --step "quint shards domain (#2620)" -- cargo test --locked --manifest-path tools/quint-shards-domain/Cargo.toml"#,
    ],
  },
  ShardStep {
    id:       "SynTests",
    name:     "syn-check tests",
    commands: &[
      r#"python3 scripts/mbt_test_selection.py --job check run --step "syn-check tests" -- cargo test --locked --manifest-path tools/syn-check/Cargo.toml"#,
    ],
  },
];

/// The step that runs the registered replays of each manifest. The shard of the step checks them.
/// `mbt_test_selection.py` gives every other manifest to shard 1, so a replay that no step runs
/// fails there.
const REPLAY_OWNERS: [(&str, &str); 5] = [
  ("tools/xtask/draft-ready", "Draft"),
  ("tools/xtask", "Workflow"),
  ("tools/xtask/xtask", "Crates"),
  ("tools/quint-shards-domain", "Shards"),
  ("tools/syn-check", "SynTests"),
];

fn replays_command() -> String {
  let owner = |(directory, step): (&str, &str)| {
    format!(
      " --unit-owner \"{directory}/Cargo.toml=${{{{ fromJSON(needs.matrix-plan.outputs.check-tools-owners).{step} }}}}\""
    )
  };
  let count = matrix_plan::count("check-tools");
  let owners: String = REPLAY_OWNERS.into_iter().map(owner).collect();
  format!(
    "python3 scripts/mbt_test_selection.py --job check check --scope tools --shard \"${{{{ matrix.shard \
     }}}}/{count}\"{owners}"
  )
}

fn step_if(id: &str) -> &'static str {
  let at = TOOLS_STEPS.iter().position(|step| *step == id).expect("TOOLS_STEPS has each step");
  TOOLS_STEP_IF[at]
}

fn has_shard_step(steps: &[Value], expected: &ShardStep) -> bool {
  steps.iter().any(|step| {
    step["id"] == expected.id
      && step["name"] == expected.name
      && step["if"] == step_if(expected.id)
      && step["run"].as_str().is_some_and(|run| {
        !run.contains("|| true")
          && expected.commands.iter().all(|command| run.lines().any(|line| line.trim().starts_with(command)))
      })
  })
}

/// The workspaces that the steps name with `--manifest-path`.
fn built_workspaces(steps: &[Value]) -> BTreeSet<&str> {
  steps
    .iter()
    .filter_map(|step| step["run"].as_str())
    .flat_map(|run| run.split_whitespace().skip_while(|word| *word != "--manifest-path"))
    .filter_map(|word| word.strip_suffix("/Cargo.toml"))
    .collect()
}

/// One registry-only cache, for exactly the workspaces that the job builds. It comes
/// before `cargo-build-jobs`, whose `CARGO_BUILD_JOBS` would split the key by the number of cores.
pub(super) fn has_registry_cache(job: &str, shared_key: &str, steps: &[Value], jobs_at: Option<usize>) -> bool {
  let mut caches = steps
    .iter()
    .enumerate()
    .filter(|(_, step)| step["uses"].as_str().is_some_and(|uses| uses.starts_with("Swatinem/rust-cache@")));
  let (Some((at, cache)), None) = (caches.next(), caches.next()) else { return false };
  let listed: Vec<_> = cache["with"]["workspaces"].as_str().unwrap_or_default().split_whitespace().collect();
  let built = built_workspaces(steps);
  if listed.len() != built.len() || listed.iter().copied().collect::<BTreeSet<_>>() != built {
    eprintln!("{job} caches the workspaces {listed:?} and builds {built:?}");
    return false;
  }
  jobs_at.is_none_or(|jobs_at| at < jobs_at)
    && cache.get("if").is_none()
    && cache["with"]["shared-key"] == shared_key
    && cache["with"]["cache-targets"] == false
}

/// All steps on one shard take about 20 minutes. The step that warns reads the same number.
const TIMEOUT: &str = "${{ needs.matrix-plan.outputs.check-tools-shard-count == '1' && 60 || 30 }}";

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
  let replays = replays_command();
  let replays_ok =
    steps.iter().any(|s| s["id"] == "Replays" && s["if"] == "${{ !cancelled() }}" && s["run"] == replays);
  let receipt_ok = steps.last().is_some_and(|s| {
    s["id"] == "receipt"
      && s.get("if").is_none()
      && s["env"]
        == json!({
          "CHECK_STEPS": "${{ toJSON(steps) }}",
          "CHECK_TOOLS_OWNERS": "${{ needs.matrix-plan.outputs.check-tools-owners }}"
        })
      && s["run"]
        == "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- check-workflows --receipt \
            \"tools-${{ matrix.shard }}\""
  });
  let receipt = |shard: u32| {
    (format!("receipt-{shard}"), format!("${{{{ matrix.shard == {shard} && steps.receipt.outputs.receipt || '' }}}}"))
  };
  let receipts: BTreeMap<_, _> = most_shards().map(receipt).collect();
  let cache_key = format!("check-tools-${{{{ matrix.shard }}}}-of-{}", matrix_plan::count("check-tools"));
  job["needs"] == json!(["pr-ci-jobs", "schedule-gate", "matrix-plan"])
    && matrix_plan::needs_plan(job, SELECT_TOOLS)
    && job["permissions"] == json!({"contents":"read"})
    && job["timeout-minutes"] == TIMEOUT
    && job["env"]["CHECK_TIMEOUT_MINUTES"] == TIMEOUT
    && job["env"]["CARGO_PROFILE_TEST_DEBUG"] == "line-tables-only"
    && job["strategy"] == json!({ "fail-fast": false, "matrix": matrix_plan::matrix("check-tools") })
    && job["outputs"] == json!(receipts)
    && prereqs_before_replays
    && job_uses_cargo_build_jobs("check-tools", job, None, None)
    && SHARD_STEPS.iter().all(|step| has_shard_step(steps, step))
    && steps.iter().any(|s| s["name"] == "quint shards differential (#2620)" && s["if"] == step_if("Shards"))
    && has_registry_cache("check-tools", &cache_key, steps, jobs_at)
    && replays_ok
    && receipt_ok
}

#[cfg(test)]
#[path = "check_tools_test.rs"]
mod tests;
