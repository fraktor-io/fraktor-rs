// SPDX-License-Identifier: Apache-2.0
use std::{collections::BTreeMap, error::Error, ops::RangeInclusive};

use check_domain::{
  matrix_plan::MatrixSize,
  merge_group_split::{inventory_facts, inventory_verdict, InventoryVerdict, ShardInventory},
};
use serde_json::{json, Value};
use tools_check_domain::{
  check_gate_verdict, joined_outcome,
  receipts::{accepts_receipts, leaves_receipt, plan_verdict, PlanVerdict},
  GateVerdict, JobOutcome,
};
use workflows_domain::{
  contract::{TOOLS_REPLAYS, TOOLS_SPLIT, TOOLS_STEPS, TOOLS_STEP_IF},
  SELECT_TOOLS,
};

use super::{cargo_jobs::job_uses_cargo_build_jobs, matrix_plan, registry_cache::JobCache, Check};
use crate::tool_replays::CI_LINE;

/// The shards of the largest matrix. Each of them needs an output for its receipt.
pub(super) fn most_shards() -> RangeInclusive<u32> {
  1..=MatrixSize::Sixteen.number()
}

/// The plan of `matrix-plan` as it gave it to the workflow.
pub(super) struct Owners {
  /// Each of `TOOLS_STEPS`, and then each part of `TOOLS_SPLIT`, with the shard that the plan
  /// names.
  owners:  Vec<(String, Option<u32>)>,
  /// The names in the plan that are neither.
  unknown: Vec<String>,
}

impl Owners {
  pub(super) fn parse(text: &str, parts: &[String]) -> Result<Self, String> {
    let mut named: BTreeMap<String, u32> =
      serde_json::from_str(text).map_err(|error| format!("check-tools-owners: {error}"))?;
    let names = TOOLS_STEPS.into_iter().chain(parts.iter().map(String::as_str));
    let owners = names.map(|name| (name.to_owned(), named.remove(name))).collect();
    Ok(Self { owners, unknown: named.into_keys().collect() })
  }

  fn verdict(&self, shards: u32) -> PlanVerdict {
    let owners: Vec<_> = self.owners.iter().map(|(_, shard)| *shard).collect();
    plan_verdict(&owners, self.unknown.len(), shards)
  }

  /// The first name that keeps the shards from knowing what they run.
  fn unnamed(&self) -> Option<String> {
    let lost = self.owners.iter().find(|(_, shard)| shard.is_none());
    let lost = lost.map(|(name, _)| format!("check-tools-owners: no shard runs {name}"));
    lost.or_else(|| self.unknown.first().map(|name| format!("check-tools-owners: unknown step {name}")))
  }

  /// The first step or part that none of the `shards` runs.
  fn outside(&self, shards: u32) -> Option<String> {
    let runs = |shard: &Option<u32>| shard.is_some_and(|shard| (1..=shards).contains(&shard));
    let lost = self.owners.iter().find(|(_, shard)| !runs(shard));
    lost.map(|(name, _)| format!("check-tools-owners: none of the {shards} shards runs {name}"))
  }

  fn own(owners: &[(String, Option<u32>)], shard: u32) -> impl Iterator<Item = String> + '_ {
    owners.iter().filter(move |(_, owner)| *owner == Some(shard)).map(|(name, _)| name.clone())
  }

  /// The steps that must succeed on `shard`: its own, and the two that every shard runs.
  fn steps(&self, shard: u32) -> Vec<String> {
    let own = Self::own(&self.owners[..TOOLS_STEPS.len()], shard);
    own.chain([TOOLS_SPLIT, TOOLS_REPLAYS].map(str::to_owned)).collect()
  }

  /// The parts of `TOOLS_SPLIT` that `shard` runs.
  fn parts(&self, shard: u32) -> Vec<String> {
    Self::own(&self.owners[TOOLS_STEPS.len()..], shard).collect()
  }

  /// What the receipt of `shard` lists.
  fn listed(&self, shard: u32) -> Vec<String> {
    [self.steps(shard), self.parts(shard)].concat()
  }

  /// What `shard` lists in its receipt when it may leave one. `outcomes` is the `steps` context of
  /// the job.
  pub(super) fn receipt(&self, shard: u32, outcomes: &Value) -> Result<Vec<String>, String> {
    let steps = self.steps(shard);
    let succeeded: Vec<_> = steps.iter().map(|id| outcomes[id.as_str()]["outcome"] == "success").collect();
    let parts = ran_its_parts(&self.parts(shard), outcomes);
    if leaves_receipt(self.verdict(u32::MAX), &succeeded, parts.is_ok()) {
      return Ok(self.listed(shard));
    }
    let failed = steps.iter().zip(succeeded).find(|(_, succeeded)| !succeeded);
    let failed = failed.map(|(id, _)| format!("missing success for {id}"));
    Err(self.unnamed().or(failed).or(parts.err()).unwrap_or_else(|| format!("shard {shard} leaves no receipt")))
  }
}

/// Compares the parts that `TOOLS_SPLIT` says it ran, in its output `parts`, with those of the
/// plan. A step that succeeded without one of its parts leaves no receipt.
fn ran_its_parts(planned: &[String], outcomes: &Value) -> Result<(), String> {
  let ran = outcomes[TOOLS_SPLIT]["outputs"]["parts"].as_str();
  let ran: Option<Vec<String>> = ran.and_then(|text| serde_json::from_str(text).ok());
  let shard = ShardInventory { planned, listed: ran.as_deref() };
  let named = |part: Option<&String>| part.cloned().unwrap_or_default();
  match inventory_verdict(inventory_facts(std::slice::from_ref(&shard))) {
    | InventoryVerdict::Complete => Ok(()),
    | InventoryVerdict::Absent => Err(format!("{TOOLS_SPLIT} does not say which parts it ran")),
    | InventoryVerdict::Unplanned => {
      Err(format!("{TOOLS_SPLIT} ran {}, which another shard runs", named(shard.unplanned().next())))
    },
    | InventoryVerdict::Missing => Err(format!("{TOOLS_SPLIT} did not run {}", named(shard.missing().next()))),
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

/// Requires the receipt of every shard of the plan. `parts` gives those of `TOOLS_SPLIT`, and
/// `expected` the receipt of a shard from what it lists.
pub(super) fn check_tools_receipts(
  data: &Value,
  parts: impl Fn() -> Result<Vec<String>, String>,
  expected: impl Fn(&str, &[String]) -> Result<Value, Box<dyn Error>>,
) -> Check {
  let tools_required = data["pr-ci-jobs"]["outputs"]["run-check-tools"].as_str() != Some("false");
  if tools_required || data["check-tools"]["result"] == "success" {
    let plan = &data["matrix-plan"]["outputs"];
    let count = plan["check-tools-shard-count"].as_str().unwrap_or_default();
    let size = MatrixSize::ALL.into_iter().find(|size| size.number().to_string() == count);
    let shards = size.ok_or_else(|| format!("matrix-plan gives check-tools {count:?} shards"))?.number();
    let owners = Owners::parse(plan["check-tools-owners"].as_str().unwrap_or_default(), &parts()?)?;
    let answer = |shard: u32| -> Check {
      let expected = expected(&format!("tools-{shard}"), &owners.listed(shard))?;
      let raw = data["check-tools"]["outputs"][format!("receipt-{shard}")].as_str().filter(|raw| !raw.is_empty());
      let record: Value = serde_json::from_str(raw.ok_or_else(|| format!("missing tools receipt of shard {shard}"))?)?;
      if record == expected {
        return Ok(());
      }
      Err(receipt_mismatch(&format!("tools-{shard}"), &record, &expected).into())
    };
    let answers: Vec<_> = (1..=shards).map(answer).collect();
    let matching: Vec<_> = answers.iter().map(Result::is_ok).collect();
    if !accepts_receipts(owners.verdict(shards), &matching) {
      let reason = owners.unnamed().or_else(|| owners.outside(shards)).map(Into::into);
      let refused = || answers.into_iter().find_map(Result::err);
      return Err(reason.or_else(refused).unwrap_or_else(|| "the receipts of check-tools are refused".into()));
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
    id:       "Readiness",
    name:     "pull request readiness tests",
    commands: &[
      r#"PATH="$PWD/node_modules/.bin:$PATH" cargo test --locked --manifest-path tools/xtask/Cargo.toml -p xtask --test pr_readiness"#,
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

/// The scripts of the two steps that every shard runs. The first shows that the parts of
/// `tool-replays` are all that a required step runs of the root package.
fn every_shard_runs(steps: &[Value]) -> bool {
  let split = format!("cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- xtask-tests\n{CI_LINE}\n");
  let count = matrix_plan::count("check-tools");
  let replays = format!(
    "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- tool-replays --shard \"${{{{ matrix.shard \
     }}}}/{count}\" --check-selection"
  );
  let has = |id: &str, condition: Option<&str>, run: &str| {
    steps.iter().any(|step| step["id"] == id && step["if"].as_str() == condition && step["run"] == run)
  };
  has(TOOLS_SPLIT, None, &split) && has(TOOLS_REPLAYS, Some("${{ !cancelled() }}"), &replays)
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

/// All steps on one shard take about 20 minutes. The step that warns reads the same number.
const TIMEOUT: &str = "${{ needs.matrix-plan.outputs.check-tools-shard-count == '1' && 60 || 30 }}";

pub(super) fn check_tools_job(job: &Value) -> bool {
  let Some(steps) = job["steps"].as_array() else { return false };
  let position = |pred: &dyn Fn(&Value) -> bool| steps.iter().position(pred);
  let every_shard_uses = |action: &str| {
    position(&|s| s.get("if").is_none() && s["uses"].as_str().is_some_and(|u| u.split('@').next() == Some(action)))
  };
  // `Draft` alone needs none of the tools that the steps below install.
  let needs_setup = |id: &str| id == TOOLS_SPLIT || (id != "Draft" && TOOLS_STEPS.contains(&id));
  let Some(replays_at) = position(&|s| s["id"].as_str().is_some_and(needs_setup)) else {
    return false;
  };
  let jobs_at = every_shard_uses("./.github/actions/cargo-build-jobs");
  let wasm_rust = position(&|s| {
    s["uses"] == "./.github/actions/workspace-rust"
      && s.get("if").is_none()
      && s["with"]["targets"].as_str().is_some_and(|t| t.split_whitespace().any(|t| t == "wasm32-unknown-unknown"))
  });
  // `itf_cache_fetch::check` judges the form of the call. Here it stands before every step that
  // runs code of a package, because it has the keys of the bucket (#4205).
  let fetch_at = every_shard_uses("./.github/actions/itf-cache-fetch");
  let fetch_before_packages =
    fetch_at.is_some_and(|at| every_shard_uses("actions/setup-node").is_some_and(|node| at < node));
  let prereqs_before_replays = [
    every_shard_uses("actions/setup-node"),
    wasm_rust,
    position(&|s| s["name"] == "npm ci" && s["run"] == "npm ci" && s.get("if").is_none()),
    every_shard_uses("./.github/actions/cargo-make"),
    every_shard_uses("./.github/actions/quint-evaluator"),
  ]
  .into_iter()
  .all(|at| at.is_some_and(|at| at < replays_at));
  let replays_ok = every_shard_runs(steps);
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
    && fetch_before_packages
    && job_uses_cargo_build_jobs("check-tools", job, None, None)
    && SHARD_STEPS.iter().all(|step| has_shard_step(steps, step))
    && steps.iter().any(|s| s["name"] == "quint shards differential (#2620)" && s["if"] == step_if("Shards"))
    && JobCache::read("check-tools", &cache_key, steps, jobs_at).accepted()
    && replays_ok
    && receipt_ok
}

#[cfg(test)]
#[path = "check_tools_test.rs"]
mod tests;
