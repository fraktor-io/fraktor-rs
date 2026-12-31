// SPDX-License-Identifier: Apache-2.0
//! The test matrices of `ci.yml` whose number of shards the job `matrix-plan` gives. The verdict of
//! each comes from one job behind the matrix, `<job>-gate`. `matrix_plan_mbt` runs the scripts.
use serde_json::{json, Value};
use workflows_domain::SELECT;

use super::{quint_job::exact_single_command, structural::no_step_continues_on_error, Check};

const PLAN_CMD: &str = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- matrix-plan --github-output \"$GITHUB_OUTPUT\"";

/// The jobs with a planned matrix, each with its repository variable.
const PLANNED: [(&str, &str); 3] = [
  ("check-tests-workspace", "CHECK_TESTS_WORKSPACE_SHARDS"),
  ("check-tools", "CHECK_TOOLS_SHARDS"),
  ("itf-mbt", "ITF_MBT_SHARDS"),
];

/// The output with the shard of each step of `check-tools`, whose steps read it.
const OWNERS: &str = "check-tools-owners";

/// What the matrix adds to the condition of its job.
const HAS_PLAN: &str = " && needs.matrix-plan.result == 'success' }}";

/// Whether the condition of a job is `condition` and a plan.
pub(super) fn needs_plan(job: &Value, condition: &str) -> bool {
  job["if"].as_str().and_then(|text| text.strip_suffix(HAS_PLAN)) == condition.strip_suffix(" }}")
}

/// The matrix of `job`, which takes its shards from the plan.
pub(crate) fn matrix(job: &str) -> Value {
  json!({ "shard": shards(job).replace("${{ ", "${{ fromJSON(").replace(" }}", ") }}") })
}

/// The number of shards of `job`.
pub(crate) fn count(job: &str) -> String {
  format!("${{{{ needs.matrix-plan.outputs.{job}-shard-count }}}}")
}

fn shards(job: &str) -> String {
  format!("${{{{ needs.matrix-plan.outputs.{job}-shards-json }}}}")
}

pub(super) fn planned_matrices(ci: &Value) -> Check {
  let jobs = &ci["jobs"];
  if !plans_every_matrix(&jobs["matrix-plan"]) {
    return Err(
      "ci.yml: matrix-plan must run `xtask matrix-plan` once with the repository variable of each planned matrix, \
       under the condition of the full check, and give its outputs"
        .into(),
    );
  }
  for (name, _) in PLANNED {
    if !matrix_is_planned(name, &jobs[name]) || !gate_joins(name, &jobs[format!("{name}-gate")]) {
      return Err(
        format!("ci.yml: {name} must take its matrix from matrix-plan, and {name}-gate must require every shard of it")
          .into(),
      );
    }
  }
  Ok(())
}

fn plans_every_matrix(plan: &Value) -> bool {
  let mut outputs = json!({ OWNERS: format!("${{{{ steps.plan.outputs.{OWNERS} }}}}") });
  let mut env = json!({});
  for (name, variable) in PLANNED {
    for output in [format!("{name}-shard-count"), format!("{name}-shards-json")] {
      outputs[&output] = json!(format!("${{{{ steps.plan.outputs.{output} }}}}"));
    }
    env[variable] = json!(format!("${{{{ vars.{variable} }}}}"));
  }
  let step = plan["steps"].as_array().and_then(|steps| steps.last());
  step.is_some_and(|step| {
    step["id"] == "plan" && step.get("if").is_none() && step["env"] == env && exact_single_command(step, PLAN_CMD)
  }) && plan["needs"] == json!(["pr-ci-jobs", "schedule-gate"])
    && plan["if"] == SELECT
    && plan["outputs"] == outputs
    && no_step_continues_on_error(plan)
}

/// Each shard runs, also after another one failed. Without a plan no shard starts.
fn matrix_is_planned(name: &str, job: &Value) -> bool {
  job["strategy"] == json!({ "fail-fast": false, "matrix": matrix(name) })
    && job["needs"].as_array().is_some_and(|needs| needs.contains(&json!("matrix-plan")))
    && job["if"].as_str().is_some_and(|condition| condition.ends_with(HAS_PLAN))
}

fn gate_joins(name: &str, gate: &Value) -> bool {
  let step = gate["steps"].as_array().is_some_and(|steps| {
    matches!(steps.as_slice(), [step] if step["id"] == "verdict"
    && step["name"] == format!("Require every {name} shard")
    && step.get("if").is_none()
    && step["env"]
      == json!({
        "TESTS_RESULT": format!("${{{{ needs.{name}.result }}}}"),
        "SHARD_COUNT": count(name),
        "SHARDS_JSON": shards(name)
      }))
  });
  step
    && gate["needs"] == json!(["matrix-plan", name])
    && gate["if"] == format!("${{{{ !cancelled() && needs.{name}.result == 'success' }}}}")
    && gate["permissions"] == json!({})
    && gate["outputs"] == json!({"result": "${{ steps.verdict.outputs.result }}"})
    && no_step_continues_on_error(gate)
}
