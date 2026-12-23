// SPDX-License-Identifier: Apache-2.0
//! Compares the table with the workflow files, so that a renamed, moved or removed CI step
//! cannot leave a check in the list that no job runs any more (#2363).
use std::{collections::BTreeMap, fs, path::Path};

use serde_json::Value;

use super::{Job, HEAVY_CHECKS};

fn workflow(name: &str) -> Value {
  let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let path = root.join(".github/workflows").join(name);
  serde_saphyr::from_str(&fs::read_to_string(&path).unwrap()).unwrap()
}

fn faults(job: &Job, step: &str, workflow: &Value) -> Vec<String> {
  let body = &workflow["jobs"][job.id];
  let name = format!("{} {} `{step}`", job.workflow, job.id);
  let Some(steps) = body["steps"].as_array() else { return vec![format!("{name}: no such job")] };
  let mut faults = vec![];
  match steps.iter().find(|candidate| candidate["name"] == step) {
    | Some(found) if found["continue-on-error"] == true => faults.push(format!("{name}: cannot fail the job")),
    | Some(_) => {},
    | None => faults.push(format!("{name}: no such step")),
  }
  let condition = body["if"].as_str().unwrap_or_default();
  let excludes_draft = condition.contains("!(github.event_name == 'pull_request' && github.event.pull_request.draft)");
  let only_merge_group = condition.contains("github.event_name == 'merge_group' &&");
  let excludes_merge_group = condition.contains("github.event_name != 'merge_group'");
  let selected = condition.contains("!= 'false'") || condition.contains("should_run == 'true'");
  let expected = [
    ("draft PR", !excludes_draft && !only_merge_group, job.draft_pr),
    ("ready PR", !only_merge_group, job.ready_pr),
    ("merge group", !excludes_merge_group, job.merge_group),
    ("selected by the change", selected, job.selected),
  ];
  for (event, in_workflow, in_table) in expected {
    if in_workflow != in_table {
      faults.push(format!("{name}: {event} is {in_workflow} in the workflow and {in_table} in the table"));
    }
  }
  faults
}

#[test]
fn every_listed_step_exists_and_runs_on_the_listed_events() {
  let mut workflows = BTreeMap::new();
  let mut found = vec![];
  for (job, step) in HEAVY_CHECKS.iter().flat_map(|check| check.ci) {
    let workflow = workflows.entry(job.workflow).or_insert_with(|| workflow(job.workflow));
    found.extend(faults(job, step, workflow));
  }
  assert!(found.is_empty(), "{found:#?}");
}

#[test]
fn a_wrong_step_event_or_job_is_named() {
  let ci = workflow("ci.yml");
  let (clippy, step) = HEAVY_CHECKS.iter().find(|check| check.name.starts_with("clippy")).unwrap().ci[0];
  assert_eq!(faults(&clippy, "gone", &ci), ["ci.yml check-lints `gone`: no such step"]);
  assert_eq!(faults(&Job { id: "gone", ..clippy }, step, &ci), ["ci.yml gone `cargo clippy`: no such job"]);
  assert_eq!(
    faults(&Job { merge_group: true, ..clippy }, step, &ci),
    ["ci.yml check-lints `cargo clippy`: merge group is false in the workflow and true in the table"]
  );
}

#[test]
fn a_check_without_a_ci_step_has_local_commands_and_no_other_check_has() {
  for check in HEAVY_CHECKS {
    assert_eq!(check.ci.is_empty(), !check.local.is_empty(), "{}", check.name);
  }
}
