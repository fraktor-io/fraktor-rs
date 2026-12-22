// SPDX-License-Identifier: Apache-2.0
//! Compare the inventory of possibly skipped pull request jobs with Draft Ready's check names.
//! This checks identity and origin. It cannot tell whether a known job skips outside the conditions
//! Draft Ready permits. Job conditions and matrix expressions are left unevaluated. The scan
//! follows reusable workflows in the repository and keeps unfamiliar branch patterns in scope.

use std::{
  collections::{BTreeMap, BTreeSet},
  error::Error,
};

use serde_json::{Map, Value};
use workflows_domain::{
  contract::draft_checks::draft_checks,
  draft_skip::{is_registered, DraftCheck},
};

use super::{local_reusable_workflow_target, Check};

const WORKFLOWS: &str = ".github/workflows";

#[derive(Debug, Eq, PartialEq)]
struct CheckIdentity<'a> {
  file:     &'a str,
  job:      &'a str,
  name:     String,
  workflow: String,
}

fn targets_main(event: &Value) -> bool {
  if event["branches-ignore"].as_array().is_some_and(|patterns| patterns.iter().any(|p| p == "main")) {
    return false;
  }
  let Some(patterns) = event["branches"].as_array() else { return true };
  // Literal filters can prove exclusion. Keep a workflow in scope when a positive glob may match.
  patterns.iter().filter_map(Value::as_str).fold(false, |included, pattern| match pattern {
    | "main" => true,
    | "!main" => false,
    | pattern if !pattern.starts_with('!') && pattern.contains(['*', '?', '+', '[', '\\']) => true,
    | _ => included,
  })
}

fn main_pull_request(on: &Value) -> bool {
  if let Some(event) = on.get("pull_request") {
    return targets_main(event);
  }
  on == "pull_request" || on.as_array().is_some_and(|events| events.iter().any(|event| event == "pull_request"))
}

fn depends_on_skipped(needs: &Value, skipped: &BTreeSet<&str>) -> bool {
  needs.as_str().is_some_and(|need| skipped.contains(need))
    || needs.as_array().is_some_and(|needs| needs.iter().filter_map(Value::as_str).any(|need| skipped.contains(need)))
}

fn possibly_skipped(jobs: &Map<String, Value>) -> BTreeSet<&str> {
  let mut skipped: BTreeSet<_> =
    jobs.iter().filter(|(_, job)| job.get("if").is_some()).map(|(id, _)| id.as_str()).collect();
  loop {
    let before = skipped.len();
    let inherited: Vec<_> = jobs
      .iter()
      .filter(|(id, job)| !skipped.contains(id.as_str()) && depends_on_skipped(&job["needs"], &skipped))
      .map(|(id, _)| id.as_str())
      .collect();
    skipped.extend(inherited);
    if skipped.len() == before {
      return skipped;
    }
  }
}

fn collect<'a>(
  docs: &'a BTreeMap<String, Value>,
  file: &'a str,
  workflow: &str,
  prefix: &str,
  ancestors: &mut Vec<&'a str>,
  out: &mut Vec<CheckIdentity<'a>>,
) -> Check {
  if ancestors.contains(&file) {
    return Err(format!("{WORKFLOWS}/{file}: reusable workflow call cycle under `{workflow}`").into());
  }
  let doc =
    docs.get(file).ok_or_else(|| format!("{WORKFLOWS}/{file}: missing reusable workflow under `{workflow}`"))?;
  let Some(jobs) = doc["jobs"].as_object() else { return Ok(()) };
  let skipped = possibly_skipped(jobs);
  ancestors.push(file);
  for (id, job) in jobs {
    let label = job["name"].as_str().unwrap_or(id);
    let name = format!("{prefix}{label}");
    if skipped.contains(id.as_str()) {
      out.push(CheckIdentity { file, job: id, name: name.clone(), workflow: workflow.to_owned() });
    }
    // A skipped call creates only its own check. When it runs, the callee has its own `if`/`needs`
    // graph. In particular the skipped `Run CI / ignored-tests` never emits its children.
    if let Some(target) = job["uses"].as_str().and_then(local_reusable_workflow_target) {
      collect(docs, target, workflow, &format!("{name} / "), ancestors, out)?;
    }
  }
  ancestors.pop();
  Ok(())
}

fn candidates(docs: &BTreeMap<String, Value>) -> Result<Vec<CheckIdentity<'_>>, Box<dyn Error>> {
  let mut out = Vec::new();
  for (file, doc) in docs {
    if main_pull_request(&doc["on"]) {
      let path = format!("{WORKFLOWS}/{file}");
      // Preserve the root display name throughout nested calls. GitHub uses the path when unnamed.
      let workflow = doc["name"].as_str().unwrap_or(&path);
      collect(docs, file, workflow, "", &mut Vec::new(), &mut out)?;
    }
  }
  Ok(out)
}

fn check_registered(docs: &BTreeMap<String, Value>, checks: &[DraftCheck<'_>]) -> Check {
  let missing: Vec<_> = candidates(docs)?
    .into_iter()
    .filter(|check| !is_registered(&check.name, &check.workflow, checks))
    .map(|check| {
      format!(
        "{WORKFLOWS}/{} job `{}`: unregistered Draft Ready check (`{}`, workflow `{}`)",
        check.file, check.job, check.name, check.workflow
      )
    })
    .collect();
  if missing.is_empty() {
    return Ok(());
  }
  Err(format!(
    "{}\nRegister each pair and its policy in tools/xtask/workflows-domain/src/contract/draft_checks.rs. \
     Mark this pull request Ready manually if the new check is skipped on its Draft run, because Draft Ready uses main.",
    missing.join("\n"),
  ).into())
}

pub(super) fn check(docs: &BTreeMap<String, Value>) -> Check {
  check_registered(docs, &draft_checks().collect::<Vec<_>>())
}

#[cfg(test)]
#[path = "draft_skip_test.rs"]
mod tests;
