// SPDX-License-Identifier: Apache-2.0
//! Compare the inventory of possibly skipped pull request jobs with Draft Ready's check names.
//! Compare optional checks by identity and required checks by identity and reviewed guard.
//! The scan follows local reusable workflows and leaves job and matrix expressions unevaluated.

use std::{
  collections::{BTreeMap, BTreeSet},
  error::Error,
};

use serde_json::{Map, Value};
use workflows_domain::{
  contract::draft_checks::{draft_checks, REQUIRED_CHECKS},
  draft_skip::{inventory_issues, DraftCheck, InventoryIssue, RequiredCheck, SkipCandidate},
};

use super::{local_reusable_workflow_target, Check};

const WORKFLOWS: &str = ".github/workflows";

#[derive(Debug, Eq, PartialEq)]
struct CheckIdentity<'a> {
  file:      &'a str,
  job:       &'a str,
  name:      String,
  workflow:  String,
  condition: Option<&'a str>,
  has_needs: bool,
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
  required: &[RequiredCheck<&str>],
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
    // Keep guarded required jobs in scope when their guard was removed entirely.
    let reviewed_guard =
      required.iter().any(|check| check.name == name && check.workflow == workflow && check.guard.is_some());
    if skipped.contains(id.as_str()) || reviewed_guard {
      out.push(CheckIdentity {
        file,
        job: id,
        name: name.clone(),
        workflow: workflow.to_owned(),
        condition: job["if"].as_str(),
        has_needs: job.get("needs").is_some(),
      });
    }
    // A skipped call creates only its own check. When it runs, the callee has its own `if`/`needs`
    // graph. In particular the skipped `Run CI / ignored-tests` never emits its children.
    if let Some(target) = job["uses"].as_str().and_then(local_reusable_workflow_target) {
      collect(docs, required, target, workflow, &format!("{name} / "), ancestors, out)?;
    }
  }
  ancestors.pop();
  Ok(())
}

fn candidates<'a>(
  docs: &'a BTreeMap<String, Value>,
  required: &[RequiredCheck<&str>],
) -> Result<Vec<CheckIdentity<'a>>, Box<dyn Error>> {
  let mut out = Vec::new();
  for (file, doc) in docs {
    if main_pull_request(&doc["on"]) {
      let path = format!("{WORKFLOWS}/{file}");
      // Preserve the root display name throughout nested calls. GitHub uses the path when unnamed.
      let workflow = doc["name"].as_str().unwrap_or(&path);
      collect(docs, required, file, workflow, "", &mut Vec::new(), &mut out)?;
    }
  }
  Ok(out)
}

fn check_registered(
  docs: &BTreeMap<String, Value>,
  required: &[RequiredCheck<&str>],
  checks: &[DraftCheck<'_>],
) -> Check {
  let checks_from_yaml = candidates(docs, required)?;
  let inventory: Vec<_> = checks_from_yaml
    .iter()
    .map(|check| {
      (check, SkipCandidate {
        name:      check.name.as_str(),
        workflow:  check.workflow.as_str(),
        condition: check.condition,
        has_needs: check.has_needs,
      })
    })
    .collect();
  let issues = inventory_issues(&inventory, required, checks);
  if issues.is_empty() {
    return Ok(());
  }
  let messages: Vec<_> = issues
    .into_iter()
    .map(|(check, issue)| {
      let detail = match issue {
        | InventoryIssue::Unregistered => "unregistered Draft Ready check",
        | InventoryIssue::RequiredMaySkip => "required Draft Ready check violates its reviewed `if` or `needs`",
      };
      format!(
        "{WORKFLOWS}/{} job `{}`: {detail} (`{}`, workflow `{}`)",
        check.file, check.job, check.name, check.workflow
      )
    })
    .collect();
  Err(format!(
    "{}\nRegister optional checks in tools/xtask/workflows-domain/src/contract/draft_checks.rs \
     and jobs deferred until Ready in READY_JOBS in tools/xtask/workflows-domain/src/contract.rs. \
     If a new check is skipped on the Draft run, ask a maintainer to mark the pull request Ready because Draft Ready uses main.",
    messages.join("\n"),
  ).into())
}

pub(super) fn check(docs: &BTreeMap<String, Value>) -> Check {
  check_registered(docs, REQUIRED_CHECKS, &draft_checks().collect::<Vec<_>>())
}

#[cfg(test)]
#[path = "draft_skip_test.rs"]
mod tests;
