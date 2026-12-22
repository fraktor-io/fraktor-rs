// SPDX-License-Identifier: Apache-2.0
//! Invariant 1 enforcement for scheduled heavy CI workflows (#2189).
//!
//! Scans every `.github/workflows/*.yml`, parses the union of all cron expressions for each
//! classified heavy scheduled workflow into `WeekSchedule`, delegates the 180-minute weekly
//! interval check to `workflows_domain::cadence::check_week_cadence`, rejects unclassified
//! scheduled workflows that transitively reach a self-hosted pool, rejects unauthorized
//! dispatches of the heavy workflows from outside `heavy-dispatch.yml`, and verifies that
//! `quint-verify.yml`'s `github.event.schedule` guards match `contract.rs`.

use std::{
  collections::{BTreeMap, BTreeSet},
  error::Error,
  fmt, fs,
  path::Path,
};

use serde_json::Value;
use workflows_domain::{
  cadence::{check_week_cadence, CadenceFault, DaySchedule, WeekSchedule, DAYS_PER_WEEK, MAX_DAILY_SLOTS},
  contract::{QUINT_VERIFY_FULL_SCHEDULE, QUINT_VERIFY_HOURLY_SCHEDULES},
};

use super::Check;

pub(crate) const HEAVY_SCHEDULED_WORKFLOWS: [&str; 3] = ["ci.yml", "lean-verify.yml", "quint-verify.yml"];
const ALLOWED_HEAVY_DISPATCHER: &str = "heavy-dispatch.yml";

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct CadenceError {
  pub(crate) workflow: String,
  pub(crate) fault:    CadenceFault,
  pub(crate) detail:   String,
}

impl fmt::Display for CadenceError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{}: {:?}: {}", self.workflow, self.fault, self.detail)
  }
}

impl Error for CadenceError {}

fn parse_u16_strict(raw: &str) -> Result<u16, CadenceFault> {
  if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
    return Err(CadenceFault::UnparseableCron);
  }
  raw.parse::<u16>().map_err(|_| CadenceFault::UnparseableCron)
}

fn parse_cron_item(
  item: &str,
  min: u16,
  max: u16,
  wrap_seven: bool,
  out: &mut BTreeSet<u16>,
) -> Result<(), CadenceFault> {
  if item.is_empty() {
    return Err(CadenceFault::UnparseableCron);
  }
  let (range_part, step) = match item.split_once('/') {
    | Some((left, step_raw)) => {
      let s = parse_u16_strict(step_raw)?;
      if s == 0 {
        return Err(CadenceFault::UnparseableCron);
      }
      (left, s)
    },
    | None => (item, 1),
  };
  let (start, end) = if range_part == "*" {
    (min, if wrap_seven { 6 } else { max })
  } else if let Some((lo_raw, hi_raw)) = range_part.split_once('-') {
    let lo = parse_u16_strict(lo_raw)?;
    let hi = parse_u16_strict(hi_raw)?;
    if lo < min || hi > max || lo > hi {
      return Err(CadenceFault::UnparseableCron);
    }
    (lo, hi)
  } else {
    if item.contains('/') {
      return Err(CadenceFault::UnparseableCron);
    }
    let val = parse_u16_strict(range_part)?;
    if val < min || val > max {
      return Err(CadenceFault::UnparseableCron);
    }
    (val, val)
  };
  let mut cur = start;
  while cur <= end {
    let normalized = if wrap_seven && cur == 7 { 0 } else { cur };
    out.insert(normalized);
    match cur.checked_add(step) {
      | Some(next) => cur = next,
      | None => break,
    }
  }
  Ok(())
}

fn parse_cron_field(field: &str, min: u16, max: u16, wrap_seven: bool) -> Result<Vec<u16>, CadenceFault> {
  if field.is_empty() {
    return Err(CadenceFault::UnparseableCron);
  }
  let mut values = BTreeSet::new();
  for item in field.split(',') {
    parse_cron_item(item, min, max, wrap_seven, &mut values)?;
  }
  if values.is_empty() {
    return Err(CadenceFault::UnparseableCron);
  }
  Ok(values.into_iter().collect())
}

/// Parses a slice of 5-field cron expressions into the 7-day `WeekSchedule` union.
pub(crate) fn parse_crons_to_week(crons: &[String]) -> Result<WeekSchedule, CadenceFault> {
  let mut day_sets: [BTreeSet<u16>; DAYS_PER_WEEK] = std::array::from_fn(|_| BTreeSet::new());
  for cron in crons {
    let fields: Vec<&str> = cron.split_whitespace().collect();
    if fields.len() != 5 {
      return Err(CadenceFault::UnparseableCron);
    }
    if fields[2] != "*" || fields[3] != "*" {
      return Err(CadenceFault::UnparseableCron);
    }
    let minutes = parse_cron_field(fields[0], 0, 59, false)?;
    let hours = parse_cron_field(fields[1], 0, 23, false)?;
    let dows = parse_cron_field(fields[4], 0, 7, true)?;
    for dow in dows {
      let day_idx = usize::from(dow);
      for &hour in &hours {
        for &minute in &minutes {
          day_sets[day_idx].insert(hour * 60 + minute);
        }
      }
    }
  }
  let mut days = [DaySchedule::EMPTY; DAYS_PER_WEEK];
  for (day_idx, set) in day_sets.into_iter().enumerate() {
    if set.len() > MAX_DAILY_SLOTS {
      days[day_idx] = DaySchedule { count: MAX_DAILY_SLOTS, overflow: true, minutes: [0; MAX_DAILY_SLOTS] };
    } else {
      let mut minutes = [0u16; MAX_DAILY_SLOTS];
      for (slot_idx, minute) in set.iter().copied().enumerate() {
        minutes[slot_idx] = minute;
      }
      days[day_idx] = DaySchedule { count: set.len(), overflow: false, minutes };
    }
  }
  Ok(WeekSchedule { days })
}

fn local_reusable_workflow_target(uses: &str) -> Option<&str> {
  let trimmed = uses.trim();
  let rest = trimmed.strip_prefix("./.github/workflows/")?;
  let file = rest.split('@').next().unwrap_or(rest);
  if file.is_empty() || file.contains('/') {
    None
  } else {
    Some(file)
  }
}

fn uses_self_hosted_transitively(name: &str, docs: &BTreeMap<String, Value>, visited: &mut BTreeSet<String>) -> bool {
  if !visited.insert(name.to_owned()) {
    return false;
  }
  let Some(doc) = docs.get(name) else {
    return true;
  };
  for job in doc["jobs"].as_object().into_iter().flatten().map(|(_, job)| job) {
    if !crate::workflow_route::job_uses_hosted_runner_only(job) {
      return true;
    }
    if let Some(uses) = job.get("uses").and_then(Value::as_str) {
      if let Some(target) = local_reusable_workflow_target(uses) {
        if !docs.contains_key(target) || uses_self_hosted_transitively(target, docs, visited) {
          return true;
        }
      }
    }
  }
  false
}

fn schedule_crons(workflow: &str, doc: &Value) -> Result<Option<Vec<String>>, CadenceError> {
  let Some(schedule) = doc["on"].get("schedule") else {
    return Ok(None);
  };
  let Some(entries) = schedule.as_array() else {
    return Err(CadenceError {
      workflow: workflow.to_owned(),
      fault:    CadenceFault::UnparseableCron,
      detail:   "on.schedule is not a sequence".to_owned(),
    });
  };
  let mut crons = Vec::with_capacity(entries.len());
  for entry in entries {
    let Some(cron) = entry.get("cron").and_then(Value::as_str) else {
      return Err(CadenceError {
        workflow: workflow.to_owned(),
        fault:    CadenceFault::UnparseableCron,
        detail:   "on.schedule entry is missing a string cron field".to_owned(),
      });
    };
    crons.push(cron.to_owned());
  }
  Ok(Some(crons))
}

fn line_dispatches_heavy(line: &str) -> Option<&'static str> {
  let trimmed = line.trim();
  if trimmed.is_empty() || trimmed.starts_with('#') {
    return None;
  }
  let is_gh_run = trimmed.contains("gh workflow run");
  let is_dispatch_api = trimmed.contains("/actions/workflows/") && trimmed.contains("/dispatches");
  if !is_gh_run && !is_dispatch_api {
    return None;
  }
  HEAVY_SCHEDULED_WORKFLOWS.into_iter().find(|target| trimmed.contains(target))
}

fn check_no_unauthorized_dispatch(name: &str, doc: &Value) -> Result<(), CadenceError> {
  if name == ALLOWED_HEAVY_DISPATCHER {
    return Ok(());
  }
  for (job_id, job) in doc["jobs"].as_object().into_iter().flatten() {
    for step in job["steps"].as_array().into_iter().flatten() {
      if let Some(run) = step.get("run").and_then(Value::as_str) {
        for line in run.lines() {
          if let Some(target) = line_dispatches_heavy(line) {
            return Err(CadenceError {
              workflow: name.to_owned(),
              fault:    CadenceFault::UnauthorizedHeavyDispatch,
              detail:   format!("job `{job_id}` dispatches `{target}`; only `{ALLOWED_HEAVY_DISPATCHER}` may (#2189)"),
            });
          }
        }
      }
    }
  }
  Ok(())
}

fn check_quint_schedule_guards(doc: &Value) -> Result<(), CadenceError> {
  let make_err = |detail: &str| CadenceError {
    workflow: "quint-verify.yml".to_owned(),
    fault:    CadenceFault::UnparseableCron,
    detail:   detail.to_owned(),
  };
  let full_clause = format!("github.event.schedule == '{QUINT_VERIFY_FULL_SCHEDULE}'");
  let hourly_clauses: Vec<String> =
    QUINT_VERIFY_HOURLY_SCHEDULES.iter().map(|c| format!("github.event.schedule == '{c}'")).collect();
  let group = doc["concurrency"]["group"].as_str().unwrap_or("");
  if !group.contains(&full_clause) {
    return Err(make_err("concurrency.group must match QUINT_VERIFY_FULL_SCHEDULE (#2189)"));
  }
  let full_if = doc["jobs"]["quint-full-specs"]["if"].as_str().unwrap_or("");
  if !full_if.contains(&full_clause) {
    return Err(make_err("jobs.quint-full-specs.if must match QUINT_VERIFY_FULL_SCHEDULE (#2189)"));
  }
  for job_id in ["schedule-gate", "quint-verify-hourly"] {
    let cond = doc["jobs"][job_id]["if"].as_str().unwrap_or("");
    if !hourly_clauses.iter().all(|clause| cond.contains(clause)) {
      return Err(make_err(&format!(
        "jobs.{job_id}.if must match every cron in QUINT_VERIFY_HOURLY_SCHEDULES (#2189)"
      )));
    }
  }
  Ok(())
}

fn load_workflows(workflows_dir: &Path) -> Result<BTreeMap<String, Value>, Box<dyn Error>> {
  let mut docs = BTreeMap::new();
  for entry in fs::read_dir(workflows_dir)? {
    let path = entry?.path();
    let Some(ext) = path.extension().and_then(|e| e.to_str()) else { continue };
    if ext != "yml" && ext != "yaml" {
      continue;
    }
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else { continue };
    let doc: Value = pr_signal_yaml::parse(&fs::read(&path)?)?;
    docs.insert(name.to_owned(), doc);
  }
  Ok(docs)
}

pub(crate) fn check_in_dir(workflows_dir: &Path) -> Result<(), CadenceError> {
  let docs = load_workflows(workflows_dir).map_err(|e| CadenceError {
    workflow: workflows_dir.display().to_string(),
    fault:    CadenceFault::UnparseableCron,
    detail:   e.to_string(),
  })?;
  for (name, doc) in &docs {
    check_no_unauthorized_dispatch(name, doc)?;
    let has_schedule = doc["on"].get("schedule").is_some();
    if has_schedule && !HEAVY_SCHEDULED_WORKFLOWS.contains(&name.as_str()) {
      let mut visited = BTreeSet::new();
      if uses_self_hosted_transitively(name, &docs, &mut visited) {
        return Err(CadenceError {
          workflow: name.clone(),
          fault:    CadenceFault::UnclassifiedScheduledHeavy,
          detail:   "scheduled workflow reaches a self-hosted runner pool without classification (#2189)".to_owned(),
        });
      }
    }
  }
  for heavy in HEAVY_SCHEDULED_WORKFLOWS {
    let doc = docs.get(heavy).ok_or_else(|| CadenceError {
      workflow: heavy.to_owned(),
      fault:    CadenceFault::EmptySchedule,
      detail:   "missing classified heavy workflow file (#2189)".to_owned(),
    })?;
    let crons = schedule_crons(heavy, doc)?.unwrap_or_default();
    let week = parse_crons_to_week(&crons).map_err(|fault| CadenceError {
      workflow: heavy.to_owned(),
      fault,
      detail: format!("cron schedule `{crons:?}` cannot be parsed (#2189)"),
    })?;
    if let Some(fault) = check_week_cadence(&week) {
      return Err(CadenceError {
        workflow: heavy.to_owned(),
        fault,
        detail: format!("cron schedule `{crons:?}` violates minimum 180-minute interval (#2189)"),
      });
    }
  }
  if let Some(quint_doc) = docs.get("quint-verify.yml") {
    check_quint_schedule_guards(quint_doc)?;
  }
  Ok(())
}

pub(crate) fn check() -> Check {
  check_in_dir(Path::new(".github/workflows")).map_err(Into::into)
}

#[cfg(test)]
#[path = "cadence_test.rs"]
mod tests;
