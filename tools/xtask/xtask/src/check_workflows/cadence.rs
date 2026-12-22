// SPDX-License-Identifier: Apache-2.0
//! Invariant 1 enforcement for scheduled heavy CI workflows (#2189).
//!
//! Scans every `.github/workflows/*.yml`, parses the union of all cron expressions for each
//! classified heavy scheduled workflow into `WeekSchedule`, delegates the 180-minute weekly
//! interval check to `workflows_domain::cadence::check_week_cadence`, rejects unclassified
//! `schedule` or `workflow_run` workflows that transitively reach a runner outside the
//! GitHub-hosted allowlist, enforces the `actions: write` / GitHub App token permission allowlist,
//! pins the allowed `on:` triggers of the three heavy workflows, and verifies exact equality of
//! `quint-verify.yml`'s `github.event.schedule` guards against `contract.rs`.

use std::{
  collections::{BTreeMap, BTreeSet},
  error::Error,
  fmt, fs,
  path::Path,
};

use serde_json::Value;
use workflows_domain::{
  cadence::{check_week_cadence, CadenceFault, DaySchedule, WeekSchedule, DAYS_PER_WEEK, MAX_DAILY_SLOTS},
  contract::{QUINT_VERIFY_FULL_SCHEDULE, QUINT_VERIFY_HOURLY_IF, QUINT_VERIFY_HOURLY_SCHEDULES},
};

use super::Check;

const HEAVY_SCHEDULED_WORKFLOWS: [&str; 3] = ["ci.yml", "lean-verify.yml", "quint-verify.yml"];

const ALLOWED_ACTIONS_WRITE_JOBS: [(&str, &str); 4] = [
  ("heavy-dispatch.yml", "dispatch"),
  ("heavy-dispatch.yml", "notify-quint"),
  ("heavy-dispatch.yml", "notify-ci"),
  ("merge-group-sweep.yml", "sweep"),
];

const PINNED_ALLOWED_TRIGGERS: [(&str, &[&str]); 4] = [
  ("ci.yml", &["pull_request", "schedule", "workflow_call", "workflow_dispatch"]),
  ("lean-verify.yml", &["merge_group", "pull_request", "schedule", "workflow_dispatch"]),
  ("quint-verify.yml", &["schedule", "workflow_dispatch"]),
  ("merge-group-sweep.yml", &["merge_group"]),
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CadenceCheckFault {
  /// Domain-level weekly interval violation from `workflows_domain::cadence::check_week_cadence`.
  Domain(CadenceFault),
  /// A cron expression cannot be parsed or a `schedule` entry carries a key other than `cron`.
  UnparseableCron,
  /// A `schedule` or `workflow_run` workflow reaches a runner outside the GitHub-hosted allowlist
  /// without being classified as a heavy scheduled workflow.
  UnclassifiedScheduledHeavy,
  /// Missing top-level `permissions`, unauthorized `actions: write` / `write-all`, or an
  /// `actions/create-github-app-token` step without explicit `permission-*` or with
  /// `permission-actions: write`.
  UnauthorizedHeavyDispatch,
  /// One of the three heavy workflows declares a trigger outside its allowed `on:` keys.
  InvalidHeavyTriggers,
  /// `quint-verify.yml`'s `github.event.schedule` guards do not exactly match `contract.rs`.
  QuintScheduleGuardMismatch,
  /// A classified heavy workflow file is missing.
  MissingWorkflow,
  /// Failed to read or parse workflow YAML files.
  IoError,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct CadenceError {
  pub(crate) workflow: String,
  pub(crate) fault:    CadenceCheckFault,
  pub(crate) detail:   String,
}

impl fmt::Display for CadenceError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{}: {:?}: {}", self.workflow, self.fault, self.detail)
  }
}

impl Error for CadenceError {}

fn domain_fault_detail(fault: CadenceFault, crons: &[String]) -> String {
  match fault {
    | CadenceFault::EmptySchedule => {
      format!("cron schedule `{crons:?}` has zero scheduled runs across the week (#2189)")
    },
    | CadenceFault::InvalidMinute => format!("cron schedule `{crons:?}` contains a minute outside 0..1440 (#2189)"),
    | CadenceFault::UnsortedOrDuplicate => {
      format!("cron schedule `{crons:?}` has multiple crons firing at the same weekday and minute (#2189)")
    },
    | CadenceFault::TooFrequent => {
      format!("cron schedule `{crons:?}` has two runs on the same day closer than 180 minutes (#2189)")
    },
    | CadenceFault::WrapAroundTooClose => {
      format!("cron schedule `{crons:?}` has adjacent days closer than 180 minutes across midnight (#2189)")
    },
  }
}

fn parse_u16_strict(raw: &str) -> Result<u16, CadenceCheckFault> {
  if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
    return Err(CadenceCheckFault::UnparseableCron);
  }
  raw.parse::<u16>().map_err(|_| CadenceCheckFault::UnparseableCron)
}

fn parse_cron_item(
  item: &str,
  min: u16,
  max: u16,
  wrap_seven: bool,
  out: &mut BTreeSet<u16>,
) -> Result<(), CadenceCheckFault> {
  if item.is_empty() {
    return Err(CadenceCheckFault::UnparseableCron);
  }
  let (range_part, step) = match item.split_once('/') {
    | Some((left, step_raw)) => {
      let s = parse_u16_strict(step_raw)?;
      if s == 0 {
        return Err(CadenceCheckFault::UnparseableCron);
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
      return Err(CadenceCheckFault::UnparseableCron);
    }
    (lo, hi)
  } else {
    if item.contains('/') {
      return Err(CadenceCheckFault::UnparseableCron);
    }
    let val = parse_u16_strict(range_part)?;
    if val < min || val > max {
      return Err(CadenceCheckFault::UnparseableCron);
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

fn parse_cron_field(field: &str, min: u16, max: u16, wrap_seven: bool) -> Result<Vec<u16>, CadenceCheckFault> {
  if field.is_empty() {
    return Err(CadenceCheckFault::UnparseableCron);
  }
  let mut values = BTreeSet::new();
  for item in field.split(',') {
    parse_cron_item(item, min, max, wrap_seven, &mut values)?;
  }
  if values.is_empty() {
    return Err(CadenceCheckFault::UnparseableCron);
  }
  Ok(values.into_iter().collect())
}

/// Parses a slice of 5-field cron expressions into a 7-day `WeekSchedule`.
/// Duplicates inside a single cron (`0,0`) collapse to one firing; duplicates across separate
/// crons are preserved in sorted order so `workflows_domain::cadence::check_week_cadence` rejects
/// them with `CadenceFault::UnsortedOrDuplicate` (and days with more than 8 total firings set
/// `overflow = true` so the domain rejects them with `CadenceFault::TooFrequent`).
pub(crate) fn parse_crons_to_week(crons: &[String]) -> Result<WeekSchedule, CadenceCheckFault> {
  let mut day_vecs: [Vec<u16>; DAYS_PER_WEEK] = std::array::from_fn(|_| Vec::new());
  for cron in crons {
    let fields: Vec<&str> = cron.split_whitespace().collect();
    if fields.len() != 5 || fields[2] != "*" || fields[3] != "*" {
      return Err(CadenceCheckFault::UnparseableCron);
    }
    let minutes = parse_cron_field(fields[0], 0, 59, false)?;
    let hours = parse_cron_field(fields[1], 0, 23, false)?;
    let dows = parse_cron_field(fields[4], 0, 7, true)?;
    let mut single_cron_days: [BTreeSet<u16>; DAYS_PER_WEEK] = std::array::from_fn(|_| BTreeSet::new());
    for dow in dows {
      let day_idx = usize::from(dow);
      for &hour in &hours {
        for &minute in &minutes {
          single_cron_days[day_idx].insert(hour * 60 + minute);
        }
      }
    }
    for (day_idx, set) in single_cron_days.into_iter().enumerate() {
      day_vecs[day_idx].extend(set);
    }
  }
  let mut days = [DaySchedule::EMPTY; DAYS_PER_WEEK];
  for (day_idx, mut vec) in day_vecs.into_iter().enumerate() {
    vec.sort_unstable();
    if vec.len() > MAX_DAILY_SLOTS {
      days[day_idx] = DaySchedule { count: MAX_DAILY_SLOTS, overflow: true, minutes: [0; MAX_DAILY_SLOTS] };
    } else {
      let mut minutes = [0u16; MAX_DAILY_SLOTS];
      for (slot_idx, minute) in vec.iter().copied().enumerate() {
        minutes[slot_idx] = minute;
      }
      days[day_idx] = DaySchedule { count: vec.len(), overflow: false, minutes };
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

fn reaches_non_allowlisted_runner(name: &str, docs: &BTreeMap<String, Value>, visited: &mut BTreeSet<String>) -> bool {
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
      let Some(target) = local_reusable_workflow_target(uses) else {
        return true;
      };
      if !docs.contains_key(target) || reaches_non_allowlisted_runner(target, docs, visited) {
        return true;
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
      fault:    CadenceCheckFault::UnparseableCron,
      detail:   "on.schedule is not a sequence".to_owned(),
    });
  };
  let mut crons = Vec::with_capacity(entries.len());
  for entry in entries {
    let Some(map) = entry.as_object() else {
      return Err(CadenceError {
        workflow: workflow.to_owned(),
        fault:    CadenceCheckFault::UnparseableCron,
        detail:   "on.schedule entry is not a mapping".to_owned(),
      });
    };
    if map.len() != 1 || !map.contains_key("cron") {
      return Err(CadenceError {
        workflow: workflow.to_owned(),
        fault:    CadenceCheckFault::UnparseableCron,
        detail:   "on.schedule entry must contain only the `cron` key (no `timezone` or extra keys) (#2189)".to_owned(),
      });
    }
    let Some(cron) = map.get("cron").and_then(Value::as_str) else {
      return Err(CadenceError {
        workflow: workflow.to_owned(),
        fault:    CadenceCheckFault::UnparseableCron,
        detail:   "on.schedule entry is missing a string cron field".to_owned(),
      });
    };
    crons.push(cron.to_owned());
  }
  Ok(Some(crons))
}

fn permissions_grant_actions_write(perms: &Value) -> bool {
  match perms {
    | Value::String(s) => s.eq_ignore_ascii_case("write-all"),
    | Value::Object(map) => map.get("actions").and_then(Value::as_str).is_some_and(|v| v.eq_ignore_ascii_case("write")),
    | _ => false,
  }
}

fn is_create_github_app_token(uses: &str) -> bool {
  let trimmed = uses.trim();
  let path = trimmed.split_once('@').map_or(trimmed, |(name, _)| name);
  let mut parts = path.split(['/', '\\']).filter(|s| !s.is_empty());
  matches!(
    (parts.next(), parts.next()),
    (Some(owner), Some(repo))
      if owner.eq_ignore_ascii_case("actions") && repo.eq_ignore_ascii_case("create-github-app-token")
  )
}

fn is_local_step_uses(uses: &str) -> bool {
  let trimmed = uses.trim();
  trimmed.starts_with("./") || trimmed.starts_with(".\\")
}

fn is_allowed_local_step_action(uses: &str) -> bool {
  let trimmed = uses.trim();
  if trimmed.contains('\\') {
    return false;
  }
  let Some(rest) = trimmed.strip_prefix("./.github/actions/") else {
    return false;
  };
  !rest.is_empty() && !rest.split('/').any(|seg| seg.is_empty() || seg == "." || seg == "..")
}

fn check_local_step_action(workflow: &str, scope: &str, step: &Value) -> Result<(), CadenceError> {
  let Some(uses) = step.get("uses").and_then(Value::as_str) else {
    return Ok(());
  };
  if is_local_step_uses(uses) && !is_allowed_local_step_action(uses) {
    return Err(CadenceError {
      workflow: workflow.to_owned(),
      fault:    CadenceCheckFault::UnauthorizedHeavyDispatch,
      detail:   format!("{scope} uses local action `{uses}` outside `./.github/actions/` (#2189)"),
    });
  }
  Ok(())
}

fn check_env_permission_actions(workflow: &str, scope: &str, env: Option<&Value>) -> Result<(), CadenceError> {
  let Some(env_map) = env.and_then(Value::as_object) else {
    return Ok(());
  };
  for (k, v) in env_map {
    if k.eq_ignore_ascii_case("INPUT_PERMISSION-ACTIONS") && v.as_str() != Some("read") {
      return Err(CadenceError {
        workflow: workflow.to_owned(),
        fault:    CadenceCheckFault::UnauthorizedHeavyDispatch,
        detail:   format!("{scope} sets `INPUT_PERMISSION-ACTIONS` to a value other than literal `read` (#2189)"),
      });
    }
  }
  Ok(())
}

fn check_app_token_step(workflow: &str, job_id: &str, step: &Value) -> Result<(), CadenceError> {
  let Some(uses) = step.get("uses").and_then(Value::as_str) else {
    return Ok(());
  };
  if !is_create_github_app_token(uses) {
    return Ok(());
  }
  let mut has_explicit_permission = false;
  if let Some(with) = step.get("with").and_then(Value::as_object) {
    for (k, v) in with {
      if k.to_ascii_lowercase().starts_with("permission-") {
        has_explicit_permission = true;
        if k.eq_ignore_ascii_case("permission-actions") && v.as_str() != Some("read") {
          return Err(CadenceError {
            workflow: workflow.to_owned(),
            fault:    CadenceCheckFault::UnauthorizedHeavyDispatch,
            detail:   format!(
              "job `{job_id}` sets `permission-actions` to a value other than literal `read` on GitHub App token (#2189)"
            ),
          });
        }
      }
    }
  }
  if let Some(env_map) = step.get("env").and_then(Value::as_object) {
    for (k, v) in env_map {
      if k.to_ascii_uppercase().starts_with("INPUT_PERMISSION-") {
        has_explicit_permission = true;
        if k.eq_ignore_ascii_case("INPUT_PERMISSION-ACTIONS") && v.as_str() != Some("read") {
          return Err(CadenceError {
            workflow: workflow.to_owned(),
            fault:    CadenceCheckFault::UnauthorizedHeavyDispatch,
            detail:   format!(
              "job `{job_id}` sets `INPUT_PERMISSION-ACTIONS` to a value other than literal `read` on GitHub App token (#2189)"
            ),
          });
        }
      }
    }
  }
  if !has_explicit_permission {
    return Err(CadenceError {
      workflow: workflow.to_owned(),
      fault:    CadenceCheckFault::UnauthorizedHeavyDispatch,
      detail:   format!(
        "job `{job_id}` uses `actions/create-github-app-token` without explicit `permission-*` scope (#2189)"
      ),
    });
  }
  Ok(())
}

fn collect_composite_action_files(dir: &Path, out: &mut Vec<std::path::PathBuf>) -> Result<(), std::io::Error> {
  if !dir.is_dir() {
    return Ok(());
  }
  let mut entries: Vec<_> = fs::read_dir(dir)?.collect::<Result<Vec<_>, _>>()?;
  entries.sort_by_key(|e| e.path());
  for entry in entries {
    let path = entry.path();
    if path.is_dir() {
      collect_composite_action_files(&path, out)?;
    } else if matches!(path.file_name().and_then(|n| n.to_str()), Some("action.yml" | "action.yaml")) {
      out.push(path);
    }
  }
  Ok(())
}

fn check_composite_actions_in_dir(actions_dir: &Path) -> Result<(), CadenceError> {
  let mut files = Vec::new();
  collect_composite_action_files(actions_dir, &mut files).map_err(|e| CadenceError {
    workflow: actions_dir.display().to_string(),
    fault:    CadenceCheckFault::IoError,
    detail:   e.to_string(),
  })?;
  for path in files {
    let rel = path.strip_prefix(actions_dir).unwrap_or(&path).display().to_string();
    let label = format!("actions/{rel}");
    let raw = fs::read(&path).map_err(|e| CadenceError {
      workflow: label.clone(),
      fault:    CadenceCheckFault::IoError,
      detail:   e.to_string(),
    })?;
    let doc: Value = pr_signal_yaml::parse(&raw).map_err(|e| CadenceError {
      workflow: label.clone(),
      fault:    CadenceCheckFault::IoError,
      detail:   e.to_string(),
    })?;
    for step in doc["runs"]["steps"].as_array().into_iter().flatten() {
      check_local_step_action(&label, "composite action", step)?;
      if step.get("uses").and_then(Value::as_str).is_some_and(is_create_github_app_token) {
        return Err(CadenceError {
          workflow: label,
          fault:    CadenceCheckFault::UnauthorizedHeavyDispatch,
          detail:   "local composite action must not invoke `actions/create-github-app-token` (#2189)".to_owned(),
        });
      }
    }
  }
  Ok(())
}

fn check_dispatch_permissions(name: &str, doc: &Value) -> Result<(), CadenceError> {
  let Some(top_perms) = doc.get("permissions") else {
    return Err(CadenceError {
      workflow: name.to_owned(),
      fault:    CadenceCheckFault::UnauthorizedHeavyDispatch,
      detail:   "workflow must declare top-level `permissions:` (#2189)".to_owned(),
    });
  };
  if permissions_grant_actions_write(top_perms) {
    return Err(CadenceError {
      workflow: name.to_owned(),
      fault:    CadenceCheckFault::UnauthorizedHeavyDispatch,
      detail:   "top-level `permissions` must not grant `actions: write` or `write-all` (#2189)".to_owned(),
    });
  }
  check_env_permission_actions(name, "workflow env", doc.get("env"))?;
  for (job_id, job) in doc["jobs"].as_object().into_iter().flatten() {
    check_env_permission_actions(name, &format!("job `{job_id}` env"), job.get("env"))?;
    if let Some(job_perms) = job.get("permissions") {
      if job_perms.as_str().is_some_and(|s| s.eq_ignore_ascii_case("write-all")) {
        return Err(CadenceError {
          workflow: name.to_owned(),
          fault:    CadenceCheckFault::UnauthorizedHeavyDispatch,
          detail:   format!("job `{job_id}` must not grant `write-all` (#2189)"),
        });
      }
      if permissions_grant_actions_write(job_perms) && !ALLOWED_ACTIONS_WRITE_JOBS.contains(&(name, job_id.as_str())) {
        return Err(CadenceError {
          workflow: name.to_owned(),
          fault:    CadenceCheckFault::UnauthorizedHeavyDispatch,
          detail:   format!("job `{job_id}` grants `actions: write` outside the allowed dispatch jobs (#2189)"),
        });
      }
    }
    for step in job["steps"].as_array().into_iter().flatten() {
      check_local_step_action(name, &format!("job `{job_id}`"), step)?;
      check_app_token_step(name, job_id, step)?;
    }
  }
  Ok(())
}

fn check_pinned_triggers(workflow: &str, doc: &Value) -> Result<(), CadenceError> {
  let Some(&(_, allowed)) = PINNED_ALLOWED_TRIGGERS.iter().find(|(name, _)| *name == workflow) else {
    return Ok(());
  };
  let Some(on_map) = doc["on"].as_object() else {
    return Err(CadenceError {
      workflow: workflow.to_owned(),
      fault:    CadenceCheckFault::InvalidHeavyTriggers,
      detail:   "pinned workflow `on:` must be a mapping (#2189)".to_owned(),
    });
  };
  for key in on_map.keys() {
    if !allowed.contains(&key.as_str()) {
      return Err(CadenceError {
        workflow: workflow.to_owned(),
        fault:    CadenceCheckFault::InvalidHeavyTriggers,
        detail:   format!("pinned workflow trigger `{key}` is not in allowed set `{allowed:?}` (#2189)"),
      });
    }
  }
  Ok(())
}

fn normalize_ws(raw: &str) -> String {
  raw.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn check_quint_schedule_guards(doc: &Value) -> Result<(), CadenceError> {
  let make_err = |detail: String| CadenceError {
    workflow: "quint-verify.yml".to_owned(),
    fault: CadenceCheckFault::QuintScheduleGuardMismatch,
    detail,
  };
  let expected_group = format!(
    "${{{{ (github.event_name == 'schedule' && github.event.schedule == '{QUINT_VERIFY_FULL_SCHEDULE}' \
     || github.event_name == 'workflow_dispatch' && inputs.spec != '') && 'quint-verify-full' \
     || format('quint-verify-run-{{0}}', github.run_id) }}}}"
  );
  let actual_group = normalize_ws(doc["concurrency"]["group"].as_str().unwrap_or(""));
  if actual_group != expected_group {
    return Err(make_err("concurrency.group does not match QUINT_VERIFY_FULL_SCHEDULE (#2189)".to_owned()));
  }
  let expected_gate_if = format!(
    "github.event_name == 'schedule' && (github.event.schedule == '{}' || github.event.schedule == '{}')",
    QUINT_VERIFY_HOURLY_SCHEDULES[0], QUINT_VERIFY_HOURLY_SCHEDULES[1]
  );
  let actual_gate_if = normalize_ws(doc["jobs"]["schedule-gate"]["if"].as_str().unwrap_or(""));
  if actual_gate_if != expected_gate_if {
    return Err(make_err("jobs.schedule-gate.if does not match QUINT_VERIFY_HOURLY_SCHEDULES (#2189)".to_owned()));
  }
  let actual_hourly_if = normalize_ws(doc["jobs"]["quint-verify-hourly"]["if"].as_str().unwrap_or(""));
  if actual_hourly_if != normalize_ws(QUINT_VERIFY_HOURLY_IF) {
    return Err(make_err("jobs.quint-verify-hourly.if does not match QUINT_VERIFY_HOURLY_IF (#2189)".to_owned()));
  }
  let expected_full_if = format!(
    "github.event_name == 'schedule' && github.event.schedule == '{QUINT_VERIFY_FULL_SCHEDULE}' \
     || github.event_name == 'workflow_dispatch' && inputs.spec != ''"
  );
  let actual_full_if = normalize_ws(doc["jobs"]["quint-full-specs"]["if"].as_str().unwrap_or(""));
  if actual_full_if != expected_full_if {
    return Err(make_err("jobs.quint-full-specs.if does not match QUINT_VERIFY_FULL_SCHEDULE (#2189)".to_owned()));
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
    fault:    CadenceCheckFault::IoError,
    detail:   e.to_string(),
  })?;
  for (name, doc) in &docs {
    check_dispatch_permissions(name, doc)?;
    check_pinned_triggers(name, doc)?;
    let has_periodic_or_chained = doc["on"].get("schedule").is_some() || doc["on"].get("workflow_run").is_some();
    if has_periodic_or_chained && !HEAVY_SCHEDULED_WORKFLOWS.contains(&name.as_str()) {
      let mut visited = BTreeSet::new();
      if reaches_non_allowlisted_runner(name, &docs, &mut visited) {
        return Err(CadenceError {
          workflow: name.clone(),
          fault:    CadenceCheckFault::UnclassifiedScheduledHeavy,
          detail:   "scheduled or workflow_run workflow reaches a runner outside the GitHub-hosted allowlist without \
                     classification (#2189)"
            .to_owned(),
        });
      }
    }
  }
  for heavy in HEAVY_SCHEDULED_WORKFLOWS {
    let doc = docs.get(heavy).ok_or_else(|| CadenceError {
      workflow: heavy.to_owned(),
      fault:    CadenceCheckFault::MissingWorkflow,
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
        fault:    CadenceCheckFault::Domain(fault),
        detail:   domain_fault_detail(fault, &crons),
      });
    }
  }
  if let Some(actions_dir) = workflows_dir.parent().map(|p| p.join("actions")) {
    check_composite_actions_in_dir(&actions_dir)?;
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
