// SPDX-License-Identifier: Apache-2.0
//! `heavy-due` and `schedule-gate`: unified start decision for scheduled heavy CI workflows and
//! `heavy-dispatch.yml` (#1349, #1558, #2189).
use std::{
  env,
  error::Error,
  fs::OpenOptions,
  io::Write,
  process::Command,
  thread::sleep,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use retry_backoff_domain::{BackoffPolicy, BackoffSchedule};
use serde_json::Value;
use workflows_domain::{
  contract::{PLATFORM_SCHEDULE, QUINT_VERIFY_FULL_SCHEDULE},
  heavy::{heavy_run_due, interval_elapsed, HourlyRuns, HourlyVerdicts, LastHeavyRun, LastOutcome},
  start_policy::{
    heavy_start_decision, DeferException, DeferReason, GateStatus, LastStart, NextException, QueueRead, StartDecision,
  },
};

type Check = Result<(), Box<dyn Error>>;

/// The run name `ci.yml` gives the hourly run that `heavy-dispatch.yml` starts.
const HOURLY_TITLE: &str = "CI hourly ";
const LEAN_PROOFS_JOB: &str = "Lean proofs";
const QUINT_HOURLY_JOB_PREFIX: &str = "Quint Verify (hourly ";
const QUINT_FULL_SPECS_JOB: &str = "Quint Full specs";
const QUINT_FULL_JOB_PREFIX: &str = "Quint Verify (Full ";
const CI_SCHEDULE_GATE_JOB: &str = "schedule-gate";
const PR_QUEUED_HEAVY_PATHS: [&str; 4] = [
  ".github/workflows/main-pr-ci.yml",
  ".github/workflows/ci.yml",
  ".github/workflows/lean-verify.yml",
  ".github/workflows/pr-readiness-tests.yml",
];
const MQ_QUEUED_HEAVY_PATHS: [&str; 3] =
  [".github/workflows/main-pr-ci.yml", ".github/workflows/ci.yml", ".github/workflows/lean-verify.yml"];
const PR_IN_PROGRESS_CI_PATHS: [&str; 2] = [".github/workflows/main-pr-ci.yml", ".github/workflows/ci.yml"];
const BOT: &str = "github-actions[bot]";
const RUNS_PER_PAGE: usize = 100;
/// GitHub REST API lists at most 1,000 workflow runs (`10` pages of `100`).
const MAX_RUN_PAGES: usize = 10;
const MAX_JOB_PAGES: usize = 5;
/// How long `settle` waits for GitHub to list the dispatched runs: up to 36 readings with bounded
/// exponential backoff (`1s -> 2s -> 4s -> 8s -> 10s` cap, total wait capped at 180s).
const SETTLE_READINGS: u32 = 36;
const SETTLE_POLICY: BackoffPolicy = BackoffPolicy::new(1_000, 10_000, 2, SETTLE_READINGS, Some(180_000));
const SECS_PER_DAY: u64 = 86_400;
const SECS_PER_WEEK: u64 = 7 * SECS_PER_DAY;
/// Parses a single daily `minute hour * * *` cron string into seconds since 00:00 UTC.
const fn parse_u64_ascii(s: &[u8], start: usize, end: usize) -> u64 {
  assert!(start < end, "empty integer field in exception cron");
  let mut i = start;
  let mut val = 0u64;
  while i < end {
    let b = s[i];
    assert!(b >= b'0' && b <= b'9', "non-digit in exception cron");
    val = val * 10 + (b - b'0') as u64;
    i += 1;
  }
  val
}

const fn split_five_fields(cron: &str) -> [(usize, usize); 5] {
  let b = cron.as_bytes();
  let mut out = [(0usize, 0usize); 5];
  let mut field = 0usize;
  let mut i = 0usize;
  while i < b.len() && field < 5 {
    while i < b.len() && b[i] == b' ' {
      i += 1;
    }
    let start = i;
    while i < b.len() && b[i] != b' ' {
      i += 1;
    }
    assert!(start < i, "missing field in exception cron");
    out[field] = (start, i);
    field += 1;
  }
  assert!(field == 5 && i == b.len(), "exception cron must have exactly 5 space-separated fields");
  out
}

const fn is_star(s: &[u8], range: (usize, usize)) -> bool {
  range.1 - range.0 == 1 && s[range.0] == b'*'
}

/// Daily `ci.yml` platform exception derived from `PLATFORM_SCHEDULE` (`17 3 * * *` -> 03:17 UTC).
const fn parse_daily_exception_secs(cron: &str) -> u64 {
  let b = cron.as_bytes();
  let f = split_five_fields(cron);
  assert!(is_star(b, f[2]) && is_star(b, f[3]) && is_star(b, f[4]), "daily exception cron must end with * * *");
  let minute = parse_u64_ascii(b, f[0].0, f[0].1);
  let hour = parse_u64_ascii(b, f[1].0, f[1].1);
  assert!(minute < 60 && hour < 24, "daily exception cron minute/hour out of range");
  hour * 3_600 + minute * 60
}

/// Weekly `quint-verify.yml` Full exception derived from `QUINT_VERIFY_FULL_SCHEDULE` (`37 18 * *
/// 6`).
const fn parse_weekly_exception_secs(cron: &str) -> u64 {
  let b = cron.as_bytes();
  let f = split_five_fields(cron);
  assert!(is_star(b, f[2]) && is_star(b, f[3]), "weekly exception cron must have * * for dom/month");
  let minute = parse_u64_ascii(b, f[0].0, f[0].1);
  let hour = parse_u64_ascii(b, f[1].0, f[1].1);
  let dow = parse_u64_ascii(b, f[4].0, f[4].1);
  assert!(minute < 60 && hour < 24 && dow <= 7, "weekly exception cron field out of range");
  (dow % 7) * SECS_PER_DAY + hour * 3_600 + minute * 60
}

const CI_DAILY_EXCEPTION_SECS: u64 = parse_daily_exception_secs(PLATFORM_SCHEDULE);
const QUINT_WEEKLY_EXCEPTION_SECS: u64 = parse_weekly_exception_secs(QUINT_VERIFY_FULL_SCHEDULE);

/// One heavy workflow controlled by `schedule-gate` and `heavy-dispatch.yml`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum HourlyWorkflow {
  Ci,
  Lean,
  Quint,
}

impl HourlyWorkflow {
  const ALL: [Self; 3] = [Self::Ci, Self::Lean, Self::Quint];

  fn key(self) -> &'static str {
    match self {
      | Self::Ci => "ci",
      | Self::Lean => "lean",
      | Self::Quint => "quint",
    }
  }

  fn file(self) -> &'static str {
    match self {
      | Self::Ci => "ci.yml",
      | Self::Lean => "lean-verify.yml",
      | Self::Quint => "quint-verify.yml",
    }
  }

  fn attempted_env(self) -> &'static str {
    match self {
      | Self::Ci => "ATTEMPTED_CI",
      | Self::Lean => "ATTEMPTED_LEAN",
      | Self::Quint => "ATTEMPTED_QUINT",
    }
  }

  fn from_key(key: &str) -> Result<Self, Box<dyn Error>> {
    match key {
      | "ci" => Ok(Self::Ci),
      | "lean" => Ok(Self::Lean),
      | "quint" => Ok(Self::Quint),
      | other => Err(format!("unknown hourly workflow {other}").into()),
    }
  }
}

/// One page of workflow runs returned by the listing API.
struct RunsPage {
  runs:     Vec<Value>,
  has_next: bool,
}

/// Per-workflow verdicts together with the newest schedule run IDs observed before listing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct DecisionSnapshot {
  verdicts:          HourlyVerdicts,
  ci_schedule_id:    u64,
  lean_schedule_id:  u64,
  quint_schedule_id: u64,
}

/// Seam for reading workflow listings, run jobs, queue state, current time, and `settle` pauses.
trait HeavyEnv {
  fn runs_page(&mut self, workflow: HourlyWorkflow, page: usize) -> Result<RunsPage, Box<dyn Error>>;
  fn run_jobs(&mut self, run_id: u64) -> Result<Vec<Value>, Box<dyn Error>>;
  fn latest_schedule_id(&mut self, workflow: HourlyWorkflow) -> Result<u64, Box<dyn Error>>;
  fn read_queue(&mut self) -> QueueRead;
  fn now(&self) -> Result<u64, Box<dyn Error>>;
  fn pause(&mut self, duration: Duration);
}

struct GitHubEnv {
  repo: String,
}

impl GitHubEnv {
  fn api_json(&self, endpoint: &str) -> Result<Value, Box<dyn Error>> {
    let output = Command::new("gh").args(["api", endpoint]).output()?;
    if !output.status.success() {
      return Err(format!("gh api failed for {endpoint}: {}", String::from_utf8_lossy(&output.stderr)).into());
    }
    Ok(serde_json::from_slice(&output.stdout)?)
  }

  fn read_queue_inner(&self) -> Result<QueueRead, Box<dyn Error>> {
    let count_matching = |endpoint: &str, paths: &[&str]| -> Result<u32, Box<dyn Error>> {
      let body = self.api_json(endpoint)?;
      let runs = body["workflow_runs"].as_array().ok_or("missing workflow_runs")?;
      let count = runs.iter().filter(|run| run["path"].as_str().is_some_and(|p| paths.contains(&p))).count();
      Ok(u32::try_from(count).unwrap_or(u32::MAX))
    };
    let queued_pr = count_matching(
      &format!("repos/{}/actions/runs?event=pull_request&status=queued&per_page={RUNS_PER_PAGE}", self.repo),
      &PR_QUEUED_HEAVY_PATHS,
    )?;
    let queued_mq = count_matching(
      &format!("repos/{}/actions/runs?event=merge_group&status=queued&per_page={RUNS_PER_PAGE}", self.repo),
      &MQ_QUEUED_HEAVY_PATHS,
    )?;
    let in_progress_pr = count_matching(
      &format!("repos/{}/actions/runs?event=pull_request&status=in_progress&per_page={RUNS_PER_PAGE}", self.repo),
      &PR_IN_PROGRESS_CI_PATHS,
    )?;
    Ok(QueueRead::Ok { queued_pr, queued_mq, in_progress_pr })
  }
}

impl HeavyEnv for GitHubEnv {
  fn runs_page(&mut self, workflow: HourlyWorkflow, page: usize) -> Result<RunsPage, Box<dyn Error>> {
    let endpoint = format!(
      "repos/{}/actions/workflows/{}/runs?branch=main&per_page={RUNS_PER_PAGE}&page={page}",
      self.repo,
      workflow.file()
    );
    let body = self.api_json(&endpoint)?;
    let runs = body["workflow_runs"].as_array().ok_or("missing workflow_runs")?.clone();
    let total_count = body["total_count"].as_u64();
    let has_next = !runs.is_empty()
      && (runs.len() >= RUNS_PER_PAGE
        || total_count.is_some_and(|total| u64::try_from(page * RUNS_PER_PAGE).is_ok_and(|seen| seen < total)));
    Ok(RunsPage { runs, has_next })
  }

  fn run_jobs(&mut self, run_id: u64) -> Result<Vec<Value>, Box<dyn Error>> {
    let mut all = Vec::new();
    for page in 1..=MAX_JOB_PAGES {
      let endpoint = format!("repos/{}/actions/runs/{run_id}/jobs?per_page={RUNS_PER_PAGE}&page={page}", self.repo);
      let body = self.api_json(&endpoint)?;
      let jobs = body["jobs"].as_array().ok_or("missing jobs")?;
      all.extend(jobs.iter().cloned());
      let total_count = body["total_count"].as_u64();
      let has_next = !jobs.is_empty()
        && (jobs.len() >= RUNS_PER_PAGE
          || total_count.is_some_and(|total| u64::try_from(page * RUNS_PER_PAGE).is_ok_and(|seen| seen < total)));
      if !has_next {
        break;
      }
    }
    Ok(all)
  }

  fn latest_schedule_id(&mut self, workflow: HourlyWorkflow) -> Result<u64, Box<dyn Error>> {
    let endpoint =
      format!("repos/{}/actions/workflows/{}/runs?branch=main&event=schedule&per_page=1", self.repo, workflow.file());
    let body = self.api_json(&endpoint)?;
    let runs = body["workflow_runs"].as_array().ok_or("missing workflow_runs")?;
    Ok(runs.first().and_then(|run| run["id"].as_u64()).unwrap_or(0))
  }

  fn read_queue(&mut self) -> QueueRead {
    match self.read_queue_inner() {
      | Ok(queue) => queue,
      | Err(err) => {
        eprintln!("::warning::Failed to read PR/MQ queue state ({err}); deferring heavy run.");
        QueueRead::Unreadable
      },
    }
  }

  fn now(&self) -> Result<u64, Box<dyn Error>> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())
  }

  fn pause(&mut self, duration: Duration) {
    sleep(duration);
  }
}

fn verdict(due: bool) -> &'static str {
  if due {
    "due"
  } else {
    "skip"
  }
}

fn reason_label(reason: DeferReason) -> &'static str {
  match reason {
    | DeferReason::GateFailed => "gate_failed",
    | DeferReason::QueueUnreadable => "queue_unreadable",
    | DeferReason::PrQueued => "pr_queued",
    | DeferReason::MqQueued => "mq_queued",
    | DeferReason::PrInProgressBusy => "pr_in_progress_busy",
    | DeferReason::LastStartRunning => "last_start_running",
    | DeferReason::LastStartUnreadable => "last_start_unreadable",
    | DeferReason::TooSoonSinceLastStart => "too_soon_since_last_start",
    | DeferReason::TooCloseToNextException => "too_close_to_next_exception",
  }
}

fn job_is_active(job: &Value) -> bool {
  job["conclusion"].as_str() != Some("skipped")
}

fn is_ci_heavy_job(job: &Value) -> bool {
  job_is_active(job) && job["name"].as_str().is_some_and(|name| name != CI_SCHEDULE_GATE_JOB)
}

fn is_ci_schedule_gate_pending(jobs: &[Value]) -> bool {
  match jobs.iter().find(|job| job["name"].as_str() == Some(CI_SCHEDULE_GATE_JOB)) {
    | Some(gate) => gate["status"].as_str() != Some("completed"),
    | None => true,
  }
}

fn is_lean_proofs_job(job: &Value) -> bool {
  job_is_active(job) && job["name"].as_str() == Some(LEAN_PROOFS_JOB)
}

fn is_quint_hourly_job(job: &Value) -> bool {
  job_is_active(job) && job["name"].as_str().is_some_and(|name| name.starts_with(QUINT_HOURLY_JOB_PREFIX))
}

fn is_quint_full_job(job: &Value) -> bool {
  job_is_active(job)
    && job["name"].as_str().is_some_and(|name| name == QUINT_FULL_SPECS_JOB || name.starts_with(QUINT_FULL_JOB_PREFIX))
}

/// Computes time remaining until the next scheduled exception run for `workflow` at `now_unix_secs`
/// (UTC).
///
/// - `ci.yml`: daily `17 3 * * *` (03:17 UTC).
/// - `quint-verify.yml`: weekly `37 18 * * 6` (Saturday 18:37 UTC).
/// - `lean-verify.yml`: no scheduled exception (`NextException::None`).
fn next_exception_at(workflow: HourlyWorkflow, now_unix_secs: u64) -> NextException {
  match workflow {
    | HourlyWorkflow::Lean => NextException::None,
    | HourlyWorkflow::Ci => {
      let secs_in_day = now_unix_secs % SECS_PER_DAY;
      let remaining_secs = if secs_in_day < CI_DAILY_EXCEPTION_SECS {
        CI_DAILY_EXCEPTION_SECS - secs_in_day
      } else {
        SECS_PER_DAY - secs_in_day + CI_DAILY_EXCEPTION_SECS
      };
      NextException::Minutes(remaining_secs / 60)
    },
    | HourlyWorkflow::Quint => {
      // 1970-01-01T00:00:00Z was Thursday (dow = 4 where Sunday = 0, Saturday = 6).
      let day_num = now_unix_secs / SECS_PER_DAY;
      let dow = (day_num + 4) % 7;
      let secs_in_week = dow * SECS_PER_DAY + (now_unix_secs % SECS_PER_DAY);
      let remaining_secs = if secs_in_week < QUINT_WEEKLY_EXCEPTION_SECS {
        QUINT_WEEKLY_EXCEPTION_SECS - secs_in_week
      } else {
        SECS_PER_WEEK - secs_in_week + QUINT_WEEKLY_EXCEPTION_SECS
      };
      NextException::Minutes(remaining_secs / 60)
    },
  }
}

/// Maps a workflow and optional `github.event.schedule` cron string to its named `DeferException`.
fn exception_for_schedule(workflow: HourlyWorkflow, schedule: Option<&str>) -> DeferException {
  match (workflow, schedule) {
    | (HourlyWorkflow::Ci, Some(cron)) if cron == PLATFORM_SCHEDULE => DeferException::CiDailyPlatform,
    | (HourlyWorkflow::Quint, Some(cron)) if cron == QUINT_VERIFY_FULL_SCHEDULE => DeferException::QuintWeeklyFull,
    | _ => DeferException::None,
  }
}

/// Whether a GitHub workflow run counts as a previous heavy start on `main` (#2189).
///
/// - Excludes `exclude_run_id` so `schedule-gate` never counts its own run.
/// - Excludes deferred / gate-only runs where no heavy body job ran.
/// - Counts exception runs (CI daily `17 3 * * *` and Quint weekly Full `37 18 * * 6`) as previous
///   starts so non-exception runs wait 175 minutes after them.
/// - A non-completed qualifying run whose start/defer verdict has not been decided yet is treated
///   conservatively as running (`Ok(true)`):
///   - `lean-verify.yml`: `Lean proofs` has not appeared in `jobs` yet (e.g. only `Detect Lean
///     Changes` / `Veil spec checks` are listed).
///   - `quint-verify.yml`: no `Quint Verify (hourly ...)` job has appeared in `jobs` yet (even if
///     `Quint Full specs` is already `skipped` while `schedule-gate` is still running).
///   - `ci.yml`: for `schedule`, `schedule-gate` has not completed yet; for bot `workflow_dispatch`
///     (where `schedule-gate` is `skipped`), no active job has materialized yet.
fn is_started_heavy_run(
  env: &mut impl HeavyEnv,
  workflow: HourlyWorkflow,
  run: &Value,
  exclude_run_id: Option<u64>,
) -> Result<bool, Box<dyn Error>> {
  if run["head_branch"] != "main" {
    return Ok(false);
  }
  let run_id = run["id"].as_u64().ok_or("workflow run without an id")?;
  if exclude_run_id == Some(run_id) {
    return Ok(false);
  }
  let event = run["event"].as_str();
  let is_bot_dispatch = event == Some("workflow_dispatch") && run["triggering_actor"]["login"] == BOT;
  let is_schedule = event == Some("schedule");
  if !is_schedule && !is_bot_dispatch {
    return Ok(false);
  }
  let is_non_completed = run["status"].as_str() != Some("completed");
  match workflow {
    | HourlyWorkflow::Ci => {
      if is_bot_dispatch && !run["display_title"].as_str().is_some_and(|title| title.starts_with(HOURLY_TITLE)) {
        return Ok(false);
      }
      let jobs = env.run_jobs(run_id)?;
      if jobs.iter().any(is_ci_heavy_job) {
        return Ok(true);
      }
      if !is_non_completed {
        return Ok(false);
      }
      if jobs.is_empty() {
        return Ok(true);
      }
      if is_schedule {
        return Ok(is_ci_schedule_gate_pending(&jobs));
      }
      Ok(jobs.iter().all(|job| !job_is_active(job)))
    },
    | HourlyWorkflow::Lean => {
      let jobs = env.run_jobs(run_id)?;
      if jobs.iter().any(is_lean_proofs_job) {
        return Ok(true);
      }
      if is_non_completed && !jobs.iter().any(|job| job["name"].as_str() == Some(LEAN_PROOFS_JOB)) {
        return Ok(true);
      }
      Ok(false)
    },
    | HourlyWorkflow::Quint => {
      let jobs = env.run_jobs(run_id)?;
      if jobs.iter().any(|job| is_quint_hourly_job(job) || is_quint_full_job(job)) {
        return Ok(true);
      }
      if is_non_completed
        && !jobs.iter().any(|job| job["name"].as_str().is_some_and(|name| name.starts_with(QUINT_HOURLY_JOB_PREFIX)))
      {
        return Ok(true);
      }
      Ok(false)
    },
  }
}

/// Seconds since the Unix epoch of a GitHub timestamp such as `2026-12-18T18:17:00Z`.
fn epoch(stamp: &str) -> Result<u64, Box<dyn Error>> {
  let bytes = stamp.as_bytes();
  if bytes.len() != 20 || bytes[4] != b'-' || bytes[10] != b'T' || bytes[19] != b'Z' {
    return Err(format!("unexpected timestamp {stamp}").into());
  }
  let field = |range: std::ops::Range<usize>| stamp[range].parse::<i64>();
  let (year, month, day) = (field(0..4)?, field(5..7)?, field(8..10)?);
  let (hour, minute, second) = (field(11..13)?, field(14..16)?, field(17..19)?);
  // Days from the civil date, for the proleptic Gregorian calendar.
  let shifted = if month <= 2 { year - 1 } else { year };
  let era = shifted.div_euclid(400);
  let year_of_era = shifted - era * 400;
  let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
  let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
  let days = era * 146_097 + day_of_era - 719_468;
  u64::try_from(days * 86_400 + hour * 3_600 + minute * 60 + second).map_err(Into::into)
}

fn run_to_last_heavy(run: &Value, head: &str, now: u64) -> Result<(LastStart, LastHeavyRun), Box<dyn Error>> {
  let outcome = match (run["status"].as_str(), run["conclusion"].as_str()) {
    | (Some("completed"), Some("success" | "skipped" | "neutral")) => LastOutcome::Succeeded,
    | (Some("completed"), _) => LastOutcome::Failed,
    | _ => LastOutcome::Running,
  };
  let started = epoch(run["run_started_at"].as_str().or(run["created_at"].as_str()).ok_or("run without a start")?)?;
  let elapsed_minutes = now.saturating_sub(started) / 60;
  let last_start =
    if outcome == LastOutcome::Running { LastStart::Running } else { LastStart::Minutes(elapsed_minutes) };
  let last_heavy =
    LastHeavyRun { same_head: run["head_sha"] == head, outcome, interval_elapsed: interval_elapsed(elapsed_minutes) };
  Ok((last_start, last_heavy))
}

/// Paginates `workflow`'s runs on `main` (newest first) until the newest qualifying started heavy
/// run is found or history is exhausted (up to `MAX_RUN_PAGES`).
fn find_last_run_inner(
  env: &mut impl HeavyEnv,
  workflow: HourlyWorkflow,
  head: &str,
  now: u64,
  exclude_run_id: Option<u64>,
) -> Result<(LastStart, Option<LastHeavyRun>), Box<dyn Error>> {
  for page in 1..=MAX_RUN_PAGES {
    let listing = env.runs_page(workflow, page)?;
    for run in &listing.runs {
      if is_started_heavy_run(env, workflow, run, exclude_run_id)? {
        let (last_start, last_heavy) = run_to_last_heavy(run, head, now)?;
        return Ok((last_start, Some(last_heavy)));
      }
    }
    if !listing.has_next {
      break;
    }
  }
  Ok((LastStart::Never, None))
}

/// Reads the newest qualifying started heavy run, failing closed to `LastStart::Unreadable` with
/// a `::warning::` annotation on any API error.
fn read_last_start(
  env: &mut impl HeavyEnv,
  workflow: HourlyWorkflow,
  head: &str,
  now: u64,
  exclude_run_id: Option<u64>,
) -> (LastStart, Option<LastHeavyRun>) {
  match find_last_run_inner(env, workflow, head, now, exclude_run_id) {
    | Ok(res) => res,
    | Err(err) => {
      eprintln!("::warning::Failed to read {} run history ({err}); deferring heavy run.", workflow.file());
      (LastStart::Unreadable, None)
    },
  }
}

/// Parses `GITHUB_RUN_ID` for `schedule-gate`, rejecting missing, non-numeric, or zero IDs so
/// `schedule-gate` fails closed rather than silently skipping self-exclusion.
fn parse_self_run_id(raw: Option<&str>) -> Option<u64> {
  raw.and_then(|s| s.parse::<u64>().ok()).filter(|&id| id > 0)
}

/// Evaluates `schedule-gate` for `workflow` using the single domain `heavy_start_decision`.
fn decide_schedule_gate(
  env: &mut impl HeavyEnv,
  workflow: HourlyWorkflow,
  schedule: Option<&str>,
  exclude_run_id: Option<u64>,
) -> StartDecision {
  let ex = exception_for_schedule(workflow, schedule);
  if ex != DeferException::None {
    return heavy_start_decision(
      ex,
      GateStatus::Succeeded,
      QueueRead::Unreadable,
      LastStart::Unreadable,
      NextException::None,
    );
  }
  let Some(self_run_id) = exclude_run_id else {
    eprintln!("::warning::Missing or invalid GITHUB_RUN_ID; deferring {}.", workflow.file());
    return heavy_start_decision(
      DeferException::None,
      GateStatus::Succeeded,
      QueueRead::Ok { queued_pr: 0, queued_mq: 0, in_progress_pr: 0 },
      LastStart::Unreadable,
      NextException::None,
    );
  };
  let now = match env.now() {
    | Ok(now) => now,
    | Err(err) => {
      eprintln!("::warning::Failed to read system clock ({err}); deferring {}.", workflow.file());
      return heavy_start_decision(
        DeferException::None,
        GateStatus::Succeeded,
        QueueRead::Unreadable,
        LastStart::Unreadable,
        NextException::None,
      );
    },
  };
  let queue = env.read_queue();
  let (last, _) = read_last_start(env, workflow, "", now, Some(self_run_id));
  let next_ex = next_exception_at(workflow, now);
  heavy_start_decision(ex, GateStatus::Succeeded, queue, last, next_ex)
}

/// Evaluates whether `heavy-dispatch.yml` should dispatch `workflow` now:
/// always calls `heavy_start_decision` first, and when it returns `Start`, also checks
/// `heavy_run_due` so an unchanged head whose last run succeeded is not re-dispatched.
fn decide_heavy_dispatch_workflow(
  env: &mut impl HeavyEnv,
  workflow: HourlyWorkflow,
  head: &str,
  queue: QueueRead,
  now: u64,
) -> (bool, StartDecision) {
  let (last_start, last_heavy) = read_last_start(env, workflow, head, now, None);
  let next_ex = next_exception_at(workflow, now);
  let decision = heavy_start_decision(DeferException::None, GateStatus::Succeeded, queue, last_start, next_ex);
  let due = matches!(decision, StartDecision::Start) && heavy_run_due(last_heavy);
  (due, decision)
}

fn parse_case(last: &str, head: &str, minutes: u64) -> Result<Option<LastHeavyRun>, Box<dyn Error>> {
  let outcome = match last {
    | "none" => return Ok(None),
    | "running" => LastOutcome::Running,
    | "succeeded" => LastOutcome::Succeeded,
    | "failed" => LastOutcome::Failed,
    | other => return Err(format!("unknown last {other}").into()),
  };
  let same_head = match head {
    | "same" => true,
    | "changed" => false,
    | other => return Err(format!("unknown head {other}").into()),
  };
  Ok(Some(LastHeavyRun { same_head, outcome, interval_elapsed: interval_elapsed(minutes) }))
}

fn parse_compact_case(spec: &str) -> Result<Option<LastHeavyRun>, Box<dyn Error>> {
  let mut parts = spec.split(':');
  let (Some(last), Some(head), Some(minutes), None) = (parts.next(), parts.next(), parts.next(), parts.next()) else {
    return Err(format!("expected <last>:<head>:<minutes>, got {spec}").into());
  };
  parse_case(last, head, minutes.parse::<u64>()?)
}

/// `heavy-due decide last=<none|running|succeeded|failed> head=<same|changed> minutes=<n>` prints
/// the verdict for one state, the form the Quint trace replays.
fn decide(args: &[String]) -> Result<bool, Box<dyn Error>> {
  let mut last = None;
  let mut head = None;
  let mut minutes = None;
  for arg in args {
    match arg.split_once('=') {
      | Some(("last", value)) if last.is_none() => last = Some(value.to_owned()),
      | Some(("head", value)) if head.is_none() => head = Some(value.to_owned()),
      | Some(("minutes", value)) if minutes.is_none() => minutes = Some(value.parse::<u64>()?),
      | _ => return Err(format!("unexpected argument {arg}").into()),
    }
  }
  let last_str = last.as_deref().ok_or("missing last")?;
  if last_str == "none" {
    return Ok(heavy_run_due(None));
  }
  let case = parse_case(last_str, head.as_deref().ok_or("missing head")?, minutes.ok_or("missing minutes")?)?;
  Ok(heavy_run_due(case))
}

/// `heavy-due decide-all ci=<last>:<head>:<min> lean=<last>:<head>:<min> quint=<last>:<head>:<min>`
/// prints the per-workflow verdicts for one state, the form the per-workflow Quint trace replays.
fn decide_all(args: &[String]) -> Result<HourlyVerdicts, Box<dyn Error>> {
  let mut ci = None;
  let mut lean = None;
  let mut quint = None;
  for arg in args {
    match arg.split_once('=') {
      | Some(("ci", value)) if ci.is_none() => ci = Some(parse_compact_case(value)?),
      | Some(("lean", value)) if lean.is_none() => lean = Some(parse_compact_case(value)?),
      | Some(("quint", value)) if quint.is_none() => quint = Some(parse_compact_case(value)?),
      | _ => return Err(format!("unexpected argument {arg}").into()),
    }
  }
  Ok(
    HourlyRuns {
      ci:    ci.ok_or("missing ci")?,
      lean:  lean.ok_or("missing lean")?,
      quint: quint.ok_or("missing quint")?,
    }
    .due(),
  )
}

/// `heavy-due start-decision ex=<none|ci_daily|quint_full> gate=<ok|failed>
/// queue=<unreadable|qpr:qmq:ip> last=<never|running|unreadable|min:N> next_ex=<none|min:N>`
/// prints `start` or `defer:<reason>` for Quint MBT replay.
fn start_decision_cli(args: &[String]) -> Result<StartDecision, Box<dyn Error>> {
  let mut ex = None;
  let mut gate = None;
  let mut queue = None;
  let mut last = None;
  let mut next_ex = None;
  for arg in args {
    match arg.split_once('=') {
      | Some(("ex", v)) => {
        ex = Some(match v {
          | "none" => DeferException::None,
          | "ci_daily" => DeferException::CiDailyPlatform,
          | "quint_full" => DeferException::QuintWeeklyFull,
          | other => return Err(format!("unknown ex {other}").into()),
        });
      },
      | Some(("gate", v)) => {
        gate = Some(match v {
          | "ok" => GateStatus::Succeeded,
          | "failed" => GateStatus::FailedOrMissing,
          | other => return Err(format!("unknown gate {other}").into()),
        });
      },
      | Some(("queue", v)) => {
        queue = Some(
          if v == "unreadable" {
            QueueRead::Unreadable
          } else {
            let mut parts = v.split(':');
            let (Some(qpr), Some(qmq), Some(ip), None) = (parts.next(), parts.next(), parts.next(), parts.next())
            else {
              return Err(format!("invalid queue {v}").into());
            };
            QueueRead::Ok { queued_pr: qpr.parse()?, queued_mq: qmq.parse()?, in_progress_pr: ip.parse()? }
          },
        );
      },
      | Some(("last", v)) => {
        last = Some(match v {
          | "never" => LastStart::Never,
          | "running" => LastStart::Running,
          | "unreadable" => LastStart::Unreadable,
          | other => {
            let mins = other.strip_prefix("min:").ok_or_else(|| format!("unknown last {other}"))?.parse()?;
            LastStart::Minutes(mins)
          },
        });
      },
      | Some(("next_ex", v)) => {
        next_ex = Some(match v {
          | "none" => NextException::None,
          | other => {
            let mins = other.strip_prefix("min:").ok_or_else(|| format!("unknown next_ex {other}"))?.parse()?;
            NextException::Minutes(mins)
          },
        });
      },
      | _ => return Err(format!("unexpected argument {arg}").into()),
    }
  }
  Ok(heavy_start_decision(
    ex.ok_or("missing ex")?,
    gate.ok_or("missing gate")?,
    queue.ok_or("missing queue")?,
    last.ok_or("missing last")?,
    next_ex.ok_or("missing next_ex")?,
  ))
}

/// Reads the recent runs of `workflow` on `main` and decides whether it is still due during
/// `settle`.
fn due_now_for(env: &mut impl HeavyEnv, workflow: HourlyWorkflow, head: &str) -> Result<bool, Box<dyn Error>> {
  let now = env.now()?;
  let (_, last) = find_last_run_inner(env, workflow, head, now, None)?;
  let due = heavy_run_due(last);
  println!("heavy run {} {} for {head} (last: {last:?})", workflow.key(), verdict(due));
  Ok(due)
}

/// Reads each heavy workflow's own recent runs on `main` and decides all three via
/// `heavy_start_decision`, recording each workflow's latest known schedule run ID beforehand.
fn decide_snapshot(env: &mut impl HeavyEnv, head: &str) -> Result<DecisionSnapshot, Box<dyn Error>> {
  let ci_schedule_id = env.latest_schedule_id(HourlyWorkflow::Ci)?;
  let lean_schedule_id = env.latest_schedule_id(HourlyWorkflow::Lean)?;
  let quint_schedule_id = env.latest_schedule_id(HourlyWorkflow::Quint)?;
  let queue = env.read_queue();
  if let StartDecision::Defer(reason) =
    heavy_start_decision(DeferException::None, GateStatus::Succeeded, queue, LastStart::Never, NextException::None)
  {
    println!("heavy runs for {head}: deferred ({reason:?})");
    return Ok(DecisionSnapshot {
      verdicts: HourlyVerdicts { ci: false, lean: false, quint: false },
      ci_schedule_id,
      lean_schedule_id,
      quint_schedule_id,
    });
  }
  let now = env.now()?;
  let (ci_due, ci_dec) = decide_heavy_dispatch_workflow(env, HourlyWorkflow::Ci, head, queue, now);
  let (lean_due, lean_dec) = decide_heavy_dispatch_workflow(env, HourlyWorkflow::Lean, head, queue, now);
  let (quint_due, quint_dec) = decide_heavy_dispatch_workflow(env, HourlyWorkflow::Quint, head, queue, now);
  let verdicts = HourlyVerdicts { ci: ci_due, lean: lean_due, quint: quint_due };
  println!(
    "heavy runs for {head}: ci={} ({ci_dec:?}), lean={} ({lean_dec:?}), quint={} ({quint_dec:?})",
    verdict(verdicts.ci),
    verdict(verdicts.lean),
    verdict(verdicts.quint),
  );
  Ok(DecisionSnapshot { verdicts, ci_schedule_id, lean_schedule_id, quint_schedule_id })
}

/// Writes per-workflow verdicts and baseline schedule IDs to `GITHUB_OUTPUT`.
fn from_github() -> Check {
  let repo = env::var("GITHUB_REPOSITORY")?;
  let head = env::var("GITHUB_SHA")?;
  let mut github = GitHubEnv { repo };
  let snapshot = decide_snapshot(&mut github, &head)?;
  let mut output = OpenOptions::new().append(true).open(env::var("GITHUB_OUTPUT")?)?;
  writeln!(
    output,
    "ci={}\nlean={}\nquint={}\nci_schedule_id={}\nlean_schedule_id={}\nquint_schedule_id={}",
    snapshot.verdicts.ci,
    snapshot.verdicts.lean,
    snapshot.verdicts.quint,
    snapshot.ci_schedule_id,
    snapshot.lean_schedule_id,
    snapshot.quint_schedule_id,
  )?;
  Ok(())
}

/// Ends the round once every workflow this round attempted to dispatch is listed so the next round
/// skips it.
fn settle_workflows(env: &mut impl HeavyEnv, head: &str, attempted: &[HourlyWorkflow], max_readings: u32) -> Check {
  let mut pending: Vec<HourlyWorkflow> = attempted.to_vec();
  if pending.is_empty() {
    return Err("no attempted workflows specified for settle".into());
  }
  let mut backoff = BackoffSchedule::new(BackoffPolicy { max_attempts: max_readings, ..SETTLE_POLICY });
  for _ in 1..=max_readings {
    let mut still_due = Vec::new();
    for workflow in pending {
      if due_now_for(env, workflow, head)? {
        still_due.push(workflow);
      }
    }
    pending = still_due;
    if pending.is_empty() {
      return Ok(());
    }
    let Some(delay_ms) = backoff.next_delay_ms(None) else {
      break;
    };
    env.pause(Duration::from_millis(delay_ms));
  }
  let names: Vec<&str> = pending.into_iter().map(HourlyWorkflow::key).collect();
  Err(format!("dispatched hourly runs still not listed ({}); the next round will start them", names.join(", ")).into())
}

fn attempted_from_args_or_env(args: &[String]) -> Result<Vec<HourlyWorkflow>, Box<dyn Error>> {
  if !args.is_empty() {
    return args.iter().map(|arg| HourlyWorkflow::from_key(arg)).collect();
  }
  let mut attempted = Vec::new();
  for workflow in HourlyWorkflow::ALL {
    if env::var(workflow.attempted_env()).ok().as_deref() == Some("true") {
      attempted.push(workflow);
    }
  }
  Ok(attempted)
}

fn settle(args: &[String]) -> Check {
  let repo = env::var("GITHUB_REPOSITORY")?;
  let head = env::var("GITHUB_SHA")?;
  let attempted = attempted_from_args_or_env(args)?;
  let mut github = GitHubEnv { repo };
  settle_workflows(&mut github, &head, &attempted, SETTLE_READINGS)
}

pub(crate) fn execute_schedule_gate(args: &[String]) -> Check {
  let [workflow_key] = args else {
    return Err("expected schedule-gate <ci|lean|quint>".into());
  };
  let workflow = HourlyWorkflow::from_key(workflow_key)?;
  let repo = env::var("GITHUB_REPOSITORY")?;
  let schedule = env::var("GITHUB_EVENT_SCHEDULE").ok();
  let self_run_id = parse_self_run_id(env::var("GITHUB_RUN_ID").ok().as_deref());
  let mut github = GitHubEnv { repo };
  let decision = decide_schedule_gate(&mut github, workflow, schedule.as_deref(), self_run_id);
  let mut output = OpenOptions::new().append(true).open(env::var("GITHUB_OUTPUT")?)?;
  match decision {
    | StartDecision::Start => {
      writeln!(output, "defer=false\nreason=none")?;
    },
    | StartDecision::Defer(reason) => {
      let label = reason_label(reason);
      let notice = format!("Deferring scheduled {} run: {label}.", workflow.file());
      println!("::notice::{notice}");
      if let Ok(summary_path) = env::var("GITHUB_STEP_SUMMARY") {
        if !summary_path.is_empty() {
          if let Ok(mut summary) = OpenOptions::new().create(true).append(true).open(summary_path) {
            let _ = writeln!(summary, "{notice}");
          }
        }
      }
      writeln!(output, "defer=true\nreason={label}")?;
    },
  }
  Ok(())
}

pub(crate) fn execute(args: &[String]) -> Check {
  match args {
    | [] => from_github(),
    | [mode, rest @ ..] if mode == "settle" => settle(rest),
    | [mode, rest @ ..] if mode == "decide" => {
      println!("{}", verdict(decide(rest)?));
      Ok(())
    },
    | [mode, rest @ ..] if mode == "decide-all" => {
      let verdicts = decide_all(rest)?;
      println!("ci={} lean={} quint={}", verdict(verdicts.ci), verdict(verdicts.lean), verdict(verdicts.quint));
      Ok(())
    },
    | [mode, rest @ ..] if mode == "start-decision" => {
      match start_decision_cli(rest)? {
        | StartDecision::Start => println!("start"),
        | StartDecision::Defer(reason) => println!("defer:{}", reason_label(reason)),
      }
      Ok(())
    },
    | _ => {
      Err("expected heavy-due [settle [ci|lean|quint ...] | decide ... | decide-all ... | start-decision ...]".into())
    },
  }
}

#[cfg(test)]
#[path = "heavy_dispatch_test.rs"]
mod tests;
