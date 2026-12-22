// SPDX-License-Identifier: Apache-2.0
//! `heavy-due`: whether `heavy-dispatch.yml` starts each hourly workflow of main (#1349, #1558).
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
use workflows_domain::heavy::{heavy_run_due, interval_elapsed, HourlyRuns, HourlyVerdicts, LastHeavyRun, LastOutcome};

type Check = Result<(), Box<dyn Error>>;

/// The run name `ci.yml` gives the hourly run that `heavy-dispatch.yml` starts.
const HOURLY_TITLE: &str = "CI hourly ";
const QUINT_HOURLY_JOB_PREFIX: &str = "Quint Verify (hourly ";
const QUINT_SCHEDULE_GATE_JOB: &str = "Defer scheduled Quint Verify when PR CI is waiting";
const QUINT_FULL_SPECS_JOB: &str = "Quint Full specs";
const QUINT_FULL_JOB_PREFIX: &str = "Quint Verify (Full ";
const CI_DAILY_PLATFORM_JOBS: [&str; 3] = ["windows", "id-allocator", "execution-host-link-check (macos-15-intel)"];
const PR_QUEUED_HEAVY_PATHS: [&str; 4] = [
  ".github/workflows/main-pr-ci.yml",
  ".github/workflows/ci.yml",
  ".github/workflows/lean-verify.yml",
  ".github/workflows/pr-readiness-tests.yml",
];
const MQ_QUEUED_HEAVY_PATHS: [&str; 3] =
  [".github/workflows/main-pr-ci.yml", ".github/workflows/ci.yml", ".github/workflows/lean-verify.yml"];
const PR_IN_PROGRESS_CI_PATHS: [&str; 2] = [".github/workflows/main-pr-ci.yml", ".github/workflows/ci.yml"];
const PR_IN_PROGRESS_DEFER_THRESHOLD: usize = 3;
const BOT: &str = "github-actions[bot]";
const RUNS_PER_PAGE: usize = 100;
/// GitHub REST API lists at most 1,000 workflow runs (`10` pages of `100`).
const MAX_RUN_PAGES: usize = 10;
const MAX_JOB_PAGES: usize = 5;
/// How long `settle` waits for GitHub to list the dispatched runs: up to 36 readings with bounded
/// exponential backoff (`1s -> 2s -> 4s -> 8s -> 10s` cap, total wait capped at 180s).
const SETTLE_READINGS: u32 = 36;
const SETTLE_POLICY: BackoffPolicy = BackoffPolicy::new(1_000, 10_000, 2, SETTLE_READINGS, Some(180_000));

/// One hourly workflow controlled by `heavy-dispatch.yml`.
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

/// Seam for reading workflow listings, run jobs, current time, and sleeping between `settle` polls.
trait HeavyEnv {
  fn runs_page(&mut self, workflow: HourlyWorkflow, page: usize) -> Result<RunsPage, Box<dyn Error>>;
  fn run_jobs(&mut self, run_id: u64) -> Result<Vec<Value>, Box<dyn Error>>;
  fn latest_schedule_id(&mut self, workflow: HourlyWorkflow) -> Result<u64, Box<dyn Error>>;
  fn pr_ci_busy(&mut self) -> Result<bool, Box<dyn Error>>;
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

  fn pr_ci_busy(&mut self) -> Result<bool, Box<dyn Error>> {
    let count_matching = |endpoint: &str, paths: &[&str]| -> Result<usize, Box<dyn Error>> {
      let body = self.api_json(endpoint)?;
      let runs = body["workflow_runs"].as_array().ok_or("missing workflow_runs")?;
      Ok(runs.iter().filter(|run| run["path"].as_str().is_some_and(|p| paths.contains(&p))).count())
    };
    let queued_pr = count_matching(
      &format!("repos/{}/actions/runs?event=pull_request&status=queued&per_page={RUNS_PER_PAGE}", self.repo),
      &PR_QUEUED_HEAVY_PATHS,
    )?;
    if queued_pr > 0 {
      return Ok(true);
    }
    let queued_mq = count_matching(
      &format!("repos/{}/actions/runs?event=merge_group&status=queued&per_page={RUNS_PER_PAGE}", self.repo),
      &MQ_QUEUED_HEAVY_PATHS,
    )?;
    if queued_mq > 0 {
      return Ok(true);
    }
    let in_progress_pr = count_matching(
      &format!("repos/{}/actions/runs?event=pull_request&status=in_progress&per_page={RUNS_PER_PAGE}", self.repo),
      &PR_IN_PROGRESS_CI_PATHS,
    )?;
    Ok(in_progress_pr >= PR_IN_PROGRESS_DEFER_THRESHOLD)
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

fn job_is_active(job: &Value) -> bool {
  job["conclusion"].as_str() != Some("skipped")
}

fn is_ci_daily_platform_job(job: &Value) -> bool {
  job_is_active(job) && job["name"].as_str().is_some_and(|name| CI_DAILY_PLATFORM_JOBS.contains(&name))
}

fn is_quint_hourly_job(job: &Value) -> bool {
  job_is_active(job) && job["name"].as_str().is_some_and(|name| name.starts_with(QUINT_HOURLY_JOB_PREFIX))
}

fn is_quint_schedule_gate_job(job: &Value) -> bool {
  job_is_active(job) && job["name"].as_str() == Some(QUINT_SCHEDULE_GATE_JOB)
}

fn is_quint_full_job(job: &Value) -> bool {
  job_is_active(job)
    && job["name"].as_str().is_some_and(|name| name == QUINT_FULL_SPECS_JOB || name.starts_with(QUINT_FULL_JOB_PREFIX))
}

/// Whether a GitHub workflow run counts as this workflow's scheduled heavy run on `main`.
///
/// - `lean-verify.yml` has a single 3-hour schedule (`57 */3 * * *`) and inputless bot dispatch.
/// - `ci.yml` distinguishes 3-hour `HEAVY_SCHEDULE` (`17 0,6,9,12,15,18,21 * * *`) from daily
///   `PLATFORM_SCHEDULE` (`17 3 * * *`) by checking that daily platform jobs (`windows`,
///   `id-allocator`, `execution-host-link-check (macos-15-intel)`) are skipped/absent; bot
///   dispatches carry the `CI hourly ` title prefix. A non-completed scheduled run whose jobs have
///   not appeared yet is treated conservatively as heavy so dispatch defers until classification is
///   possible.
/// - `quint-verify.yml` distinguishes 3-hour shards (`37 */3 * * 0-5`, `37 0,3,6,9,12,15,21 * * 6`
///   / empty-spec bot dispatch) from weekly Full (`37 18 * * 6` / spec-scoped dispatch) by checking
///   its jobs for active `Quint Verify (hourly ...)` shards. A non-completed scheduled or
///   bot-dispatched run whose jobs have not appeared yet is treated conservatively as heavy so
///   dispatch defers until classification is possible.
fn is_hourly_run(env: &mut impl HeavyEnv, workflow: HourlyWorkflow, run: &Value) -> Result<bool, Box<dyn Error>> {
  if run["head_branch"] != "main" {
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
    | HourlyWorkflow::Lean => Ok(true),
    | HourlyWorkflow::Ci => {
      if is_bot_dispatch {
        return Ok(run["display_title"].as_str().is_some_and(|title| title.starts_with(HOURLY_TITLE)));
      }
      let run_id = run["id"].as_u64().ok_or("scheduled ci run without an id")?;
      let jobs = env.run_jobs(run_id)?;
      if jobs.is_empty() {
        return Ok(is_non_completed);
      }
      Ok(!jobs.iter().any(is_ci_daily_platform_job))
    },
    | HourlyWorkflow::Quint => {
      let run_id = run["id"].as_u64().ok_or("quint run without an id")?;
      let jobs = env.run_jobs(run_id)?;
      if jobs.iter().any(|job| is_quint_hourly_job(job) || is_quint_schedule_gate_job(job)) {
        return Ok(true);
      }
      if jobs.iter().any(is_quint_full_job) {
        return Ok(false);
      }
      Ok(is_non_completed && jobs.is_empty())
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

fn run_to_last_heavy(run: &Value, head: &str, now: u64) -> Result<LastHeavyRun, Box<dyn Error>> {
  let outcome = match (run["status"].as_str(), run["conclusion"].as_str()) {
    | (Some("completed"), Some("success" | "skipped" | "neutral")) => LastOutcome::Succeeded,
    | (Some("completed"), _) => LastOutcome::Failed,
    | _ => LastOutcome::Running,
  };
  let started = epoch(run["run_started_at"].as_str().or(run["created_at"].as_str()).ok_or("run without a start")?)?;
  Ok(LastHeavyRun {
    same_head: run["head_sha"] == head,
    outcome,
    interval_elapsed: interval_elapsed(now.saturating_sub(started) / 60),
  })
}

/// Paginates `workflow`'s runs on `main` (newest first) until the newest qualifying hourly run is
/// found or history is exhausted (up to `MAX_RUN_PAGES`).
fn find_last_run(
  env: &mut impl HeavyEnv,
  workflow: HourlyWorkflow,
  head: &str,
  now: u64,
) -> Result<Option<LastHeavyRun>, Box<dyn Error>> {
  for page in 1..=MAX_RUN_PAGES {
    let listing = env.runs_page(workflow, page)?;
    for run in &listing.runs {
      if is_hourly_run(env, workflow, run)? {
        return Ok(Some(run_to_last_heavy(run, head, now)?));
      }
    }
    if !listing.has_next {
      break;
    }
  }
  Ok(None)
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

/// Reads the recent runs of `workflow` on `main` and decides whether it is due now.
fn due_now_for(env: &mut impl HeavyEnv, workflow: HourlyWorkflow, head: &str) -> Result<bool, Box<dyn Error>> {
  let now = env.now()?;
  let last = find_last_run(env, workflow, head, now)?;
  let due = heavy_run_due(last);
  println!("heavy run {} {} for {head} (last: {last:?})", workflow.key(), verdict(due));
  Ok(due)
}

/// Reads each hourly workflow's own recent runs on `main` and decides all three independently,
/// recording each workflow's latest known schedule run ID beforehand so `dispatch` can detect
/// newly started scheduled runs right before launching.
fn decide_snapshot(env: &mut impl HeavyEnv, head: &str) -> Result<DecisionSnapshot, Box<dyn Error>> {
  let ci_schedule_id = env.latest_schedule_id(HourlyWorkflow::Ci)?;
  let lean_schedule_id = env.latest_schedule_id(HourlyWorkflow::Lean)?;
  let quint_schedule_id = env.latest_schedule_id(HourlyWorkflow::Quint)?;
  if env.pr_ci_busy()? {
    println!("heavy runs for {head}: deferred (PR/MQ CI is active or waiting)");
    return Ok(DecisionSnapshot {
      verdicts: HourlyVerdicts { ci: false, lean: false, quint: false },
      ci_schedule_id,
      lean_schedule_id,
      quint_schedule_id,
    });
  }
  let now = env.now()?;
  let runs = HourlyRuns {
    ci:    find_last_run(env, HourlyWorkflow::Ci, head, now)?,
    lean:  find_last_run(env, HourlyWorkflow::Lean, head, now)?,
    quint: find_last_run(env, HourlyWorkflow::Quint, head, now)?,
  };
  let verdicts = runs.due();
  println!(
    "heavy runs for {head}: ci={} ({:?}), lean={} ({:?}), quint={} ({:?})",
    verdict(verdicts.ci),
    runs.ci,
    verdict(verdicts.lean),
    runs.lean,
    verdict(verdicts.quint),
    runs.quint,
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
    | _ => Err("expected heavy-due [settle [ci|lean|quint ...] | decide ... | decide-all ...]".into()),
  }
}

#[cfg(test)]
#[path = "heavy_dispatch_test.rs"]
mod tests;
