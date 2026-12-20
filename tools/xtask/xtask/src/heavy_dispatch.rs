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
use workflows_domain::{
  heavy_run_due, heavy_runs_due, interval_elapsed, HourlyRuns, HourlyVerdicts, LastHeavyRun, LastOutcome,
};

type Check = Result<(), Box<dyn Error>>;

/// The run name `ci.yml` gives the hourly run that `heavy-dispatch.yml` starts.
const HOURLY_TITLE: &str = "CI hourly ";
const BOT: &str = "github-actions[bot]";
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

  fn started_env(self) -> &'static str {
    match self {
      | Self::Ci => "STARTED_CI",
      | Self::Lean => "STARTED_LEAN",
      | Self::Quint => "STARTED_QUINT",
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

  /// Whether a GitHub workflow run counts as this workflow's hourly run on `main`.
  ///
  /// For `quint-verify.yml`, both `schedule` events (hourly shards `23 * * * *` and weekly Full
  /// `0 18 * * 6`) are `event == "schedule"` on `main` and count as an hourly run in the listing.
  fn is_hourly_run(self, run: &Value) -> bool {
    if run["head_branch"] != "main" {
      return false;
    }
    if run["event"] == "schedule" {
      return true;
    }
    if run["event"] != "workflow_dispatch" || run["triggering_actor"]["login"] != BOT {
      return false;
    }
    match self {
      | Self::Ci => run["display_title"].as_str().is_some_and(|title| title.starts_with(HOURLY_TITLE)),
      | Self::Lean | Self::Quint => true,
    }
  }
}

/// Seam for reading workflow listings, current time, and sleeping between `settle` polls.
trait HeavyEnv {
  fn runs(&mut self, workflow: HourlyWorkflow) -> Result<Vec<Value>, Box<dyn Error>>;
  fn now(&self) -> Result<u64, Box<dyn Error>>;
  fn pause(&mut self, duration: Duration);
}

struct GitHubEnv {
  repo: String,
}

impl HeavyEnv for GitHubEnv {
  fn runs(&mut self, workflow: HourlyWorkflow) -> Result<Vec<Value>, Box<dyn Error>> {
    let output = Command::new("gh")
      .args([
        "api",
        &format!("repos/{}/actions/workflows/{}/runs?branch=main&per_page=100", self.repo, workflow.file()),
      ])
      .output()?;
    if !output.status.success() {
      return Err(format!("gh api failed for {}: {}", workflow.file(), String::from_utf8_lossy(&output.stderr)).into());
    }
    let body: Value = serde_json::from_slice(&output.stdout)?;
    let runs = body["workflow_runs"].as_array().ok_or("missing workflow_runs")?;
    Ok(runs.clone())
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

/// The last hourly run of `workflow` on `main` among `runs` (newest first, as the API lists them).
fn last_run(
  workflow: HourlyWorkflow,
  runs: &[Value],
  head: &str,
  now: u64,
) -> Result<Option<LastHeavyRun>, Box<dyn Error>> {
  let Some(run) = runs.iter().find(|run| workflow.is_hourly_run(run)) else { return Ok(None) };
  let outcome = match (run["status"].as_str(), run["conclusion"].as_str()) {
    | (Some("completed"), Some("success" | "skipped" | "neutral")) => LastOutcome::Succeeded,
    | (Some("completed"), _) => LastOutcome::Failed,
    | _ => LastOutcome::Running,
  };
  let started = epoch(run["run_started_at"].as_str().or(run["created_at"].as_str()).ok_or("run without a start")?)?;
  Ok(Some(LastHeavyRun {
    same_head: run["head_sha"] == head,
    outcome,
    interval_elapsed: interval_elapsed(now.saturating_sub(started) / 60),
  }))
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
  Ok(heavy_runs_due(HourlyRuns {
    ci:    ci.ok_or("missing ci")?,
    lean:  lean.ok_or("missing lean")?,
    quint: quint.ok_or("missing quint")?,
  }))
}

/// Reads the recent runs of `workflow` on `main` and decides whether it is due now.
fn due_now_for(env: &mut impl HeavyEnv, workflow: HourlyWorkflow, head: &str) -> Result<bool, Box<dyn Error>> {
  let runs = env.runs(workflow)?;
  let now = env.now()?;
  let last = last_run(workflow, &runs, head, now)?;
  let due = heavy_run_due(last);
  println!("heavy run {} {} for {head} (last: {last:?})", workflow.key(), verdict(due));
  Ok(due)
}

/// Reads each hourly workflow's own recent runs on `main` and decides all three independently.
fn due_now(env: &mut impl HeavyEnv, head: &str) -> Result<HourlyVerdicts, Box<dyn Error>> {
  let now = env.now()?;
  let ci_runs = env.runs(HourlyWorkflow::Ci)?;
  let lean_runs = env.runs(HourlyWorkflow::Lean)?;
  let quint_runs = env.runs(HourlyWorkflow::Quint)?;
  let runs = HourlyRuns {
    ci:    last_run(HourlyWorkflow::Ci, &ci_runs, head, now)?,
    lean:  last_run(HourlyWorkflow::Lean, &lean_runs, head, now)?,
    quint: last_run(HourlyWorkflow::Quint, &quint_runs, head, now)?,
  };
  let verdicts = heavy_runs_due(runs);
  println!(
    "heavy runs for {head}: ci={} ({:?}), lean={} ({:?}), quint={} ({:?})",
    verdict(verdicts.ci),
    runs.ci,
    verdict(verdicts.lean),
    runs.lean,
    verdict(verdicts.quint),
    runs.quint,
  );
  Ok(verdicts)
}

/// Writes `ci=true|false`, `lean=true|false`, and `quint=true|false` to `GITHUB_OUTPUT`.
fn from_github() -> Check {
  let repo = env::var("GITHUB_REPOSITORY")?;
  let head = env::var("GITHUB_SHA")?;
  let mut github = GitHubEnv { repo };
  let verdicts = due_now(&mut github, &head)?;
  let mut output = OpenOptions::new().append(true).open(env::var("GITHUB_OUTPUT")?)?;
  writeln!(output, "ci={}\nlean={}\nquint={}", verdicts.ci, verdicts.lean, verdicts.quint)?;
  Ok(())
}

/// Ends the round once every workflow this round dispatched is listed so the next round skips it.
fn settle_workflows(env: &mut impl HeavyEnv, head: &str, started: &[HourlyWorkflow], max_readings: u32) -> Check {
  let mut pending: Vec<HourlyWorkflow> = started.to_vec();
  if pending.is_empty() {
    return Err("no started workflows specified for settle".into());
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

fn started_from_args_or_env(args: &[String]) -> Result<Vec<HourlyWorkflow>, Box<dyn Error>> {
  if !args.is_empty() {
    return args.iter().map(|arg| HourlyWorkflow::from_key(arg)).collect();
  }
  let mut started = Vec::new();
  for workflow in HourlyWorkflow::ALL {
    if env::var(workflow.started_env()).ok().as_deref() == Some("true") {
      started.push(workflow);
    }
  }
  Ok(started)
}

fn settle(args: &[String]) -> Check {
  let repo = env::var("GITHUB_REPOSITORY")?;
  let head = env::var("GITHUB_SHA")?;
  let started = started_from_args_or_env(args)?;
  let mut github = GitHubEnv { repo };
  settle_workflows(&mut github, &head, &started, SETTLE_READINGS)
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
