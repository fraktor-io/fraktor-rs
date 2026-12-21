// SPDX-License-Identifier: Apache-2.0
//! `heavy-due`: whether `heavy-dispatch.yml` starts the hourly heavy run of main (#1349).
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
use workflows_domain::{heavy_run_due, interval_elapsed, LastHeavyRun, LastOutcome};

type Check = Result<(), Box<dyn Error>>;

/// The run name `ci.yml` gives the hourly run that `heavy-dispatch.yml` starts.
const HOURLY_TITLE: &str = "CI hourly ";
const BOT: &str = "github-actions[bot]";
/// How long `settle` waits for GitHub to list the dispatched run: up to 36 readings with bounded
/// exponential backoff (`1s -> 2s -> 4s -> 8s -> 10s` cap, total wait capped at 180s).
const SETTLE_READINGS: u32 = 36;
const SETTLE_POLICY: BackoffPolicy = BackoffPolicy::new(1_000, 10_000, 2, SETTLE_READINGS, Some(180_000));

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

/// The last hourly heavy run of main among `runs` (newest first, as the API lists them).
fn last_run(runs: &[Value], head: &str, now: u64) -> Result<Option<LastHeavyRun>, Box<dyn Error>> {
  let hourly = runs.iter().find(|run| {
    run["head_branch"] == "main"
      && (run["event"] == "schedule"
        || run["event"] == "workflow_dispatch"
          && run["display_title"].as_str().is_some_and(|title| title.starts_with(HOURLY_TITLE))
          && run["triggering_actor"]["login"] == BOT)
  });
  let Some(run) = hourly else { return Ok(None) };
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
  let outcome = match last.as_deref().ok_or("missing last")? {
    | "none" => return Ok(heavy_run_due(None)),
    | "running" => LastOutcome::Running,
    | "succeeded" => LastOutcome::Succeeded,
    | "failed" => LastOutcome::Failed,
    | other => return Err(format!("unknown last {other}").into()),
  };
  let same_head = match head.as_deref().ok_or("missing head")? {
    | "same" => true,
    | "changed" => false,
    | other => return Err(format!("unknown head {other}").into()),
  };
  let interval_elapsed = interval_elapsed(minutes.ok_or("missing minutes")?);
  Ok(heavy_run_due(Some(LastHeavyRun { same_head, outcome, interval_elapsed })))
}

/// Reads the recent runs of ci.yml on main and decides whether the hourly heavy run is due now.
fn due_now() -> Result<bool, Box<dyn Error>> {
  let repo = env::var("GITHUB_REPOSITORY")?;
  let head = env::var("GITHUB_SHA")?;
  let output = Command::new("gh")
    .args(["api", &format!("repos/{repo}/actions/workflows/ci.yml/runs?branch=main&per_page=100")])
    .output()?;
  if !output.status.success() {
    return Err(format!("gh api failed: {}", String::from_utf8_lossy(&output.stderr)).into());
  }
  let body: Value = serde_json::from_slice(&output.stdout)?;
  let runs = body["workflow_runs"].as_array().ok_or("missing workflow_runs")?;
  let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
  let last = last_run(runs, &head, now)?;
  let due = heavy_run_due(last);
  println!("heavy run {} for {head} (last: {last:?})", verdict(due));
  Ok(due)
}

/// Writes `due=true|false` to `GITHUB_OUTPUT`.
fn from_github() -> Check {
  let due = due_now()?;
  writeln!(OpenOptions::new().append(true).open(env::var("GITHUB_OUTPUT")?)?, "due={due}")?;
  Ok(())
}

/// Ends the round once the next round would skip. GitHub accepts a dispatch before it lists the
/// run, so a round that ended earlier would let the next one read no run and start a second.
fn settle() -> Check {
  let mut backoff = BackoffSchedule::new(SETTLE_POLICY);
  for _ in 1..=SETTLE_READINGS {
    if !due_now()? {
      return Ok(());
    }
    let Some(delay_ms) = backoff.next_delay_ms(None) else {
      break;
    };
    sleep(Duration::from_millis(delay_ms));
  }
  Err("the dispatched hourly run is still not listed; the next round will start one".into())
}

pub(crate) fn execute(args: &[String]) -> Check {
  match args {
    | [] => from_github(),
    | [mode] if mode == "settle" => settle(),
    | [mode, rest @ ..] if mode == "decide" => {
      println!("{}", verdict(decide(rest)?));
      Ok(())
    },
    | _ => Err("expected heavy-due [settle | decide last=... head=... minutes=...]".into()),
  }
}

#[cfg(test)]
#[path = "heavy_dispatch_test.rs"]
mod tests;
