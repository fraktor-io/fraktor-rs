// SPDX-License-Identifier: Apache-2.0
//! Bind the hourly handoff to the exact first attempt returned by Heavy Dispatch.
use std::{
  env, io,
  process::Command,
  thread::sleep,
  time::{Duration, Instant},
};

use check_domain::merge_group_gate::{hourly_source, report_hourly_quint, wait_for_first, JobOutcome};
use retry_backoff_domain::{BackoffPolicy, BackoffSchedule};
use serde_json::Value;

use crate::merge_group_gate::{parse_event, parse_outcome};

mod client;
mod format;
mod model;
mod parse;
mod publish;
mod sweep;
#[cfg(test)]
#[path = "quint_net_test.rs"]
mod tests;

fn run_id(repo: &str, url: &str) -> Result<u64, String> {
  url
    .strip_prefix(&format!("https://github.com/{repo}/actions/runs/"))
    .and_then(|id| id.parse::<u64>().ok())
    .filter(|id| *id > 0 && url.ends_with(&format!("/{id}")))
    .ok_or_else(|| "expected a run URL in the current repository".into())
}

const HOURLY_SHARDS: u8 = 24;

fn is_hourly_shard_job(job: &Value) -> bool {
  job["conclusion"] != "skipped"
    && (1..=HOURLY_SHARDS).any(|n| job["name"] == format!("Quint Verify (hourly {n}/{HOURLY_SHARDS})"))
}

fn report(repo: &str, id: u64, run: &Value) -> Result<String, String> {
  let sha = run["head_sha"].as_str().unwrap_or_default();
  if run["id"] != id
    || run["run_attempt"] != 1
    || run["status"] != "completed"
    || run["repository"]["full_name"] != repo
    || run["head_repository"]["full_name"] != repo
    || sha.len() != 40
    || !sha.bytes().all(|byte| byte.is_ascii_hexdigit())
  {
    return Err("expected the completed first attempt of the dispatched run".into());
  }
  let shard = run["jobs"].as_array().is_some_and(|jobs| jobs.iter().any(is_hourly_shard_job));
  let trusted = hourly_source(
    run["path"] == ".github/workflows/ci.yml",
    run["display_title"] == format!("CI hourly {sha}"),
    run["path"] == ".github/workflows/quint-verify.yml",
    run["display_title"] == "Quint Verify",
    shard,
    run["actor"]["login"] == "github-actions[bot]",
    run["triggering_actor"]["login"] == "github-actions[bot]",
  );
  let event = parse_event(run["event"].as_str().unwrap_or_default())?;
  let outcome = match run["conclusion"].as_str().unwrap_or_default() {
    | "timed_out" => JobOutcome::Failure,
    | other => parse_outcome(other)?,
  };
  let publish = report_hourly_quint(event, run["head_branch"] == "main", trusted, outcome);
  Ok(format!("report={publish}\nsha={sha}"))
}

fn api(path: &str) -> Result<Value, String> {
  let out = Command::new("gh").args(["api", path]).output().map_err(|err| err.to_string())?;
  if !out.status.success() {
    return Err(format!("cannot read {path}: {}", String::from_utf8_lossy(&out.stderr)));
  }
  serde_json::from_slice(&out.stdout).map_err(|err| err.to_string())
}

const WATCH_BACKOFF_POLICY: BackoffPolicy = BackoffPolicy::unbounded(15_000, 60_000, 2);

fn watch(repo: &str, id: u64) -> Result<String, String> {
  let path = format!("repos/{repo}/actions/runs/{id}/attempts/1");
  let deadline = Instant::now() + Duration::from_secs(170 * 60);
  let mut backoff = BackoffSchedule::new(WATCH_BACKOFF_POLICY);
  loop {
    let mut run = api(&path)?;
    if !wait_for_first(run["run_attempt"] == 1, run["status"] == "completed") {
      if run["path"] == ".github/workflows/quint-verify.yml" {
        let jobs = api(&format!("{path}/jobs?per_page=100"))?;
        let list = jobs["jobs"].as_array().ok_or("missing first attempt jobs")?;
        if list.is_empty() || jobs["total_count"] != list.len() {
          return Err("incomplete first attempt jobs".into());
        }
        run["jobs"] = jobs["jobs"].clone();
      }
      return report(repo, id, &run);
    }
    let now = Instant::now();
    if now >= deadline {
      return Err(format!("timed out waiting for {path}"));
    }
    let remaining_ms = deadline.saturating_duration_since(now).as_millis().min(u64::MAX as u128) as u64;
    let delay_ms = backoff.next_delay_ms(Some(remaining_ms)).unwrap_or(remaining_ms);
    sleep(Duration::from_millis(delay_ms));
  }
}

pub(super) fn execute(args: &[String]) -> Result<(), String> {
  if let Some(first) = args.first().map(String::as_str) {
    if first == "publish" {
      return publish::execute(&args[1..]);
    }
    if first == "sweep" || first == "rehearse" {
      return sweep::execute(&args[1..], first == "rehearse");
    }
  }
  let repo = env::var("GITHUB_REPOSITORY").map_err(|err| err.to_string())?;
  let [action, url] = args else {
    return Err("expected quint-net <identify|watch|report> <run-url> or quint-net <publish|sweep|rehearse> [--root <dir>]".into());
  };
  let id = run_id(&repo, url)?;
  match action.as_str() {
    | "watch" => println!("id={id}\n{}", watch(&repo, id)?),
    | "identify" => println!("id={id}"),
    | "report" => {
      let run: Value = serde_json::from_reader(io::stdin().lock()).map_err(|err| err.to_string())?;
      println!("{}", report(&repo, id, &run)?);
    },
    | _ => return Err("unknown quint-net action".into()),
  }
  Ok(())
}
