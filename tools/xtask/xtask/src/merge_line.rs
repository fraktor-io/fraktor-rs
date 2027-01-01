// SPDX-License-Identifier: Apache-2.0
//! `xtask merge-line`: move the merge line (#569, #584, #746) using verified `merge-line-domain`
//! decisions, complete GitHub pagination, pre-write head revalidation, and shadow/act modes.
use std::{collections::BTreeMap, env, fs::OpenOptions, io::Write};

use merge_line_domain::{Mode, Stage};
use serde_json::json;

mod checks;
mod graphql;
#[cfg(test)]
#[path = "merge_line_test.rs"]
mod tests;
pub(crate) mod time;
mod types;

use graphql::{apply, armed_files, read_line, GhRunner, RetryingRunner, Runner};
use time::{format_utc_rfc3339, now_unix_secs, parse_rfc3339_secs};
use types::{decide, overlaps, summary};

struct CliOptions {
  repo: String,
  mode: Mode,
  stage: Stage,
  now_override: Option<i64>,
  json_output: bool,
}

fn parse_mode(raw: &str) -> Result<Mode, String> {
  match raw.trim() {
    | "" | "shadow" => Ok(Mode::Shadow),
    | "act" => Ok(Mode::Act),
    | other => Err(format!("invalid --mode `{other}`: expected `shadow` or `act`")),
  }
}

fn parse_stage(raw: &str) -> Result<Stage, String> {
  match raw.trim() {
    | "" | "2" => Ok(Stage::Parallel),
    | "1" => Ok(Stage::Serial),
    | other => Err(format!("invalid --stage `{other}`: expected `1` or `2`")),
  }
}

fn parse_args(args: &[String]) -> Result<CliOptions, String> {
  let mut repo = env::var("GITHUB_REPOSITORY").unwrap_or_default();
  let mut mode = Mode::Shadow;
  let mut stage = Stage::Parallel;
  let mut now_override = None;
  let mut json_output = false;

  let mut i = 0;
  while i < args.len() {
    let flag = args[i].as_str();
    i += 1;
    match flag {
      | "--json" => {
        json_output = true;
      },
      | "--repo" | "--mode" | "--stage" | "--now" => {
        let val = args.get(i).ok_or_else(|| format!("missing value for {flag}"))?;
        i += 1;
        match flag {
          | "--repo" => repo = val.clone(),
          | "--mode" => mode = parse_mode(val)?,
          | "--stage" => stage = parse_stage(val)?,
          | "--now" => now_override = Some(parse_rfc3339_secs(val)?),
          | _ => unreachable!(),
        }
      },
      | other => return Err(format!("unknown argument: {other}")),
    }
  }
  if repo.trim().is_empty() {
    return Err("--repo or GITHUB_REPOSITORY is required".into());
  }
  Ok(CliOptions { repo: repo.trim().to_owned(), mode, stage, now_override, json_output })
}

struct Report {
  text: String,
  json: serde_json::Value,
  /// Reasons why PRs were left out. The run still ends with an error, so that they stay visible.
  unread: Vec<String>,
  /// Downstream errors after reading the line (such as `apply` or `armed_files` failures),
  /// carried alongside `unread` so the report is still emitted before failing the run.
  errors: Vec<String>,
}

impl Report {
  fn all_errors(&self) -> Vec<String> {
    let mut all = self.unread.clone();
    all.extend(self.errors.iter().cloned());
    all
  }
}

fn run_with_runner(opts: &CliOptions, run: &mut dyn Runner) -> Result<Report, String> {
  let read_now = match opts.now_override {
    | Some(ts) => ts,
    | None => now_unix_secs()?,
  };
  let line = read_line(run, &opts.repo, opts.stage, read_now)?;
  let mut decision = decide(&line.pulls, &line.queued_outside, opts.stage);
  let unread = line.unread_notes();
  decision.waits.extend(unread.iter().cloned());
  let mut errors = Vec::new();
  if opts.mode == Mode::Act {
    if let Err(err) = apply(run, &opts.repo, opts.mode, opts.stage, &line, &decision.actions) {
      errors.push(err);
    }
  }
  let report_now_secs = match opts.now_override {
    | Some(ts) => ts,
    | None => match now_unix_secs() {
      | Ok(ts) => ts,
      | Err(err) => {
        errors.push(err);
        read_now
      },
    },
  };
  let now_str = format_utc_rfc3339(report_now_secs);
  let files = match armed_files(run, &opts.repo, &line.pulls, &decision) {
    | Ok(files) => files,
    | Err(err) => {
      errors.push(err);
      BTreeMap::new()
    },
  };
  let shared = overlaps(&files);
  let text = summary(opts.mode, opts.stage, &now_str, &line.pulls, &decision, &shared);
  let json = json!({
    "mode": if opts.mode == Mode::Act { "act" } else { "shadow" },
    "stage": if opts.stage == Stage::Serial { 1 } else { 2 },
    "now": now_str,
    "order": decision.order,
    "actions": decision.actions.iter().map(|a| json!({
      "kind": a.kind.as_str(),
      "pr": a.pr,
      "head": a.head,
      "reason": a.reason,
    })).collect::<Vec<_>>(),
    "waits": decision.waits,
    "shared": shared.iter().map(|(a, b, paths)| json!({
      "a": a,
      "b": b,
      "paths": paths,
    })).collect::<Vec<_>>(),
  });
  Ok(Report { text, json, unread, errors })
}

pub fn execute(args: &[String]) -> Result<(), String> {
  let opts = parse_args(args)?;
  let mut runner = RetryingRunner::new(GhRunner::new());
  let report = run_with_runner(&opts, &mut runner)?;
  if opts.json_output {
    println!("{}", report.json);
  } else {
    print!("{}", report.text);
  }
  let mut errors = report.all_errors();
  if let Ok(summary_path) = env::var("GITHUB_STEP_SUMMARY") {
    if !summary_path.trim().is_empty() {
      let write_res = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&summary_path)
        .and_then(|mut out| out.write_all(report.text.as_bytes()));
      if let Err(e) = write_res {
        errors.push(format!("{summary_path}: {e}"));
      }
    }
  }
  if !errors.is_empty() {
    return Err(errors.join("; "));
  }
  Ok(())
}
