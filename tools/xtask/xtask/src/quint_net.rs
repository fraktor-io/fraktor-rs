// SPDX-License-Identifier: Apache-2.0
//! Bind the hourly handoff to the exact first attempt returned by Heavy Dispatch.
use std::{env, io};

use check_domain::merge_group_gate::report_hourly_quint;
use serde_json::Value;

use crate::merge_group_gate::{parse_event, parse_outcome};

fn run_id(repo: &str, url: &str) -> Result<u64, String> {
  url
    .strip_prefix(&format!("https://github.com/{repo}/actions/runs/"))
    .and_then(|id| id.parse::<u64>().ok())
    .filter(|id| *id > 0 && url.ends_with(&format!("/{id}")))
    .ok_or_else(|| "expected a run URL in the current repository".into())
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
  let hourly = match run["path"].as_str() {
    | Some(".github/workflows/ci.yml") => run["display_title"] == format!("CI hourly {sha}"),
    | Some(".github/workflows/quint-verify.yml") => run["display_title"] == "Quint Verify",
    | _ => false,
  };
  let trusted = hourly
    && run["actor"]["login"] == "github-actions[bot]"
    && run["triggering_actor"]["login"] == "github-actions[bot]";
  let event = parse_event(run["event"].as_str().unwrap_or_default())?;
  let outcome = parse_outcome(run["conclusion"].as_str().unwrap_or_default())?;
  let publish = report_hourly_quint(event, run["head_branch"] == "main", trusted, outcome);
  Ok(format!("report={publish}\nsha={sha}"))
}

pub(super) fn execute(args: &[String]) -> Result<(), String> {
  let repo = env::var("GITHUB_REPOSITORY").map_err(|err| err.to_string())?;
  let [action, url] = args else { return Err("expected quint-net <identify|report> <run-url>".into()) };
  let id = run_id(&repo, url)?;
  match action.as_str() {
    | "identify" => println!("id={id}"),
    | "report" => {
      let run: Value = serde_json::from_reader(io::stdin().lock()).map_err(|err| err.to_string())?;
      println!("{}", report(&repo, id, &run)?);
    },
    | _ => return Err("unknown quint-net action".into()),
  }
  Ok(())
}
