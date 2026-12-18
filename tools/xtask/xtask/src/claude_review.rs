// SPDX-License-Identifier: Apache-2.0
//! `xtask claude-review gate|post`: the trusted half of the advisory Claude review workflow.
//! `gate` runs before any pull request code is checked out and never sees the API key, only
//! whether it is set. `post` publishes the model's summary through `comment`, never verbatim.
use claude_review_domain::{comment, decide, in_scope, is_sha, marks, Association, Decision, Request, Trigger};
use serde_json::{Deserializer, Value};
use std::{
  env,
  error::Error,
  fs::{self, OpenOptions},
  io::Write,
  path::PathBuf,
  process::Command,
};

type Outcome = Result<(), Box<dyn Error>>;

pub(super) fn execute(args: &[String]) -> Outcome {
  match args {
    | [mode] if mode == "gate" => gate(),
    | [mode] if mode == "post" => post(),
    | _ => Err("expected claude-review gate|post".into()),
  }
}

/// `gh api --paginate` prints one JSON document per page.
fn api(path: &str) -> Result<Vec<Value>, Box<dyn Error>> {
  let output = Command::new("gh").args(["api", "--paginate", path]).output()?;
  if !output.status.success() {
    return Err(format!("gh api {path} failed").into());
  }
  Ok(Deserializer::from_slice(&output.stdout).into_iter::<Value>().collect::<Result<_, _>>()?)
}

fn items(pages: Vec<Value>) -> Vec<Value> {
  pages.into_iter().flat_map(|page| page.as_array().cloned().unwrap_or_default()).collect()
}

fn association(event: &Value) -> Association {
  match event["comment"]["author_association"].as_str() {
    | Some("OWNER") => Association::Owner,
    | Some("MEMBER") => Association::Member,
    | Some("COLLABORATOR") => Association::Collaborator,
    | _ => Association::Other,
  }
}

fn trigger(name: &str, event: &Value) -> Result<Trigger, Box<dyn Error>> {
  match (name, event["action"].as_str()) {
    | ("pull_request", Some("opened")) => Ok(Trigger::Opened),
    | ("pull_request", Some("ready_for_review")) => Ok(Trigger::ReadyForReview),
    | ("issue_comment", Some("created")) => Ok(Trigger::Comment),
    | _ => Err(format!("unsupported event {name}").into()),
  }
}

struct Head {
  same_repository: bool,
  sha: String,
  base: String,
}

fn head(repository: &str, number: u64) -> Result<Head, Box<dyn Error>> {
  let pull = api(&format!("repos/{repository}/pulls/{number}"))?.pop().ok_or("empty pull request")?;
  let sha = pull["head"]["sha"].as_str().unwrap_or_default().to_owned();
  let base = pull["base"]["sha"].as_str().unwrap_or_default().to_owned();
  if !is_sha(&sha) || !is_sha(&base) {
    return Err("pull request without a head or base commit".into());
  }
  Ok(Head { same_repository: pull["head"]["repo"]["full_name"].as_str() == Some(repository), sha, base })
}

fn output(lines: &[(&str, String)]) -> Outcome {
  let mut file = OpenOptions::new().append(true).open(env::var("GITHUB_OUTPUT")?)?;
  for (key, value) in lines {
    writeln!(file, "{key}={value}")?;
  }
  Ok(())
}

fn gate() -> Outcome {
  let name = env::var("GITHUB_EVENT_NAME")?;
  let event: Value = serde_json::from_slice(&fs::read(env::var("GITHUB_EVENT_PATH")?)?)?;
  let repository = env::var("GITHUB_REPOSITORY")?;
  let trigger = trigger(&name, &event)?;
  let number = event["pull_request"]["number"].as_u64().or(event["issue"]["number"].as_u64()).ok_or("no number")?;
  let on_pull_request = trigger != Trigger::Comment || event["issue"]["pull_request"].is_object();
  let mut request = Request {
    trigger,
    association: association(&event),
    key_present: env::var("KEY_PRESENT")? == "true",
    on_pull_request,
    mentioned: event["comment"]["body"].as_str().is_some_and(|body| body.contains("@claude")),
    same_repository: false,
    in_scope: false,
    reviewed: false,
  };
  let mut found = None;
  if on_pull_request {
    let pull = head(&repository, number)?;
    let files = items(api(&format!("repos/{repository}/pulls/{number}/files"))?);
    let comments = items(api(&format!("repos/{repository}/issues/{number}/comments"))?);
    request.same_repository = pull.same_repository;
    // A rename reports its old path in `previous_filename`; moving a reviewed file out still counts.
    request.in_scope = files.iter().any(|file| {
      ["filename", "previous_filename"].iter().any(|key| file[*key].as_str().is_some_and(in_scope))
    });
    request.reviewed = comments.iter().any(|c| {
      marks(c["user"]["login"].as_str().unwrap_or_default(), c["body"].as_str().unwrap_or_default(), &pull.sha)
    });
    found = Some(pull);
  }
  let decision = decide(request);
  if decision != Decision::Review {
    println!("::notice title=Claude Review::{}", decision.notice());
    return output(&[("run", "false".into()), ("reason", decision.code().into())]);
  }
  let pull = found.ok_or("review without a pull request")?;
  output(&[
    ("run", "true".into()),
    ("reason", decision.code().into()),
    ("number", number.to_string()),
    ("sha", pull.sha),
    ("base", pull.base),
  ])
}

fn post() -> Outcome {
  let number: u64 = env::var("PR_NUMBER")?.parse()?;
  let sha = env::var("SHA")?;
  let raw = env::var("SUMMARY").unwrap_or_default();
  let summary = serde_json::from_str::<Value>(&raw).ok().and_then(|v| v["summary"].as_str().map(str::to_owned));
  let Some(body) = comment(&sha, summary.as_deref().unwrap_or_default()) else {
    println!("::warning title=Claude Review::the review returned no summary, so nothing was posted");
    return Ok(());
  };
  let file = PathBuf::from(env::var("RUNNER_TEMP")?).join("claude-review.md");
  fs::write(&file, body)?;
  let status = Command::new("gh")
    .args(["pr", "comment", &number.to_string(), "--repo", &env::var("GITHUB_REPOSITORY")?, "--body-file"])
    .arg(&file)
    .status()?;
  if !status.success() {
    return Err("gh pr comment failed".into());
  }
  Ok(())
}
