// SPDX-License-Identifier: Apache-2.0
//! `xtask claude-review gate|post|next`: the trusted half of the advisory Claude review workflow.
//! `gate` runs before any pull request code is checked out and never sees the API key, only
//! whether it is set. `post` publishes the model's summary through `comment`, never verbatim.
//! `gate` also writes which of `CLAUDE_API_KEY_1` to `CLAUDE_API_KEY_3` a run tries, rotating every
//! 60 seconds, and `next` decides after each attempt whether to try the next key.
use claude_review_domain::{
  classify, comment, decide, in_scope, is_key_error, is_sha, marks, next_step, try_order, Association, Decision,
  KeyChoice, KeyOrder, Request, Step, Tried, Trigger,
};
use serde_json::{Deserializer, Value};
use std::{
  env,
  error::Error,
  fs::{self, OpenOptions},
  io::{self, Write},
  path::PathBuf,
  process::Command,
};

type Outcome = Result<(), Box<dyn Error>>;

pub(super) fn execute(args: &[String]) -> Outcome {
  match args {
    | [mode] if mode == "gate" => gate(),
    | [mode] if mode == "post" => post(),
    | [mode] if mode == "next" => next(),
    | _ => Err("expected claude-review gate|post|next".into()),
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
  let order = order_from_env()?;
  let mut request = Request {
    trigger,
    association: association(&event),
    key_present: order.first != KeyChoice::NoKey,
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
  let mut lines = vec![
    ("run", "true".into()),
    ("reason", decision.code().into()),
    ("number", number.to_string()),
    ("sha", pull.sha),
    ("base", pull.base),
  ];
  lines.extend(order_lines(order));
  output(&lines)
}

fn key_set(index: u8) -> Result<bool, Box<dyn Error>> {
  match env::var(format!("KEY_{index}_SET"))?.as_str() {
    | "true" => Ok(true),
    | "false" => Ok(false),
    | other => Err(format!("KEY_{index}_SET must be true or false, not {other:?}").into()),
  }
}

/// The try order for `UNIX_SECONDS` and whether each of `CLAUDE_API_KEY_1` to
/// `CLAUDE_API_KEY_3` is registered. Only the presence flags are read, never a secret.
fn order_from_env() -> Result<KeyOrder, Box<dyn Error>> {
  let unix_seconds: u64 = env::var("UNIX_SECONDS")?.parse()?;
  Ok(try_order(unix_seconds, key_set(1)?, key_set(2)?, key_set(3)?))
}

/// `order=a,b,c` plus one output per place, which the attempt steps read their key index from.
fn order_lines(order: KeyOrder) -> Vec<(&'static str, String)> {
  let codes = [order.first.code(), order.second.code(), order.third.code()];
  vec![
    ("order", codes.join(",")),
    ("key_1", codes[0].into()),
    ("key_2", codes[1].into()),
    ("key_3", codes[2].into()),
  ]
}

fn parse_order(text: &str) -> Result<KeyOrder, Box<dyn Error>> {
  let places: Vec<KeyChoice> =
    text.split(',').map(|code| KeyChoice::parse(code).ok_or(format!("invalid key {code:?}"))).collect::<Result<_, _>>()?;
  let [first, second, third] = places[..] else { return Err("ORDER needs three places".into()) };
  Ok(KeyOrder { first, second, third })
}

/// Whether the session in the execution log ended because its key failed: the result is an error
/// and the last assistant message is the CLI's API-error message (`is_api_error_message`) with a
/// key error code. A rate limit the SDK retried (`api_retry`) does not count, so a review that
/// then fails for another reason stops instead of moving to the next key.
fn key_failed(messages: &[Value]) -> bool {
  let Some(result) = messages.iter().rev().find(|m| m["type"] == "result") else { return false };
  let Some(last) = messages.iter().rev().find(|m| m["type"] == "assistant") else { return false };
  result["is_error"] == true && last["is_api_error_message"] == true && last["error"].as_str().is_some_and(is_key_error)
}

/// Reads the attempt's execution log and removes it. The action writes every attempt's log to one
/// fixed path and re-exports a file left there when an attempt fails before its session, so a log
/// left behind would make that failure look like the previous attempt's.
fn take_log(execution_file: &str) -> Result<Vec<Value>, Box<dyn Error>> {
  if execution_file.is_empty() {
    return Ok(vec![]);
  }
  let messages = match fs::read(execution_file) {
    | Ok(text) => match serde_json::from_slice::<Value>(&text) {
      | Ok(Value::Array(messages)) => messages,
      | _ => vec![],
    },
    | Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(vec![]),
    | Err(error) => return Err(error.into()),
  };
  fs::remove_file(execution_file)?;
  Ok(messages)
}

/// After attempt `TRIED`, decides from its `CONCLUSION` and `EXECUTION_FILE` whether to try the
/// next key. Writes `go`, `key` and `reason`, and records why a run ends in the job summary.
fn next() -> Outcome {
  let order = parse_order(&env::var("ORDER")?)?;
  let tried = match env::var("TRIED")?.as_str() {
    | "1" => Tried::One,
    | "2" => Tried::Two,
    | "3" => Tried::Three,
    | other => return Err(format!("TRIED must be 1 to 3, not {other:?}").into()),
  };
  let succeeded = env::var("CONCLUSION").unwrap_or_default() == "success";
  let last = classify(succeeded, key_failed(&take_log(&env::var("EXECUTION_FILE").unwrap_or_default())?));
  match next_step(order, tried, last) {
    | Step::Try(key) => output(&[("go", "true".into()), ("key", key.code().into()), ("reason", "try".into())]),
    | step => {
      if step != Step::Reviewed {
        println!("::notice title=Claude Review::{}", step.reason());
      }
      if let Ok(summary) = env::var("GITHUB_STEP_SUMMARY") {
        writeln!(OpenOptions::new().append(true).create(true).open(summary)?, "Claude Review: {}", step.reason())?;
      }
      output(&[("go", "false".into()), ("key", "none".into()), ("reason", step.reason().into())])
    },
  }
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
