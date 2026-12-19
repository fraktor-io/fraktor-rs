// SPDX-License-Identifier: Apache-2.0
//! `xtask claude-review gate|prepare|post|next`: the trusted half of the advisory Claude review
//! workflow. `gate` runs before any pull request code is checked out and never sees the API key,
//! only boolean flags. `prepare` makes the checkout safe for the model and writes its diff.
//! `post` publishes a sanitized review or a failure comment built from fixed observations.
//! `gate` also writes which of `CLAUDE_API_KEY_1` to `CLAUDE_API_KEY_3` a run tries, rotating every
//! 60 seconds, and a verdict on each secret's shape from flags the workflow computes; `next` decides
//! whether to try the next key and records fixed observations.
use claude_review_domain::{
  check_key, classify, comment, decide, diagnose, failure_observation, in_scope, is_sha, marks, model, next_step,
  report_failure, try_order, ApiError, Decision, Diagnosis, KeyCheck, KeyChoice, KeyOrder, KeyShape, KeySource,
  Request, Step, Tried,
};
use serde_json::{Deserializer, Value};
use std::{
  env,
  error::Error,
  fs::{self, OpenOptions},
  io::{self, Write},
  path::{Path, PathBuf},
  process::Command,
};

type Outcome = Result<(), Box<dyn Error>>;

pub(super) fn execute(args: &[String]) -> Outcome {
  match args {
    | [mode] if mode == "gate" => gate(),
    | [mode] if mode == "prepare" => prepare(),
    | [mode] if mode == "post" => post(),
    | [mode] if mode == "next" => next(),
    | _ => Err("expected claude-review gate|prepare|post|next".into()),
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

/// The workflow starts only on `pull_request` `opened` and `ready_for_review`; anything else is a
/// misconfiguration, not a reason to review.
fn pull_request_number(name: &str, event: &Value) -> Result<u64, Box<dyn Error>> {
  match (name, event["action"].as_str()) {
    | ("pull_request", Some("opened" | "ready_for_review")) => {
      Ok(event["pull_request"]["number"].as_u64().ok_or("no pull request number")?)
    },
    | (_, action) => Err(format!("unsupported event {name} {}", action.unwrap_or("without an action")).into()),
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
  let number = pull_request_number(&name, &event)?;
  let order = order_from_env()?;
  let var = env::var("MODEL").unwrap_or_default();
  let model = model(&var)
    .ok_or("CLAUDE_REVIEW_MODEL must be a model name of letters, digits, '.', '-', '_' and ':'")?
    .to_owned();
  let pull = head(&repository, number)?;
  let files = items(api(&format!("repos/{repository}/pulls/{number}/files"))?);
  let comments = items(api(&format!("repos/{repository}/issues/{number}/comments"))?);
  let request = Request {
    key_present: order.first != KeyChoice::NoKey,
    same_repository: pull.same_repository,
    // A rename reports its old path in `previous_filename`; moving a reviewed file out still counts.
    in_scope: files.iter().any(|file| {
      ["filename", "previous_filename"].iter().any(|key| file[*key].as_str().is_some_and(in_scope))
    }),
    reviewed: comments.iter().any(|c| {
      marks(c["user"]["login"].as_str().unwrap_or_default(), c["body"].as_str().unwrap_or_default(), &pull.sha)
    }),
  };
  let decision = decide(request);
  if decision != Decision::Review {
    println!("::notice title=Claude Review::{}", decision.notice());
    return output(&[("run", "false".into()), ("reason", decision.code().into())]);
  }
  let mut lines = vec![
    ("run", "true".into()),
    ("reason", decision.code().into()),
    ("number", number.to_string()),
    ("sha", pull.sha),
    ("base", pull.base),
  ];
  lines.extend(order_lines(order));
  lines.push(("model", model));
  let checks = checks_from_env()?;
  for (index, check) in checks.iter().enumerate() {
    if *check == KeyCheck::Whitespace {
      let advice = Diagnosis::Whitespace.advice();
      println!("::warning title=Claude Review::CLAUDE_API_KEY_{}: {advice}", index + 1);
    }
  }
  println!("::notice title=Claude Review::key shapes {}", checks.map(KeyCheck::code).join(","));
  lines.push(("checks", checks.map(KeyCheck::code).join(",")));
  output(&lines)
}

/// One shape flag of `CLAUDE_API_KEY_<index>`, or `None` when the workflow passed none.
fn shape_flag(index: u8, name: &str) -> Result<Option<bool>, Box<dyn Error>> {
  let var = format!("KEY_{index}_{name}");
  match env::var(&var).as_deref() {
    | Err(_) => Ok(None),
    | Ok("true") => Ok(Some(true)),
    | Ok("false") => Ok(Some(false)),
    // The value is not echoed: a misconfigured step could hand the key itself here.
    | Ok(_) => Err(format!("{var} must be true or false").into()),
  }
}

/// The verdict on each secret's shape from the flags the workflow computes with expressions
/// (`KEY_N_API_PREFIX`, `KEY_N_WHITESPACE`). Only those booleans reach the gate, never a secret.
fn checks_from_env() -> Result<[KeyCheck; 3], Box<dyn Error>> {
  let mut checks = [KeyCheck::Unchecked; 3];
  for (place, index) in (1..=3u8).enumerate() {
    let (prefix, whitespace) = (shape_flag(index, "API_PREFIX")?, shape_flag(index, "WHITESPACE")?);
    checks[place] = check_key(KeyShape {
      registered: key_set(index)?,
      checked: prefix.is_some() && whitespace.is_some(),
      api_prefix: prefix.unwrap_or_default(),
      whitespace: whitespace.unwrap_or_default(),
    });
  }
  Ok(checks)
}

const DIFF: &str = "claude-review.diff";

/// Runs in the pull request checkout before the first attempt. The pull request controls every
/// entry there, so this removes each symlink outside `.git`, which would otherwise let a write or
/// the model's file tools reach outside the checkout, and then writes the diff to a new regular
/// file. The diff is removed first, so a failed fetch leaves no stale diff for an attempt.
fn prepare() -> Outcome {
  let base = env::var("BASE")?;
  let sha = env::var("SHA")?;
  if !is_sha(&base) || !is_sha(&sha) {
    return Err("BASE and SHA must be commit SHAs".into());
  }
  let removed = remove_symlinks(Path::new("."), true)?;
  println!("removed {removed} symlinks from the checkout");
  match fs::symlink_metadata(DIFF) {
    | Ok(meta) if meta.is_dir() => fs::remove_dir_all(DIFF)?,
    | Ok(_) => fs::remove_file(DIFF)?,
    | Err(error) if error.kind() == io::ErrorKind::NotFound => (),
    | Err(error) => return Err(error.into()),
  }
  let compare = format!("repos/{}/compare/{base}...{sha}", env::var("GITHUB_REPOSITORY")?);
  let output = Command::new("gh").args(["api", "-H", "Accept: application/vnd.github.diff", &compare]).output()?;
  if !output.status.success() {
    return Err("gh api compare failed".into());
  }
  // `create_new` refuses any entry that appeared since, a symlink included.
  OpenOptions::new().write(true).create_new(true).open(DIFF)?.write_all(&output.stdout)?;
  Ok(())
}

/// Removes every symlink under `dir` without following any, skipping the root's `.git`, which
/// checkout wrote and the pull request does not control. Returns how many it removed.
fn remove_symlinks(dir: &Path, root: bool) -> Result<usize, Box<dyn Error>> {
  let mut removed = 0;
  for entry in fs::read_dir(dir)? {
    let entry = entry?;
    if root && entry.file_name() == ".git" {
      continue;
    }
    let kind = entry.file_type()?;
    if kind.is_symlink() {
      fs::remove_file(entry.path())?;
      removed += 1;
    } else if kind.is_dir() {
      removed += remove_symlinks(&entry.path(), false)?;
    }
  }
  Ok(removed)
}

fn key_set(index: u8) -> Result<bool, Box<dyn Error>> {
  match env::var(format!("KEY_{index}_SET"))?.as_str() {
    | "true" => Ok(true),
    | "false" => Ok(false),
    // The value is not echoed: a misconfigured step could hand the key itself here.
    | _ => Err(format!("KEY_{index}_SET must be true or false").into()),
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

/// The API error the session in the execution log ended on: the result is an error and the last
/// assistant message is the CLI's API-error message (`is_api_error_message`). A rate limit the SDK
/// retried (`api_retry`) does not count, so a review that then fails for another reason stops
/// instead of moving to the next key.
fn api_error(messages: &[Value]) -> ApiError {
  let Some(result) = messages.iter().rev().find(|m| m["type"] == "result") else { return ApiError::Absent };
  let Some(last) = messages.iter().rev().find(|m| m["type"] == "assistant") else { return ApiError::Absent };
  if result["is_error"] == true && last["is_api_error_message"] == true {
    ApiError::parse(last["error"].as_str().unwrap_or("unknown"))
  } else {
    ApiError::Absent
  }
}

/// Where the CLI took its key from: `apiKeySource` of the session's init message.
fn key_source(messages: &[Value]) -> KeySource {
  let init = messages.iter().find(|m| m["type"] == "system" && m["subtype"] == "init");
  KeySource::parse(init.and_then(|m| m["apiKeySource"].as_str()))
}

/// The gate's `checks`, one per secret; a missing or malformed output leaves every secret unchecked.
fn parse_checks(text: &str) -> [KeyCheck; 3] {
  let mut checks = [KeyCheck::Unchecked; 3];
  for (place, code) in text.split(',').take(3).enumerate() {
    checks[place] = KeyCheck::parse(code);
  }
  checks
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
/// next key. Records each failed attempt and why a run ends in the job summary. Only a terminal
/// failure supplies the `failure` output for the comment writer.
fn next() -> Outcome {
  let order = parse_order(&env::var("ORDER")?)?;
  let tried = match env::var("TRIED")?.as_str() {
    | "1" => Tried::One,
    | "2" => Tried::Two,
    | "3" => Tried::Three,
    | other => return Err(format!("TRIED must be 1 to 3, not {other:?}").into()),
  };
  let succeeded = env::var("CONCLUSION").unwrap_or_default() == "success";
  let messages = take_log(&env::var("EXECUTION_FILE").unwrap_or_default())?;
  let attempt = Attempt::read(order, tried, &messages);
  let mut journal: Vec<(String, bool)> = (!succeeded).then(|| (attempt.note(), true)).into_iter().collect();
  let step = next_step(order, tried, classify(succeeded, attempt.error.is_key_error()));
  if !matches!(step, Step::Try(_)) {
    // Every ending goes to the job summary; only a run that did not review is also a notice.
    journal.push((step.reason().to_owned(), step != Step::Reviewed));
  }
  record(&journal)?;
  let report = match step {
    | Step::Reviewed => "reviewed",
    | step if report_failure(step) => "failed",
    | _ => "",
  };
  let (go, key, reason) = match step {
    | Step::Try(key) => ("true", key, "try"),
    | step => ("false", KeyChoice::NoKey, step.reason()),
  };
  let failure = if report == "failed" {
    [reason, attempt.error.code(), attempt.check.code(), attempt.source.code()].join("|")
  } else {
    String::new()
  };
  output(&[
    ("report", report.into()),
    ("go", go.into()),
    ("key", key.code().into()),
    ("reason", reason.into()),
    ("error", attempt.error.code().into()),
    ("diagnosis", attempt.diagnosis.code().into()),
    ("failure", failure),
  ])
}

/// What one attempt's log and the gate's `checks` say about the key it used.
struct Attempt {
  place: usize,
  used: KeyChoice,
  error: ApiError,
  source: KeySource,
  check: KeyCheck,
  diagnosis: Diagnosis,
}

impl Attempt {
  fn read(order: KeyOrder, tried: Tried, messages: &[Value]) -> Self {
    let place = tried_index(tried);
    let used = [order.first, order.second, order.third][place];
    let checks = parse_checks(&env::var("CHECKS").unwrap_or_default());
    let check = match used {
      | KeyChoice::Key1 => checks[0],
      | KeyChoice::Key2 => checks[1],
      | KeyChoice::Key3 => checks[2],
      | KeyChoice::NoKey => KeyCheck::Unset,
    };
    let (error, source) = (api_error(messages), key_source(messages));
    Self { place, used, error, source, check, diagnosis: diagnose(check, source, error) }
  }

  /// One line of fixed codes for the run page: never the API's message text or a key.
  fn note(&self) -> String {
    let attempt = format!(
      "attempt {} with CLAUDE_API_KEY_{} failed: API error `{}`, key source `{}`, key shape `{}`",
      self.place + 1,
      self.used.code(),
      self.error.code(),
      self.source.code(),
      self.check.code()
    );
    format!("{attempt}; diagnosis `{}`: {}", self.diagnosis.code(), self.diagnosis.advice())
  }
}

/// Appends each line to the job summary, and prints those marked as notices.
fn record(journal: &[(String, bool)]) -> Outcome {
  for (line, _) in journal.iter().filter(|(_, notice)| *notice) {
    println!("::notice title=Claude Review::{line}");
  }
  if let Ok(summary) = env::var("GITHUB_STEP_SUMMARY") {
    let mut file = OpenOptions::new().append(true).create(true).open(summary)?;
    for (line, _) in journal {
      writeln!(file, "Claude Review: {line}")?;
    }
  }
  Ok(())
}

const fn tried_index(tried: Tried) -> usize {
  match tried {
    | Tried::Zero | Tried::One => 0,
    | Tried::Two => 1,
    | Tried::Three => 2,
  }
}

fn failure_comment(evidence: &str) -> String {
  let fields: Vec<_> = evidence.split('|').collect();
  let (reason, error, diagnosis) = match fields.as_slice() {
    | [reason, error, check, source] if [Step::Stopped.reason(), Step::Exhausted.reason()].contains(reason) => {
      let source = match *source {
        | "env" => KeySource::Environment,
        | "none" => KeySource::Absent,
        | _ => KeySource::Other,
      };
      let (error, diagnosis) = failure_observation(ApiError::parse(error), KeyCheck::parse(check), source);
      (*reason, error, diagnosis)
    },
    | _ => ("unknown", ApiError::Unknown, None),
  };
  let error = error.code();
  let diagnosis = diagnosis.map_or("unknown", Diagnosis::code);
  format!(
    "Claude Review could not complete this review.\n\n\
     | End reason | Last API error | Diagnosis |\n\
     | --- | --- | --- |\n\
     | {reason} | `{error}` | `{diagnosis}` |\n"
  )
}

fn post() -> Outcome {
  let number: u64 = env::var("PR_NUMBER")?.parse()?;
  let sha = env::var("SHA")?;
  let body = match env::var("REPORT").as_deref() {
    | Ok("failed") if is_sha(&sha) => Some(failure_comment(&env::var("FAILURE").unwrap_or_default())),
    | Ok("reviewed") | Err(env::VarError::NotPresent) => {
      let raw = env::var("SUMMARY").unwrap_or_default();
      let summary = serde_json::from_str::<Value>(&raw).ok().and_then(|v| v["summary"].as_str().map(str::to_owned));
      comment(&sha, summary.as_deref().unwrap_or_default())
    },
    | _ => None,
  };
  let Some(body) = body else {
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
