// SPDX-License-Identifier: Apache-2.0
#![cfg(unix)]

use std::{
  cell::RefCell,
  fs,
  path::{Path, PathBuf},
  process::Command,
  rc::Rc,
  sync::OnceLock,
};

use draft_ready::{count_queued_heavy_runs, Failure};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use serde_json::{json, Value};
use tempfile::tempdir;

#[derive(Deserialize)]
struct Page {
  total: u64,
  runs:  Vec<Run>,
}

#[derive(Deserialize)]
struct Run {
  id:    u64,
  path:  String,
  event: String,
}

#[derive(Deserialize)]
struct Runners {
  min:  i64,
  free: i64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Outcome {
  reads:    usize,
  waits:    Vec<u64>,
  count:    i64,
  error:    String,
  free:     i64,
  deferred: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Rule {
  Current,
  FirstPageOnly,
  /// The rule before #2333: a run counts whatever its event is.
  EventBlind,
}

fn queued_run(run: &Run, rule: Rule) -> Value {
  let mut queued = json!({"id": run.id, "path": run.path});
  if rule == Rule::EventBlind {
    return queued;
  }
  match run.event.as_str() {
    | "" => {},
    | "not text" => queued["event"] = json!(7),
    | event => queued["event"] = json!(event),
  }
  queued
}

fn payload(page: &Page, rule: Rule) -> Value {
  let runs: Vec<_> = page.runs.iter().map(|run| queued_run(run, rule)).collect();
  json!({"total_count": page.total, "workflow_runs": runs})
}

fn draft_ready() -> &'static Path {
  static BIN: OnceLock<PathBuf> = OnceLock::new();
  BIN.get_or_init(|| {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR")).join("draft-ready/Cargo.toml");
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "--message-format=json", "--manifest-path"])
      .arg(manifest)
      .output()
      .unwrap();
    assert_eq!(
      output.status.code(),
      Some(0),
      "could not build draft-ready: {}",
      String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .expect("draft-ready executable")
  })
}

fn runner_list(runners: &Runners) -> Value {
  let online: Vec<_> = (0..20)
    .map(|id| json!({"id": id, "status": "online", "busy": id >= runners.free, "labels": [{"name": "fraktor-pr"}]}))
    .collect();
  json!({"total_count": online.len(), "runners": online})
}

fn write_responses(dir: &Path, pages: &[Page], runners: &Runners, rule: Rule) -> Result<()> {
  fs::write(dir.join("reads"), "0\n")?;
  fs::write(
    dir.join("list"),
    json!({"data":{"repository":{
      "mergeQueue":{"entries":{"totalCount":0}},
      "pullRequests":{"totalCount":1,"pageInfo":{"hasNextPage":false},"nodes":[{
        "id":"1","number":1,"createdAt":"2026-01-01T00:00:00Z","isDraft":true,"isInMergeQueue":false,
        "labels":{"totalCount":0,"nodes":[]}
      }]}
    }}})
    .to_string(),
  )?;
  for (index, page) in pages.iter().enumerate() {
    fs::write(dir.join(format!("page-{index}")), payload(page, rule).to_string())?;
  }
  if runners.free >= 0 {
    fs::write(dir.join("runners"), runner_list(runners).to_string())?;
  }
  Ok(())
}

fn run_cli(pages: &[Page], runners: &Runners, rule: Rule) -> Result<Outcome> {
  let dir = tempdir()?;
  write_responses(dir.path(), pages, runners, rule)?;
  let stubs = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/draft-ready-queued-runs-stub");
  let out = Command::new(draft_ready())
    .current_dir(dir.path())
    .env_clear()
    .env("PATH", stubs)
    .env("DRAFT_READY_READ_TOKEN", "reader")
    .env("DRAFT_READY_MAX_ACTIVE_READY", "1")
    .env("DRAFT_READY_MAX_QUEUED_RUNS", "0")
    .env("DRAFT_READY_MIN_FREE_PR_RUNNERS", if runners.min < 0 { String::new() } else { runners.min.to_string() })
    .output()?;
  let log = String::from_utf8(out.stderr)?;
  let mut waits = Vec::new();
  let mut error = "";
  for line in log.lines() {
    if let Some(delay) = line.strip_prefix("draft-ready: queued-runs: retrying incomplete queued runs after ") {
      waits.push(delay.strip_suffix(" ms").expect("retry delay in milliseconds").parse()?);
    } else if let Some(reason) = line.strip_prefix("draft-ready: queued-runs: ") {
      error = reason;
    }
  }
  assert_eq!(
    out.status.code(),
    Some(i32::from(!error.is_empty() || log.contains("draft-ready: pr-runners: HTTP 403"))),
    "exit status disagrees with stderr: {log}"
  );
  let stdout = String::from_utf8(out.stdout)?;
  let mut records = stdout.lines().map(serde_json::from_str::<Value>);
  let summary = records.next().expect("draft-ready summary")?;
  let number = |field: &str| match summary.get(field).unwrap_or_else(|| panic!("{field} in summary")) {
    | Value::Null => -1,
    | value => value.as_i64().unwrap_or_else(|| panic!("numeric {field}")),
  };
  let draft = records.next().expect("regular draft verdict")?;
  let deferred = draft["verdict"] == "defer:backpressure";
  assert_eq!(summary["backpressured"], deferred, "summary {summary} disagrees with {draft}");
  let reads = fs::read_to_string(dir.path().join("reads"))?.trim().parse()?;
  Ok(Outcome {
    reads,
    waits,
    count: number("queued_heavy_runs"),
    error: error.into(),
    free: number("free_pr_runners"),
    deferred,
  })
}

fn stop_after_first_page(pages: &[Page]) -> Outcome {
  let (count, error) = match count_queued_heavy_runs(&payload(&pages[0], Rule::FirstPageOnly)) {
    | Ok(count) => (i64::from(count), ""),
    | Err(Failure::Stop("queued-runs", error)) => (-1, error),
    | other => panic!("unexpected first-page count: {other:?}"),
  };
  Outcome { reads: 1, waits: Vec::new(), count, error: error.into(), free: -1, deferred: count != 0 }
}

struct Replay {
  rule:         Rule,
  observations: Rc<RefCell<Vec<Observation>>>,
}

#[derive(Debug, PartialEq, Eq)]
struct Observation {
  action:  String,
  outcome: Outcome,
}

impl Driver for Replay {
  type State = Outcome;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["outcome"], ..Default::default() }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    let pages = step.nondet_picks.get("pages").expect("trace must include the response pages");
    let pages = Vec::<Page>::deserialize(pages.clone())?;
    let runners = step.nondet_picks.get("limit").expect("trace must include the free PR runners");
    let runners = Runners::deserialize(runners.clone())?;
    let outcome = match self.rule {
      | Rule::FirstPageOnly => stop_after_first_page(&pages),
      | Rule::Current | Rule::EventBlind => run_cli(&pages, &runners, self.rule)?,
    };
    self.observations.borrow_mut().push(Observation { action: step.action_taken.clone(), outcome });
    Ok(())
  }
}

impl State<Replay> for Outcome {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.observations.borrow().last().expect("replayed response sequence").outcome.clone())
  }
}

fn replay(rule: Rule, init: &str, steps: usize) -> (Result<()>, Rc<RefCell<Vec<Observation>>>) {
  let observations = Rc::new(RefCell::new(Vec::new()));
  let driver = Replay { rule, observations: Rc::clone(&observations) };
  let spec = Path::new(env!("CARGO_MANIFEST_DIR")).join("specs/draft_ready_queued_runs.qnt");
  let result = run_test(driver, Config {
    test_name:  "draft_ready_queued_runs".into(),
    gen_config: RunConfig {
      spec:        spec.to_string_lossy().into(),
      main:        None,
      init:        Some(init.into()),
      step:        Some("replayStep".into()),
      max_samples: Some(1),
      max_steps:   Some(steps),
      seed:        "0x2246".into(),
    },
  });
  (result, observations)
}

#[test]
fn replays_queued_runs_through_draft_ready() {
  let (result, observations) = replay(Rule::Current, "replayInit", 13);
  result.expect("draft-ready must match the queued-run outcomes");
  assert_eq!(observations.borrow().len(), 14, "each response sequence must run through draft-ready");
}

#[test]
fn rejects_stopping_at_the_first_inconsistent_page() {
  let (result, observations) = replay(Rule::FirstPageOnly, "replayInit", 1);
  let error = result.expect_err("recovery at step 0 must reject a count that stops after one read");
  assert!(error.to_string().contains("State invariant failed"), "expected recovery at step 0 to diverge: {error:#}");
  assert_eq!(
    observations.borrow().as_slice(),
    &[Observation {
      action:  "replayInit".into(),
      outcome: Outcome {
        reads:    1,
        waits:    vec![],
        count:    -1,
        error:    "incomplete queued runs".into(),
        free:     -1,
        deferred: true,
      },
    }],
    "step 0 (replayInit) must diverge on reads, waits, count and error",
  );
}

#[test]
fn rejects_counting_a_merge_group_as_pr_work() {
  let (result, observations) = replay(Rule::EventBlind, "mergeGroupInit", 1);
  let error = result.expect_err("the merge group at step 0 must reject a count that ignores the event");
  assert!(error.to_string().contains("State invariant failed"), "expected step 0 to diverge: {error:#}");
  assert_eq!(
    observations.borrow().as_slice(),
    &[Observation {
      action:  "mergeGroupInit".into(),
      outcome: Outcome { reads: 1, waits: vec![], count: 1, error: String::new(), free: 8, deferred: true },
    }],
    "step 0 (mergeGroupInit) must diverge on count and deferred: 8 free runners, yet one merge group defers",
  );
}
