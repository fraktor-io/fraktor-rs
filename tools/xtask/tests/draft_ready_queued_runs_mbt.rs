// SPDX-License-Identifier: Apache-2.0
#![cfg(unix)]

use std::{
  cell::RefCell,
  fs,
  os::unix::fs::PermissionsExt,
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
  id:   u64,
  path: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Outcome {
  reads: usize,
  waits: Vec<u64>,
  count: i64,
  error: String,
}

fn payload(page: &Page) -> Value {
  let runs: Vec<_> = page.runs.iter().map(|run| json!({"id": run.id, "path": run.path})).collect();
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

fn write_responses(dir: &Path, pages: &[Page]) -> Result<()> {
  let wrapper = dir.join("timeout");
  fs::write(
    &wrapper,
    r#"#!/bin/sh
case "$4" in
  '/repos/fraktor-io/fraktor-rs/actions/runs?status=queued&per_page=100')
    read -r n < reads
    printf '%s\n' "$((n+1))" > reads
    exec /bin/cat "page-$n" ;;
esac
case "$6" in
  *pullRequests*) exec /bin/cat list ;;
  *'node(id:'*) printf '%s\n' '{"data":{"node":null}}' ;;
  *) exit 2 ;;
esac
"#,
  )?;
  fs::set_permissions(wrapper, fs::Permissions::from_mode(0o700))?;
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
    fs::write(dir.join(format!("page-{index}")), payload(page).to_string())?;
  }
  Ok(())
}

fn run_cli(pages: &[Page]) -> Result<Outcome> {
  let dir = tempdir()?;
  write_responses(dir.path(), pages)?;
  let out = Command::new(draft_ready())
    .current_dir(dir.path())
    .env_clear()
    .env("PATH", dir.path())
    .env("DRAFT_READY_READ_TOKEN", "reader")
    .env("DRAFT_READY_MAX_ACTIVE_READY", "1")
    .env("DRAFT_READY_MAX_QUEUED_RUNS", "0")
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
    Some(i32::from(!error.is_empty())),
    "queued-runs exit status disagrees with stderr: {log}"
  );
  let stdout = String::from_utf8(out.stdout)?;
  let mut records = stdout.lines().map(serde_json::from_str::<Value>);
  let summary = records.next().expect("draft-ready summary")?;
  let count = match summary.get("queued_heavy_runs").expect("queued_heavy_runs in summary") {
    | Value::Null => -1,
    | value => value.as_i64().expect("numeric queued_heavy_runs count"),
  };
  let draft = records.next().expect("regular draft verdict")?;
  assert_eq!(
    draft["verdict"] == "defer:backpressure",
    count != 0,
    "regular draft admission with queued count {count}: {draft}"
  );
  let reads = fs::read_to_string(dir.path().join("reads"))?.trim().parse()?;
  Ok(Outcome { reads, waits, count, error: error.into() })
}

fn stop_after_first_page(pages: &[Page]) -> Outcome {
  let (count, error) = match count_queued_heavy_runs(&payload(&pages[0])) {
    | Ok(count) => (i64::from(count), ""),
    | Err(Failure::Stop("queued-runs", error)) => (-1, error),
    | other => panic!("unexpected first-page count: {other:?}"),
  };
  Outcome { reads: 1, waits: Vec::new(), count, error: error.into() }
}

struct Replay {
  first_page_only: bool,
  observations:    Rc<RefCell<Vec<Observation>>>,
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
    let outcome = if self.first_page_only { stop_after_first_page(&pages) } else { run_cli(&pages)? };
    self.observations.borrow_mut().push(Observation { action: step.action_taken.clone(), outcome });
    Ok(())
  }
}

impl State<Replay> for Outcome {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.observations.borrow().last().expect("replayed response sequence").outcome.clone())
  }
}

fn replay(first_page_only: bool, steps: usize) -> (Result<()>, Rc<RefCell<Vec<Observation>>>) {
  let observations = Rc::new(RefCell::new(Vec::new()));
  let driver = Replay { first_page_only, observations: Rc::clone(&observations) };
  let spec = Path::new(env!("CARGO_MANIFEST_DIR")).join("specs/draft_ready_queued_runs.qnt");
  let result = run_test(driver, Config {
    test_name:  "draft_ready_queued_runs".into(),
    gen_config: RunConfig {
      spec:        spec.to_string_lossy().into(),
      main:        None,
      init:        Some("replayInit".into()),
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
  let (result, observations) = replay(false, 5);
  result.expect("draft-ready must match the queued-run outcomes");
  assert_eq!(observations.borrow().len(), 6, "each response sequence must run through draft-ready");
}

#[test]
fn rejects_stopping_at_the_first_inconsistent_page() {
  let (result, observations) = replay(true, 1);
  let error = result.expect_err("recovery at step 0 must reject a count that stops after one read");
  assert!(error.to_string().contains("State invariant failed"), "expected recovery at step 0 to diverge: {error:#}");
  assert_eq!(
    observations.borrow().as_slice(),
    &[Observation {
      action:  "replayInit".into(),
      outcome: Outcome { reads: 1, waits: vec![], count: -1, error: "incomplete queued runs".into() },
    }],
    "step 0 (replayInit) must diverge on reads, waits, count and error",
  );
}
