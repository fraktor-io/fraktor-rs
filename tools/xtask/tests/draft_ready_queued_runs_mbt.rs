// SPDX-License-Identifier: Apache-2.0
#![cfg(unix)]

use std::{
  cell::RefCell,
  collections::HashSet,
  fs,
  path::{Path, PathBuf},
  process::Command,
  rc::Rc,
  sync::OnceLock,
};

use draft_ready::{count_queued_heavy_runs, queued_page, HEAVY_WORKFLOW_PATHS};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use serde_json::{json, Value};
use tempfile::tempdir;

#[derive(Deserialize)]
struct Page {
  total:      u64,
  runs:       Vec<Run>,
  bulk:       u64,
  #[serde(rename = "bulkEvent")]
  bulk_event: String,
  repeated:   u64,
  failure:    String,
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
struct Request {
  workflow: String,
  page:     u32,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Outcome {
  requests: Vec<Request>,
  waits:    Vec<u64>,
  count:    i64,
  held:     bool,
  error:    String,
  exit:     i32,
  free:     i64,
  deferred: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Rule {
  Current,
  FirstPageOnly,
  /// The rule before #2333: a run counts whatever its event is.
  EventBlind,
  /// The rule before the page bound: a queue that is too long to count makes the run red.
  StopOnCongestion,
  /// Reads the first 100 runs of a workflow and takes them for all of them.
  SinglePage,
  /// Subtracts all seen runs (including departed non-waiting runs) from total_count across pages.
  SubtractDepartedSeen,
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

/// The bodies of a response sequence. `None` stands for a request that fails.
fn payloads(pages: &[Page], rule: Rule) -> Vec<Option<String>> {
  let mut next_id = 1_000;
  let body = |page: &Page| {
    let first_id = next_id - page.repeated;
    next_id = first_id + page.bulk;
    let mut runs: Vec<_> = page.runs.iter().map(|run| queued_run(run, rule)).collect();
    runs.extend(
      (first_id..next_id).map(|id| json!({"id": id, "path": ".github/workflows/ci.yml", "event": page.bulk_event})),
    );
    let total = if rule == Rule::SinglePage { page.total.min(100) } else { page.total };
    match page.failure.as_str() {
      | "" => Some(json!({"total_count": total, "workflow_runs": runs}).to_string()),
      | "invalid JSON response" => Some("<html>".into()),
      | _ => None,
    }
  };
  pages.iter().map(body).collect()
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
  for (index, (page, payload)) in pages.iter().zip(payloads(pages, rule)).enumerate() {
    match payload {
      | Some(body) => fs::write(dir.join(format!("page-{index}")), body)?,
      | None => fs::write(dir.join(format!("failure-{index}")), format!("gh: refused ({})", page.failure))?,
    }
  }
  if runners.free >= 0 {
    fs::write(dir.join("runners"), runner_list(runners).to_string())?;
  }
  Ok(())
}

fn requests(dir: &Path) -> Result<Vec<Request>> {
  let parse = |line: &str| {
    let (workflow, page) = line
      .strip_prefix("/repos/fraktor-io/fraktor-rs/actions/workflows/")
      .and_then(|rest| rest.split_once("/runs?status=queued&per_page=100&page="))
      .unwrap_or_else(|| panic!("unexpected endpoint {line}"));
    Ok(Request { workflow: workflow.into(), page: page.parse()? })
  };
  fs::read_to_string(dir.join("requests"))?.lines().map(parse).collect()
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
  let mut held = false;
  for line in log.lines() {
    if let Some(delay) = line.strip_prefix("draft-ready: queued-runs: retrying incomplete queued runs after ") {
      waits.push(delay.strip_suffix(" ms").expect("retry delay in milliseconds").parse()?);
    } else if let Some(reason) = line.strip_prefix("draft-ready: queued-runs: ") {
      error = reason;
    }
    held |= line.starts_with("draft-ready: holding regular promotions: cannot count the queued runs of ");
  }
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
  let mut exit = out.status.code().expect("draft-ready must exit on its own");
  if rule == Rule::StopOnCongestion && held {
    (held, error, exit) = (false, "incomplete queued runs", 1);
  }
  Ok(Outcome {
    requests: requests(dir.path())?,
    waits,
    count: number("queued_heavy_runs"),
    held,
    error: error.into(),
    exit,
    free: number("free_pr_runners"),
    deferred,
  })
}

fn stop_after_first_page(pages: &[Page]) -> Outcome {
  let body = payloads(pages, Rule::FirstPageOnly).swap_remove(0).expect("the first response has a body");
  let mut requests = Vec::new();
  let count = count_queued_heavy_runs(|workflow, pages_before| {
    let workflow = workflow.rsplit('/').next().unwrap().into();
    requests.push(Request { workflow, page: pages_before + 1 });
    Ok(serde_json::from_str(&body).unwrap())
  })
  .expect("the first page must be a list of queued runs");
  Outcome {
    requests,
    waits: Vec::new(),
    count: count.map_or(-1, i64::from),
    held: count.is_none(),
    error: String::new(),
    exit: 0,
    free: -1,
    deferred: count != Some(0),
  }
}

fn subtract_departed_seen(pages: &[Page], runners: &Runners) -> Outcome {
  let bodies: Vec<Value> = payloads(pages, Rule::SubtractDepartedSeen)
    .into_iter()
    .map(|raw| serde_json::from_str(&raw.expect("response body")).unwrap())
    .collect();
  let mut cursor = 0usize;
  let mut requests = Vec::new();
  let mut total_count = 0u32;
  for workflow in HEAVY_WORKFLOW_PATHS {
    let wf_name = workflow.rsplit('/').next().unwrap();
    let mut seen = HashSet::new();
    let mut waiting = 0u32;
    let mut pages_before = 0u32;
    loop {
      let body = &bodies[cursor];
      cursor += 1;
      requests.push(Request { workflow: wf_name.into(), page: pages_before + 1 });
      let (total, runs) = queued_page(body).unwrap();
      for run in runs {
        let id = run["id"].as_u64().unwrap();
        let path = run["path"].as_str().unwrap();
        let normalized = path.split('@').next().unwrap_or(path);
        let waits = HEAVY_WORKFLOW_PATHS.contains(&normalized) && run["event"] != "merge_group";
        if seen.insert(id) && waits {
          waiting += 1;
        }
      }
      let listed_before = u64::from(pages_before) * 100;
      let read_next = runs.len() >= 100 && total > listed_before + 100;
      if !read_next {
        // Buggy rule under test: subtracts departed non-waiting runs in `seen` from `total`.
        let unseen = u32::try_from(total.saturating_sub(seen.len() as u64)).unwrap();
        total_count += waiting + unseen;
        break;
      }
      pages_before += 1;
    }
  }
  let few_free = runners.min >= 0 && runners.free <= runners.min;
  Outcome {
    requests,
    waits: Vec::new(),
    count: i64::from(total_count),
    held: false,
    error: String::new(),
    exit: 0,
    free: runners.free,
    deferred: total_count != 0 || few_free,
  }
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
      | Rule::SubtractDepartedSeen => subtract_departed_seen(&pages, &runners),
      | _ => run_cli(&pages, &runners, self.rule)?,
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
  let (result, observations) = replay(Rule::Current, "replayInit", 24);
  result.expect("draft-ready must match the queued-run outcomes");
  assert_eq!(observations.borrow().len(), 25, "each response sequence must run through draft-ready");
}

fn asked(requests: &[(&str, u32)]) -> Vec<Request> {
  requests.iter().map(|(workflow, page)| Request { workflow: (*workflow).into(), page: *page }).collect()
}

const ONE_POLL: [(&str, u32); 4] =
  [("main-pr-ci.yml", 1), ("ci.yml", 1), ("lean-verify.yml", 1), ("quint-verify.yml", 1)];

/// Replays one step that the rule must break, and checks what the broken rule did there.
fn assert_diverges(rule: Rule, init: &str, expected: Outcome, fields: &str) {
  let (result, observations) = replay(rule, init, 1);
  let error = result.expect_err("step 0 must reject the broken rule");
  assert!(error.to_string().contains("State invariant failed"), "expected step 0 ({init}) to diverge: {error:#}");
  assert_eq!(
    observations.borrow().as_slice(),
    &[Observation { action: init.into(), outcome: expected }],
    "step 0 ({init}) must diverge on {fields}",
  );
}

#[test]
fn rejects_stopping_at_the_first_inconsistent_page() {
  assert_diverges(
    Rule::FirstPageOnly,
    "replayInit",
    Outcome {
      requests: asked(&ONE_POLL[..1]),
      waits:    vec![],
      count:    -1,
      held:     true,
      error:    String::new(),
      exit:     0,
      free:     -1,
      deferred: true,
    },
    "requests, waits, count and held",
  );
}

#[test]
fn rejects_counting_a_merge_group_as_pr_work() {
  assert_diverges(
    Rule::EventBlind,
    "mergeGroupInit",
    Outcome {
      requests: asked(&ONE_POLL),
      waits:    vec![],
      count:    1,
      held:     false,
      error:    String::new(),
      exit:     0,
      free:     8,
      deferred: true,
    },
    "count and deferred: 8 free runners, yet one merge group defers",
  );
}

#[test]
fn rejects_a_red_run_for_a_long_queue() {
  assert_diverges(
    Rule::StopOnCongestion,
    "congestionInit",
    Outcome {
      requests: asked(&ONE_POLL[..1]),
      waits:    vec![],
      count:    -1,
      held:     false,
      error:    "incomplete queued runs".into(),
      exit:     1,
      free:     -1,
      deferred: true,
    },
    "held, error and exit: 501 queued runs make the run red",
  );
}

#[test]
fn rejects_taking_the_first_page_for_the_whole_queue() {
  assert_diverges(
    Rule::SinglePage,
    "pagingInit",
    Outcome {
      requests: asked(&ONE_POLL),
      waits:    vec![],
      count:    100,
      held:     false,
      error:    String::new(),
      exit:     0,
      free:     8,
      deferred: true,
    },
    "requests and count: the 50 runs of page 2 are missing",
  );
}

#[test]
fn rejects_subtracting_departed_non_waiting_runs_across_pages() {
  assert_diverges(
    Rule::SubtractDepartedSeen,
    "shrinkingMergeGroupInit",
    Outcome {
      requests: asked(&[
        ("main-pr-ci.yml", 1),
        ("main-pr-ci.yml", 2),
        ("ci.yml", 1),
        ("lean-verify.yml", 1),
        ("quint-verify.yml", 1),
      ]),
      waits:    vec![],
      count:    0,
      held:     false,
      error:    String::new(),
      exit:     0,
      free:     8,
      deferred: false,
    },
    "count and deferred: 100 departed merge_group runs hide 20 unseen queued runs",
  );
}
