// SPDX-License-Identifier: Apache-2.0
//! Replays `bench_report.qnt` through the real `xtask bench-report` (#2253). Every step starts from
//! the Criterion output of a real run of `benchmarks/actor-compare` or `benchmarks/stream-compare`
//! (#3210) and changes only the two cases the model follows: the first and the last cell of the
//! table.
use std::{cell::RefCell, fs, path::Path, process::Output, rc::Rc};

use check_domain::bench_report::{report, Reading, ReportVerdict};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use tempfile::{tempdir, TempDir};
use workflow_verify::xtask_cli;

/// A benchmark suite the command reports on.
struct Suite {
  options: &'static [&'static str],
  /// The Criterion files of one real run, by case.
  run:     &'static str,
  /// The first and the last cell of the table.
  first:   &'static str,
  last:    &'static str,
}

const ACTORS: Suite = Suite {
  options: &[],
  run:     include_str!("data/bench_report_criterion.json"),
  first:   "ping_pong/fraktor_classic_std",
  last:    "spawn_lifecycle/xtra",
};

const STREAMS: Suite = Suite {
  options: &["--suite", "stream-compare"],
  run:     include_str!("data/bench_report_stream_criterion.json"),
  first:   "linear_pipeline/fraktor_stream_std",
  last:    "conflate/actix_stream_handler",
};

/// A change to the command's input that the model does not know of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
  /// The failure of the benchmark command is hidden.
  FailureHidden,
  /// The missing case is there after all.
  MissingCaseFilled,
  /// The unreadable estimate is readable after all.
  MalformedCaseRepaired,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Case {
  kind:   String,
  batch:  u64,
  lower:  u64,
  median: u64,
  upper:  u64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct View {
  action_name:   String,
  succeeded:     bool,
  unexpected:    bool,
  first:         Case,
  last:          Case,
  first_verdict: String,
  last_verdict:  String,
  result:        String,
  table_shown:   bool,
}

struct Replay {
  suite: &'static Suite,
  views: Rc<RefCell<Vec<View>>>,
  fault: Option<Fault>,
}

fn case(kind: &str, batch: u64, lower: u64, median: u64, upper: u64) -> Case {
  Case { kind: kind.into(), batch, lower, median, upper }
}

fn good() -> Case {
  case("measured", 1_000, 1_000_000, 2_000_000, 3_000_000)
}

fn missing() -> Case {
  case("missing", 0, 0, 0, 0)
}

fn malformed() -> Case {
  case("malformed", 0, 0, 0, 0)
}

fn write_run(root: &Path, suite: &Suite) {
  let run: Map<String, Value> = serde_json::from_str(suite.run).unwrap();
  for (id, files) in &run {
    let dir = root.join(id).join("new");
    fs::create_dir_all(&dir).unwrap();
    for (name, body) in files.as_object().unwrap() {
      fs::write(dir.join(format!("{name}.json")), body.to_string()).unwrap();
    }
  }
}

fn write_case(root: &Path, id: &str, case: &Case) {
  let dir = root.join(id).join("new");
  match case.kind.as_str() {
    | "missing" => fs::remove_dir_all(dir).unwrap(),
    | "malformed" => fs::write(dir.join("estimates.json"), r#"{"median":{"confidence_int"#).unwrap(),
    | _ => {
      let edit = |name: &str, change: &dyn Fn(&mut Value)| {
        let path = dir.join(name);
        let mut body = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        change(&mut body);
        fs::write(path, body.to_string()).unwrap();
      };
      let nanoseconds = |picoseconds: u64| json!(picoseconds as f64 / 1e3);
      edit("benchmark.json", &|body| body["throughput"]["Elements"] = json!(case.batch));
      edit("estimates.json", &|body| {
        body["median"]["point_estimate"] = nanoseconds(case.median);
        body["median"]["confidence_interval"]["lower_bound"] = nanoseconds(case.lower);
        body["median"]["confidence_interval"]["upper_bound"] = nanoseconds(case.upper);
      });
    },
  }
}

struct Report {
  output:  Output,
  out:     TempDir,
  summary: String,
}

fn run_report(suite: &Suite, outcome: &str, criterion: &Path) -> Report {
  let out = tempdir().unwrap();
  let step_summary = out.path().join("step-summary.md");
  let output = xtask_cli()
    .arg("bench-report")
    .args(suite.options)
    .arg(outcome)
    .args([criterion, &out.path().join("report")])
    .env("GITHUB_STEP_SUMMARY", &step_summary)
    .env("GITHUB_SHA", "0123456789abcdef0123456789abcdef01234567")
    .env("BENCH_RUNNER", "test runner")
    .output()
    .unwrap();
  let summary = fs::read_to_string(step_summary).unwrap();
  Report { output, out, summary }
}

/// The verdict the command gives `id`: the word after its name in the list of reasons.
fn case_verdict(stderr: &str, id: &str) -> String {
  let prefix = format!("- {id}: ");
  let reason = stderr.lines().find_map(|line| line.strip_prefix(&prefix));
  reason.map_or("usable", |text| text.split(' ').next().unwrap()).to_owned()
}

fn reading(case: &Case) -> Reading {
  match case.kind.as_str() {
    | "missing" => Reading::Missing,
    | "malformed" => Reading::Malformed,
    | _ => Reading::Measured { batch: case.batch, lower: case.lower, median: case.median, upper: case.upper },
  }
}

fn domain_label(succeeded: bool, unexpected: bool, readings: &[Reading]) -> &'static str {
  match report(succeeded, unexpected, readings) {
    | ReportVerdict::Table => "table",
    | ReportVerdict::RunFailed => "run-failed",
    | ReportVerdict::UnexpectedCase => "unexpected-case",
    | ReportVerdict::Incomplete => "incomplete",
  }
}

impl Replay {
  fn observe(&mut self, action: &str) {
    let (succeeded, unexpected, first, last) = match action {
      | "init" => (true, false, good(), good()),
      | "failedLate" => (false, false, good(), good()),
      | "failedEarly" => (false, false, good(), missing()),
      | "unknownCase" => (true, true, good(), good()),
      | "firstMissing" => (true, false, missing(), good()),
      | "lastMissing" => (true, false, good(), missing()),
      | "lastMalformed" => (true, false, good(), malformed()),
      | "emptyBatch" => (true, false, Case { batch: 0, ..good() }, good()),
      | "zeroTime" => (true, false, Case { lower: 0, ..good() }, good()),
      | "medianBelow" => (true, false, good(), Case { median: 999_000, ..good() }),
      | "medianAbove" => (true, false, good(), Case { median: 3_001_000, ..good() }),
      | "pointInterval" => (true, false, Case { lower: 2_000_000, upper: 2_000_000, ..good() }, good()),
      | _ => panic!("unexpected report action {action}"),
    };
    let criterion = tempdir().unwrap();
    write_run(criterion.path(), self.suite);
    write_case(criterion.path(), self.suite.first, &first);
    write_case(criterion.path(), self.suite.last, &last);
    if unexpected {
      fs::create_dir_all(criterion.path().join("ping_pong/new_actor/new")).unwrap();
    }
    let mut outcome = if succeeded { "success" } else { "failure" };
    if self.fault == Some(Fault::FailureHidden) && action == "failedLate" {
      outcome = "success";
    }
    let filled = self.fault == Some(Fault::MissingCaseFilled) && action == "firstMissing";
    let repaired = self.fault == Some(Fault::MalformedCaseRepaired) && action == "lastMalformed";
    if filled || repaired {
      write_run(criterion.path(), self.suite);
    }
    let Report { output, out, summary } = run_report(self.suite, outcome, criterion.path());
    let stderr = String::from_utf8(output.stderr).unwrap();
    let result = match stderr.strip_prefix("bench-report: no results (") {
      | Some(rest) => rest.split(')').next().unwrap().to_owned(),
      | None => "table".to_owned(),
    };
    let table_shown = summary.contains("| Implementation |");
    assert_eq!(output.status.success(), table_shown, "{action}: exit {:?}, stderr {stderr}", output.status);
    let files = ["summary.md", "results.json"].map(|name| out.path().join("report").join(name).is_file());
    assert_eq!(files, [table_shown; 2], "{action}: files of the artifact");
    if self.fault.is_none() {
      let readings = [reading(&first), reading(&last)];
      assert_eq!(result, domain_label(succeeded, unexpected, &readings), "{action}: domain verdict");
    }
    self.views.borrow_mut().push(View {
      action_name: action.to_owned(),
      succeeded,
      unexpected,
      first,
      last,
      first_verdict: case_verdict(&stderr, self.suite.first),
      last_verdict: case_verdict(&stderr, self.suite.last),
      result,
      table_shown,
    });
  }
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.views.borrow().last().unwrap().clone())
  }
}

impl Driver for Replay {
  type State = View;

  fn step(&mut self, step: &Step) -> Result<()> {
    self.observe(&step.action_taken);
    Ok(())
  }
}

fn replay(suite: &'static Suite, fault: Option<Fault>) -> (Result<()>, Rc<RefCell<Vec<View>>>) {
  let views = Rc::default();
  let driver = Replay { suite, views: Rc::clone(&views), fault };
  let result = run_test(driver, Config {
    test_name:  format!("bench report {} {fault:?}", suite.first),
    gen_config: RunConfig {
      spec:        "specs/bench_report.qnt".into(),
      main:        None,
      init:        None,
      step:        None,
      max_samples: Some(1),
      max_steps:   Some(11),
      seed:        "0x2253".into(),
    },
  });
  (result, views)
}

#[test]
fn replays_every_report() {
  for suite in [&ACTORS, &STREAMS] {
    let (result, views) = replay(suite, None);
    result.unwrap();
    assert_eq!(views.borrow().len(), 12, "every action runs the real command: {}", suite.first);
  }
}

/// The view at the first divergence, which must be step `step`.
fn first_divergence(fault: Fault, step: usize, action: &str) -> View {
  let (result, views) = replay(&ACTORS, Some(fault));
  let error = result.expect_err("the replay must detect the fault");
  assert!(error.to_string().contains("State invariant failed"), "step {step} {action}: {error:#}");
  let views = views.borrow();
  assert_eq!(views.len(), step + 1, "first divergence must occur at step {step} {action}");
  assert_eq!(views[step].action_name, action, "action of the first divergence");
  views[step].clone()
}

#[test]
fn rejects_a_table_for_a_failed_run() {
  let view = first_divergence(Fault::FailureHidden, 1, "failedLate");
  assert_eq!(view.result, "table", "step 1 failedLate lost the run-failed result");
  assert!(view.table_shown, "step 1 failedLate showed a table");
}

#[test]
fn rejects_a_table_for_a_missing_case() {
  let view = first_divergence(Fault::MissingCaseFilled, 4, "firstMissing");
  assert_eq!(view.first_verdict, "usable", "step 4 firstMissing lost the missing case");
  assert!(view.table_shown, "step 4 firstMissing showed a table");
}

#[test]
fn rejects_a_table_for_a_malformed_case() {
  let view = first_divergence(Fault::MalformedCaseRepaired, 6, "lastMalformed");
  assert_eq!(view.last_verdict, "usable", "step 6 lastMalformed lost the malformed case");
  assert!(view.table_shown, "step 6 lastMalformed showed a table");
}
