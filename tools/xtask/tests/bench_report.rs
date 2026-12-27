// SPDX-License-Identifier: Apache-2.0
//! Runs `xtask bench-report` on the Criterion output of real runs of `benchmarks/actor-compare`
//! (#2253) and `benchmarks/stream-compare` (#3210).
use std::{
  env, fs,
  path::Path,
  process::{self, Output},
};

use check_domain::bench_report::{all_usable, judge, report, CaseVerdict, Reading, ReportVerdict};
use serde_json::{json, Map, Value};
use tempfile::{tempdir, TempDir};
use workflow_verify::xtask_cli;

/// A benchmark suite with the results of a real run.
struct Suite {
  options:       &'static [&'static str],
  criterion:     &'static str,
  resources:     &'static str,
  cases:         usize,
  resource_rows: usize,
}

const ACTORS: Suite = Suite {
  options:       &[],
  criterion:     include_str!("data/bench_report_criterion.json"),
  resources:     include_str!("data/bench_report_resources.json"),
  cases:         8 * 4,
  resource_rows: 8 * 19,
};

const STREAMS: Suite = Suite {
  options:       &["--suite", "stream-compare"],
  criterion:     include_str!("data/bench_report_stream_criterion.json"),
  resources:     include_str!("data/bench_report_stream_resources.json"),
  cases:         4 * 6,
  resource_rows: 4 * 36,
};

fn real_run() -> Map<String, Value> {
  serde_json::from_str(ACTORS.criterion).unwrap()
}

fn criterion_dir(run: &Map<String, Value>) -> TempDir {
  let root = tempdir().unwrap();
  for (id, files) in run {
    let dir = root.path().join(id).join("new");
    fs::create_dir_all(&dir).unwrap();
    for (name, body) in files.as_object().unwrap() {
      fs::write(dir.join(format!("{name}.json")), body.to_string()).unwrap();
    }
  }
  root
}

fn bench_report(suite: &Suite, criterion: &Path, out: &Path) -> Output {
  xtask_cli()
    .arg("bench-report")
    .args(suite.options)
    .arg("success")
    .args([criterion, out])
    .env("GITHUB_STEP_SUMMARY", out.join("step-summary.md"))
    .env("GITHUB_SHA", "0123456789abcdef0123456789abcdef01234567")
    .env("BENCH_RUNNER", "GitHub-hosted ubuntu-latest (Linux X64)")
    .output()
    .unwrap()
}

/// The columns after the first, as the table shows them.
fn cells(entry: &Value) -> String {
  let count = |name: &str| entry[name].as_u64().unwrap();
  let shown =
    |name: &str, decimals: usize| entry[name].as_f64().map_or("—".to_owned(), |value| format!("{value:.decimals$}"));
  let distribution =
    ["min", "p50", "p75", "p90", "p95", "p99", "max", "mean", "stddev"].map(|name| shown(name, 3)).join(" | ");
  format!(
    "{} | {} | {} | {}% | {} | {distribution}",
    count("total"),
    count("ok"),
    count("ko"),
    shown("ko_pct", 1),
    shown("req_per_s", 0)
  )
}

#[test]
fn shows_every_case_of_a_real_run() {
  let summary = shows_every_case(&ACTORS);
  for fact in ["## Actor runtime comparison", "not comparable with the Apple M4 Pro table", "higher is better: Min is"]
  {
    assert!(summary.contains(fact), "missing {fact}: {summary}");
  }
}

#[test]
fn shows_every_case_of_a_real_run_of_stream_compare() {
  let summary = shows_every_case(&STREAMS);
  for fact in ["## Stream implementation comparison", "### Linear Pipeline (ns/elem)", "### Conflate (ns/elem, depends"]
  {
    assert!(summary.contains(fact), "missing {fact}: {summary}");
  }
  assert!(!summary.contains("actor-compare"), "{summary}");
}

/// Checks the tables and `results.json` of a real run and returns the summary.
fn shows_every_case(suite: &Suite) -> String {
  let run: Map<String, Value> = serde_json::from_str(suite.criterion).unwrap();
  let criterion = criterion_dir(&run);
  let out = tempdir().unwrap();
  let output = bench_report(suite, criterion.path(), out.path());
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  let summary = fs::read_to_string(out.path().join("summary.md")).unwrap();
  let step_summary = fs::read_to_string(out.path().join("step-summary.md")).unwrap();
  assert_eq!(summary, step_summary, "the artifact and the run page show the same text");
  assert_eq!(summary.as_bytes(), output.stdout, "the log shows the same text");
  for fact in [
    "GitHub-hosted ubuntu-latest (Linux X64)",
    "cores available",
    "`0123456789abcdef0123456789abcdef01234567`",
    "`rustc ",
    "sample standard deviation (divisor `N - 1`)",
    "linear interpolation between the closest ranks",
  ] {
    assert!(summary.contains(fact), "missing {fact}: {summary}");
  }
  assert!(!summary.contains("## Memory Usage"), "no resource results were given: {summary}");

  let data: Value = serde_json::from_slice(&fs::read(out.path().join("results.json")).unwrap()).unwrap();
  assert_eq!(data.get("resources"), None);
  let results = data["results"].as_array().unwrap();
  assert_eq!(results.len(), suite.cases);
  let rows: Vec<_> = summary.lines().filter(|line| line.starts_with("| `")).collect();
  assert_eq!(rows.len(), suite.cases);
  for entry in results {
    let figure = |name: &str| entry[name].as_f64().unwrap();
    assert!(figure("low") <= figure("median") && figure("median") <= figure("high"), "{entry}");
    assert_eq!(["total", "ok", "ko"].map(|name| entry[name].as_u64()), [15, 15, 0].map(Some), "{entry}");
    let line = format!("| `{}` | {} |", entry["implementation"].as_str().unwrap(), cells(entry));
    assert!(rows.contains(&line.as_str()), "no row {line}");

    // Criterion computed the same figures of the same samples.
    let (scenario, implementation) = (entry["scenario"].as_str().unwrap(), entry["implementation"].as_str().unwrap());
    let case = &run[&format!("{scenario}/{implementation}")];
    let estimate = |name: &str| case["estimates"][name]["point_estimate"].as_f64().unwrap();
    let batch = case["benchmark"]["throughput"]["Elements"].as_f64().unwrap();
    let same = |name: &str, actual: f64, expected: f64| {
      assert!((actual / expected - 1.0).abs() < 1e-6, "{scenario}/{implementation} {name}: {actual} and {expected}");
    };
    same("req_per_s", figure("req_per_s"), batch * 1e9 / estimate("mean"));
    same("p50", figure("p50"), figure("median"));
    let nanoseconds = match entry["unit"].as_str().unwrap().split_once('/').unwrap().0 {
      | "us" => 1e3,
      | "ns" => 1.0,
      | _ => continue,
    };
    same("mean", figure("mean"), estimate("mean") / nanoseconds / batch);
    same("stddev", figure("stddev"), estimate("std_dev") / nanoseconds / batch);
  }
  summary
}

/// Runs the command on a real run with the resource results in `resources`.
fn report_with_resources(suite: &Suite, resources: &str, out: &Path) -> Output {
  let criterion = criterion_dir(&serde_json::from_str(suite.criterion).unwrap());
  let path = out.join("resource-results.json");
  fs::write(&path, resources).unwrap();
  xtask_cli()
    .arg("bench-report")
    .args(suite.options)
    .arg("--resource-json")
    .arg(path)
    .arg("success")
    .args([criterion.path(), out])
    .env("GITHUB_STEP_SUMMARY", out.join("step-summary.md"))
    .env("GITHUB_SHA", "0123456789abcdef0123456789abcdef01234567")
    .output()
    .unwrap()
}

#[test]
fn shows_the_results_of_resource_compare() {
  let summary = shows_resources(&ACTORS);
  assert!(summary.contains("stops it: 16 actors, 50 ms idle"), "{summary}");
}

#[test]
fn shows_the_results_of_resource_compare_for_streams() {
  let summary = shows_resources(&STREAMS);
  assert!(summary.contains("stops it: 16 streams, 50 ms idle"), "{summary}");
}

fn shows_resources(suite: &Suite) -> String {
  let resources = suite.resources;
  let out = tempdir().unwrap();
  let output = report_with_resources(suite, resources, out.path());
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  let summary = fs::read_to_string(out.path().join("summary.md")).unwrap();
  let data: Value = serde_json::from_slice(&fs::read(out.path().join("results.json")).unwrap()).unwrap();
  assert_eq!(data["resources"], serde_json::from_str::<Value>(resources).unwrap());
  let entries = data["resources"]["results"].as_array().unwrap();
  assert_eq!(entries.len(), suite.resource_rows);
  let rows: Vec<_> = summary.lines().filter(|line| line.starts_with("| `")).skip(suite.cases).collect();
  assert_eq!(rows.len(), entries.len());
  for (row, entry) in rows.iter().zip(entries) {
    assert_eq!(**row, format!("| `{}` | {} |", entry["implementation"].as_str().unwrap(), cells(entry)));
  }
  summary
}

#[test]
fn refuses_the_results_of_another_suite() {
  let out = tempdir().unwrap();
  let criterion = criterion_dir(&real_run());
  let output = bench_report(&STREAMS, criterion.path(), out.path());
  let stderr = String::from_utf8(output.stderr).unwrap();
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains("- ping_pong/actix: not in the table\n"), "{stderr}");
  assert!(stderr.contains("- batch/actix_stream_handler: missing (no estimates.json)"), "{stderr}");

  let output = report_with_resources(&STREAMS, ACTORS.resources, out.path());
  let stderr = String::from_utf8(output.stderr).unwrap();
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  let reason = "bytes_per_actor/fraktor_classic_std: found where bytes_per_stream/fraktor_stream_std belongs";
  assert!(stderr.contains(reason), "{stderr}");
}

#[test]
fn names_the_suites_it_knows() {
  let output = xtask_cli().args(["bench-report", "--suite", "other", "success", "in", "out"]).output().unwrap();
  let stderr = String::from_utf8(output.stderr).unwrap();
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains("unknown suite \"other\"; expected one of actor-compare, stream-compare"), "{stderr}");
}

#[test]
fn shows_no_table_for_unreadable_resource_results() {
  let out = tempdir().unwrap();
  let output = report_with_resources(&ACTORS, "{", out.path());
  let stderr = String::from_utf8(output.stderr).unwrap();
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  assert!(stderr.starts_with("bench-report: no results (resource-results)\n- "), "{stderr}");
  assert!(stderr.contains("resource-results.json: EOF while parsing"), "{stderr}");
  assert!(!out.path().join("summary.md").exists(), "no summary for {stderr}");
  assert!(fs::read_to_string(out.path().join("step-summary.md")).unwrap().contains("resource-results.json: EOF"));
}

/// Runs the command on a real run in which one file of `ping_pong/actix` is replaced, and returns
/// the reason it gives for that case.
fn reason_for(file: &str, change: impl Fn(&mut Value)) -> String {
  let mut run = real_run();
  change(&mut run["ping_pong/actix"][file]);
  let criterion = criterion_dir(&run);
  let out = tempdir().unwrap();
  let output = bench_report(&ACTORS, criterion.path(), out.path());
  let stderr = String::from_utf8(output.stderr).unwrap();
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  let step_summary = fs::read_to_string(out.path().join("step-summary.md")).unwrap();
  assert!(!step_summary.contains("| Implementation |"), "a table for {stderr}");
  let reasons: Vec<_> = stderr.lines().filter_map(|line| line.strip_prefix("- ping_pong/actix: ")).collect();
  assert_eq!(reasons.len(), 1, "{stderr}");
  assert!(step_summary.contains(reasons[0]), "the run page names the reason: {step_summary}");
  reasons[0].to_owned()
}

#[test]
fn names_what_is_wrong_with_a_case() {
  let interval = |body: &mut Value, field: &str, value: Value| body["median"]["confidence_interval"][field] = value;
  assert_eq!(
    reason_for("estimates", |body| interval(body, "confidence_level", json!(0.9))),
    "malformed (estimates.json: median confidence level is 0.9)"
  );
  assert_eq!(
    reason_for("estimates", |body| interval(body, "upper_bound", Value::Null)),
    "malformed (estimates.json: median upper bound is not a number)"
  );
  assert_eq!(
    reason_for("benchmark", |body| body["throughput"] = json!({"Bytes": 1})),
    "malformed (benchmark.json: no throughput in elements)"
  );
  assert_eq!(
    reason_for("benchmark", |body| body["full_id"] = json!("ping_pong/xtra")),
    "malformed (benchmark.json: full_id is \"ping_pong/xtra\")"
  );
  assert_eq!(
    reason_for("sample", |body| body["times"] = json!([1.0])),
    "malformed (sample.json: 15 iters and 1 times)"
  );
}

#[test]
fn shows_nothing_for_an_empty_or_absent_directory() {
  let out = tempdir().unwrap();
  let absent = env::temp_dir().join(format!("bench-report-absent-{}", process::id()));
  let output = bench_report(&ACTORS, &absent, out.path());
  let stderr = String::from_utf8(output.stderr).unwrap();
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  assert_eq!(stderr.lines().filter(|line| line.ends_with(": missing (no estimates.json)")).count(), 32, "{stderr}");
}

#[test]
fn judges_no_expected_case_as_incomplete() {
  // The command always expects 32 cases, so only the decision itself can be given none.
  assert!(all_usable(&[]));
  assert_eq!(report(true, false, &[]), ReportVerdict::Incomplete);
  assert_eq!(judge(Reading::Missing), CaseVerdict::Missing);
}
