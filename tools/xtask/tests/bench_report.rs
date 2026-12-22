// SPDX-License-Identifier: Apache-2.0
//! Runs `xtask bench-report` on the Criterion output of a real run of `benchmarks/actor-compare`
//! (#2253).
use std::{
  env, fs,
  path::Path,
  process::{self, Output},
};

use check_domain::bench_report::{all_usable, judge, report, CaseVerdict, Reading, ReportVerdict};
use serde_json::{json, Map, Value};
use tempfile::{tempdir, TempDir};
use workflow_verify::xtask_cli;

fn real_run() -> Map<String, Value> {
  serde_json::from_str(include_str!("data/bench_report_criterion.json")).unwrap()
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

fn bench_report(criterion: &Path, out: &Path) -> Output {
  xtask_cli()
    .args(["bench-report", "success"])
    .args([criterion, out])
    .env("GITHUB_STEP_SUMMARY", out.join("step-summary.md"))
    .env("GITHUB_SHA", "0123456789abcdef0123456789abcdef01234567")
    .env("BENCH_RUNNER", "GitHub-hosted ubuntu-latest (Linux X64)")
    .output()
    .unwrap()
}

#[test]
fn shows_every_case_of_a_real_run() {
  let criterion = criterion_dir(&real_run());
  let out = tempdir().unwrap();
  let output = bench_report(criterion.path(), out.path());
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  let summary = fs::read_to_string(out.path().join("summary.md")).unwrap();
  let step_summary = fs::read_to_string(out.path().join("step-summary.md")).unwrap();
  assert_eq!(summary, step_summary, "the artifact and the run page show the same text");
  assert_eq!(summary.as_bytes(), output.stdout, "the log shows the same text");

  let rows: Vec<_> = summary.lines().filter(|line| line.starts_with("| `")).collect();
  assert_eq!(rows.len(), 8);
  // ping_pong/actix: 156,063.9 ns per 1,000 round trips, from 154,651.7 to 157,791.7 ns.
  let actix = rows.iter().find(|row| row.starts_with("| `actix` |")).unwrap();
  assert!(actix.starts_with("| `actix` | 0.156 (0.155–0.158) |"), "{actix}");
  for fact in [
    "GitHub-hosted ubuntu-latest (Linux X64)",
    "cores available",
    "`0123456789abcdef0123456789abcdef01234567`",
    "`rustc ",
    "not comparable with the Apple M4 Pro table",
    "95% confidence interval",
  ] {
    assert!(summary.contains(fact), "missing {fact}: {summary}");
  }

  let data: Value = serde_json::from_slice(&fs::read(out.path().join("results.json")).unwrap()).unwrap();
  let results = data["results"].as_array().unwrap();
  assert_eq!(results.len(), 32);
  for (row, line) in results.chunks(4).zip(&rows) {
    let cells = row.iter().map(|cell| {
      let figure = |name: &str| cell[name].as_f64().unwrap();
      assert!(figure("low") <= figure("median") && figure("median") <= figure("high"), "{cell}");
      format!("{:.3} ({:.3}–{:.3})", figure("median"), figure("low"), figure("high"))
    });
    let name = row[0]["implementation"].as_str().unwrap();
    assert_eq!(**line, format!("| `{name}` | {} |", cells.collect::<Vec<_>>().join(" | ")));
  }
}

/// Runs the command on a real run in which one file of `ping_pong/actix` is replaced, and returns
/// the reason it gives for that case.
fn reason_for(file: &str, change: impl Fn(&mut Value)) -> String {
  let mut run = real_run();
  change(&mut run["ping_pong/actix"][file]);
  let criterion = criterion_dir(&run);
  let out = tempdir().unwrap();
  let output = bench_report(criterion.path(), out.path());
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
}

#[test]
fn shows_nothing_for_an_empty_or_absent_directory() {
  let out = tempdir().unwrap();
  let absent = env::temp_dir().join(format!("bench-report-absent-{}", process::id()));
  let output = bench_report(&absent, out.path());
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
