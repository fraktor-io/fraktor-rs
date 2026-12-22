// SPDX-License-Identifier: Apache-2.0
//! `xtask bench-report <outcome> <criterion-dir> <out-dir>`: turns the Criterion output of
//! `benchmarks/actor-compare` into a results table (#2253). It writes `<out-dir>/summary.md` and
//! `<out-dir>/results.json`, and appends the table to `$GITHUB_STEP_SUMMARY`. When the benchmark's
//! `<outcome>` is not `success`, or a case is missing, malformed or unknown, it writes the reasons
//! instead of a table and fails.

use std::{
  env,
  error::Error,
  fmt::Write as _,
  fs::{self, OpenOptions},
  io::{ErrorKind, Write as _},
  path::Path,
  process::Command,
  thread::available_parallelism,
};

use check_domain::bench_report::{judge, report, CaseVerdict, Reading, ReportVerdict};
use serde_json::{json, Value};

/// The rows, in the order of the README's table.
const IMPLEMENTATIONS: [&str; 8] = [
  "fraktor_classic_std",
  "fraktor_typed_std",
  "fraktor_classic_tokio",
  "fraktor_typed_tokio",
  "actix",
  "ractor",
  "kameo",
  "xtra",
];

/// The columns, in the order of the README's table.
const SCENARIOS: [Scenario; 4] = [
  Scenario { id: "ping_pong", title: "Ping-Pong (µs/rt)", unit: "us/round-trip", rate: false },
  Scenario { id: "tell_throughput", title: "Single Sender (M msg/s)", unit: "M msg/s", rate: true },
  Scenario { id: "mpsc_contention", title: "4 Senders (M msg/s)", unit: "M msg/s", rate: true },
  Scenario { id: "spawn_lifecycle", title: "Spawn/Stop (µs/actor)", unit: "us/actor", rate: false },
];

/// The confidence level the table's heading names.
const CONFIDENCE_LEVEL: f64 = 0.95;

struct Scenario {
  id:    &'static str,
  title: &'static str,
  unit:  &'static str,
  /// The column shows elements per time, not time per element.
  rate:  bool,
}

struct Case {
  implementation: &'static str,
  scenario:       &'static Scenario,
  reading:        Reading,
  /// Why the reading is missing or malformed.
  detail:         String,
}

/// A median and its confidence interval, in the unit of the column.
struct Cell {
  low:    f64,
  median: f64,
  high:   f64,
}

/// What the figures were measured on.
struct Machine {
  runner:    String,
  cpu_model: String,
  cores:     usize,
  commit:    String,
  rustc:     String,
}

impl Case {
  fn id(&self) -> String {
    format!("{}/{}", self.scenario.id, self.implementation)
  }

  /// The cell of a usable case.
  fn cell(&self) -> Option<Cell> {
    let Reading::Measured { batch, lower, median, upper } = self.reading else { return None };
    let shown = |picoseconds| in_unit(self.scenario.rate, batch, picoseconds);
    // The shortest time is the highest rate.
    let (low, high) = if self.scenario.rate { (upper, lower) } else { (lower, upper) };
    Some(Cell { low: shown(low), median: shown(median), high: shown(high) })
  }
}

/// Microseconds per element, or millions of elements per second.
fn in_unit(rate: bool, batch: u64, picoseconds: u64) -> f64 {
  let microseconds = picoseconds as f64 / 1e6;
  if rate {
    batch as f64 / microseconds
  } else {
    microseconds / batch as f64
  }
}

/// Reads a JSON file of one case. The error is the reading to report, with its reason.
fn read_json(path: &Path) -> Result<Value, (Reading, String)> {
  let name = path.file_name().unwrap_or_default().to_string_lossy().into_owned();
  let text = fs::read_to_string(path).map_err(|e| match e.kind() {
    | ErrorKind::NotFound => (Reading::Missing, format!("no {name}")),
    | _ => (Reading::Malformed, format!("{name}: {e}")),
  })?;
  serde_json::from_str(&text).map_err(|e| (Reading::Malformed, format!("{name}: {e}")))
}

/// Criterion's nanoseconds as whole picoseconds.
fn picoseconds(value: &Value, name: &str) -> Result<u64, String> {
  let nanoseconds = value.as_f64().ok_or_else(|| format!("estimates.json: median {name} is not a number"))?;
  let picoseconds = (nanoseconds * 1e3).round();
  // Above 2^53 an f64 no longer holds every whole number.
  if !(0.0..=9_007_199_254_740_992.0).contains(&picoseconds) {
    return Err(format!("estimates.json: median {name} {nanoseconds} ns is out of range"));
  }
  Ok(picoseconds as u64)
}

fn measured(id: &str, benchmark: &Value, estimates: &Value) -> Result<Reading, String> {
  if benchmark["full_id"] != id {
    return Err(format!("benchmark.json: full_id is {}", benchmark["full_id"]));
  }
  let batch = benchmark["throughput"]["Elements"].as_u64().ok_or("benchmark.json: no throughput in elements")?;
  let median = &estimates["median"];
  let interval = &median["confidence_interval"];
  if interval["confidence_level"].as_f64() != Some(CONFIDENCE_LEVEL) {
    return Err(format!("estimates.json: median confidence level is {}", interval["confidence_level"]));
  }
  Ok(Reading::Measured {
    batch,
    lower: picoseconds(&interval["lower_bound"], "lower bound")?,
    median: picoseconds(&median["point_estimate"], "point estimate")?,
    upper: picoseconds(&interval["upper_bound"], "upper bound")?,
  })
}

fn read_case(criterion: &Path, scenario: &'static Scenario, implementation: &'static str) -> Case {
  let id = format!("{}/{implementation}", scenario.id);
  let files = criterion.join(&id).join("new");
  let read = || {
    let estimates = read_json(&files.join("estimates.json"))?;
    let benchmark = read_json(&files.join("benchmark.json"))?;
    measured(&id, &benchmark, &estimates).map_err(|e| (Reading::Malformed, e))
  };
  let (reading, detail) = match read() {
    | Ok(reading) => (reading, String::new()),
    | Err(failure) => failure,
  };
  Case { implementation, scenario, reading, detail }
}

fn read_cases(criterion: &Path) -> Vec<Case> {
  IMPLEMENTATIONS
    .iter()
    .flat_map(|&implementation| SCENARIOS.iter().map(move |scenario| read_case(criterion, scenario, implementation)))
    .collect()
}

/// The measured cases below `dir` that the table has no cell for. Criterion keeps the results of a
/// case in a directory named `new`.
fn unexpected_cases(criterion: &Path, dir: &Path, cases: &[Case], found: &mut Vec<String>) -> Result<(), String> {
  let entries = match fs::read_dir(dir) {
    | Ok(entries) => entries,
    | Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
    | Err(e) => return Err(format!("{}: {e}", dir.display())),
  };
  for entry in entries {
    let path = entry.map_err(|e| format!("{}: {e}", dir.display()))?.path();
    if !path.is_dir() {
      continue;
    }
    if path.file_name().is_some_and(|name| name == "new") {
      let id = dir.strip_prefix(criterion).unwrap_or(dir).to_string_lossy().replace('\\', "/");
      if !cases.iter().any(|case| case.id() == id) {
        found.push(id);
      }
    } else {
      unexpected_cases(criterion, &path, cases, found)?;
    }
  }
  Ok(())
}

fn case_label(verdict: CaseVerdict) -> &'static str {
  match verdict {
    | CaseVerdict::Usable => "usable",
    | CaseVerdict::Missing => "missing",
    | CaseVerdict::Malformed => "malformed",
    | CaseVerdict::EmptyBatch => "empty-batch",
    | CaseVerdict::ZeroTime => "zero-time",
    | CaseVerdict::MedianOutsideInterval => "median-outside-interval",
  }
}

fn report_label(verdict: ReportVerdict) -> &'static str {
  match verdict {
    | ReportVerdict::Table => "table",
    | ReportVerdict::RunFailed => "run-failed",
    | ReportVerdict::UnexpectedCase => "unexpected-case",
    | ReportVerdict::Incomplete => "incomplete",
  }
}

/// One line for every reason the run has no table.
fn reasons(outcome: &str, unexpected: &[String], cases: &[Case]) -> Vec<String> {
  let mut lines = Vec::new();
  if outcome != "success" {
    lines.push(format!("benchmark command: {outcome}"));
  }
  lines.extend(unexpected.iter().map(|id| format!("{id}: not in the table")));
  for case in cases {
    let verdict = judge(case.reading);
    if verdict != CaseVerdict::Usable {
      let detail = if case.detail.is_empty() { String::new() } else { format!(" ({})", case.detail) };
      lines.push(format!("{}: {}{detail}", case.id(), case_label(verdict)));
    }
  }
  lines
}

/// The model name in the text of `/proc/cpuinfo`.
fn cpu_model(cpuinfo: &str) -> Option<&str> {
  cpuinfo
    .lines()
    .filter_map(|line| line.split_once(':'))
    .find(|(key, _)| key.trim() == "model name")
    .map(|(_, v)| v.trim())
}

fn output_of(program: &str, args: &[&str]) -> Result<String, String> {
  let output = Command::new(program).args(args).output().map_err(|e| format!("{program}: {e}"))?;
  if !output.status.success() {
    return Err(format!("{program} {}: {}", args.join(" "), output.status));
  }
  Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn variable(name: &str) -> Option<String> {
  env::var(name).ok().filter(|value| !value.is_empty())
}

fn machine() -> Result<Machine, Box<dyn Error>> {
  let cpu_model = match fs::read_to_string("/proc/cpuinfo") {
    | Ok(text) => cpu_model(&text).map(str::to_owned),
    | Err(_) => output_of("sysctl", &["-n", "machdep.cpu.brand_string"]).ok(),
  };
  Ok(Machine {
    runner:    variable("BENCH_RUNNER").unwrap_or_else(|| "local machine".into()),
    cpu_model: cpu_model.unwrap_or_else(|| "unknown".into()),
    cores:     available_parallelism()?.get(),
    commit:    match variable("GITHUB_SHA") {
      | Some(sha) => sha,
      | None => output_of("git", &["rev-parse", "HEAD"])?,
    },
    rustc:     output_of("rustc", &["--version"])?,
  })
}

fn table(cases: &[Case], machine: &Machine) -> Result<String, Box<dyn Error>> {
  let mut text = String::from("## Actor runtime comparison\n\n");
  writeln!(
    text,
    "> For reference only. A shared runner's hardware and load change from run to run, so these figures are not \
     comparable with the Apple M4 Pro table in `benchmarks/actor-compare/README.md`.\n"
  )?;
  writeln!(text, "| Implementation | {} |", SCENARIOS.map(|scenario| scenario.title).join(" | "))?;
  writeln!(text, "| --- |{}", " ---: |".repeat(SCENARIOS.len()))?;
  for row in cases.chunks(SCENARIOS.len()) {
    write!(text, "| `{}` |", row[0].implementation)?;
    for case in row {
      let cell = case.cell().ok_or_else(|| format!("{}: no figures", case.id()))?;
      write!(text, " {:.3} ({:.3}–{:.3}) |", cell.median, cell.low, cell.high)?;
    }
    text.push('\n');
  }
  writeln!(
    text,
    "\nEach cell is the median of one run, with Criterion's {:.0}% confidence interval of that median in parentheses.\n",
    CONFIDENCE_LEVEL * 100.0
  )?;
  writeln!(text, "- Runner: {}", machine.runner)?;
  writeln!(text, "- CPU: {}, {} cores available", machine.cpu_model, machine.cores)?;
  writeln!(text, "- Commit: `{}`", machine.commit)?;
  writeln!(text, "- Compiler: `{}`", machine.rustc)?;
  Ok(text)
}

fn results(cases: &[Case], machine: &Machine) -> Result<Value, String> {
  let rows = cases
    .iter()
    .map(|case| {
      let cell = case.cell().ok_or_else(|| format!("{}: no figures", case.id()))?;
      Ok(json!({
        "implementation": case.implementation,
        "scenario": case.scenario.id,
        "unit": case.scenario.unit,
        "median": cell.median,
        "low": cell.low,
        "high": cell.high,
      }))
    })
    .collect::<Result<Vec<_>, String>>()?;
  Ok(json!({
    "confidence_level": CONFIDENCE_LEVEL,
    "runner": machine.runner,
    "cpu_model": machine.cpu_model,
    "cores": machine.cores,
    "commit": machine.commit,
    "rustc": machine.rustc,
    "results": rows,
  }))
}

fn publish(summary: &str) -> Result<(), String> {
  let Some(path) = variable("GITHUB_STEP_SUMMARY") else { return Ok(()) };
  let mut file = OpenOptions::new().append(true).create(true).open(&path).map_err(|e| format!("{path}: {e}"))?;
  file.write_all(summary.as_bytes()).map_err(|e| format!("{path}: {e}"))
}

pub(super) fn execute(args: &[String]) -> Result<(), Box<dyn Error>> {
  let [outcome, criterion, out] = args else {
    return Err("usage: xtask bench-report <outcome> <criterion-dir> <out-dir>".into());
  };
  let (criterion, out) = (Path::new(criterion), Path::new(out));
  let cases = read_cases(criterion);
  let mut unexpected = Vec::new();
  unexpected_cases(criterion, criterion, &cases, &mut unexpected)?;
  unexpected.sort();
  let readings: Vec<_> = cases.iter().map(|case| case.reading).collect();
  let verdict = report(outcome == "success", !unexpected.is_empty(), &readings);
  if verdict != ReportVerdict::Table {
    let reasons = reasons(outcome, &unexpected, &cases).join("\n- ");
    let label = report_label(verdict);
    publish(&format!("## Actor runtime comparison: no results ({label})\n\nNo table is shown.\n\n- {reasons}\n"))?;
    return Err(format!("bench-report: no results ({label})\n- {reasons}").into());
  }
  let machine = machine()?;
  let summary = table(&cases, &machine)?;
  let data = serde_json::to_string_pretty(&results(&cases, &machine)?)? + "\n";
  fs::create_dir_all(out)?;
  fs::write(out.join("summary.md"), &summary)?;
  fs::write(out.join("results.json"), data)?;
  publish(&summary)?;
  print!("{summary}");
  Ok(())
}

#[cfg(test)]
#[path = "bench_report_test.rs"]
mod tests;
