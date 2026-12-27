// SPDX-License-Identifier: Apache-2.0
//! `xtask bench-report [--resource-json <path>] <outcome> <criterion-dir> <out-dir>`: turns the
//! Criterion output of `benchmarks/actor-compare` into tables of statistics (#2253), followed by
//! the memory and CPU tables of the `resource_compare` results at `<path>` (#3174). It writes
//! `<out-dir>/summary.md` and `<out-dir>/results.json`, and appends the tables to
//! `$GITHUB_STEP_SUMMARY`. When the benchmark's `<outcome>` is not `success`, or a case is missing,
//! malformed or unknown, it writes the reasons instead of the tables and fails.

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

use super::{
  resource_report,
  statistics_table::{table, Row, FOOTNOTE},
};

/// The rows of every table, in the order of the README's table.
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

/// The tables, in the order of the columns of the README's table.
const SCENARIOS: [Scenario; 4] = [
  Scenario { id: "ping_pong", title: "Ping-Pong (µs/rt)", unit: "us/round-trip", rate: false },
  Scenario {
    id:    "tell_throughput",
    title: "Single Sender (M msg/s, higher is better: Min is the slowest sample)",
    unit:  "M msg/s",
    rate:  true,
  },
  Scenario {
    id:    "mpsc_contention",
    title: "4 Senders (M msg/s, higher is better: Min is the slowest sample)",
    unit:  "M msg/s",
    rate:  true,
  },
  Scenario { id: "spawn_lifecycle", title: "Spawn/Stop (µs/actor)", unit: "us/actor", rate: false },
];

/// The confidence level of `low` and `high` in `results.json`.
const CONFIDENCE_LEVEL: f64 = 0.95;

struct Scenario {
  id:    &'static str,
  title: &'static str,
  unit:  &'static str,
  /// The table shows elements per time, not time per element.
  rate:  bool,
}

struct Case {
  implementation: &'static str,
  scenario:       &'static Scenario,
  reading:        Reading,
  /// The mean time of one iteration of the batch in each sample, in nanoseconds.
  samples:        Vec<f64>,
  /// Why the reading is missing or malformed.
  detail:         String,
}

/// A median and its confidence interval, in the unit of the table.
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

  /// The table row of a usable case.
  fn row(&self) -> Option<Row> {
    let Reading::Measured { batch, .. } = self.reading else { return None };
    let microseconds = |nanoseconds: f64| nanoseconds / 1e3 / batch as f64;
    let times: Vec<f64> = self.samples.iter().map(|&sample| microseconds(sample)).collect();
    let req_per_s = 1e6 * times.len() as f64 / times.iter().sum::<f64>();
    let shown: Vec<f64> = if self.scenario.rate { times.iter().map(|time| 1.0 / time).collect() } else { times };
    Some(Row::complete(self.implementation, &shown, req_per_s))
  }

  /// Criterion's estimate of the median of a usable case.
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

/// The nanoseconds per iteration of every sample in the text of `sample.json`.
fn samples(sample: &Value) -> Result<Vec<f64>, String> {
  let numbers = |name: &str| {
    let values = sample[name].as_array().ok_or_else(|| format!("sample.json: no {name}"))?;
    let positive = |value: &Value| value.as_f64().filter(|number| *number > 0.0);
    values
      .iter()
      .map(|value| positive(value).ok_or_else(|| format!("sample.json: {value} in {name} is not a positive number")))
      .collect::<Result<Vec<_>, _>>()
  };
  let (iters, times) = (numbers("iters")?, numbers("times")?);
  if times.is_empty() || iters.len() != times.len() {
    return Err(format!("sample.json: {} iters and {} times", iters.len(), times.len()));
  }
  Ok(times.iter().zip(iters).map(|(time, iterations)| time / iterations).collect())
}

fn read_case(criterion: &Path, scenario: &'static Scenario, implementation: &'static str) -> Case {
  let id = format!("{}/{implementation}", scenario.id);
  let files = criterion.join(&id).join("new");
  let read = || {
    let estimates = read_json(&files.join("estimates.json"))?;
    let benchmark = read_json(&files.join("benchmark.json"))?;
    let reading = measured(&id, &benchmark, &estimates).map_err(|e| (Reading::Malformed, e))?;
    let samples = samples(&read_json(&files.join("sample.json"))?).map_err(|e| (Reading::Malformed, e))?;
    Ok((reading, samples))
  };
  match read() {
    | Ok((reading, samples)) => Case { implementation, scenario, reading, samples, detail: String::new() },
    | Err((reading, detail)) => Case { implementation, scenario, reading, samples: Vec::new(), detail },
  }
}

fn read_cases(criterion: &Path) -> Vec<Case> {
  IMPLEMENTATIONS
    .iter()
    .flat_map(|&implementation| SCENARIOS.iter().map(move |scenario| read_case(criterion, scenario, implementation)))
    .collect()
}

/// The measured cases below `dir` that no table has a row for. Criterion keeps the results of a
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

/// One line for every reason the run has no tables.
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

fn criterion_tables(cases: &[Case]) -> Result<String, String> {
  let mut text = String::from("## Actor runtime comparison\n\n");
  for scenario in &SCENARIOS {
    let cases = cases.iter().filter(|case| case.scenario.id == scenario.id);
    let rows = cases.map(|case| case.row().ok_or_else(|| format!("{}: no figures", case.id())));
    text.push_str(&table(scenario.title, &rows.collect::<Result<Vec<_>, _>>()?));
  }
  text.push_str("A sample is the mean over the iterations of one Criterion sample. A failed operation stops the whole benchmark.\n\n");
  Ok(text)
}

fn summary(cases: &[Case], resources: &str, machine: &Machine) -> Result<String, Box<dyn Error>> {
  let mut text = criterion_tables(cases)?;
  text.push_str(resources);
  writeln!(text, "## Reading the tables\n\n{FOOTNOTE}")?;
  writeln!(
    text,
    "> For reference only. A shared runner's hardware and load change from run to run, so these figures are not \
     comparable with the Apple M4 Pro table in `benchmarks/actor-compare/README.md`.\n"
  )?;
  writeln!(text, "- Runner: {}", machine.runner)?;
  writeln!(text, "- CPU: {}, {} cores available", machine.cpu_model, machine.cores)?;
  writeln!(text, "- Commit: `{}`", machine.commit)?;
  writeln!(text, "- Compiler: `{}`", machine.rustc)?;
  Ok(text)
}

fn results(cases: &[Case], resources: Option<Value>, machine: &Machine) -> Result<Value, String> {
  let rows = cases
    .iter()
    .map(|case| {
      let (row, cell) = case.row().zip(case.cell()).ok_or_else(|| format!("{}: no figures", case.id()))?;
      let mut entry = json!({
        "implementation": case.implementation,
        "scenario": case.scenario.id,
        "unit": case.scenario.unit,
        "median": cell.median,
        "low": cell.low,
        "high": cell.high,
      });
      entry.as_object_mut().ok_or("not an object")?.extend(row.json());
      Ok(entry)
    })
    .collect::<Result<Vec<_>, String>>()?;
  let mut data = json!({
    "confidence_level": CONFIDENCE_LEVEL,
    "runner": machine.runner,
    "cpu_model": machine.cpu_model,
    "cores": machine.cores,
    "commit": machine.commit,
    "rustc": machine.rustc,
    "results": rows,
  });
  if let Some(resources) = resources {
    data["resources"] = resources;
  }
  Ok(data)
}

fn publish(summary: &str) -> Result<(), String> {
  let Some(path) = variable("GITHUB_STEP_SUMMARY") else { return Ok(()) };
  let mut file = OpenOptions::new().append(true).create(true).open(&path).map_err(|e| format!("{path}: {e}"))?;
  file.write_all(summary.as_bytes()).map_err(|e| format!("{path}: {e}"))
}

fn no_results(label: &str, reasons: &str) -> Result<(), Box<dyn Error>> {
  publish(&format!("## Actor runtime comparison: no results ({label})\n\nNo table is shown.\n\n- {reasons}\n"))?;
  Err(format!("bench-report: no results ({label})\n- {reasons}").into())
}

pub(super) fn execute(args: &[String]) -> Result<(), Box<dyn Error>> {
  let (resources, args) = match args {
    | [flag, path, rest @ ..] if flag == "--resource-json" => (Some(Path::new(path)), rest),
    | _ => (None, args),
  };
  let [outcome, criterion, out] = args else {
    return Err("usage: xtask bench-report [--resource-json <path>] <outcome> <criterion-dir> <out-dir>".into());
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
    return no_results(report_label(verdict), &reasons);
  }
  let (resource_tables, resources) = match resources.map(|path| resource_report::read(path, &IMPLEMENTATIONS)) {
    | None => (String::new(), None),
    | Some(Ok((tables, data))) => (tables, Some(data)),
    | Some(Err(reason)) => return no_results("resource-results", &reason),
  };
  let machine = machine()?;
  let summary = summary(&cases, &resource_tables, &machine)?;
  let data = serde_json::to_string_pretty(&results(&cases, resources, &machine)?)? + "\n";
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
