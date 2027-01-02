// SPDX-License-Identifier: Apache-2.0

use std::{
  env::current_exe,
  io::{BufRead, BufReader, Read},
  iter::repeat_n,
  path::{Path, PathBuf},
  process::{Command, Stdio},
  time::{Duration, Instant},
};

use serde_json::{json, Value};

use super::{
  cold::FIRST_REPLY,
  footprint::artifacts,
  plan::{Implementation, Plan, Runtime, Suite, ARTIFACTS, COLD_START, RESOURCES},
};

const MAIN_CLASS: &str = "fraktor.bench.pekko.Main";

/// Starts an actor and nothing else, so that the time of the harness does not count.
const COLD_START_CLASS: &str = "fraktor.bench.pekko.ColdStart";

const NATIVE_ACCESS: &str = "--enable-native-access=ALL-UNNAMED";

/// A heap of fixed size, so that its growth does not show in the times. Memory, idle CPU and the cold
/// start are measured with the default heap of the JVM.
const SCENARIO_OPTIONS: [&str; 2] = ["-Xms2g", "-Xmx2g"];

pub(super) struct Jvm {
  pub home: PathBuf,
  pub classpath: String,
}

impl Jvm {
  pub fn new(java_home: &Path, classpath: String) -> Self {
    Self { home: java_home.to_owned(), classpath }
  }
}

/// What one process measured, or why it failed.
pub(super) struct Trial {
  pub implementation: &'static str,
  pub name: &'static str,
  /// Counted from 1.
  pub round: usize,
  pub options: Vec<&'static str>,
  pub outcome: Result<Value, String>,
}

impl Trial {
  pub fn json(&self) -> Value {
    let (key, value) = match &self.outcome {
      | Ok(output) => ("output", output.clone()),
      | Err(reason) => ("failure", json!(reason)),
    };
    json!({
      "implementation": self.implementation,
      "trial": self.name,
      "round": self.round,
      "jvm_options": self.options,
      key: value,
    })
  }

  /// A figure of a trial that succeeded.
  pub fn figure(&self, name: &str) -> Option<f64> {
    self.outcome.as_ref().ok()?["figures"][name].as_f64()
  }

  /// The nanoseconds per batch of every sample of a trial that succeeded, or its latencies in rising
  /// order.
  pub fn samples(&self) -> Vec<f64> {
    let list = |name| self.outcome.as_ref().ok().and_then(|output| output[name].as_array()).into_iter().flatten();
    let latencies = list("latency_ns").flat_map(|entry| {
      let count = entry[1].as_u64().unwrap_or_default() as usize;
      repeat_n(entry[0].as_f64().unwrap_or_default(), count)
    });
    list("samples_ns").filter_map(Value::as_f64).chain(latencies).collect()
  }
}

/// The order of the implementations. It moves on by one place from one round to the next (A B B A) and
/// from one trial to the next, so that a drift of the machine's speed does not favour any.
pub(super) fn order(suite: Suite, round: usize, trial: usize) -> Vec<Implementation> {
  let mut implementations = suite.implementations().to_vec();
  let places = implementations.len();
  implementations.rotate_left((round + trial) % places);
  implementations
}

/// The figure that shows how much a trial did, its value, the other figures that the trial must have, and
/// the number of its samples.
fn needs(plan: &Plan, suite: Suite, name: &str) -> (String, usize, &'static [&'static str], usize) {
  if name == RESOURCES {
    (format!("held_{}", suite.held()), plan.held, &["idle_cpu_pct", "max_rss_kib"], 0)
  } else if name == COLD_START {
    ("first_replies".into(), 1, &["rss_kib", "max_rss_kib"], 0)
  } else if let Some(actors) = plan.actors(name) {
    ("held_actors".into(), actors, &["base_rss_kib", "rss_kib", "max_rss_kib"], 0)
  } else if suite == Suite::Tail {
    let figures = &["wall_ns", "cpu_user_ns", "cpu_system_ns", "generator_cpu_ns"];
    ("measured_requests".into(), plan.requests, figures, 0)
  } else {
    ("measured_batches".into(), plan.measured_batches(), &["wall_ns", "cpu_user_ns", "cpu_system_ns"], plan.samples)
  }
}

/// Checks that a tail trial has a latency for every request and kept up with the rate. Latencies of an
/// overloaded system would only show how long the trial was.
fn check_latencies(plan: &Plan, output: &Value) -> Result<(), String> {
  let latencies = output["latency_ns"].as_array().map_or(&[][..], Vec::as_slice);
  let recorded: u64 = latencies.iter().filter_map(|entry| entry[1].as_u64()).sum();
  if recorded != plan.requests as u64 {
    return Err(format!("the trial printed {recorded} latencies, not {}", plan.requests));
  }
  let schedule = plan.interval.as_nanos() as f64 * plan.requests as f64;
  let share = output["figures"]["wall_ns"].as_f64().unwrap_or(f64::INFINITY) / schedule;
  if share < MIN_SHARE {
    return Err(format!("sent too fast: the requests took {share:.2} times as long as their schedule"));
  }
  if !plan.smoke && share > MAX_OVERRUN {
    return Err(format!("overloaded: the requests took {share:.2} times as long as their schedule"));
  }
  Ok(())
}

/// How much of its schedule a tail trial has to take. Less means that the two sides sent at other rates.
const MIN_SHARE: f64 = 0.99;

/// How much longer than its schedule a tail trial may take.
const MAX_OVERRUN: f64 = 1.05;

/// Reads the last line of `printed` and checks that the trial did the work of `plan`.
pub(super) fn read_output(
  plan: &Plan,
  suite: Suite,
  implementation: &str,
  name: &str,
  printed: &str,
) -> Result<Value, String> {
  let line = printed.lines().last().unwrap_or_default();
  let output: Value = serde_json::from_str(line).map_err(|error| format!("the trial printed {line:?}: {error}"))?;
  let (done, needed, figures, samples) = needs(plan, suite, name);
  if output["implementation"] != implementation || output["trial"] != name {
    return Err(format!("the trial printed the figures of {}/{}", output["implementation"], output["trial"]));
  }
  if output["figures"][&done].as_f64() != Some(needed as f64) {
    return Err(format!("{done} is {}, not {needed}", output["figures"][&done]));
  }
  if let Some(missing) = figures.iter().find(|figure| !output["figures"][**figure].is_number()) {
    return Err(format!("the trial printed no {missing}"));
  }
  let times = output["samples_ns"].as_array().map_or(&[][..], Vec::as_slice);
  if times.len() != samples || !times.iter().all(|time| time.as_f64().is_some_and(|time| time > 0.0)) {
    return Err(format!("the trial printed the samples {}, not {samples} times", output["samples_ns"]));
  }
  if suite == Suite::Tail {
    check_latencies(plan, &output)?;
  }
  Ok(output)
}

fn jvm_options(plan: &Plan, implementation: Implementation, name: &str) -> Vec<&'static str> {
  let Runtime::Jvm(collector) = implementation.runtime else { return Vec::new() };
  let default_heap = [RESOURCES, COLD_START].contains(&name) || plan.actors(name).is_some();
  let heap: &[&str] = if default_heap { &[] } else { &SCENARIO_OPTIONS };
  [&[NATIVE_ACCESS, collector.option()], heap].concat()
}

/// Runs `command` to its end and returns what it printed and the time from before its start to its first
/// line, which must be [`FIRST_REPLY`].
fn time_first_reply(command: &mut Command) -> Result<(Duration, String), String> {
  let failed = |error| format!("run the trial: {error}");
  command.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
  let start = Instant::now();
  let mut child = command.spawn().map_err(failed)?;
  let mut printed = BufReader::new(child.stdout.take().ok_or("the trial has no standard output")?);
  let mut line = String::new();
  printed.read_line(&mut line).map_err(failed)?;
  let time = start.elapsed();
  let mut rest = String::new();
  printed.read_to_string(&mut rest).map_err(failed)?;
  let output = child.wait_with_output().map_err(failed)?;
  if !output.status.success() {
    return Err(format!("{}: {}", output.status, String::from_utf8_lossy(&output.stderr).trim()));
  }
  if line.trim_end() != FIRST_REPLY {
    return Err(format!("the trial printed {line:?} instead of {FIRST_REPLY:?}"));
  }
  Ok((time, rest))
}

fn run_child(
  plan: &Plan,
  jvm: &Jvm,
  suite: Suite,
  implementation: Implementation,
  name: &str,
) -> Result<Value, String> {
  if name == ARTIFACTS {
    return artifacts(implementation, jvm);
  }
  let options = plan.smoke.then_some("--smoke").into_iter().chain(["--suite", suite.id()]);
  let mut command = if let Runtime::Jvm(_) = implementation.runtime {
    let mut java = Command::new(jvm.home.join("bin/java"));
    java.args(jvm_options(plan, implementation, name)).args(["-cp", &jvm.classpath]);
    if name == COLD_START {
      java.arg(COLD_START_CLASS);
    } else {
      java.arg(MAIN_CLASS).args(options).arg(name);
    }
    java
  } else {
    let mut fraktor = Command::new(current_exe().map_err(|error| format!("find this program: {error}"))?);
    fraktor.args(options).args(["--trial", name]);
    fraktor
  };
  if name == COLD_START {
    let (time, printed) = time_first_reply(&mut command)?;
    let mut output = read_output(plan, suite, implementation.name, name, &printed)?;
    output["samples_ns"] = json!([time.as_nanos() as f64]);
    return Ok(output);
  }
  let output = command.output().map_err(|error| format!("start the trial: {error}"))?;
  if !output.status.success() {
    return Err(format!("{}: {}", output.status, String::from_utf8_lossy(&output.stderr).trim()));
  }
  read_output(plan, suite, implementation.name, name, &String::from_utf8_lossy(&output.stdout))
}

/// Runs every trial of all implementations of `suites`, one process at a time.
pub(super) fn run_all(plan: &Plan, jvm: &Jvm, suites: &[Suite]) -> Result<Vec<Trial>, String> {
  if !plan.smoke && cfg!(debug_assertions) {
    return Err("this build is not optimized; use `cargo run --release` for a full run".into());
  }
  let pairs: Vec<_> = suites
    .iter()
    .flat_map(|suite| suite.trials().flat_map(|name| repeat_n((*suite, name), plan.repeats(name))))
    .collect();
  let mut trials = Vec::new();
  for round in 1..=plan.trials {
    for (index, &(suite, name)) in pairs.iter().enumerate() {
      for implementation in order(suite, round, index) {
        let outcome = run_child(plan, jvm, suite, implementation, name);
        let state = outcome.as_ref().map_or_else(|reason| format!("KO: {reason}"), |_| "OK".into());
        eprintln!("round {round} of {}: {name}/{}: {state}", plan.trials, implementation.name);
        let options = if name == ARTIFACTS { Vec::new() } else { jvm_options(plan, implementation, name) };
        trials.push(Trial { implementation: implementation.name, name, round, options, outcome });
      }
    }
  }
  Ok(trials)
}

#[cfg(test)]
#[path = "runner_test.rs"]
mod tests;
