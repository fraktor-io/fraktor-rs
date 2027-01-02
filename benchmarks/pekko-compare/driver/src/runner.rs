// SPDX-License-Identifier: Apache-2.0

use std::{
  env::current_exe,
  path::{Path, PathBuf},
  process::Command,
};

use serde_json::{json, Value};

use super::plan::{Plan, Suite, RESOURCES};

const MAIN_CLASS: &str = "fraktor.bench.pekko.Main";

/// For every trial. Memory and idle CPU are measured with the default heap of the JVM.
const JVM_OPTIONS: [&str; 2] = ["--enable-native-access=ALL-UNNAMED", "-XX:+UseG1GC"];

/// A heap of fixed size, so that its growth does not show in the times.
const SCENARIO_OPTIONS: [&str; 2] = ["-Xms2g", "-Xmx2g"];

pub(super) struct Jvm {
  java: PathBuf,
  classpath: String,
}

impl Jvm {
  pub fn new(java_home: &Path, classpath: String) -> Self {
    Self { java: java_home.join("bin/java"), classpath }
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

  /// The nanoseconds per batch of every sample of a trial that succeeded.
  pub fn samples(&self) -> impl Iterator<Item = f64> + '_ {
    let samples = self.outcome.as_ref().ok().and_then(|output| output["samples_ns"].as_array());
    samples.into_iter().flatten().filter_map(Value::as_f64)
  }
}

/// The order of the implementations. It is reversed from one round to the next (A B B A) and from
/// one trial to the next, so that a drift of the machine's speed does not favour either.
pub(super) fn order(suite: Suite, round: usize, trial: usize) -> [&'static str; 2] {
  let [first, second] = suite.implementations();
  if (round + trial).is_multiple_of(2) {
    [first, second]
  } else {
    [second, first]
  }
}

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
  let held = format!("held_{}", suite.held());
  let (done, needed, figures, samples): (_, _, &[&str], _) = if name == RESOURCES {
    (held.as_str(), plan.held, &["idle_cpu_pct", "max_rss_kib"], 0)
  } else {
    ("measured_batches", plan.measured_batches(), &["wall_ns", "cpu_user_ns", "cpu_system_ns"], plan.samples)
  };
  if output["implementation"] != implementation || output["trial"] != name {
    return Err(format!("the trial printed the figures of {}/{}", output["implementation"], output["trial"]));
  }
  if output["figures"][done].as_f64() != Some(needed as f64) {
    return Err(format!("{done} is {}, not {needed}", output["figures"][done]));
  }
  if let Some(missing) = figures.iter().find(|figure| !output["figures"][**figure].is_number()) {
    return Err(format!("the trial printed no {missing}"));
  }
  let times = output["samples_ns"].as_array().map_or(&[][..], Vec::as_slice);
  if times.len() != samples || !times.iter().all(|time| time.as_f64().is_some_and(|time| time > 0.0)) {
    return Err(format!("the trial printed the samples {}, not {samples} times", output["samples_ns"]));
  }
  Ok(output)
}

fn jvm_options(suite: Suite, implementation: &str, name: &str) -> Vec<&'static str> {
  match (implementation == suite.pekko(), name) {
    | (true, RESOURCES) => JVM_OPTIONS.to_vec(),
    | (true, _) => [JVM_OPTIONS, SCENARIO_OPTIONS].concat(),
    | (false, _) => Vec::new(),
  }
}

fn run_child(plan: &Plan, jvm: &Jvm, suite: Suite, implementation: &str, name: &str) -> Result<Value, String> {
  let options = plan.smoke.then_some("--smoke").into_iter().chain(["--suite", suite.id()]);
  let mut command = if implementation == suite.pekko() {
    let mut java = Command::new(&jvm.java);
    java.args(jvm_options(suite, implementation, name)).args(["-cp", &jvm.classpath, MAIN_CLASS]);
    java.args(options).arg(name);
    java
  } else {
    let mut fraktor = Command::new(current_exe().map_err(|error| format!("find this program: {error}"))?);
    fraktor.args(options).args(["--trial", name]);
    fraktor
  };
  let output = command.output().map_err(|error| format!("start the trial: {error}"))?;
  if !output.status.success() {
    return Err(format!("{}: {}", output.status, String::from_utf8_lossy(&output.stderr).trim()));
  }
  read_output(plan, suite, implementation, name, &String::from_utf8_lossy(&output.stdout))
}

/// Runs every trial of both implementations of `suites`, one process at a time.
pub(super) fn run_all(plan: &Plan, jvm: &Jvm, suites: &[Suite]) -> Result<Vec<Trial>, String> {
  if !plan.smoke && cfg!(debug_assertions) {
    return Err("this build is not optimized; use `cargo run --release` for a full run".into());
  }
  let pairs: Vec<_> = suites.iter().flat_map(|suite| suite.trials().map(|name| (*suite, name))).collect();
  let mut trials = Vec::new();
  for round in 1..=plan.trials {
    for (index, &(suite, name)) in pairs.iter().enumerate() {
      for implementation in order(suite, round, index) {
        let outcome = run_child(plan, jvm, suite, implementation, name);
        let state = outcome.as_ref().map_or_else(|reason| format!("KO: {reason}"), |_| "OK".into());
        eprintln!("round {round} of {}: {name}/{implementation}: {state}", plan.trials);
        trials.push(Trial { implementation, name, round, options: jvm_options(suite, implementation, name), outcome });
      }
    }
  }
  Ok(trials)
}

#[cfg(test)]
#[path = "runner_test.rs"]
mod tests;
