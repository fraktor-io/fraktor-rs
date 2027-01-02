// SPDX-License-Identifier: Apache-2.0
//! Measures `fraktor-rs` and Apache Pekko on the JVM alternately, one process per trial, and writes
//! `results.json`, `resource-results.json` and `trials.json`. The fraktor side compiles the
//! scenarios, the checks and the backends of `benchmarks/actor-compare` and
//! `benchmarks/stream-compare`.

use std::{
  env::{args, var},
  fs,
  path::{Path, PathBuf},
  process::{exit, ExitCode},
  sync::Arc,
  time::Duration,
};

mod cold;
mod footprint;
#[path = "../../../actor-compare/benches/actor_compare/fraktor_backend.rs"]
#[expect(dead_code, reason = "only the std executor of the default dispatcher is measured")]
mod fraktor_backend;
mod plan;
#[path = "../../../actor-compare/src/bin/resource_compare/process_usage.rs"]
mod process_usage;
#[path = "../../../actor-compare/benches/actor_compare/protocol.rs"]
#[expect(dead_code, reason = "fraktor needs no mailbox capacity")]
mod protocol;
mod report;
mod runner;
#[path = "../../../../tools/xtask/xtask/src/sample_statistics.rs"]
mod sample_statistics;
#[path = "../../../actor-compare/benches/actor_compare/scenarios.rs"]
#[expect(dead_code, reason = "the pair and burst scenarios belong to the thread-count comparison")]
mod scenarios;
mod stream;
mod tail;
mod thread_cpu;
mod trial;
mod watchdog;

use footprint::images;
use plan::{Plan, Suite};
use report::{failures, machine, resource_results, results};
use runner::{run_all, Jvm};
use watchdog::Watchdog;

/// Ends a trial that hangs in spite of the timeout of every reply. It is longer than two of these
/// timeouts in a row, so that a missing reply is reported as such. `Main.scala` has the same limit.
const STALL_LIMIT: Duration = Duration::from_secs(90);

const USAGE: &str = "usage: fraktor-pekko-compare-driver [--smoke] [--suite classic|typed|stream|tail|cold|all] \
                     (--classpath <file> --out <dir> | --trial <name>)";

struct Options {
  smoke: bool,
  suites: &'static [Suite],
  trial: Option<String>,
  classpath: Option<PathBuf>,
  out: Option<PathBuf>,
}

fn parse(mut args: impl Iterator<Item = String>) -> Result<Options, String> {
  let mut options = Options { smoke: false, suites: &[Suite::Classic], trial: None, classpath: None, out: None };
  while let Some(arg) = args.next() {
    let mut value = || args.next().ok_or_else(|| format!("{arg} needs a value\n{USAGE}"));
    match arg.as_str() {
      | "--smoke" => options.smoke = true,
      | "--suite" => {
        let name = value()?;
        options.suites = Suite::select(&name).ok_or_else(|| format!("unknown suite {name:?}\n{USAGE}"))?;
      },
      | "--trial" => options.trial = Some(value()?),
      | "--classpath" => options.classpath = Some(value()?.into()),
      | "--out" => options.out = Some(value()?.into()),
      | _ => return Err(format!("unknown argument {arg:?}\n{USAGE}")),
    }
  }
  Ok(options)
}

fn compare(plan: &Plan, suites: &[Suite], classpath: &Path, out: &Path) -> Result<(), String> {
  let java_home = var("JAVA_HOME").map_err(|_| "JAVA_HOME must name a JDK 25")?;
  let machine = machine()?;
  let classpath = fs::read_to_string(classpath).map_err(|error| format!("{}: {error}", classpath.display()))?;
  let images = if suites.contains(&Suite::Cold) { Some(images()?) } else { None };
  let trials = run_all(plan, &Jvm::new(Path::new(&java_home), classpath), suites)?;
  fs::create_dir_all(out).map_err(|error| format!("{}: {error}", out.display()))?;
  let mut times = results(plan, suites, &trials, &machine);
  if let Some(images) = images {
    times["cold"]["images"] = images;
  }
  let documents = [
    ("trials.json", trials.iter().map(|trial| trial.json()).collect()),
    ("results.json", times),
    ("resource-results.json", resource_results(plan, suites, &trials)),
  ];
  for (name, document) in documents {
    let path = out.join(name);
    fs::write(&path, format!("{document:#}\n")).map_err(|error| format!("{}: {error}", path.display()))?;
    eprintln!("wrote {}", path.display());
  }
  match failures(&trials).len() {
    | 0 => Ok(()),
    | failed => Err(format!("{failed} trials failed")),
  }
}

fn run() -> Result<(), String> {
  let options = parse(args().skip(1))?;
  let plan = if options.smoke { Plan::SMOKE } else { Plan::FULL };
  match (options.suites, options.trial, options.classpath, options.out) {
    | ([suite], Some(name), None, None) => {
      let watchdog = Arc::new(Watchdog::new(STALL_LIMIT));
      watchdog.watch(|| {
        eprintln!("the trial made no progress for {STALL_LIMIT:?}");
        exit(1);
      });
      println!("{}", trial::run(*suite, &name, &plan, &|| watchdog.progress())?);
      Ok(())
    },
    | (suites, None, Some(classpath), Some(out)) => compare(&plan, suites, &classpath, &out),
    | _ => Err(USAGE.into()),
  }
}

fn main() -> ExitCode {
  match run() {
    | Ok(()) => ExitCode::SUCCESS,
    | Err(error) => {
      eprintln!("pekko-compare: {error}");
      ExitCode::FAILURE
    },
  }
}

#[cfg(test)]
#[path = "main_test.rs"]
mod tests;
