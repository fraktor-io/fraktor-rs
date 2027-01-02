// SPDX-License-Identifier: Apache-2.0
//! Measures `fraktor-rs` and Apache Pekko on the JVM alternately, one process per trial, and writes
//! `results.json`, `resource-results.json` and `trials.json`. The fraktor side compiles the
//! scenarios, the checks and the backend of `benchmarks/actor-compare`.

use std::{
  env::{args, var},
  fs,
  path::{Path, PathBuf},
  process::ExitCode,
};

#[path = "../../../actor-compare/benches/actor_compare/fraktor_backend.rs"]
#[expect(dead_code, reason = "only the classic backend on the std executor is measured")]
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
mod trial;

use plan::Plan;
use report::{failures, machine, resource_results, results};
use runner::{run_all, Jvm};

const USAGE: &str = "usage: fraktor-pekko-compare-driver [--smoke] (--classpath <file> --out <dir> | --trial <name>)";

struct Options {
  smoke: bool,
  trial: Option<String>,
  classpath: Option<PathBuf>,
  out: Option<PathBuf>,
}

fn parse(mut args: impl Iterator<Item = String>) -> Result<Options, String> {
  let mut options = Options { smoke: false, trial: None, classpath: None, out: None };
  while let Some(arg) = args.next() {
    let mut value = || args.next().ok_or_else(|| format!("{arg} needs a value\n{USAGE}"));
    match arg.as_str() {
      | "--smoke" => options.smoke = true,
      | "--trial" => options.trial = Some(value()?),
      | "--classpath" => options.classpath = Some(value()?.into()),
      | "--out" => options.out = Some(value()?.into()),
      | _ => return Err(format!("unknown argument {arg:?}\n{USAGE}")),
    }
  }
  Ok(options)
}

fn compare(plan: &Plan, classpath: &Path, out: &Path) -> Result<(), String> {
  let java_home = var("JAVA_HOME").map_err(|_| "JAVA_HOME must name a JDK 25")?;
  let machine = machine()?;
  let classpath = fs::read_to_string(classpath).map_err(|error| format!("{}: {error}", classpath.display()))?;
  let trials = run_all(plan, &Jvm::new(Path::new(&java_home), classpath))?;
  fs::create_dir_all(out).map_err(|error| format!("{}: {error}", out.display()))?;
  let documents = [
    ("trials.json", trials.iter().map(|trial| trial.json()).collect()),
    ("results.json", results(plan, &trials, &machine)),
    ("resource-results.json", resource_results(plan, &trials)),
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
  match (options.trial, options.classpath, options.out) {
    | (Some(name), None, None) => {
      println!("{}", trial::run(&name, &plan)?);
      Ok(())
    },
    | (None, Some(classpath), Some(out)) => compare(&plan, &classpath, &out),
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
