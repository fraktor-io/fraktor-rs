// SPDX-License-Identifier: Apache-2.0
//! Memory usage and CPU load of the implementations that the Criterion benchmark
//! `actor_compare` times. Every trial runs in a process of its own, so that no
//! figure depends on what another trial or implementation left behind.

use std::{
  env::{args, current_exe},
  fs,
  panic::{set_hook, take_hook},
  path::PathBuf,
  process::{exit, Command, ExitCode},
  sync::atomic::{AtomicBool, Ordering::Relaxed},
  thread::{sleep, spawn},
  time::Duration,
};

#[path = "../../benches/actor_compare/actix_backend.rs"]
mod actix_backend;
#[path = "../../benches/actor_compare/backends.rs"]
mod backends;
#[path = "resource_compare/counting_allocator.rs"]
mod counting_allocator;
#[path = "../../benches/actor_compare/fraktor_backend.rs"]
#[expect(dead_code, reason = "only the Criterion benchmark compares the thread pool executor")]
mod fraktor_backend;
#[path = "../../benches/actor_compare/kameo_backend.rs"]
mod kameo_backend;
#[path = "resource_compare/measurement.rs"]
mod measurement;
#[path = "resource_compare/process_usage.rs"]
mod process_usage;
#[path = "../../benches/actor_compare/protocol.rs"]
mod protocol;
#[path = "../../benches/actor_compare/ractor_backend.rs"]
mod ractor_backend;
#[path = "../../../../tools/xtask/xtask/src/sample_statistics.rs"]
mod sample_statistics;
#[path = "../../benches/actor_compare/scenarios.rs"]
#[expect(dead_code, reason = "the spawn, pair and burst scenarios are timed by Criterion only")]
mod scenarios;
#[path = "resource_compare/trial_report.rs"]
mod trial_report;
#[path = "../../benches/actor_compare/xtra_backend.rs"]
mod xtra_backend;

use backends::BACKENDS;
use counting_allocator::CountingAllocator;
use measurement::{run_trial, Plan};
use trial_report::{json, read_trial, summary, write_trial, Trial};

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

/// How long a trial may take. Every wait for a reply ends after 30 s by itself,
/// but joining a worker thread that never ends does not.
const TRIAL_LIMIT: Duration = Duration::from_secs(90);

/// Whether any thread panicked. The runtimes catch the panics of their workers.
static PANICKED: AtomicBool = AtomicBool::new(false);

const USAGE: &str = "usage: resource_compare [--smoke] [--output <path> | --impl <name>]";

/// What the command line asks for.
#[derive(Debug, PartialEq, Eq)]
enum Task {
  /// Run one trial of an implementation in this process and print its figures as the last line.
  One(String),
  /// Run every trial of every implementation and write the statistics.
  All(PathBuf),
}

fn parse(mut args: impl Iterator<Item = String>) -> Result<(bool, Task), String> {
  let (mut smoke, mut implementation, mut output) = (false, None, None);
  while let Some(arg) = args.next() {
    let mut value = || args.next().ok_or_else(|| format!("{arg} needs a value\n{USAGE}"));
    match arg.as_str() {
      | "--smoke" => smoke = true,
      | "--impl" => implementation = Some(value()?),
      | "--output" => output = Some(PathBuf::from(value()?)),
      | _ => return Err(format!("unknown argument {arg:?}\n{USAGE}")),
    }
  }
  let task = match (implementation, output) {
    | (Some(_), Some(_)) => return Err(format!("--impl prints to standard output and takes no --output\n{USAGE}")),
    | (Some(name), None) => Task::One(name),
    | (None, output) => Task::All(output.unwrap_or_else(|| "resource-results.json".into())),
  };
  Ok((smoke, task))
}

fn run_one(name: &str, plan: &Plan) -> Result<(), String> {
  let (name, factory) = BACKENDS.into_iter().find(|(known, _)| *known == name).ok_or_else(|| {
    format!("unknown implementation {name:?}; expected one of {}", BACKENDS.map(|(known, _)| known).join(", "))
  })?;
  spawn(|| {
    sleep(TRIAL_LIMIT);
    eprintln!("the trial did not end within {TRIAL_LIMIT:?}");
    exit(1);
  });
  let report_panic = take_hook();
  set_hook(Box::new(move |panic| {
    PANICKED.store(true, Relaxed);
    report_panic(panic);
  }));
  let figures = run_trial(factory, plan);
  if PANICKED.load(Relaxed) {
    return Err("a thread of the implementation panicked".into());
  }
  println!("{}", write_trial(name, &figures));
  Ok(())
}

/// Runs this program again for one trial of `name`.
fn run_child(name: &str, plan: &Plan) -> Trial {
  let program = current_exe().map_err(|error| format!("find this program: {error}"))?;
  let mode = plan.smoke.then_some("--smoke");
  let output = Command::new(program).args(["--impl", name]).args(mode).output().map_err(|error| error.to_string())?;
  let errors = String::from_utf8_lossy(&output.stderr);
  if !output.status.success() {
    return Err(format!("{}: {errors}", output.status));
  }
  // fraktor logs its shutdown to standard output, before the figures.
  let printed = String::from_utf8_lossy(&output.stdout);
  read_trial(name, printed.lines().last().unwrap_or_default())
}

/// Interleaves the implementations, so that a change in the machine's load does
/// not fall on one of them alone.
fn run_all(output: PathBuf, plan: &Plan) -> Result<(), String> {
  if !plan.smoke && cfg!(debug_assertions) {
    eprintln!("this build is not optimized; use `cargo run --release` for figures to compare");
  }
  let mut implementations = BACKENDS.map(|(name, _)| (name, Vec::with_capacity(plan.trials)));
  for number in 1..=plan.trials {
    eprintln!("trial {number} of {}", plan.trials);
    for (name, trials) in &mut implementations {
      let trial = run_child(name, plan);
      if let Err(reason) = &trial {
        eprintln!("{name}: KO: {reason}");
      }
      trials.push(trial);
    }
  }
  print!("{}", summary(&implementations));
  fs::write(&output, json(plan, &implementations)).map_err(|error| format!("{}: {error}", output.display()))?;
  eprintln!("wrote {}", output.display());
  match implementations.iter().flat_map(|(_, trials)| trials).filter(|trial| trial.is_err()).count() {
    | 0 => Ok(()),
    | failed => Err(format!("{failed} trials failed")),
  }
}

fn run() -> Result<(), String> {
  let (smoke, task) = parse(args().skip(1))?;
  let plan = if smoke { Plan::smoke() } else { Plan::full() };
  match task {
    | Task::One(name) => run_one(&name, &plan),
    | Task::All(output) => run_all(output, &plan),
  }
}

fn main() -> ExitCode {
  match run() {
    | Ok(()) => ExitCode::SUCCESS,
    | Err(error) => {
      eprintln!("resource_compare: {error}");
      ExitCode::FAILURE
    },
  }
}

#[cfg(test)]
#[path = "resource_compare/tests.rs"]
mod tests;
