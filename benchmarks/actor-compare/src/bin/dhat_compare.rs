// SPDX-License-Identifier: Apache-2.0
//! Allocation call stacks of the implementations that the Criterion benchmark
//! `actor_compare` times. Every pair of an implementation and a scenario runs in
//! a process of its own, because dhat profiles a whole process.

use std::{
  env::{args, current_exe},
  fs,
  num::NonZeroUsize,
  panic::{set_hook, take_hook},
  path::{Path, PathBuf},
  process::{exit, Command, ExitCode},
  sync::atomic::{AtomicBool, Ordering::Relaxed},
  thread::{sleep, spawn},
  time::Duration,
};

#[path = "../../benches/actor_compare/actix_backend.rs"]
mod actix_backend;
#[path = "../../benches/actor_compare/backends.rs"]
mod backends;
#[path = "../../benches/actor_compare/fraktor_backend.rs"]
#[expect(dead_code, reason = "only the Criterion benchmark compares the thread pool executor")]
mod fraktor_backend;
#[path = "../../benches/actor_compare/kameo_backend.rs"]
mod kameo_backend;
#[path = "../../benches/actor_compare/protocol.rs"]
mod protocol;
#[path = "../../benches/actor_compare/ractor_backend.rs"]
mod ractor_backend;
#[path = "../../benches/actor_compare/scenarios.rs"]
#[expect(dead_code, reason = "the spawn, pair and burst scenarios are timed by Criterion only")]
mod scenarios;
#[path = "../../benches/actor_compare/xtra_backend.rs"]
mod xtra_backend;

use backends::{tokio_runtime, BackendFactory, BACKENDS};
use protocol::Backend;
use scenarios::{mpsc_contention, ping_pong, tell_throughput, Repeat, MESSAGES, ROUNDS};

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

/// How long one profile may take. Every wait for a reply ends after 30 s by
/// itself, but joining a worker thread that never ends does not.
const RUN_LIMIT: Duration = Duration::from_secs(300);

/// Frames kept of each call stack. Deep enough to get from the allocation
/// through the runtime to the scenario.
const FRAMES: usize = 24;

/// Whether any thread panicked. The runtimes catch the panics of their workers.
static PANICKED: AtomicBool = AtomicBool::new(false);

const USAGE: &str = "usage: dhat_compare [--impl <name>|all] [--scenario ping_pong|single_sender|four_senders|all] \
                     [--smoke] [--output-dir <dir>]";

/// Runs the batch of a scenario a fixed number of times.
struct Batches(usize);

impl Repeat for Batches {
  fn repeat(&mut self, mut batch: impl FnMut()) {
    for _ in 0..self.0 {
      batch();
    }
  }
}

struct Scenario {
  name:     &'static str,
  /// Messages delivered to actors in one batch.
  messages: usize,
  /// Panics when a count or a checksum is wrong, or a reply is late.
  run:      fn(&mut Batches, &mut dyn Backend),
}

const SCENARIOS: [Scenario; 3] = [
  Scenario { name: "ping_pong", messages: 2 * ROUNDS, run: ping_pong },
  Scenario { name: "single_sender", messages: MESSAGES, run: tell_throughput },
  Scenario { name: "four_senders", messages: MESSAGES, run: mpsc_contention },
];

/// What the command line asks for. `None` stands for all.
#[derive(Debug, PartialEq, Eq)]
struct Options {
  implementation: Option<String>,
  scenario:       Option<String>,
  smoke:          bool,
  output_dir:     PathBuf,
}

fn parse(mut args: impl Iterator<Item = String>) -> Result<Options, String> {
  let mut options = Options {
    implementation: None,
    scenario:       None,
    smoke:          false,
    output_dir:     "dhat-results".into(),
  };
  while let Some(arg) = args.next() {
    let mut value = || args.next().ok_or_else(|| format!("{arg} needs a value\n{USAGE}"));
    match arg.as_str() {
      | "--smoke" => options.smoke = true,
      | "--impl" => options.implementation = Some(value()?).filter(|name| name != "all"),
      | "--scenario" => options.scenario = Some(value()?).filter(|name| name != "all"),
      | "--output-dir" => options.output_dir = value()?.into(),
      | _ => return Err(format!("unknown argument {arg:?}\n{USAGE}")),
    }
  }
  Ok(options)
}

/// The entries that `wanted` names, or all of them.
fn choose<T>(
  kind: &str,
  entries: impl IntoIterator<Item = T>,
  name: fn(&T) -> &'static str,
  wanted: Option<&str>,
) -> Result<Vec<T>, String> {
  let entries: Vec<T> = entries.into_iter().collect();
  let known = entries.iter().map(name).collect::<Vec<_>>().join(", ");
  let chosen: Vec<T> = entries.into_iter().filter(|entry| wanted.is_none_or(|wanted| wanted == name(entry))).collect();
  if chosen.is_empty() {
    return Err(format!("unknown {kind} {:?}; expected all or one of {known}", wanted.unwrap_or_default()));
  }
  Ok(chosen)
}

/// Runs the scenario from the start of the implementation to its complete stop,
/// the Tokio runtime included, so that what is still allocated afterwards was
/// left behind.
fn run_scenario(factory: BackendFactory, scenario: &Scenario, batches: usize) {
  let runtime = tokio_runtime("dhat-tokio", NonZeroUsize::MIN);
  let _entered = runtime.enter();
  let mut backend = factory(&runtime);
  (scenario.run)(&mut Batches(batches), backend.as_mut());
  backend.shutdown();
}

/// Profiles one pair in this process. The profile gets its final name only when
/// the run has succeeded, so a failed run leaves none that looks complete.
fn profile(name: &str, factory: BackendFactory, scenario: &Scenario, options: &Options) -> Result<(), String> {
  spawn(|| {
    sleep(RUN_LIMIT);
    eprintln!("the profile did not end within {RUN_LIMIT:?}");
    exit(1);
  });
  let report_panic = take_hook();
  set_hook(Box::new(move |panic| {
    PANICKED.store(true, Relaxed);
    report_panic(panic);
  }));
  let output = options.output_dir.join(format!("dhat-heap-{name}-{}.json", scenario.name));
  let partial = output.with_extension("json.partial");
  let failed = |path: &Path, error| format!("{}: {error}", path.display());
  fs::create_dir_all(&options.output_dir).map_err(|error| failed(&options.output_dir, error))?;
  for stale in [&output, &partial] {
    if stale.exists() {
      fs::remove_file(stale).map_err(|error| failed(stale, error))?;
    }
  }
  let batches = if options.smoke { 1 } else { 10 };
  let profiler = dhat::Profiler::builder().file_name(&partial).trim_backtraces(Some(FRAMES)).build();
  run_scenario(factory, scenario, batches);
  drop(profiler);
  if PANICKED.load(Relaxed) {
    return Err("a thread of the implementation panicked".into());
  }
  fs::rename(&partial, &output).map_err(|error| failed(&partial, error))?;
  println!("{name}/{}: {} messages verified, wrote {}", scenario.name, batches * scenario.messages, output.display());
  Ok(())
}

/// Runs this program again for one pair.
fn run_child(name: &str, scenario: &str, options: &Options) -> Result<(), String> {
  let program = current_exe().map_err(|error| format!("find this program: {error}"))?;
  let mode = options.smoke.then_some("--smoke");
  let mut child = Command::new(program);
  child.args(["--impl", name, "--scenario", scenario]).args(mode).arg("--output-dir").arg(&options.output_dir);
  match child.status() {
    | Ok(status) if status.success() => Ok(()),
    | Ok(status) => Err(status.to_string()),
    | Err(error) => Err(error.to_string()),
  }
}

fn run() -> Result<(), String> {
  let options = parse(args().skip(1))?;
  let implementations = choose("implementation", BACKENDS, |(name, _)| name, options.implementation.as_deref())?;
  let scenarios = choose("scenario", SCENARIOS, |scenario| scenario.name, options.scenario.as_deref())?;
  if let ([(name, factory)], [scenario]) = (implementations.as_slice(), scenarios.as_slice()) {
    return profile(name, *factory, scenario, &options);
  }
  let mut failures = 0;
  for (name, _) in &implementations {
    for scenario in &scenarios {
      if let Err(reason) = run_child(name, scenario.name, &options) {
        eprintln!("{name}/{}: KO: {reason}", scenario.name);
        failures += 1;
      }
    }
  }
  if failures == 0 {
    Ok(())
  } else {
    Err(format!("{failures} profiles failed"))
  }
}

fn main() -> ExitCode {
  match run() {
    | Ok(()) => ExitCode::SUCCESS,
    | Err(error) => {
      eprintln!("dhat_compare: {error}");
      ExitCode::FAILURE
    },
  }
}

#[cfg(test)]
#[path = "dhat_compare/tests.rs"]
mod tests;
