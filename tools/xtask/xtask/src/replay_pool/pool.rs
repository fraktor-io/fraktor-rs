// SPDX-License-Identifier: Apache-2.0
//! Runs each test in its own process, as many at once as the machine has processors.
use std::{
  io::{self, Write},
  path::PathBuf,
  process::{Command, ExitStatus, Output},
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc,
  },
  thread,
  time::{Duration, Instant},
};

pub(super) struct Test {
  /// The package and the target of the test.
  pub(super) unit:       String,
  /// The command that runs this test alone.
  pub(super) rerun:      String,
  pub(super) executable: PathBuf,
  pub(super) directory:  PathBuf,
  pub(super) name:       String,
}

impl Test {
  /// `FRAKTOR_MBT_TEST_NAME` lets the quint shim record which test asked for a trace (#1982).
  fn run(&self) -> io::Result<Output> {
    Command::new(&self.executable)
      .args(["--ignored", "--exact", &self.name])
      .current_dir(&self.directory)
      .env("CARGO_MANIFEST_DIR", &self.directory)
      .env("FRAKTOR_MBT_TEST_NAME", &self.name)
      .output()
  }
}

/// The processors this job may use. A pool never runs more tests at once.
pub(super) fn processors() -> usize {
  thread::available_parallelism().map_or(1, usize::from)
}

/// The exit code of a command that a signal ended is 1.
pub(super) fn exit_code(status: ExitStatus) -> u8 {
  match status.code() {
    | Some(0) => 0,
    | Some(code) => u8::try_from(code).unwrap_or(1).max(1),
    | None => 1,
  }
}

/// Runs every test, also after one failed. Returns the exit code of the first that failed, or 0.
pub(super) fn run(tests: &[Test], at_once: usize) -> u8 {
  let next = AtomicUsize::new(0);
  let (sender, results) = mpsc::channel();
  let workers = at_once.min(tests.len());
  println!("running {} tests, {workers} at once", tests.len());
  let mut failures = Vec::new();
  thread::scope(|scope| {
    for _ in 0..workers {
      let (sender, next) = (sender.clone(), &next);
      scope.spawn(move || {
        while let Some(test) = tests.get(next.fetch_add(1, Ordering::Relaxed)) {
          let started = Instant::now();
          let output = test.run();
          sender.send((test, output, started.elapsed())).expect("the results are read until every worker ends");
        }
      });
    }
    drop(sender);
    for (test, output, elapsed) in results {
      let (code, report) = report(test, output, elapsed);
      io::stdout().write_all(&report).expect("write the result of a test");
      if code != 0 {
        failures.push(code);
      }
    }
  });
  let verdict = if failures.is_empty() { "ok" } else { "FAILED" };
  println!("test result: {verdict}. {} passed; {} failed", tests.len() - failures.len(), failures.len());
  failures.first().copied().unwrap_or(0)
}

fn report(test: &Test, output: io::Result<Output>, elapsed: Duration) -> (u8, Vec<u8>) {
  let seconds = elapsed.as_secs_f64();
  let (code, verdict, details) = match output {
    | Ok(output) if output.status.success() => (0, format!("ok ({seconds:.1}s)"), Vec::new()),
    | Ok(output) => {
      let verdict = format!("FAILED ({}, {seconds:.1}s)", output.status);
      (exit_code(output.status), verdict, [output.stdout, output.stderr].concat())
    },
    | Err(error) => (1, format!("FAILED (cannot start: {error})"), Vec::new()),
  };
  let rerun = if code == 0 { String::new() } else { format!("rerun: {}\n", test.rerun) };
  (code, [format!("test {} ... {verdict} in {}\n{rerun}", test.name, test.unit).into_bytes(), details].concat())
}
