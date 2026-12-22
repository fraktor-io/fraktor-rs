// SPDX-License-Identifier: Apache-2.0
//! `xtask fast-gates-run`: runs independent fast-gate commands in parallel with LPT scheduling
//! and strict Cargo mutual exclusion (#2155).

use std::{
  env,
  io::{self, Read},
  process::ExitCode,
};

mod gate_task;
mod scheduler;
mod task_result;

use gate_task::parse_tasks;
use scheduler::{resolve_jobs, run_tasks};

/// CLI entry point reading `<gate>\t<label>\t<arg1>[\t<arg2>...]` task manifests from stdin.
pub(crate) fn execute(args: &[String]) -> ExitCode {
  if !args.is_empty() {
    eprintln!("error: usage: xtask fast-gates-run (reads tab-separated task manifest from stdin)");
    return ExitCode::from(2);
  }
  let raw_jobs = env::var("FAST_GATES_JOBS").ok();
  let jobs = match resolve_jobs(raw_jobs.as_deref(), None) {
    | Ok(jobs) => jobs,
    | Err(msg) => {
      eprintln!("error: {msg}");
      return ExitCode::from(2);
    },
  };
  let mut manifest = String::new();
  if let Err(err) = io::stdin().read_to_string(&mut manifest) {
    eprintln!("error: failed to read task manifest from stdin: {err}");
    return ExitCode::from(2);
  }
  let tasks = match parse_tasks(&manifest) {
    | Ok(tasks) => tasks,
    | Err(msg) => {
      eprintln!("error: {msg}");
      return ExitCode::from(2);
    },
  };
  let stdout = io::stdout();
  let stderr = io::stderr();
  let mut out = stdout.lock();
  let mut err = stderr.lock();
  match run_tasks(tasks, jobs, &mut out, &mut err) {
    | Ok(code) => ExitCode::from(code),
    | Err(msg) => {
      eprintln!("error: {msg}");
      ExitCode::from(1)
    },
  }
}

#[cfg(test)]
#[path = "fast_gates_run_test.rs"]
mod tests;
