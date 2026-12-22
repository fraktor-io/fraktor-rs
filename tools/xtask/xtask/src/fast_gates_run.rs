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

use gate_task::{parse_tasks, GateTask};
use scheduler::{resolve_jobs, run_tasks_with};
use task_result::{execute_task, TaskResult};

fn run_tasks_stdio_with<F>(tasks: Vec<GateTask>, jobs: usize, exec_fn: F) -> Result<u8, String>
where
  F: Fn(&GateTask) -> TaskResult + Send + Sync + 'static, {
  let mut out = io::stdout();
  let mut err = io::stderr();
  run_tasks_with(tasks, jobs, exec_fn, &mut out, &mut err)
}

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
  match run_tasks_stdio_with(tasks, jobs, execute_task) {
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
