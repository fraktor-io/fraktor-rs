// SPDX-License-Identifier: Apache-2.0
//! `xtask fast-gates-run`: runs independent fast-gate commands in parallel with LPT scheduling
//! and strict Cargo mutual exclusion (#2155).

use std::{
  env,
  fs::OpenOptions,
  io::{self, Read, Write},
  path::Path,
  process::ExitCode,
};

use xtask_domain::light_check::{names_python_test, place, Placement};

use crate::{light_check::fast_gates_job, scope_select::changed_paths};

mod gate_task;
mod scheduler;
mod task_result;

use gate_task::{parse_tasks, GateTask};
use scheduler::{resolve_jobs, run_tasks_with};
use task_result::{execute_task, TaskResult};

fn run_tasks_stdio_with<F>(tasks: Vec<GateTask>, jobs: usize, exec_fn: F) -> Result<u8, String>
where
  F: Fn(&GateTask) -> TaskResult + Send + Sync + 'static,
{
  let mut out = io::stdout();
  let mut err = io::stderr();
  run_tasks_with(tasks, jobs, exec_fn, &mut out, &mut err)
}

/// Splits off the tasks a light run leaves to CI, whose fast-gates job runs every one (#2363). CI
/// skips that job for a documentation-only change, and `xtask light-check` then asks for no light run.
fn split_light(tasks: Vec<GateTask>, changed: &[String]) -> (Vec<GateTask>, Vec<GateTask>) {
  tasks.into_iter().partition(|task| {
    let named = names_python_test(&task.label, changed.iter().map(String::as_str));
    place(true, task.is_light() || named, true, false) == Placement::Run
  })
}

/// Keeps the tasks of a light run and lists the others in FAST_GATES_SKIPPED_REPORT.
fn light_tasks(tasks: Vec<GateTask>) -> Result<Vec<GateTask>, String> {
  let changed = changed_paths(Path::new("."))?;
  let (kept, left) = split_light(tasks, &changed);
  let job = fast_gates_job();
  let lines: String = left.iter().map(|task| format!("fast gate {}: {job}\n", task.label)).collect();
  match env::var_os("FAST_GATES_SKIPPED_REPORT") {
    | Some(report) => {
      let file = OpenOptions::new().create(true).append(true).open(&report);
      file.and_then(|mut file| file.write_all(lines.as_bytes())).map_err(|e| format!("{}: {e}", report.display()))?;
    },
    | None => print!("{lines}"),
  }
  Ok(kept)
}

/// CLI entry point reading `<gate>\t<label>\t<arg1>[\t<arg2>...]` task manifests from stdin.
pub(crate) fn execute(args: &[String]) -> ExitCode {
  let light = args == ["--light"];
  if !(args.is_empty() || light && env::var_os("GITHUB_ACTIONS").is_none()) {
    eprintln!(
      "error: usage: xtask fast-gates-run [--light, outside CI only] (reads tab-separated task manifest from stdin)"
    );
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
  let parsed = parse_tasks(&manifest).and_then(|tasks| if light { light_tasks(tasks) } else { Ok(tasks) });
  let tasks = match parsed {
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
