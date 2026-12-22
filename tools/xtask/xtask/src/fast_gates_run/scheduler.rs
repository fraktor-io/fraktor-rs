// SPDX-License-Identifier: Apache-2.0
//! Worker-count resolution and LPT parallel scheduler with Cargo mutual exclusion.

use std::{
  collections::HashSet,
  io::Write,
  panic,
  sync::{mpsc, Arc},
  thread,
  time::Instant,
};

use super::{
  gate_task::{order_lpt, GateTask},
  task_result::{execute_task, report_result, TaskResult},
};

pub(crate) const DEFAULT_MAX_JOBS: usize = 8;

/// Resolves worker count: default `min(8, nproc)`, or explicit positive integer override.
pub(crate) fn resolve_jobs(raw: Option<&str>, cpu_count: Option<usize>) -> Result<usize, String> {
  let Some(text) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
    let cpus = cpu_count.unwrap_or_else(|| thread::available_parallelism().map(usize::from).unwrap_or(1));
    return Ok(DEFAULT_MAX_JOBS.min(cpus.max(1)));
  };
  let value = text
    .parse::<i64>()
    .map_err(|_| format!("FAST_GATES_JOBS must be a positive integer, got {:?}", raw.unwrap_or(text)))?;
  if value < 1 {
    return Err(format!("FAST_GATES_JOBS must be >= 1, got {value}"));
  }
  usize::try_from(value).map_err(|_| format!("FAST_GATES_JOBS exceeds platform limit, got {:?}", raw.unwrap_or(text)))
}

fn pop_ready_task(pending: &mut Vec<GateTask>, busy_resources: &HashSet<&'static str>) -> Option<GateTask> {
  let idx = pending.iter().position(|task| task.resource.is_none_or(|res| !busy_resources.contains(res)))?;
  Some(pending.remove(idx))
}

fn run_serial_with<F>(
  tasks: Vec<GateTask>,
  exec_fn: F,
  out: &mut dyn Write,
  err: &mut dyn Write,
) -> Result<Vec<TaskResult>, String>
where
  F: Fn(&GateTask) -> TaskResult, {
  let mut results = Vec::with_capacity(tasks.len());
  for task in tasks {
    let started = Instant::now();
    let result = match panic::catch_unwind(panic::AssertUnwindSafe(|| exec_fn(&task))) {
      | Ok(result) => result,
      | Err(payload) => TaskResult::worker_panic(task, payload, started.elapsed().as_secs_f64()),
    };
    report_result(&result, out, err).map_err(|e| format!("failed to write task report: {e}"))?;
    results.push(result);
  }
  Ok(results)
}

fn run_parallel_with<F>(
  tasks: Vec<GateTask>,
  jobs: usize,
  exec_fn: F,
  out: &mut dyn Write,
  err: &mut dyn Write,
) -> Result<Vec<TaskResult>, String>
where
  F: Fn(&GateTask) -> TaskResult + Send + Sync + 'static, {
  let exec = Arc::new(exec_fn);
  let mut pending = tasks;
  let mut results = Vec::with_capacity(pending.len());
  let mut busy_resources: HashSet<&'static str> = HashSet::new();
  let (done_tx, done_rx) = mpsc::channel::<TaskResult>();
  let mut handles = Vec::with_capacity(pending.len());
  let mut in_flight = 0usize;

  while !pending.is_empty() || in_flight > 0 {
    while in_flight < jobs && !pending.is_empty() {
      let Some(next_task) = pop_ready_task(&mut pending, &busy_resources) else {
        break;
      };
      if let Some(res) = next_task.resource {
        busy_resources.insert(res);
      }
      in_flight += 1;
      let tx = done_tx.clone();
      let worker_exec = Arc::clone(&exec);
      handles.push(thread::spawn(move || {
        let started = Instant::now();
        let result = match panic::catch_unwind(panic::AssertUnwindSafe(|| worker_exec(&next_task))) {
          | Ok(result) => result,
          | Err(payload) => TaskResult::worker_panic(next_task, payload, started.elapsed().as_secs_f64()),
        };
        if let Err(send_err) = tx.send(result) {
          drop(send_err);
        }
      }));
    }
    if in_flight == 0 {
      return Err("scheduler deadlock: pending tasks remain with no runnable worker".to_owned());
    }
    let result = done_rx.recv().map_err(|_| "worker channel closed while tasks remain in flight".to_owned())?;
    in_flight -= 1;
    if let Some(res) = result.task.resource {
      busy_resources.remove(res);
    }
    report_result(&result, out, err).map_err(|e| format!("failed to write task report: {e}"))?;
    results.push(result);
  }
  drop(done_tx);
  for handle in handles {
    if handle.join().is_err() {
      return Err("worker thread exited abnormally".to_owned());
    }
  }
  Ok(results)
}

/// Executes all tasks using `exec_fn` and returns exit code 0 only if every task succeeded.
pub(crate) fn run_tasks_with<F>(
  tasks: Vec<GateTask>,
  jobs: usize,
  exec_fn: F,
  out: &mut dyn Write,
  err: &mut dyn Write,
) -> Result<u8, String>
where
  F: Fn(&GateTask) -> TaskResult + Send + Sync + 'static, {
  if tasks.is_empty() {
    return Ok(0);
  }
  let started = Instant::now();
  let ordered = order_lpt(tasks);
  let total = ordered.len();
  let effective_jobs = jobs.min(total);
  writeln!(out, "fast gates runner: scheduling {total} tasks with FAST_GATES_JOBS={effective_jobs}")
    .and_then(|()| out.flush())
    .map_err(|e| format!("failed to write runner banner: {e}"))?;

  let results = if effective_jobs == 1 {
    run_serial_with(ordered, exec_fn, out, err)?
  } else {
    run_parallel_with(ordered, effective_jobs, exec_fn, out, err)?
  };

  let elapsed = started.elapsed().as_secs_f64();
  let failed: Vec<&TaskResult> = results.iter().filter(|result| result.returncode != 0).collect();
  let passed = results.len().saturating_sub(failed.len());
  writeln!(
    out,
    "fast gates runner: {passed}/{total} passed, {} failed (jobs={effective_jobs}, elapsed={elapsed:.2}s)",
    failed.len()
  )
  .and_then(|()| out.flush())
  .map_err(|e| format!("failed to write runner summary: {e}"))?;

  if results.len() != total {
    writeln!(err, "error: expected {total} task results, got {}", results.len())
      .and_then(|()| err.flush())
      .map_err(|e| format!("failed to write error summary: {e}"))?;
    return Ok(1);
  }
  if !failed.is_empty() {
    let names: Vec<&str> = failed.iter().map(|result| result.task.label.as_str()).collect();
    writeln!(err, "error: fast gates failed ({}): {}", failed.len(), names.join(", "))
      .and_then(|()| err.flush())
      .map_err(|e| format!("failed to write failure summary: {e}"))?;
    return Ok(1);
  }
  Ok(0)
}

/// Executes all tasks via real subprocesses and returns 0 only if every task succeeded.
pub(crate) fn run_tasks(
  tasks: Vec<GateTask>,
  jobs: usize,
  out: &mut dyn Write,
  err: &mut dyn Write,
) -> Result<u8, String> {
  run_tasks_with(tasks, jobs, execute_task, out, err)
}
