// SPDX-License-Identifier: Apache-2.0
//! Subprocess execution and deterministic result reporting for fast-gate tasks.

use std::{
  any::Any,
  io::{self, Write},
  process::{Command, ExitStatus, Stdio},
  time::Instant,
};

use super::gate_task::{forwards_pass_warnings, GateTask};

/// Outcome of executing one `GateTask`.
#[derive(Clone, Debug)]
pub(crate) struct TaskResult {
  pub(crate) task:       GateTask,
  pub(crate) returncode: i32,
  pub(crate) stdout:     String,
  pub(crate) stderr:     String,
  pub(crate) elapsed:    f64,
}

impl TaskResult {
  pub(crate) fn worker_panic(task: GateTask, payload: Box<dyn Any + Send>, elapsed: f64) -> Self {
    let detail = if let Some(msg) = payload.downcast_ref::<&str>() {
      (*msg).to_owned()
    } else if let Some(msg) = payload.downcast_ref::<String>() {
      msg.clone()
    } else {
      "unknown panic payload".to_owned()
    };
    Self { task, returncode: 1, stdout: String::new(), stderr: format!("worker error (panic): {detail}\n"), elapsed }
  }
}

fn exit_code(status: ExitStatus) -> i32 {
  if let Some(code) = status.code() {
    return code;
  }
  #[cfg(unix)]
  {
    use std::os::unix::process::ExitStatusExt;
    if let Some(signal) = status.signal() {
      return -signal;
    }
  }
  1
}

/// Runs one `GateTask` subprocess with buffered stdout/stderr and lossy UTF-8 decoding.
pub(crate) fn execute_task(task: &GateTask) -> TaskResult {
  let started = Instant::now();
  let Some((program, args)) = task.command.split_first() else {
    return TaskResult {
      task:       task.clone(),
      returncode: 127,
      stdout:     String::new(),
      stderr:     "empty command\n".to_owned(),
      elapsed:    started.elapsed().as_secs_f64(),
    };
  };
  let output = Command::new(program).args(args).stdin(Stdio::null()).output();
  let elapsed = started.elapsed().as_secs_f64();
  match output {
    | Ok(completed) => TaskResult {
      task: task.clone(),
      returncode: exit_code(completed.status),
      stdout: String::from_utf8_lossy(&completed.stdout).into_owned(),
      stderr: String::from_utf8_lossy(&completed.stderr).into_owned(),
      elapsed,
    },
    | Err(err) => {
      TaskResult { task: task.clone(), returncode: 127, stdout: String::new(), stderr: format!("{err}\n"), elapsed }
    },
  }
}

fn is_structured_warning_stderr(line: &str) -> bool {
  line.starts_with("warning[")
    || line.starts_with("warnings by rule:")
    || line.contains("workflow-python-debt warning(s)")
}

fn is_gha_workflow_command(line: &str) -> bool {
  line.starts_with("::warning") || line.starts_with("::notice") || line.starts_with("::error")
}

/// Forwards GitHub Actions workflow-command lines to `out` and returns any remaining stdout lines.
fn forward_gha_commands(stdout: &str, out: &mut dyn Write) -> io::Result<String> {
  let mut remaining = String::new();
  let mut wrote = false;
  for line in stdout.split_inclusive('\n') {
    if is_gha_workflow_command(line) {
      write!(out, "{line}")?;
      if !line.ends_with('\n') {
        writeln!(out)?;
      }
      wrote = true;
    } else {
      remaining.push_str(line);
    }
  }
  if wrote {
    out.flush()?;
  }
  Ok(remaining)
}

/// Prints deterministic `[PASS]` / `[FAIL]` status, continuous warnings, GitHub Actions workflow
/// commands, and full captured output on failure.
pub(crate) fn report_result(result: &TaskResult, out: &mut dyn Write, err: &mut dyn Write) -> io::Result<()> {
  if result.returncode == 0 {
    writeln!(out, "[PASS] ({}) {} ({:.2}s)", result.task.gate, result.task.label, result.elapsed)?;
    drop(forward_gha_commands(&result.stdout, out)?);
    out.flush()?;
    if forwards_pass_warnings(&result.task.label) {
      if !result.stderr.is_empty() {
        write!(err, "{}", result.stderr)?;
        if !result.stderr.ends_with('\n') {
          writeln!(err)?;
        }
        err.flush()?;
      }
    } else {
      let mut emitted_warning = false;
      for line in result.stderr.lines().filter(|line| is_structured_warning_stderr(line)) {
        writeln!(err, "{line}")?;
        emitted_warning = true;
      }
      if emitted_warning {
        err.flush()?;
      }
    }
    return Ok(());
  }
  let remaining_stdout = forward_gha_commands(&result.stdout, out)?;
  writeln!(
    err,
    "[FAIL] ({}) {} (exit={}, {:.2}s)",
    result.task.gate, result.task.label, result.returncode, result.elapsed
  )?;
  if !remaining_stdout.is_empty() {
    write!(err, "--- stdout: {} ---\n{}", result.task.label, remaining_stdout)?;
    if !remaining_stdout.ends_with('\n') {
      writeln!(err)?;
    }
  }
  if !result.stderr.is_empty() {
    write!(err, "--- stderr: {} ---\n{}", result.task.label, result.stderr)?;
    if !result.stderr.ends_with('\n') {
      writeln!(err)?;
    }
  }
  err.flush()
}
