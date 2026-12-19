// SPDX-License-Identifier: Apache-2.0
//! Stands in for `quint` in the MBT replays of CI (#1747).
//!
//! quint-connect reports only quint's stderr, so a quint killed by a signal fails a replay with an
//! empty message. This shim runs the real quint, `quint-real` next to the shim, with the same
//! arguments, stdin, stdout, stderr and exit status. When quint fails, it appends one line to
//! stderr naming the exit code or the signal, and the end of quint's stdout.
use std::{
  env,
  io::{self, Read, Write},
  path::PathBuf,
  process::{self, ChildStdout, Command, ExitStatus, Stdio},
};

const REAL_QUINT: &str = "quint-real";
const STDOUT_TAIL_BYTES: usize = 4096;

fn main() {
  let real = real_quint().unwrap_or_else(|error| fail(&error));
  let mut child = Command::new(&real)
    .args(env::args_os().skip(1))
    .stdout(Stdio::piped())
    .spawn()
    .unwrap_or_else(|error| fail(&format!("cannot start {}: {error}", real.display())));
  let Some(stdout) = child.stdout.take() else { fail("quint has no stdout pipe") };
  let (seen, tail) = forward(stdout);
  let status = child.wait().unwrap_or_else(|error| fail(&format!("cannot wait for quint: {error}")));
  if !status.success() {
    eprintln!(
      "quint-shim: quint {}; stdout ({seen} bytes, last {} shown): \"{}\"",
      describe(status),
      tail.len(),
      String::from_utf8_lossy(&tail).escape_debug()
    );
  }
  exit_like(status)
}

fn real_quint() -> Result<PathBuf, String> {
  let shim = env::current_exe().map_err(|error| format!("cannot locate the shim: {error}"))?;
  let real = shim.with_file_name(REAL_QUINT);
  if real.is_file() {
    Ok(real)
  } else {
    Err(format!("the real quint is missing: expected {}", real.display()))
  }
}

fn fail(message: &str) -> ! {
  eprintln!("quint-shim: {message}");
  process::exit(127)
}

/// Copies quint's stdout to ours and keeps its last bytes; keeps draining if ours is closed.
fn forward(mut stdout: ChildStdout) -> (usize, Vec<u8>) {
  let mut out = io::stdout().lock();
  let mut writable = true;
  let mut seen = 0;
  let mut tail = Vec::new();
  let mut buffer = [0_u8; 8192];
  while let Ok(read @ 1..) = stdout.read(&mut buffer) {
    let chunk = &buffer[..read];
    writable = writable && out.write_all(chunk).and_then(|()| out.flush()).is_ok();
    seen += read;
    tail.extend_from_slice(chunk);
    tail.drain(..tail.len().saturating_sub(STDOUT_TAIL_BYTES));
  }
  (seen, tail)
}

fn describe(status: ExitStatus) -> String {
  if let Some(code) = status.code() {
    return format!("exited with code {code}");
  }
  #[cfg(unix)]
  {
    use std::os::unix::process::ExitStatusExt;
    if let Some(signal) = status.signal() {
      let core = if status.core_dumped() { ", core dumped" } else { "" };
      return format!("was terminated by signal {signal} ({}{core})", signal_name(signal));
    }
  }
  format!("ended with {status}")
}

#[cfg(unix)]
fn signal_name(signal: i32) -> &'static str {
  match signal {
    | libc::SIGHUP => "SIGHUP",
    | libc::SIGINT => "SIGINT",
    | libc::SIGQUIT => "SIGQUIT",
    | libc::SIGILL => "SIGILL",
    | libc::SIGABRT => "SIGABRT",
    | libc::SIGBUS => "SIGBUS",
    | libc::SIGFPE => "SIGFPE",
    | libc::SIGKILL => "SIGKILL",
    | libc::SIGSEGV => "SIGSEGV",
    | libc::SIGPIPE => "SIGPIPE",
    | libc::SIGALRM => "SIGALRM",
    | libc::SIGTERM => "SIGTERM",
    | libc::SIGXCPU => "SIGXCPU",
    | _ => "unnamed",
  }
}

/// Ends the shim the way quint ended, re-raising quint's signal so the caller sees the same status.
fn exit_like(status: ExitStatus) -> ! {
  #[cfg(unix)]
  {
    use std::os::unix::process::ExitStatusExt;
    if let Some(signal) = status.signal() {
      // SAFETY: restoring the default disposition and raising a signal at our own process have no
      // memory-safety preconditions; nothing runs between them.
      unsafe {
        libc::signal(signal, libc::SIG_DFL);
        libc::raise(signal);
      }
      process::exit(128 + signal)
    }
  }
  process::exit(status.code().unwrap_or(1))
}
