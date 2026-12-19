// SPDX-License-Identifier: Apache-2.0
//! Stands in for `quint` in the quint job's MBT part of CI (#1747).
//!
//! quint-connect reports only quint's stderr, so a quint killed by a signal fails a replay with an
//! empty message. Copied over `quint` (see `--install`), this binary runs the real quint,
//! `quint-real` next to it, with the same arguments, stdin, stdout, stderr and exit status. When
//! quint fails, it appends one line to stderr naming the exit code or the signal, and the end of
//! quint's stdout when that stdout is a pipe. Any other stdout, such as the regular file
//! `scripts/quint-check-specs.sh` uses against #2452, is handed to quint unchanged.
//!
//! `quint-shim --install <dir>` moves `<dir>/quint` to `<dir>/quint-real` and copies this binary to
//! `<dir>/quint`. It refuses to run twice.
use std::{
  env,
  ffi::OsStr,
  fs,
  io::{self, ErrorKind, Read, Write},
  path::{Path, PathBuf},
  process::{self, ChildStdout, Command, ExitStatus, Stdio},
};

const SHIM_NAME: &str = "quint";
const REAL_QUINT: &str = "quint-real";
const STDOUT_TAIL_BYTES: usize = 4096;

fn main() {
  let exe = env::current_exe().unwrap_or_else(|error| fail(&format!("cannot locate the shim: {error}")));
  if exe.file_name() == Some(OsStr::new(SHIM_NAME)) {
    run_as_quint(&exe)
  } else {
    install_command(&exe)
  }
}

fn fail(message: &str) -> ! {
  eprintln!("quint-shim: {message}");
  process::exit(127)
}

fn install_command(exe: &Path) -> ! {
  let args: Vec<_> = env::args_os().skip(1).collect();
  let [flag, dir] = args.as_slice() else { usage() };
  if flag != "--install" {
    usage()
  }
  match install(exe, Path::new(dir)) {
    | Ok(shim) => {
      eprintln!("quint-shim: installed {}, the real quint is {REAL_QUINT} next to it", shim.display());
      process::exit(0)
    },
    | Err(error) => {
      eprintln!("quint-shim: cannot install: {error}");
      process::exit(1)
    },
  }
}

fn usage() -> ! {
  eprintln!("usage: quint-shim --install <directory holding quint>");
  process::exit(2)
}

fn install(exe: &Path, dir: &Path) -> Result<PathBuf, String> {
  let quint = dir.join(SHIM_NAME);
  let real = dir.join(REAL_QUINT);
  if real.symlink_metadata().is_ok() {
    return Err(format!("{} exists, so the shim is already installed", real.display()));
  }
  let target = fs::read(&quint).map_err(|error| format!("cannot read {}: {error}", quint.display()))?;
  let shim = fs::read(exe).map_err(|error| format!("cannot read {}: {error}", exe.display()))?;
  if target == shim {
    return Err(format!("{} is already the shim", quint.display()));
  }
  let staged = dir.join(".quint-shim.tmp");
  fs::copy(exe, &staged).map_err(|error| format!("cannot copy the shim: {error}"))?;
  fs::rename(&quint, &real).map_err(|error| format!("cannot move {}: {error}", quint.display()))?;
  fs::rename(&staged, &quint).map_err(|error| format!("cannot place {}: {error}", quint.display()))?;
  Ok(quint)
}

/// What the shim saw of quint's stdout: its size and last bytes, and why reading it or passing it
/// on stopped early.
struct Captured {
  seen:        usize,
  tail:        Vec<u8>,
  read_error:  Option<io::Error>,
  write_error: Option<io::Error>,
}

impl Captured {
  fn failed(&self) -> bool {
    self.read_error.is_some() || self.write_error.is_some()
  }
}

fn run_as_quint(exe: &Path) -> ! {
  let real = exe.with_file_name(REAL_QUINT);
  if !real.is_file() {
    fail(&format!("the real quint is missing: expected {}", real.display()))
  }
  let capture = stdout_is_pipe();
  #[cfg(unix)]
  relay_signals();
  let mut command = Command::new(&real);
  command.args(env::args_os().skip(1));
  if capture {
    command.stdout(Stdio::piped());
  }
  let mut child = command.spawn().unwrap_or_else(|error| fail(&format!("cannot start {}: {error}", real.display())));
  #[cfg(unix)]
  child_started(child.id());
  let captured = child.stdout.take().map(forward);
  let status = child.wait().unwrap_or_else(|error| fail(&format!("cannot wait for quint: {error}")));
  #[cfg(unix)]
  child_reaped();
  let stdout_failed = captured.as_ref().is_some_and(Captured::failed);
  if !status.success() || stdout_failed {
    eprintln!("quint-shim: quint {}; {}", describe(status), describe_stdout(captured.as_ref()));
  }
  match captured {
    | Some(captured) if status.success() && stdout_failed => exit_after_stdout_failure(&captured),
    | _ => exit_like(status),
  }
}

/// Ends a shim whose quint succeeded but whose stdout was cut, so that a cut stdout never reads as
/// success: with SIGPIPE when our reader went away first, and with code 1 for any other failure.
/// This holds even where quint without the shim would end with 0, as Node does when it swallows
/// EPIPE; the shim only turns success into failure, never the reverse.
fn exit_after_stdout_failure(captured: &Captured) -> ! {
  #[cfg(unix)]
  if captured.write_error.as_ref().is_some_and(|error| error.kind() == ErrorKind::BrokenPipe) {
    raise(libc::SIGPIPE)
  }
  process::exit(1)
}

/// Whether our stdout is a pipe. quint-connect reads quint through one; any other stdout is handed
/// to quint so that callers keep what they chose, such as a regular file against #2452.
fn stdout_is_pipe() -> bool {
  #[cfg(unix)]
  {
    use std::os::{fd::AsFd, unix::fs::FileTypeExt};
    io::stdout()
      .as_fd()
      .try_clone_to_owned()
      .map(fs::File::from)
      .and_then(|file| file.metadata())
      .is_ok_and(|metadata| metadata.file_type().is_fifo())
  }
  #[cfg(not(unix))]
  {
    false
  }
}

/// Copies quint's stdout to ours and keeps its last bytes. When ours fails, it stops reading and
/// drops quint's stdout, so that quint's later writes meet a closed pipe.
fn forward(mut stdout: ChildStdout) -> Captured {
  let mut out = io::stdout().lock();
  let mut captured = Captured { seen: 0, tail: Vec::new(), read_error: None, write_error: None };
  let mut buffer = [0_u8; 8192];
  loop {
    let read = match stdout.read(&mut buffer) {
      | Ok(0) => break,
      | Ok(read) => read,
      | Err(error) if error.kind() == ErrorKind::Interrupted => continue,
      | Err(error) => {
        captured.read_error = Some(error);
        break;
      },
    };
    let chunk = &buffer[..read];
    captured.seen += read;
    captured.tail.extend_from_slice(chunk);
    captured.tail.drain(..captured.tail.len().saturating_sub(STDOUT_TAIL_BYTES));
    if let Err(error) = out.write_all(chunk).and_then(|()| out.flush()) {
      captured.write_error = Some(error);
      break;
    }
  }
  captured
}

fn describe_stdout(captured: Option<&Captured>) -> String {
  let Some(captured) = captured else { return "stdout not captured (not a pipe)".to_owned() };
  let quoted = format!(
    "stdout ({} bytes, last {} shown): \"{}\"",
    captured.seen,
    captured.tail.len(),
    String::from_utf8_lossy(&captured.tail).escape_debug()
  );
  let read = captured.read_error.as_ref().map(|error| format!("; reading stdout failed: {error}"));
  let write = captured.write_error.as_ref().map(|error| format!("; writing stdout failed: {error}"));
  format!("{quoted}{}{}", read.unwrap_or_default(), write.unwrap_or_default())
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

#[cfg(unix)]
static CHILD: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(0);
#[cfg(unix)]
static PENDING: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(0);
#[cfg(unix)]
const RELAYED: [libc::c_int; 4] = [libc::SIGHUP, libc::SIGINT, libc::SIGQUIT, libc::SIGTERM];

/// Passes a signal sent to the shim on to quint, so that quint does not outlive a shim stopped by
/// one of the relayed signals. SIGKILL and signals outside `RELAYED` are not passed on.
#[cfg(unix)]
extern "C" fn relay(signal: libc::c_int) {
  use std::sync::atomic::Ordering::SeqCst;
  let child = CHILD.load(SeqCst);
  if child > 0 {
    // SAFETY: kill is async-signal-safe and targets only the started child, never a group.
    unsafe { libc::kill(child, signal) };
  } else {
    PENDING.store(signal, SeqCst);
  }
}

#[cfg(unix)]
fn relay_signals() {
  for signal in RELAYED {
    // SAFETY: the action is fully initialised before use, and `relay` is async-signal-safe.
    unsafe {
      let mut action: libc::sigaction = std::mem::zeroed();
      action.sa_sigaction = relay as extern "C" fn(libc::c_int) as libc::sighandler_t;
      action.sa_flags = libc::SA_RESTART;
      libc::sigemptyset(&mut action.sa_mask);
      libc::sigaction(signal, &action, std::ptr::null_mut());
    }
  }
}

#[cfg(unix)]
fn child_started(pid: u32) {
  use std::sync::atomic::Ordering::SeqCst;
  let pid = libc::pid_t::try_from(pid).unwrap_or_else(|_| fail("quint has an out-of-range pid"));
  CHILD.store(pid, SeqCst);
  let pending = PENDING.swap(0, SeqCst);
  if pending != 0 {
    // SAFETY: kill has no memory-safety preconditions; the pid is the started child.
    unsafe { libc::kill(pid, pending) };
  }
}

/// Stops relaying once quint is reaped, so that a late signal never reaches a reused pid and a
/// relayed signal stops the shim itself again.
#[cfg(unix)]
fn child_reaped() {
  CHILD.store(0, std::sync::atomic::Ordering::SeqCst);
  for signal in RELAYED {
    // SAFETY: restoring the default disposition has no memory-safety preconditions.
    unsafe { libc::signal(signal, libc::SIG_DFL) };
  }
}

/// Ends the shim the way quint ended, re-raising quint's signal so the caller sees the same status.
fn exit_like(status: ExitStatus) -> ! {
  #[cfg(unix)]
  {
    use std::os::unix::process::ExitStatusExt;
    if let Some(signal) = status.signal() {
      raise(signal)
    }
  }
  process::exit(status.code().unwrap_or(1))
}

#[cfg(unix)]
fn raise(signal: libc::c_int) -> ! {
  // SAFETY: restoring the default disposition and raising a signal at our own process have no
  // memory-safety preconditions; nothing runs between them.
  unsafe {
    libc::signal(signal, libc::SIG_DFL);
    libc::raise(signal);
  }
  process::exit(128 + signal)
}
