// SPDX-License-Identifier: Apache-2.0
//! Unix `flock`, process-group isolation, pre-spawn signal arming, and group-drain wait loop.

use std::{
  ffi::{OsStr, OsString},
  fs::{self, File, OpenOptions},
  io::{self, Write},
  mem,
  os::unix::{
    fs::OpenOptionsExt,
    io::AsRawFd,
    process::{CommandExt, ExitStatusExt},
  },
  path::Path,
  process::{Child, Command},
  ptr,
  sync::atomic::{AtomicI32, Ordering},
  time::{Duration, Instant},
};

use super::policy::{
  cancel_action, exit_code_from_wait, ps_group_running, signal_exit_code, Backoff, CancelAction, POLL_MAX, POLL_MIN,
};

const FORWARDED_SIGNALS: [libc::c_int; 3] = [libc::SIGINT, libc::SIGTERM, libc::SIGHUP];

static CHILD_PGID: AtomicI32 = AtomicI32::new(0);
static FIRST_SIGNAL: AtomicI32 = AtomicI32::new(0);

extern "C" fn handle_signal(sig: libc::c_int) {
  let _recorded = FIRST_SIGNAL.compare_exchange(0, sig, Ordering::AcqRel, Ordering::Acquire);
  let pgid = CHILD_PGID.load(Ordering::Acquire);
  if pgid > 0 {
    // SAFETY: `kill(2)` is POSIX async-signal-safe; negative pid signals the child process group.
    unsafe {
      libc::kill(-pgid, sig);
    }
  }
}

fn install_signal_handlers() -> io::Result<[libc::sigaction; 3]> {
  let mut sa: libc::sigaction = unsafe { mem::zeroed() };
  sa.sa_sigaction = handle_signal as *const () as libc::sighandler_t;
  // Omit SA_RESTART so blocking syscalls return EINTR immediately on signal delivery.
  sa.sa_flags = 0;
  let mut previous: [libc::sigaction; 3] = unsafe { mem::zeroed() };
  unsafe {
    if libc::sigemptyset(&mut sa.sa_mask) != 0 {
      return Err(io::Error::last_os_error());
    }
    for (idx, &sig) in FORWARDED_SIGNALS.iter().enumerate() {
      if libc::sigaction(sig, &sa, &mut previous[idx]) != 0 {
        return Err(io::Error::last_os_error());
      }
    }
  }
  Ok(previous)
}

fn forwarded_sigset() -> io::Result<libc::sigset_t> {
  let mut set: libc::sigset_t = unsafe { mem::zeroed() };
  unsafe {
    if libc::sigemptyset(&mut set) != 0 {
      return Err(io::Error::last_os_error());
    }
    for &sig in &FORWARDED_SIGNALS {
      if libc::sigaddset(&mut set, sig) != 0 {
        return Err(io::Error::last_os_error());
      }
    }
  }
  Ok(set)
}

fn set_sigmask(how: libc::c_int, set: &libc::sigset_t) -> io::Result<libc::sigset_t> {
  let mut old: libc::sigset_t = unsafe { mem::zeroed() };
  let rc = unsafe { libc::pthread_sigmask(how, set, &mut old) };
  if rc != 0 {
    return Err(io::Error::from_raw_os_error(rc));
  }
  Ok(old)
}

/// Atomically unmasks `unmasked` for the duration of the sleep so no signal arriving before
/// sleeping can be missed.
fn sleep_pselect(duration: Duration, unmasked: &libc::sigset_t) {
  if duration.is_zero() {
    return;
  }
  let ts = libc::timespec {
    tv_sec:  duration.as_secs().min(libc::time_t::MAX as u64) as libc::time_t,
    tv_nsec: libc::c_long::from(duration.subsec_nanos()),
  };
  unsafe {
    let _rc = libc::pselect(0, ptr::null_mut(), ptr::null_mut(), ptr::null_mut(), &ts, unmasked);
  }
}

fn open_lock_file(lock_path: &Path) -> io::Result<File> {
  if let Some(parent) = lock_path.parent().filter(|p| !p.as_os_str().is_empty()) {
    fs::create_dir_all(parent)?;
  }
  let file = OpenOptions::new().read(true).write(true).create(true).truncate(false).mode(0o644).open(lock_path)?;
  // Ensure the child never inherits the locked descriptor across exec.
  if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } != 0 {
    return Err(io::Error::last_os_error());
  }
  Ok(file)
}

fn acquire_flock(file: &File, lock_path: &Path, block_set: &libc::sigset_t) -> Result<Option<u8>, io::Error> {
  let fd = file.as_raw_fd();
  let pending = FIRST_SIGNAL.load(Ordering::Acquire);
  if pending != 0 {
    return Ok(Some(signal_exit_code(pending)));
  }
  if unsafe { libc::flock(fd, libc::LOCK_EX | libc::LOCK_NB) } == 0 {
    return Ok(None);
  }
  let err = io::Error::last_os_error();
  if err.kind() != io::ErrorKind::WouldBlock {
    return Err(err);
  }
  let mut stderr = io::stderr().lock();
  let _written = writeln!(stderr, "build.sh: another Lean run holds {}; waiting for it to finish", lock_path.display());
  let _flushed = stderr.flush();
  drop(stderr);

  let old_mask = set_sigmask(libc::SIG_BLOCK, block_set)?;
  let mut backoff = Backoff::new(POLL_MIN, POLL_MAX);
  let outcome = loop {
    let sig = FIRST_SIGNAL.load(Ordering::Acquire);
    if sig != 0 {
      break Ok(Some(signal_exit_code(sig)));
    }
    if unsafe { libc::flock(fd, libc::LOCK_EX | libc::LOCK_NB) } == 0 {
      break Ok(None);
    }
    let err = io::Error::last_os_error();
    if err.kind() == io::ErrorKind::Interrupted {
      continue;
    }
    if err.kind() != io::ErrorKind::WouldBlock {
      break Err(err);
    }
    sleep_pselect(backoff.next_delay(None), &old_mask);
  };
  let _restored = set_sigmask(libc::SIG_SETMASK, &old_mask);
  outcome
}

fn signal_group(pgid: libc::pid_t, sig: libc::c_int) {
  unsafe {
    let _sent = libc::kill(-pgid, sig);
  }
}

fn group_exists(pgid: libc::pid_t) -> bool {
  unsafe { libc::kill(-pgid, 0) == 0 }
}

fn group_running(pgid: libc::pid_t) -> bool {
  let Ok(output) = Command::new("ps").args(["-A", "-o", "pgid=,stat="]).output() else {
    return group_exists(pgid);
  };
  if !output.status.success() {
    return group_exists(pgid);
  }
  ps_group_running(&String::from_utf8_lossy(&output.stdout), pgid)
}

fn spawn_isolated(
  program: &OsStr,
  args: &[OsString],
  lock_path: &Path,
  previous_actions: [libc::sigaction; 3],
  block_set: &libc::sigset_t,
) -> Result<Result<Child, u8>, io::Error> {
  let old_mask = set_sigmask(libc::SIG_BLOCK, block_set)?;

  let pending = FIRST_SIGNAL.load(Ordering::Acquire);
  if pending != 0 {
    let _restored = set_sigmask(libc::SIG_SETMASK, &old_mask);
    return Ok(Err(signal_exit_code(pending)));
  }

  let mut cmd = Command::new(program);
  cmd.args(args).env("FRAKTOR_LEAN_LOCK_HELD", lock_path);
  // SAFETY: Only async-signal-safe syscalls (`setpgid`, `sigaction`, `pthread_sigmask`) run in
  // `pre_exec`.
  unsafe {
    cmd.pre_exec(move || {
      if libc::setpgid(0, 0) != 0 {
        return Err(io::Error::last_os_error());
      }
      for (idx, &sig) in FORWARDED_SIGNALS.iter().enumerate() {
        if libc::sigaction(sig, &previous_actions[idx], ptr::null_mut()) != 0 {
          return Err(io::Error::last_os_error());
        }
      }
      let rc = libc::pthread_sigmask(libc::SIG_SETMASK, &old_mask, ptr::null_mut());
      if rc != 0 {
        return Err(io::Error::from_raw_os_error(rc));
      }
      Ok(())
    });
  }

  let spawned = cmd.spawn();
  match spawned {
    | Ok(child) => {
      let pgid = child.id() as libc::pid_t;
      // Publish pgid while signals remain masked so any pending signal immediately reaches `-pgid`.
      CHILD_PGID.store(pgid, Ordering::Release);
      let _restored = set_sigmask(libc::SIG_SETMASK, &old_mask);
      Ok(Ok(child))
    },
    | Err(err) => {
      let _restored = set_sigmask(libc::SIG_SETMASK, &old_mask);
      Err(err)
    },
  }
}

fn record_cancellation(cancelled_at: &mut Option<Instant>, backoff: &mut Backoff) {
  if cancelled_at.is_none() && FIRST_SIGNAL.load(Ordering::Acquire) != 0 {
    *cancelled_at = Some(Instant::now());
    backoff.reset();
  }
}

fn has_pending_forwarded_signal() -> io::Result<bool> {
  let mut pending: libc::sigset_t = unsafe { mem::zeroed() };
  if unsafe { libc::sigpending(&mut pending) } != 0 {
    return Err(io::Error::last_os_error());
  }
  for &sig in &FORWARDED_SIGNALS {
    let present = unsafe { libc::sigismember(&pending, sig) };
    if present < 0 {
      return Err(io::Error::last_os_error());
    }
    if present != 0 {
      return Ok(true);
    }
  }
  Ok(false)
}

fn wait_for_child_and_group(
  mut child: Child,
  lock_path: &Path,
  grace: Duration,
  block_set: &libc::sigset_t,
) -> io::Result<u8> {
  let pgid = child.id() as libc::pid_t;
  let mut backoff = Backoff::new(POLL_MIN, POLL_MAX);
  let mut exit_code: Option<u8> = None;
  let mut cancelled_at: Option<Instant> = None;
  let mut sigkill_sent_at: Option<Instant> = None;

  loop {
    record_cancellation(&mut cancelled_at, &mut backoff);

    if exit_code.is_none() {
      if let Some(status) = child.try_wait()? {
        exit_code = Some(exit_code_from_wait(status.code(), status.signal()));
      }
    }

    // Recheck after reaping the leader so a signal delivered right as the leader exited still
    // keeps the lock until every worker in the group stops.
    record_cancellation(&mut cancelled_at, &mut backoff);

    if let Some(code) = exit_code {
      if cancelled_at.is_none() {
        let old_mask = set_sigmask(libc::SIG_BLOCK, block_set)?;
        if FIRST_SIGNAL.load(Ordering::Acquire) == 0 && !has_pending_forwarded_signal()? {
          CHILD_PGID.store(0, Ordering::Release);
          let _restored = set_sigmask(libc::SIG_SETMASK, &old_mask);
          return Ok(code);
        }
        // Keep CHILD_PGID published while unmasking so any pending signal is forwarded to `-pgid`.
        let _restored = set_sigmask(libc::SIG_SETMASK, &old_mask);
        record_cancellation(&mut cancelled_at, &mut backoff);
      } else if !group_running(pgid) {
        CHILD_PGID.store(0, Ordering::Release);
        return Ok(code);
      }
    }

    let remaining = if let Some(started) = cancelled_at {
      match cancel_action(started.elapsed(), grace, sigkill_sent_at.map(|sent| sent.elapsed())) {
        | CancelAction::Wait(rem) => Some(rem),
        | CancelAction::SendSigkill(rem) => {
          signal_group(pgid, libc::SIGKILL);
          if sigkill_sent_at.is_none() {
            sigkill_sent_at = Some(Instant::now());
            backoff.reset();
          }
          Some(rem)
        },
        | CancelAction::ForceRelease => {
          eprintln!(
            "build.sh: process group {pgid} still shows after SIGKILL (zombies or uninterruptible I/O); releasing {}",
            lock_path.display()
          );
          CHILD_PGID.store(0, Ordering::Release);
          return Ok(exit_code.unwrap_or_else(|| signal_exit_code(libc::SIGKILL)));
        },
      }
    } else {
      None
    };

    let delay = backoff.next_delay(remaining);
    let old_mask = set_sigmask(libc::SIG_BLOCK, block_set)?;
    if cancelled_at.is_some() || FIRST_SIGNAL.load(Ordering::Acquire) == 0 {
      sleep_pselect(delay, &old_mask);
    }
    let _restored = set_sigmask(libc::SIG_SETMASK, &old_mask);
  }
}

pub(crate) fn exec_bypass(program: &OsStr, args: &[OsString]) -> u8 {
  let err = Command::new(program).args(args).exec();
  eprintln!("build.sh: failed to exec {}: {err}", program.to_string_lossy());
  if err.kind() == io::ErrorKind::NotFound {
    127
  } else {
    126
  }
}

pub(crate) fn run_locked(lock_path: &Path, grace: Duration, program: &OsStr, args: &[OsString]) -> u8 {
  CHILD_PGID.store(0, Ordering::Release);
  FIRST_SIGNAL.store(0, Ordering::Release);

  let block_set = match forwarded_sigset() {
    | Ok(set) => set,
    | Err(err) => {
      eprintln!("build.sh: failed to prepare signal mask: {err}");
      return 1;
    },
  };

  let previous_actions = match install_signal_handlers() {
    | Ok(actions) => actions,
    | Err(err) => {
      eprintln!("build.sh: failed to install signal handlers: {err}");
      return 1;
    },
  };

  let lock_file = match open_lock_file(lock_path) {
    | Ok(file) => file,
    | Err(err) => {
      eprintln!("build.sh: failed to open lock file {}: {err}", lock_path.display());
      return 1;
    },
  };

  match acquire_flock(&lock_file, lock_path, &block_set) {
    | Ok(Some(code)) => return code,
    | Ok(None) => (),
    | Err(err) => {
      eprintln!("build.sh: failed to lock {}: {err}", lock_path.display());
      return 1;
    },
  }

  let child = match spawn_isolated(program, args, lock_path, previous_actions, &block_set) {
    | Ok(Ok(child)) => child,
    | Ok(Err(code)) => return code,
    | Err(err) => {
      eprintln!("build.sh: failed to spawn {}: {err}", program.to_string_lossy());
      return if err.kind() == io::ErrorKind::NotFound { 127 } else { 126 };
    },
  };

  let exit_code = match wait_for_child_and_group(child, lock_path, grace, &block_set) {
    | Ok(code) => code,
    | Err(err) => {
      eprintln!("build.sh: failed while waiting for child: {err}");
      1
    },
  };
  drop(lock_file);
  exit_code
}
