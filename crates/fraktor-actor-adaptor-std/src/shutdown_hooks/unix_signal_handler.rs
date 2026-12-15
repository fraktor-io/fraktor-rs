// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Unix `atexit` and `SIGTERM`/`SIGINT` wiring using an async-signal-safe
//! self-pipe and a dedicated watcher thread.

use alloc::string::String;
use core::{
  ffi::{c_int, c_void},
  mem::{self, MaybeUninit},
  panic::AssertUnwindSafe,
  ptr,
  sync::atomic::{AtomicI32, Ordering},
};
use std::{
  io, panic,
  sync::{Mutex, PoisonError},
  thread,
};

use super::{setup_stage::SetupStage, std_shutdown_hooks::run_process_shutdown_hooks};
#[cfg(any(target_os = "android", target_os = "netbsd", target_os = "openbsd", target_os = "cygwin"))]
use libc::__errno as errno_location;
#[cfg(any(target_os = "linux", target_os = "dragonfly", target_os = "redox", target_os = "hurd"))]
use libc::__errno_location as errno_location;
#[cfg(any(target_vendor = "apple", target_os = "freebsd"))]
use libc::__error as errno_location;

#[cfg(test)]
#[path = "unix_signal_handler_test.rs"]
mod tests;

const HANDLED_SIGNALS: [c_int; 2] = [libc::SIGTERM, libc::SIGINT];

static INSTALL_STATE: Mutex<InstallState> = Mutex::new(InstallState::new());
static SIGNAL_WRITE_FD: AtomicI32 = AtomicI32::new(-1);

/// Setup stages that succeeded so far; a failed stage is retried by the next
/// `install` call until the watcher hands the signals back.
struct InstallState {
  atexit: SetupStage,
  watcher: SetupStage,
  /// What `install` did to each signal in `HANDLED_SIGNALS`; `None` until it
  /// succeeds.
  previous: [Option<Previous>; 2],
  /// Set once the watcher restored the earlier dispositions; the handlers are
  /// never installed again after that, because no watcher reads the pipe.
  handed_back: bool,
}

/// The disposition a signal had when `install` reached it.
#[derive(Clone, Copy)]
enum Previous {
  /// Ignored at install time and left alone.
  Untouched,
  /// Replaced by the self-pipe handler; restored at hand-back.
  Replaced(libc::sigaction),
}

impl InstallState {
  const fn new() -> Self {
    Self { atexit: SetupStage::new(), watcher: SetupStage::new(), previous: [None, None], handed_back: false }
  }
}

pub(super) fn install() {
  let mut state = INSTALL_STATE.lock().unwrap_or_else(PoisonError::into_inner);
  drop(state.atexit.ensure_registered(register_atexit));
  if state.handed_back {
    return;
  }
  if state.watcher.ensure_registered(start_signal_watcher).is_ok() {
    for (previous, sig) in state.previous.iter_mut().zip(HANDLED_SIGNALS) {
      if previous.is_none() {
        *previous = install_signal(sig).ok();
      }
    }
  }
}

fn register_atexit() -> io::Result<()> {
  // SAFETY: `atexit_handler` is an `extern "C"` function that never unwinds.
  if unsafe { libc::atexit(atexit_handler) } == 0 {
    Ok(())
  } else {
    Err(io::Error::other("atexit rejected the shutdown hook handler"))
  }
}

fn start_signal_watcher() -> io::Result<()> {
  let mut fds = [0 as c_int; 2];
  // SAFETY: `fds` is a valid writable 2-element `c_int` array.
  check(unsafe { libc::pipe(fds.as_mut_ptr()) })?;
  let [read_fd, write_fd] = fds;
  let spawned = set_fd_flags(read_fd, libc::F_GETFD, libc::F_SETFD, libc::FD_CLOEXEC)
    .and_then(|()| set_fd_flags(write_fd, libc::F_GETFD, libc::F_SETFD, libc::FD_CLOEXEC))
    .and_then(|()| set_fd_flags(write_fd, libc::F_GETFL, libc::F_SETFL, libc::O_NONBLOCK))
    .and_then(|()| {
      SIGNAL_WRITE_FD.store(write_fd, Ordering::Release);
      thread::Builder::new().name(String::from("fraktor-shutdown-signal-watcher")).spawn(move || watch_signals(read_fd))
    });
  if let Err(error) = spawned {
    SIGNAL_WRITE_FD.store(-1, Ordering::Release);
    // SAFETY: `read_fd` and `write_fd` are open file descriptors owned by this function.
    unsafe {
      libc::close(read_fd);
      libc::close(write_fd);
    }
    return Err(error);
  }
  Ok(())
}

fn check(result: c_int) -> io::Result<c_int> {
  if result < 0 {
    Err(io::Error::last_os_error())
  } else {
    Ok(result)
  }
}

fn set_fd_flags(fd: c_int, get: c_int, set: c_int, flag: c_int) -> io::Result<()> {
  // SAFETY: `fd` is a valid open file descriptor and `get` is `F_GETFD` or `F_GETFL`.
  let flags = check(unsafe { libc::fcntl(fd, get) })?;
  // SAFETY: `fd` is a valid open file descriptor and `flag` is valid for `set`.
  check(unsafe { libc::fcntl(fd, set, flags | flag) }).map(drop)
}

/// Installs the self-pipe handler for `sig` and returns the disposition it
/// replaced. A signal ignored at install time stays ignored, as the JVM does.
fn install_signal(sig: c_int) -> io::Result<Previous> {
  let mut previous = MaybeUninit::<libc::sigaction>::zeroed();
  // SAFETY: `previous` is a valid writable pointer to `libc::sigaction`.
  check(unsafe { libc::sigaction(sig, ptr::null(), previous.as_mut_ptr()) })?;
  // SAFETY: `sigaction` returned 0, so it initialized `previous`.
  let previous = unsafe { previous.assume_init() };
  if previous.sa_sigaction == libc::SIG_IGN {
    return Ok(Previous::Untouched);
  }

  // SAFETY: `libc::sigaction` is a C POD struct that can be zero-initialized before setting fields.
  let mut action: libc::sigaction = unsafe { mem::zeroed() };
  action.sa_sigaction = signal_handler as *const () as usize;
  action.sa_flags = libc::SA_RESTART;
  // SAFETY: `&mut action.sa_mask` is a valid writable `sigset_t`.
  unsafe {
    libc::sigemptyset(&mut action.sa_mask);
  }
  // SAFETY: `action` is a valid `sigaction` pointing to an async-signal-safe handler.
  check(unsafe { libc::sigaction(sig, &action, ptr::null_mut()) })?;
  Ok(Previous::Replaced(previous))
}

/// Forwards `sig` to the watcher thread.
///
/// Only calls async-signal-safe operations: a lock-free atomic load, `write(2)`,
/// and the `errno` save and restore that keeps a failed `write` from changing
/// the `errno` of the interrupted code.
extern "C" fn signal_handler(sig: c_int) {
  // SAFETY: the `errno` accessors have no preconditions and are async-signal-safe.
  let errno = unsafe { errno_location() };
  // SAFETY: `errno` is null or the calling thread's `errno` slot.
  let saved_errno = unsafe { errno.as_ref().copied() };
  let fd = SIGNAL_WRITE_FD.load(Ordering::Acquire);
  if fd >= 0 {
    let byte = u8::try_from(sig & 0xff).unwrap_or(0);
    // SAFETY: `libc::write` on a non-blocking pipe fd is async-signal-safe; `&byte` is valid for 1
    // byte.
    unsafe {
      libc::write(fd, ptr::from_ref(&byte).cast::<c_void>(), 1);
    }
  }
  if let Some(saved_errno) = saved_errno {
    // SAFETY: `errno` is the non-null `errno` slot of the calling thread.
    unsafe {
      *errno = saved_errno;
    }
  }
}

/// Targets whose `errno` accessor `libc` does not name keep `errno` as is.
#[cfg(not(any(
  target_os = "linux",
  target_os = "dragonfly",
  target_os = "redox",
  target_os = "hurd",
  target_os = "android",
  target_os = "netbsd",
  target_os = "openbsd",
  target_os = "cygwin",
  target_vendor = "apple",
  target_os = "freebsd"
)))]
const unsafe fn errno_location() -> *mut c_int {
  ptr::null_mut()
}

fn watch_signals(read_fd: c_int) {
  let mut byte: u8 = 0;
  loop {
    // SAFETY: `read_fd` is a valid open pipe read end and `&mut byte` is valid for 1 byte.
    let read = unsafe { libc::read(read_fd, ptr::from_mut(&mut byte).cast::<c_void>(), 1) };
    if read == 1 {
      let sig = c_int::from(byte);
      drop(panic::catch_unwind(AssertUnwindSafe(run_process_shutdown_hooks)));
      restore_previous_and_reraise(sig);
      return;
    }
    if read == 0 {
      return;
    }
    if io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
      continue;
    }
    return;
  }
}

/// Hands both signals back to the dispositions they had before `install` and
/// re-raises `sig`, so a default disposition terminates the process with
/// `sig` and an earlier handler sees the signal it was due.
fn restore_previous_and_reraise(sig: c_int) {
  let mut state = INSTALL_STATE.lock().unwrap_or_else(PoisonError::into_inner);
  state.handed_back = true;
  let mut reraised = None;
  for (previous, handled) in state.previous.iter_mut().zip(HANDLED_SIGNALS) {
    if let Some(Previous::Replaced(action)) = previous.take() {
      // SAFETY: `action` is the disposition `sigaction` reported for `handled`.
      unsafe {
        libc::sigaction(handled, &action, ptr::null_mut());
      }
      if handled == sig {
        reraised = Some(action.sa_sigaction);
      }
    }
  }
  drop(state);
  // The watcher inherits the signal mask of the thread that started it, so
  // `sig` may be blocked here; a blocked re-raise would only stay pending.
  let delivered = unblock(sig).is_ok() && {
    // SAFETY: raising a signal on the calling thread has no memory-safety preconditions.
    unsafe { libc::raise(sig) == 0 }
  };
  if !delivered || reraised.is_none_or(|disposition| disposition == libc::SIG_DFL) {
    // SAFETY: `_exit` ends the process without running further handlers, as the default
    // disposition of `sig` would have.
    unsafe {
      libc::_exit(128 + sig);
    }
  }
}

fn unblock(sig: c_int) -> io::Result<()> {
  // SAFETY: `set` is a valid `sigset_t` holding only `sig`, and the old mask is not requested.
  let result = unsafe {
    let mut set: libc::sigset_t = mem::zeroed();
    libc::sigemptyset(&mut set);
    libc::sigaddset(&mut set, sig);
    libc::pthread_sigmask(libc::SIG_UNBLOCK, &set, ptr::null_mut())
  };
  if result == 0 {
    Ok(())
  } else {
    Err(io::Error::from_raw_os_error(result))
  }
}

extern "C" fn atexit_handler() {
  drop(panic::catch_unwind(AssertUnwindSafe(run_process_shutdown_hooks)));
}
