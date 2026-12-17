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

//! Child-process tests for the Unix `SIGTERM` path of the process-wide
//! shutdown hooks. Each child installs a counting `SIGTERM` handler before the
//! first hook, so the watcher hands the signal back to it once every hook has
//! finished instead of terminating the child.

mod unix_shutdown_installer_mbt_test;
mod unix_signal_handler_mbt_test;

use alloc::{boxed::Box, vec::Vec};
use core::{
  ffi::c_int,
  mem::{self, MaybeUninit},
  ptr,
  sync::atomic::{AtomicUsize, Ordering},
  time::Duration,
};
use std::{
  env,
  process::{Command, Output},
  thread,
  time::Instant,
};

use fraktor_actor_port::shutdown_hook::ShutdownHooks;

use crate::{shutdown_hooks::StdShutdownHooks, tests::dilated};

static SIGTERM_DELIVERED: AtomicUsize = AtomicUsize::new(0);
static EXECUTED: AtomicUsize = AtomicUsize::new(0);

extern "C" fn count_sigterm(_sig: c_int) {
  SIGTERM_DELIVERED.fetch_add(1, Ordering::AcqRel);
}

fn install_counting_sigterm_handler() {
  // SAFETY: `libc::sigaction` is a C POD struct that can be zero-initialized.
  let mut action: libc::sigaction = unsafe { mem::zeroed() };
  action.sa_sigaction = count_sigterm as *const () as usize;
  // SAFETY: `action` is a valid `sigaction` whose handler only increments an atomic counter.
  unsafe {
    libc::sigemptyset(&mut action.sa_mask);
    libc::sigaction(libc::SIGTERM, &action, ptr::null_mut());
  }
}

fn counting_hook() -> Box<dyn FnOnce() + Send + 'static> {
  Box::new(|| {
    EXECUTED.fetch_add(1, Ordering::AcqRel);
  })
}

/// Raises `SIGTERM` and waits until the counting handler receives it.
fn raise_sigterm_and_wait() {
  let delivered = SIGTERM_DELIVERED.load(Ordering::Acquire) + 1;
  // SAFETY: raising a signal on the calling thread has no memory-safety preconditions.
  unsafe {
    libc::raise(libc::SIGTERM);
  }
  let deadline = Instant::now() + dilated(Duration::from_secs(5));
  while SIGTERM_DELIVERED.load(Ordering::Acquire) < delivered {
    assert!(Instant::now() < deadline, "SIGTERM was not handed back to the earlier handler in time");
    thread::sleep(dilated(Duration::from_millis(1)));
  }
}

/// Runs the test `name` alone in a child copy of this test binary.
fn run_child_test(name: &str, env_name: &str, env_value: &str) -> Output {
  let output = Command::new(env::current_exe().expect("current test executable"))
    .args(["--exact", name, "--nocapture"])
    .env(env_name, env_value)
    .output()
    .expect("run child test process");
  assert!(
    output.status.success(),
    "child test {name} failed: {:?}\nstdout:\n{}\nstderr:\n{}",
    output.status,
    String::from_utf8_lossy(&output.stdout),
    String::from_utf8_lossy(&output.stderr)
  );
  output
}

const CHILD_MODE_ENV: &str = "FRAKTOR_UNIX_SIGNAL_CHILD_MODE";
const CHILD_HELPER: &str = "shutdown_hooks::unix_signal_handler::tests::unix_signal_child_helper";

#[test]
fn unix_signal_child_helper() {
  let Ok(mode) = env::var(CHILD_MODE_ENV) else {
    return;
  };
  match mode.as_str() {
    | "pipe-failure" => pipe_failure_child(),
    | "ignored-sigint" => ignored_sigint_child(),
    | "late-add" => late_add_child(),
    | "blocked-watcher" => blocked_watcher_child(),
    | other => panic!("unknown child mode {other}"),
  }
}

fn add_with_exhausted_descriptors() {
  let mut current = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
  let mut held = Vec::new();
  // SAFETY: `current` is a valid `rlimit`; `dup(2)` only duplicates stderr.
  unsafe {
    assert_eq!(libc::getrlimit(libc::RLIMIT_NOFILE, &mut current), 0);
    let limit = libc::rlimit { rlim_cur: current.rlim_cur.min(64), ..current };
    assert_eq!(libc::setrlimit(libc::RLIMIT_NOFILE, &limit), 0);
    loop {
      let fd = libc::dup(2);
      if fd < 0 {
        break;
      }
      held.push(fd);
    }
  }
  StdShutdownHooks.add_hook("first", counting_hook()).expect("register hook while pipe creation fails");
  for fd in held {
    // SAFETY: `fd` was returned by `dup` above and is closed exactly once.
    unsafe {
      libc::close(fd);
    }
  }
  // SAFETY: restore the soft limit saved in this child.
  assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &current) }, 0);
}

fn pipe_failure_child() {
  install_counting_sigterm_handler();
  add_with_exhausted_descriptors();
  StdShutdownHooks.add_hook("second", counting_hook()).expect("register hook after descriptors are released");
  raise_sigterm_and_wait();
  assert_eq!(EXECUTED.load(Ordering::Acquire), 2, "SIGTERM must run both hooks once the setup is retried");
}

extern "C" fn application_sigint(_sig: c_int) {}

fn set_disposition(sig: c_int, disposition: libc::sighandler_t) {
  // SAFETY: `libc::sigaction` is a C POD struct that can be zero-initialized.
  let mut action: libc::sigaction = unsafe { mem::zeroed() };
  action.sa_sigaction = disposition;
  // SAFETY: `action` is a valid `sigaction` with `SIG_IGN` or a handler that does nothing.
  unsafe {
    libc::sigemptyset(&mut action.sa_mask);
    libc::sigaction(sig, &action, ptr::null_mut());
  }
}

fn ignored_sigint_child() {
  set_disposition(libc::SIGINT, libc::SIG_IGN);
  install_counting_sigterm_handler();
  StdShutdownHooks.add_hook("hook", counting_hook()).expect("register hook");
  let handler = application_sigint as *const () as libc::sighandler_t;
  set_disposition(libc::SIGINT, handler);
  raise_sigterm_and_wait();
  let mut current = MaybeUninit::<libc::sigaction>::zeroed();
  // SAFETY: `current` is a valid writable `sigaction`; a null new action only queries.
  unsafe {
    libc::sigaction(libc::SIGINT, ptr::null(), current.as_mut_ptr());
  }
  // SAFETY: `sigaction` initialized `current`.
  let current = unsafe { current.assume_init() };
  assert_eq!(current.sa_sigaction, handler, "hand-back must not restore a SIGINT disposition it never replaced");
}

fn late_add_child() {
  install_counting_sigterm_handler();
  StdShutdownHooks.add_hook("hook", counting_hook()).expect("register hook");
  raise_sigterm_and_wait();
  assert!(StdShutdownHooks.add_hook("late", counting_hook()).is_err(), "a late hook must be rejected");
  raise_sigterm_and_wait();
}

fn set_sigterm_blocked(how: c_int) {
  // SAFETY: `set` is a valid `sigset_t` holding only `SIGTERM`; the old mask is not needed.
  unsafe {
    let mut set: libc::sigset_t = mem::zeroed();
    libc::sigemptyset(&mut set);
    libc::sigaddset(&mut set, libc::SIGTERM);
    assert_eq!(libc::pthread_sigmask(how, &set, ptr::null_mut()), 0);
  }
}

fn blocked_watcher_child() {
  install_counting_sigterm_handler();
  set_sigterm_blocked(libc::SIG_BLOCK);
  StdShutdownHooks.add_hook("hook", counting_hook()).expect("register hook");
  set_sigterm_blocked(libc::SIG_UNBLOCK);
  raise_sigterm_and_wait();
}

#[test]
fn signal_setup_is_retried_after_pipe_creation_fails() {
  run_child_test(CHILD_HELPER, CHILD_MODE_ENV, "pipe-failure");
}

#[test]
fn hand_back_keeps_a_disposition_it_never_replaced() {
  run_child_test(CHILD_HELPER, CHILD_MODE_ENV, "ignored-sigint");
}

#[test]
fn late_add_after_hand_back_does_not_reinstall_the_handler() {
  run_child_test(CHILD_HELPER, CHILD_MODE_ENV, "late-add");
}

#[test]
fn hand_back_reaches_a_watcher_that_inherited_a_blocked_sigterm() {
  run_child_test(CHILD_HELPER, CHILD_MODE_ENV, "blocked-watcher");
}
