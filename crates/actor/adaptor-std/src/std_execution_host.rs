// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The execution host of a build on the standard library.

use alloc::boxed::Box;
use core::cell::Cell;
use core::hash::{BuildHasher, Hasher};
use core::panic::AssertUnwindSafe;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::collections::hash_map::RandomState;
use std::io::{self, Write};
use std::panic;
use std::process;
use std::string::String;
use std::sync::OnceLock;
use std::thread;
use std::thread_local;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use jiff::{tz::TimeZone, Timestamp};

use fraktor_actor_port::{CompletionSignal, DeadlineTimer, ExecutionHost, PanicPayload, WakeSignal};

use crate::condvar::{CondvarCompletionSignal, CondvarSignal};

#[cfg(test)]
#[path = "std_execution_host_test.rs"]
mod tests;

/// The next thread's name. It starts after [`UNNAMED`] and only grows, so it
/// never reaches `usize::MAX`, which names no context.
static NEXT_THREAD: AtomicUsize = AtomicUsize::new(UNNAMED + 1);

/// Stands for the name of a thread that has none yet.
const UNNAMED: usize = 0;

thread_local! {
  // A constant to begin with: reading it is one load, without the question
  // whether the value has been made (#2379).
  static THREAD: Cell<usize> = const { Cell::new(UNNAMED) };
}

/// Gives the calling thread its name, the first time a caller asks for it.
#[cold]
#[inline(never)]
fn name_this_thread() -> usize {
  let name = NEXT_THREAD.fetch_add(1, Ordering::Relaxed);
  THREAD.set(name);
  name
}

/// The instant the process first read the wait clock; `wait_time` counts
/// from it.
static WAIT_CLOCK_ORIGIN: OnceLock<Instant> = OnceLock::new();

/// The host of a build on the standard library: it catches with
/// `catch_unwind`, raises with `resume_unwind`, and names each thread, so a
/// thread that holds a system's permit further out on its stack reuses it,
/// whatever the boundary names (#688). A blocking wait measures its limit
/// with `Instant` and sleeps on a [`CondvarSignal`].
///
/// This crate does not define the link symbol of the execution host: the
/// crate that assembles the actor system defines it, once, with this type
/// (`fraktor_actor`, design §2.8 and #999).
pub struct StdExecutionHost;

impl ExecutionHost for StdExecutionHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    panic::catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  #[inline]
  fn context_id(&self) -> Option<usize> {
    let name = THREAD.get();
    Some(if name == UNNAMED { name_this_thread() } else { name })
  }

  fn deadline_timer(&self) -> Option<&dyn DeadlineTimer> {
    Some(self)
  }

  fn wait_time(&self) -> Option<Duration> {
    Some(WAIT_CLOCK_ORIGIN.get_or_init(Instant::now).elapsed())
  }

  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    Some(Box::new(CondvarSignal::new()))
  }

  fn new_completion_signal(&self) -> Option<Box<dyn CompletionSignal>> {
    Some(Box::new(CondvarCompletionSignal::default()))
  }

  fn random_u64(&self) -> u64 {
    // Each `RandomState` takes keys that the standard library seeds from the
    // operating system once per thread and steps for every new state, so the
    // hash differs between states and between processes. A child forked from
    // a process inherits the keys, so the process id goes into the hash too.
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u32(process::id());
    hasher.finish()
  }

  fn write_standard_out(&self, line: &str) {
    let mut whole = String::with_capacity(line.len() + 1);
    whole.push_str(line);
    whole.push('\n');
    // A process whose standard output is closed loses the line, as Pekko's
    // `println` to a closed `System.out` does.
    io::stdout().lock().write_all(whole.as_bytes()).unwrap_or(());
  }

  fn write_standard_err(&self, line: &str) {
    let mut whole = String::with_capacity(line.len() + 1);
    whole.push_str(line);
    whole.push('\n');
    // A process whose standard error is closed loses the line, as Pekko's
    // `System.err.println` to a closed stream does.
    io::stderr().lock().write_all(whole.as_bytes()).unwrap_or(());
  }

  fn wall_clock_millis(&self) -> Option<i64> {
    let since_epoch = match SystemTime::now().duration_since(UNIX_EPOCH) {
      | Ok(after) => i128::try_from(after.as_millis()).ok()?,
      | Err(before) => -i128::try_from(before.duration().as_millis()).ok()?,
    };
    i64::try_from(since_epoch).ok()
  }

  fn current_thread_name(&self) -> Option<String> {
    let thread = thread::current();
    Some(match thread.name() {
      | Some(name) => String::from(name),
      | None => format!("{:?}", thread.id()),
    })
  }

  fn utc_offset_seconds(&self, epoch_millis: i64) -> Option<i32> {
    let instant = Timestamp::from_millisecond(epoch_millis).ok()?;
    let zone = TimeZone::try_system().ok()?;
    Some(zone.to_offset(instant).seconds())
  }
}
