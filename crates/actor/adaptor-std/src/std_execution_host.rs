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
use core::fmt::Display;
use core::hash::{BuildHasher, Hasher};
use core::panic::AssertUnwindSafe;
use core::ptr;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::backtrace::Backtrace;
use std::collections::hash_map::RandomState;
use std::collections::BTreeSet;
use std::io::{self, Write};
use std::panic;
use std::process;
use std::string::String;
use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError};
use std::thread;
use std::thread_local;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use jiff::{tz::TimeZone, Timestamp};

use fraktor_actor_port::{CompletionSignal, ExecutionHost, PanicPayload, UniqueContextId, WakeSignal};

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

  // Apart from `THREAD`, which has no destructor, so that a destructor of the
  // thread that runs after this one still reads the thread's own name.
  static LIFE: Cell<Option<ThreadLife>> = const { Cell::new(None) };
}

/// The names of the threads that have not ended. It holds one entry for each
/// such thread, however many have ended.
static LIVE_THREADS: Mutex<BTreeSet<usize>> = Mutex::new(BTreeSet::new());

fn live_threads() -> MutexGuard<'static, BTreeSet<usize>> {
  LIVE_THREADS.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Keeps the name of a thread among the live ones until the thread ends.
struct ThreadLife(usize);

impl ThreadLife {
  fn begin(name: usize) -> Self {
    live_threads().insert(name);
    Self(name)
  }
}

impl Drop for ThreadLife {
  fn drop(&mut self) {
    live_threads().remove(&self.0);
  }
}

/// Gives the calling thread its name, the first time a caller asks for it.
#[cold]
#[inline(never)]
fn name_this_thread() -> usize {
  let name = NEXT_THREAD.fetch_add(1, Ordering::Relaxed);
  THREAD.set(name);
  let life = ThreadLife::begin(name);
  // The thread may ask for the first time while it already ends. `LIFE` may then
  // be gone, and `life` drops here: the thread counts as departed at once.
  LIFE.try_with(|slot| slot.set(Some(life))).unwrap_or(());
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

  /// The number is the address of a variable of the thread, and not the name of the thread: the names
  /// are unique among the hosts of this crate only.
  fn unique_context_id(&self) -> Option<UniqueContextId> {
    let own = THREAD.with(|name| ptr::from_ref(name).addr());
    // SAFETY: the caller runs in this thread, whose variable lives as long as the thread. Meanwhile
    // nothing else has the same address.
    Some(unsafe { UniqueContextId::new(own) })
  }

  /// A thread departs when its thread-local values drop. Another destructor of
  /// the thread may still run after that, and then keeps the thread's name.
  fn is_context_live(&self, context_id: usize) -> Option<bool> {
    let is_named = context_id != UNNAMED && context_id < NEXT_THREAD.load(Ordering::Relaxed);
    is_named.then(|| live_threads().contains(&context_id))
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

  fn capture_stack_trace(&self) -> Option<Box<dyn Display + Send + Sync>> {
    // Forced, because Pekko prints the trace whatever the environment says.
    // The names of the frames are looked up when the trace is first written.
    Some(Box::new(Backtrace::force_capture()))
  }

  fn utc_offset_seconds(&self, epoch_millis: i64) -> Option<i32> {
    let instant = Timestamp::from_millisecond(epoch_millis).ok()?;
    let zone = TimeZone::try_system().ok()?;
    Some(zone.to_offset(instant).seconds())
  }
}
