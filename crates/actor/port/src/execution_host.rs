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

//! The port for what the process the kernel runs in can do: catch and raise
//! a panic, name the execution context of the caller, and give a blocking
//! wait a clock and a signal to sleep on.
//!
//! These belong to the process, not to one actor system, so the kernel does
//! not take them from a boundary. The final binary links exactly one host,
//! and the kernel reaches it through [`execution_host`] (#931, design §2.8).

use alloc::boxed::Box;
use alloc::string::String;
use core::any::Any;
use core::time::Duration;

use crate::{CompletionSignal, DeadlineTimer, WakeSignal};

#[cfg(test)]
#[path = "execution_host_test.rs"]
mod tests;

/// The value a panic carries.
pub type PanicPayload = Box<dyn Any + Send>;

/// What the process can do for the kernel: catch and raise a panic, name the
/// execution context of the caller, and give a blocking wait a clock and a
/// signal to sleep on.
///
/// A host on the standard library catches with `catch_unwind`, raises with
/// `resume_unwind`, names each thread, reads `Instant`, and sleeps on a
/// condition variable. A host without one catches nothing, raises a panic of
/// its own, and names no context; the kernel then reads the context from the
/// boundary (`ShardBoundary::reentry_context_id`). It has no clock and no
/// signal either, so the kernel cannot measure a blocking wait's limit on it.
pub trait ExecutionHost: Send + Sync {
  /// Runs `body` once, and returns the payload when it unwinds.
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload>;

  /// Raises `payload` as a panic.
  fn resume(&self, payload: PanicPayload) -> !;

  /// Names the execution context of the caller, under the contract of
  /// `ShardBoundary::reentry_context_id`: two contexts that can be live at
  /// once never get the same value, a context keeps its value while it can
  /// hold a permit, and `usize::MAX` names no context. `None` when the host
  /// cannot tell contexts apart.
  fn context_id(&self) -> Option<usize>;

  /// Returns the host's real-time timer when available. Unlike the required
  /// [linked timer](crate::deadline_timer), this also works on hosts without a timer.
  fn deadline_timer(&self) -> Option<&dyn DeadlineTimer> {
    None
  }

  /// Reads a clock that runs in real time, never stops, and never goes back.
  /// The kernel measures a blocking wait's limit with it, and nothing else:
  /// a clock that a test advances by hand, or one a boundary reads, cannot
  /// end such a wait. `None` when the host has no such clock.
  fn wait_time(&self) -> Option<Duration> {
    None
  }

  /// Makes a signal for one blocking wait to sleep on, which the wait's own
  /// wake raises. `None` when the host cannot block a caller.
  ///
  /// It is a `Box`, not an `Arc`, so that the port builds on targets without
  /// atomic pointers; the wait shares it as it needs.
  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    None
  }

  /// Makes a one-shot signal for an operation whose caller must await completion.
  /// Returns `None` when the host cannot block the caller without a deadline.
  fn new_completion_signal(&self) -> Option<Box<dyn CompletionSignal>> {
    None
  }

  /// Writes `line` and a line break to the standard output of the process,
  /// as one write that other writers cannot split.
  ///
  /// Mirrors the `println` of Pekko's `StandardOutLogger`, the logger that
  /// has no mailbox: the kernel writes here what it must not hand to an
  /// actor, such as a dispatch failure reported while another report is
  /// still being published. The default writes nothing, for a host without
  /// a standard output.
  fn write_standard_out(&self, _line: &str) {}

  /// Writes `line` and a line break to the standard error of the process,
  /// as one write that other writers cannot split.
  ///
  /// Mirrors Pekko's `System.err.println` in `LoggingBus.startDefaultLoggers`
  /// (`event/Logging.scala:183-184`) when a logger fails to start. The
  /// default writes nothing, for a host without a standard error stream.
  fn write_standard_err(&self, _line: &str) {}

  /// Draws a random number that differs from one process to the next.
  ///
  /// The kernel draws each actor system's uid from it when the system is
  /// created, as Pekko's `LocalActorRefProvider.systemUid` takes
  /// `ThreadLocalRandom.current.nextLong()`. Every host provides one: the
  /// adaptor of the platform reads the platform's source of randomness.
  fn random_u64(&self) -> u64;

  /// Reads the wall clock as milliseconds since the Unix epoch, as Java's
  /// `System.currentTimeMillis` does. A log event records it when it is made.
  /// `None` when the host has no wall clock.
  fn wall_clock_millis(&self) -> Option<i64> {
    None
  }

  /// Names the thread of the caller, as Java's
  /// `Thread.currentThread().getName` does. A log event records it when it is
  /// made. `None` when the host cannot name the caller's thread.
  fn current_thread_name(&self) -> Option<String> {
    None
  }

  /// Returns the offset, in seconds east of UTC, of the host's own time zone
  /// at `epoch_millis`, as Java's `ZoneId.systemDefault()` gives it. A log line
  /// writes its time of day in that zone. `None` when the host has no time
  /// zone; the line is then written in UTC.
  fn utc_offset_seconds(&self, _epoch_millis: i64) -> Option<i32> {
    None
  }
}

extern "Rust" {
  // The name carries the version of this crate, so that a binary that mixes
  // two versions of the port fails to link instead of calling a host of the
  // other version. `the_link_name_carries_the_crate_version` keeps the two in
  // step. The value pairs the host with the marker of the invocation of
  // `define_execution_host!` that defined it (#931 S10, A2, option a): the
  // signature changed with 0.1.0, and so did the name, so a host defined
  // before it never resolves this declaration.
  #[link_name = "__fraktor_actor_port_execution_host_v0_2_0"]
  fn linked_execution_host() -> (&'static u8, &'static dyn ExecutionHost);

  // The host's `context_id`, called on the host's own type rather than
  // through `dyn ExecutionHost`, so the kernel's locks name their holder
  // with one direct call (#2324). It answers with one number, `usize::MAX`
  // for no context, so the answer fits in one register (#2379). The name
  // ends in `_number` because an earlier commit of the same version returned
  // an `Option`.
  #[link_name = "__fraktor_actor_port_context_id_v0_2_0_number"]
  fn linked_context_id() -> usize;
}

/// Returns the host the final binary links.
///
/// Exactly one crate of the binary defines it, through
/// [`define_execution_host!`](crate::define_execution_host). With none, a
/// binary that calls this does not link; the macro says what two do.
#[inline]
#[must_use]
pub fn execution_host() -> &'static dyn ExecutionHost {
  // SAFETY: the symbol is defined only by `define_execution_host!`, which
  // gives it this signature under the same name.
  unsafe { linked_execution_host() }.1
}

/// Names the caller's execution context as the linked host's
/// [`ExecutionHost::context_id`] does, without going through
/// [`execution_host`] and its `dyn ExecutionHost`. Never returns
/// `Some(usize::MAX)`: a host that answers with it names no context.
#[inline]
#[must_use]
pub fn execution_context_id() -> Option<usize> {
  // SAFETY: the symbol is defined only by `define_execution_host!`, which
  // gives it this signature under the same name.
  let context = unsafe { linked_context_id() };
  (context != usize::MAX).then_some(context)
}

/// Returns the marker of the invocation of `define_execution_host!` that
/// defined the host the binary links.
#[inline]
pub(crate) fn execution_host_provider() -> &'static u8 {
  // SAFETY: the symbol is defined only by `define_execution_host!`, which
  // gives it this signature under the same name.
  unsafe { linked_execution_host() }.0
}

/// Defines the execution host, and with it the deadline timer, that the final
/// binary links.
///
/// The kernel does not take these from a value it is given: it reaches them
/// through [`execution_host`] and [`deadline_timer`](crate::deadline_timer),
/// which read symbols this macro defines. Exactly one host is linked per
/// binary, so exactly one crate of the binary invokes the macro, once. With
/// none, a binary that uses the kernel does not link. With two, the binary
/// either fails to link on the duplicate symbol or links one of them, and
/// [`deadline_timer`](crate::deadline_timer) panics when the host and the
/// timer come from different invocations.
///
/// It has two forms:
///
/// - `define_execution_host!(Host)` defines the host alone. It is for builds
///   in which the kernel (`fraktor-actor-kernel`) does not have its
///   `blocking-api` feature.
/// - `define_execution_host!(Host, deadlines)` also defines the deadline
///   timer from the same value, which must implement both [`ExecutionHost`]
///   and [`DeadlineTimer`](crate::DeadlineTimer). It is required whenever the
///   binary uses an `ActorSystem` with `blocking-api`, even if it never calls
///   `ask`: every system's start reads the deadline timer, so with the first
///   form the binary fails to link, naming the symbol
///   `__fraktor_actor_port_deadline_timer_v0_2_0`.
///
/// `Host` is an expression whose reference lives for `'static`, such as the
/// value of a unit struct or a `static` item.
///
/// The bundle `fraktor-actor` already invokes the macro: with its `std`
/// feature for `StdExecutionHost` of `fraktor-actor-adaptor-std`, with the
/// deadline timer, and without `std` for a host of its own. A binary that
/// depends on the bundle does not invoke it again; one that assembles the
/// kernel without the bundle invokes it once, in the crate that chooses the
/// host.
///
/// The names of the symbols carry the version of this crate, so a host
/// defined against another version of the port does not link with this one.
///
/// # Examples
///
/// Each doctest is a binary of its own, so each of the two examples below
/// defines the one host of its binary; one binary never holds both.
///
/// A host for a build without `blocking-api`:
///
/// ```
/// use std::any::Any;
///
/// use fraktor_actor_port::{execution_host, ExecutionHost};
///
/// struct Host;
///
/// impl ExecutionHost for Host {
///   fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn Any + Send>> {
///     std::panic::catch_unwind(std::panic::AssertUnwindSafe(body))
///   }
///
///   fn resume(&self, payload: Box<dyn Any + Send>) -> ! {
///     std::panic::resume_unwind(payload)
///   }
///
///   fn context_id(&self) -> Option<usize> {
///     None
///   }
///
///   fn random_u64(&self) -> u64 {
///     // A real host reads the platform's source of randomness here.
///     0x5eed
///   }
/// }
///
/// fraktor_actor_port::define_execution_host!(Host);
///
/// fn main() {
///   assert_eq!(execution_host().context_id(), None);
/// }
/// ```
///
/// A host for a build with `blocking-api`, which is also the deadline timer.
/// The timer runs each decision on a thread of its own, and a stop that takes
/// the decision first keeps it from running:
///
/// ```
/// # use std::any::Any;
/// use std::sync::{mpsc, Arc, Mutex};
/// use std::time::Duration;
///
/// use fraktor_actor_port::{
///   deadline_timer, DeadlineDecision, DeadlineJob, DeadlineTimer, ExecutionHost,
/// };
///
/// struct Host;
///
/// # impl ExecutionHost for Host {
/// #   fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn Any + Send>> {
/// #     std::panic::catch_unwind(std::panic::AssertUnwindSafe(body))
/// #   }
/// #
/// #   fn resume(&self, payload: Box<dyn Any + Send>) -> ! {
/// #     std::panic::resume_unwind(payload)
/// #   }
/// #
/// #   fn context_id(&self) -> Option<usize> {
/// #     None
/// #   }
/// #
/// #   fn random_u64(&self) -> u64 {
/// #     0x5eed
/// #   }
/// # }
/// #
/// impl DeadlineTimer for Host {
///   fn schedule_after(&self, delay: Duration, decide: DeadlineDecision) -> DeadlineJob {
///     let pending = Arc::new(Mutex::new(Some(decide)));
///     let due = Arc::clone(&pending);
///     std::thread::spawn(move || {
///       std::thread::sleep(delay);
///       let decide = due.lock().expect("the decision lock").take();
///       if let Some(delivery) = decide.and_then(|decide| decide()) {
///         std::thread::spawn(delivery);
///       }
///     });
///     Box::new(move || {
///       pending.lock().expect("the decision lock").take();
///     })
///   }
/// }
///
/// fraktor_actor_port::define_execution_host!(Host, deadlines);
///
/// fn main() {
///   let (sender, receiver) = mpsc::channel();
///   let _stop = deadline_timer().schedule_after(
///     Duration::from_millis(1),
///     Box::new(move || Some(Box::new(move || sender.send(()).expect("the receiver")))),
///   );
///   receiver.recv_timeout(Duration::from_secs(10)).expect("the deadline");
/// }
/// ```
///
/// # Implementation
///
/// Each invocation defines one marker, a static of its own, and both forms
/// pair it with every value they define, so `deadline_timer` can tell when
/// the binary linked the host of one invocation and the timer of another.
/// Both forms also define the host's `context_id` as a symbol of its own,
/// which [`execution_context_id`] calls on the host's type, so the kernel's
/// locks name their holder without a call through `dyn ExecutionHost`.
#[macro_export]
macro_rules! define_execution_host {
  (@provider $host:expr, { $($deadline:item)* }) => {
    const _: () = {
      static PROVIDER: u8 = 0;

      #[export_name = "__fraktor_actor_port_execution_host_v0_2_0"]
      fn linked_execution_host() -> (&'static u8, &'static dyn $crate::ExecutionHost) {
        (&PROVIDER, &$host)
      }

      #[export_name = "__fraktor_actor_port_context_id_v0_2_0_number"]
      fn linked_context_id() -> usize {
        $crate::ExecutionHost::context_id(&$host).unwrap_or(usize::MAX)
      }

      $($deadline)*
    };
  };
  ($host:expr, deadlines) => {
    $crate::define_execution_host!(@provider $host, {
      #[export_name = "__fraktor_actor_port_deadline_timer_v0_2_0"]
      fn linked_deadline_timer() -> (&'static u8, &'static dyn $crate::DeadlineTimer) {
        (&PROVIDER, &$host)
      }
    });
  };
  ($host:expr) => {
    $crate::define_execution_host!(@provider $host, {});
  };
}
