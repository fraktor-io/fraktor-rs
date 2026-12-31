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
use core::fmt::Display;
use core::time::Duration;

use crate::{CompletionSignal, UniqueContextId, WakeSignal};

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
  ///
  /// # Errors
  ///
  /// Returns the [`PanicPayload`] of the panic that unwound out of `body`. A host
  /// that cannot catch a panic never returns an error.
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload>;

  /// Raises `payload` as a panic.
  fn resume(&self, payload: PanicPayload) -> !;

  /// Names the execution context of the caller, under the contract of
  /// `ShardBoundary::reentry_context_id`: two contexts that can be live at
  /// once never get the same value, a context keeps its value while it can
  /// hold a permit, and `usize::MAX` names no context. `None` when the host
  /// cannot tell contexts apart.
  ///
  /// `Some(usize::MAX)` means the same as `None`. A caller that asks through
  /// [`execution_context_id`] gets `None` for both; this method hands on the
  /// answer of the host as it is.
  fn context_id(&self) -> Option<usize>;

  /// Proves which execution context the caller runs in, for `unsafe` code that must know it.
  ///
  /// Nothing checks the answer of [`context_id`](Self::context_id), so memory safety must not rest on
  /// it. Only `unsafe` code makes a [`UniqueContextId`]. `None`, the default, where the host cannot
  /// vouch for its names; the kernel then treats the caller as a context of its own.
  fn unique_context_id(&self) -> Option<UniqueContextId> {
    None
  }

  /// Returns `Some(true)` if the execution context `context_id` is still alive,
  /// `Some(false)` if it has departed, or `None` if this host does not track
  /// context departure.
  ///
  /// A departed context never becomes live again. It may still run for a last
  /// moment: a host may learn of a thread's end from one of its destructors, and
  /// another destructor of the thread may still call into the actor system.
  ///
  /// `context_id` is an answer of [`context_id`](Self::context_id). `None` also
  /// stands for a number that this host has given to no context.
  ///
  /// The calling-thread mailbox forgets the queue of a departed context by it, as
  /// Pekko's `CallingThreadDispatcherQueues.gc` forgets a queue once its thread is
  /// gone (`testkit/CallingThreadDispatcher.scala:80-92`).
  fn is_context_live(&self, _context_id: usize) -> Option<bool> {
    None
  }

  /// Returns whether the calling thread may wait: `Some(true)` for a thread that
  /// the host controls and that no asynchronous runtime uses, `Some(false)` for one
  /// that runs the tasks of such a runtime, and `None`, the default, where the host
  /// cannot tell.
  ///
  /// The drop of an actor system asks on the thread that drops it, whichever thread
  /// made the system. It waits only after `Some(true)`, because a waiting worker of a
  /// runtime holds up the tasks that the end of the system may need. A host that only
  /// failed to find a runtime answers `None`. The threads of the JVM may always wait,
  /// so `ActorSystem.close` never asks (`ActorSystem.scala:1137-1141`).
  fn caller_may_block(&self) -> Option<bool> {
    None
  }

  /// Reads a clock that runs in real time, never stops, and never goes back.
  /// The kernel measures a blocking wait's limit with it: a clock that a test
  /// advances by hand, or one a boundary reads, cannot end such a wait. A log
  /// event records it as its uptime when the host has no
  /// [`wall_clock_millis`](Self::wall_clock_millis). `None` when the host has no
  /// such clock.
  fn wait_time(&self) -> Option<Duration> {
    None
  }

  /// Makes a signal for one blocking wait to sleep on, which the wait's own
  /// wake raises. `None` when the host cannot block a caller; a caller with a
  /// [`WakeSignal::wait_timeout`] to make then reports
  /// [`CannotBlock`](crate::timed_wait::CannotBlock) itself.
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
  /// `None` when the host has no wall clock; the event then records
  /// [`wait_time`](Self::wait_time).
  fn wall_clock_millis(&self) -> Option<i64> {
    None
  }

  /// Names the thread of the caller, as Java's
  /// `Thread.currentThread().getName` does. A log event records it when it is
  /// made. `None` when the host cannot name the caller's thread; the event then
  /// records [`context_id`](Self::context_id).
  fn current_thread_name(&self) -> Option<String> {
    None
  }

  /// Captures the call stack of the caller; its text is the frames, one or
  /// more lines each, and may be made only when it is written.
  ///
  /// Mirrors the stack trace that a Java `Throwable` records when it is made.
  /// An error event with a cause records it, and Pekko's `Logging.stackTraceFor`
  /// (`event/Logging.scala:1165-1174`) prints it. `None` when the host cannot
  /// walk its stack.
  fn capture_stack_trace(&self) -> Option<Box<dyn Display + Send + Sync>> {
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
  // `abi_v5` is the ABI tag of the port. Both names carry the same one, here and
  // in `define_execution_host!`. It goes up by one with every change of what the
  // names stand for: the signatures below, the methods of `ExecutionHost`, or
  // those of the signals that a host hands out, whose vtables are called too. A
  // host built against another ABI then fails to link instead of being called
  // through the wrong slot (#2882). A tag is never used twice.
  //
  // The tag is not the version of this crate. Until #3295 the names carried that
  // version (`v0_0_0`, `v0_1_0`, `v0_2_0`), so a version that comes up again would
  // have brought back a name of an older, incompatible ABI, and a pull request
  // that only raises the version would have had to change this file. `abi_v` keeps
  // the tag apart from every such name, whatever version this crate takes.
  //
  // `the_link_names_carry_the_abi_tag_and_no_crate_version` keeps the four names
  // in step, and `the_abi_tag_changes_with_the_methods_of_the_host` lists the
  // methods that the tag stands for.
  //
  // The value pairs the host with a marker of the invocation of
  // `define_execution_host!` that defined it (#931 S10, A2, option a).
  #[link_name = "__fraktor_actor_port_execution_host_abi_v5_stack_trace"]
  fn linked_execution_host() -> (&'static u8, &'static dyn ExecutionHost);

  // The host's `context_id`, called on the host's own type rather than
  // through `dyn ExecutionHost`, so the kernel's locks name their holder
  // with one direct call (#2324). It answers with one number, `usize::MAX`
  // for no context, so the answer fits in one register (#2379).
  #[link_name = "__fraktor_actor_port_context_id_abi_v5_number"]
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

/// Defines the execution host that the final binary links.
///
/// The kernel does not take the host from a value it is given: it reaches it
/// through [`execution_host`], which reads a symbol this macro defines. Exactly
/// one host is linked per binary, so exactly one crate of the binary invokes
/// the macro, once. With none, a binary that uses the kernel does not link.
/// With two, the binary either fails to link on the duplicate symbol or links
/// one of them.
///
/// `Host` is an expression whose reference lives for `'static`, such as the
/// value of a unit struct or a `static` item.
///
/// The bundle `fraktor-actor` already invokes the macro: with its `std`
/// feature for `StdExecutionHost` of `fraktor-actor-adaptor-std`, and without
/// `std` for a host of its own. A binary that depends on the bundle does not
/// invoke it again; one that assembles the kernel without the bundle invokes
/// it once, in the crate that chooses the host.
///
/// The names of the symbols carry the ABI tag of the port, `abi_v5`, which goes up
/// with every change of the ABI and does not follow the version of this crate. A
/// host defined against another shape of [`ExecutionHost`](crate::ExecutionHost)
/// does not link with this one (#2882). The tag starts at `abi_v3`: the names before
/// it carried a crate version, such as `v0_1_0` or `v0_2_0`, and no tag can ever
/// match one of them (#3295).
///
/// # Examples
///
/// ```
/// use std::any::Any;
///
/// use fraktor_actor_port::{execution_context_id, ExecutionHost};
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
///   assert_eq!(execution_context_id(), None);
/// }
/// ```
///
/// # Implementation
///
/// The host's symbol returns a marker of the invocation next to the host. No
/// caller reads the marker; it stays because the ABI tag in the symbol's name
/// stands for that signature. The macro also defines the host's `context_id`
/// as a symbol of its own, which [`execution_context_id`] calls on the host's
/// type, so the kernel's locks name their holder without a call through
/// `dyn ExecutionHost`.
#[macro_export]
macro_rules! define_execution_host {
  ($host:expr) => {
    const _: () = {
      static PROVIDER: u8 = 0;

      #[export_name = "__fraktor_actor_port_execution_host_abi_v5_stack_trace"]
      fn linked_execution_host() -> (&'static u8, &'static dyn $crate::ExecutionHost) {
        (&PROVIDER, &$host)
      }

      #[export_name = "__fraktor_actor_port_context_id_abi_v5_number"]
      fn linked_context_id() -> usize {
        $crate::ExecutionHost::context_id(&$host).unwrap_or(usize::MAX)
      }
    };
  };
}
