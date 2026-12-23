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

//! The port for a timer that keeps real-time deadlines, on which every `ask`
//! with a timeout reserves its end when it starts (#931 S10, A2, #2408).
//!
//! Pekko keeps an ask's deadline on a scheduler that runs on its own thread
//! in real time (`AskSupport.scala:725-742`), so the ask ends at its deadline
//! whether or not anyone looks at it or drives the system. The kernel cannot
//! reach a thread or a clock, so it asks this port. As with the execution
//! host, the final binary links the timer as a symbol: the invocation
//! `define_execution_host!(Host, deadlines)` defines it together with the
//! host, from the same value (#931 design §2.8, proposal A2).

use alloc::boxed::Box;
use core::time::Duration;

#[cfg(test)]
#[path = "deadline_timer_test.rs"]
mod tests;

/// A job a deadline timer runs once: a delivery that a decision hands back,
/// or what stops a decision that has not run.
pub type DeadlineJob = Box<dyn FnOnce() + Send>;

/// What a deadline timer runs at the deadline: it only decides, and hands
/// back the delivery to run elsewhere, if any.
pub type DeadlineDecision = Box<dyn FnOnce() -> Option<DeadlineJob> + Send>;

/// A timer that runs a decision at a deadline in real time, and runs what the
/// decision hands back elsewhere.
///
/// `define_execution_host!(Host, deadlines)` links the host's implementation;
/// the kernel reaches it through [`deadline_timer`].
pub trait DeadlineTimer: Send + Sync {
  /// Runs `decide` once, `delay` from now, in real time, in the timer's own
  /// context, and returns what stops it if it has not run yet.
  ///
  /// `decide` only decides: it calls no user code and does not wait long.
  /// When it hands back a delivery, the timer runs that outside its own
  /// context, where it may call user code, so a delivery that blocks does
  /// not delay another deadline. Under degraded OS thread-exhaustion
  /// conditions where no delivery worker exists and spawning one fails, an
  /// implementation may fall back to draining queued deliveries inline on
  /// the timer thread so deliveries are not permanently stranded; while that
  /// fallback runs, subsequent deadlines wait until the inline delivery
  /// returns.
  ///
  /// Stopping and running exclude each other: a stop that comes first means
  /// neither `decide` nor a delivery runs, and a stop after `decide` ran does
  /// nothing. A delay too long for the timer's clock never comes.
  ///
  /// The timer drops `decide` as soon as it cannot run any more: a stop that
  /// comes first drops it before it returns, and a delay that never comes
  /// drops it at once. `decide` keeps an ask alive, and an ask that got its
  /// reply is released by the stop and not at its deadline. The drop runs
  /// outside the timer's own lock, since it may release what an ask holds.
  /// The returned job should name the decision and not hold it: an ask keeps
  /// the job, so a job that holds the decision keeps a dropped ask alive until
  /// its deadline is run or stopped.
  /// Dropping the returned job stops nothing.
  fn schedule_after(&self, delay: Duration, decide: DeadlineDecision) -> DeadlineJob;
}

extern "Rust" {
  // The name carries the version of this crate, as the execution host's
  // does. `the_deadline_link_name_carries_the_crate_version` keeps the two in
  // step. The value pairs the timer with the marker of the invocation of
  // `define_execution_host!` that defined it.
  #[link_name = "__fraktor_actor_port_deadline_timer_v0_2_0"]
  fn linked_deadline_timer() -> (&'static u8, &'static dyn DeadlineTimer);
}

/// Returns the deadline timer the final binary links.
///
/// The invocation `define_execution_host!(Host, deadlines)` defines it; with
/// none, a binary that calls this does not link.
///
/// # Panics
///
/// Panics when the timer and the execution host the binary links come from
/// two invocations of `define_execution_host!`. A binary in which two crates
/// define the host can link either one without an error (#999); the marker
/// each invocation gives both of its symbols tells the two apart.
///
/// It is `#[inline]`, as [`execution_host`](crate::execution_host) is, so that
/// the reference to the deadline symbol is compiled only into the crates that
/// call it, not into this crate's own objects.
#[inline]
#[must_use]
pub fn deadline_timer() -> &'static dyn DeadlineTimer {
  // SAFETY: the symbol is defined only by `define_execution_host!`, which
  // gives it this signature under the same name.
  let (provider, timer) = unsafe { linked_deadline_timer() };
  assert!(
    core::ptr::eq(provider, crate::execution_host::execution_host_provider()),
    "the execution host and the deadline timer come from different invocations of `define_execution_host!`: more \
     than one crate of the binary defines the execution host"
  );
  timer
}
