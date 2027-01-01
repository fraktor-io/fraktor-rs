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

//! The guarded report of a dispatch failure to the event stream.

use alloc::vec::Vec;
use core::any::Any;

use portable_atomic::{AtomicUsize, Ordering};

use crate::kernel::actor::logging::{
  std_out::{StandardOutLogger, StdOutLogger},
  LogEvent,
};
use crate::kernel::event::EventStream;
use crate::kernel::sync::StaticLockCell;

#[cfg(test)]
#[path = "dispatch_failure_reporting_test.rs"]
mod tests;

/// The value that names no execution context, under the contract of
/// `ExecutionHost::context_id` and `ShardBoundary::reentry_context_id`.
const NO_CONTEXT: usize = usize::MAX;

/// The execution contexts publishing a report right now.
static REPORTING: StaticLockCell<Vec<usize>> =
  StaticLockCell::new_static("DispatchFailureReporting::reporting", Vec::new());

/// The length of [`REPORTING`], for a question that must not take its lock.
///
/// A context finds its own entry counted: it wrote the number itself, or a later one that counts it too.
static REPORTS: AtomicUsize = AtomicUsize::new(0);

/// Reports dispatch failures without re-entering dispatch.
///
/// Mirrors `org.apache.pekko.dispatch.DispatchFailureReporting`
/// (`AbstractDispatcher.scala`, Pekko v2.0.0). Publishing a report hands it
/// to the event stream's subscribers, whose delivery can fail and report
/// again on the same call stack. The outermost report of a context goes to
/// the event stream; a report made while that publish is still in flight
/// goes to the standard output, which has no mailbox and so cannot re-enter
/// dispatch (apache/pekko#3613).
///
/// The guard is per execution context and shared by every event stream, so
/// a nested report on another stream is diverted too. A context that cannot
/// be named (neither the execution host nor the stream's boundary names
/// one, or the one named is `usize::MAX`) publishes every report, as the
/// guard cannot tell its nesting.
///
/// On a host that names contexts (the standard library names each thread),
/// every stream reads the same name for a context. On a host that does not,
/// the name comes from each stream's boundary, and two boundaries may name
/// one context differently: a nested report on a stream of another boundary
/// is then published once, and the report nested in that one goes to the
/// standard output, so the nesting still ends.
pub struct DispatchFailureReporting;

impl DispatchFailureReporting {
  /// Publishes `event` to `event_stream`, or writes it to the standard
  /// output when the caller's context is already publishing a report.
  ///
  /// The guard is released when the publish ends, also when a subscriber
  /// panics, so the next report of the context reaches the stream again.
  pub fn report<E>(event_stream: &EventStream, event: E)
  where
    E: LogEvent + Any + Send + Sync,
  {
    Self::report_from(event_stream.context(), event_stream, event);
  }

  /// Reports `event` as a report made on `context`.
  fn report_from<E>(context: Option<usize>, event_stream: &EventStream, event: E)
  where
    E: LogEvent + Any + Send + Sync,
  {
    Self::report_with(context, event, |event| event_stream.publish(event));
  }

  /// Hands `event`, a report made on `context`, to `publish`, or writes it to
  /// the standard output when that context is already publishing a report.
  ///
  /// The guard holds until `publish` returns or unwinds, whatever it calls
  /// besides an event stream.
  pub(crate) fn report_with<E: LogEvent>(context: Option<usize>, event: E, publish: impl FnOnce(E)) {
    let Some(context) = context.filter(|context| *context != NO_CONTEXT) else {
      publish(event);
      return;
    };
    match Publishing::enter(context) {
      | Some(_publishing) => publish(event),
      | None => StandardOutLogger.print(&event),
    }
  }

  /// Returns whether the context that `context` names is publishing a report.
  ///
  /// `context` is asked only while some context does, so the answer costs one read otherwise.
  pub(crate) fn is_reporting(context: impl FnOnce() -> Option<usize>) -> bool {
    REPORTS.load(Ordering::Relaxed) != 0
      && context().is_some_and(|context| REPORTING.with(|reporting| reporting.contains(&context)))
  }

  /// Runs `work` as a part of a report that `context` has made.
  ///
  /// In Pekko a subscriber finishes all of its work inside the report. What it has put off here, such as
  /// a dead letter that waits for its turn, runs when the report is over. It takes the guard again, so that
  /// its failures go to the standard output, and not to the subscriber that would put off the next one.
  pub(crate) fn resume_with(context: Option<usize>, work: impl FnOnce()) {
    let _publishing = context.filter(|context| *context != NO_CONTEXT).and_then(Publishing::enter);
    work();
  }
}

/// The mark of a context publishing a report, removed when dropped.
struct Publishing {
  context: usize,
}

impl Publishing {
  fn enter(context: usize) -> Option<Self> {
    let entered = REPORTING.with(|reporting| {
      if reporting.contains(&context) {
        return false;
      }
      reporting.push(context);
      REPORTS.store(reporting.len(), Ordering::Relaxed);
      true
    });
    entered.then(|| Self { context })
  }
}

impl Drop for Publishing {
  fn drop(&mut self) {
    REPORTING.with(|reporting| {
      if let Some(at) = reporting.iter().position(|context| *context == self.context) {
        reporting.swap_remove(at);
      }
      REPORTS.store(reporting.len(), Ordering::Relaxed);
    });
  }
}
