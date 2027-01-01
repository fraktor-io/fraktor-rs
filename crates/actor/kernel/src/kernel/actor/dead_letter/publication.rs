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

//! A dead letter event on its way to the subscribers.

use core::any::Any;

use super::letter_stream::LetterStream;
use crate::kernel::{dispatch::DispatchFailureReporting, executor::SharedTables, message::Message, sync::Arc};

#[cfg(test)]
#[path = "publication_test.rs"]
mod tests;

/// An event that waits for its turn in the trampoline.
///
/// The trampoline may run it behind another publication, when the send has returned, or may drop it
/// without a run, when a subscriber before it panics. So it owns what finds the system, and drops the
/// event as an `UntakenMessage` does: a panic stays inside, also while another one unwinds.
///
/// A subscriber may have raised it while it was told of a failure. That report is over when the event
/// gets its turn, but the event still belongs to it, as in Pekko, which publishes it at once
/// (`AbstractDispatcher.scala:93-102`). Otherwise a reader of the log that answers each failed drop
/// with one more such letter would never let the sender go on.
pub(super) struct Publication {
  event: Option<Message>,
  stream: Arc<LetterStream>,
  /// Whether the context that made it was publishing a failure.
  in_report: bool,
}

impl Publication {
  /// Holds `event` for the subscribers of `stream`.
  pub(super) fn new(event: Message, stream: Arc<LetterStream>) -> Self {
    let in_report = DispatchFailureReporting::is_reporting(|| stream.context());
    Self { event: Some(event), stream, in_report }
  }

  /// Hands the event, which was made from an `E`, to its subscribers, and lends it to `then`.
  pub(super) fn run<E: Any>(self, then: impl FnOnce(&Message)) {
    if let Some(event) = &self.event {
      self.within_its_report(|| {
        self.stream.deliver::<E>(event);
        then(event);
      });
    }
  }

  /// Runs `work` inside the report that the event belongs to, if there is one.
  fn within_its_report(&self, work: impl FnOnce()) {
    if self.in_report {
      DispatchFailureReporting::resume_with(self.stream.context(), work);
    } else {
      work();
    }
  }
}

impl Drop for Publication {
  fn drop(&mut self) {
    if let Some(event) = self.event.take() {
      self.within_its_report(|| SharedTables::drop_untaken(event, || self.stream.system_tables()));
    }
  }
}
