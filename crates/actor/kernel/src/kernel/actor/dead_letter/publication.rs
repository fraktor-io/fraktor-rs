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
use crate::kernel::{executor::SharedTables, message::Message, sync::Arc};

/// An event that waits for its turn in the trampoline.
///
/// The trampoline may run it behind another publication, when the send has returned, or may drop it
/// without a run, when a subscriber before it panics. So it owns what finds the system, and drops the
/// event as an `UntakenMessage` does: a panic stays inside, also while another one unwinds.
pub(super) struct Publication {
  event: Option<Message>,
  stream: Arc<LetterStream>,
}

impl Publication {
  /// Holds `event` for the subscribers of `stream`.
  pub(super) const fn new(event: Message, stream: Arc<LetterStream>) -> Self {
    Self { event: Some(event), stream }
  }

  /// Hands the event, which was made from an `E`, to its subscribers, and lends it to `then`.
  pub(super) fn run<E: Any>(self, then: impl FnOnce(&Message)) {
    if let Some(event) = &self.event {
      self.stream.deliver::<E>(event);
      then(event);
    }
  }
}

impl Drop for Publication {
  fn drop(&mut self) {
    if let Some(event) = self.event.take() {
      SharedTables::drop_untaken(event, || self.stream.system_tables());
    }
  }
}
