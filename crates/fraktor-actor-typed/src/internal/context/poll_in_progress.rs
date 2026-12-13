// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A poll of a piped future in progress.

use crate::internal::context::PipePoller;

/// A poll in progress, which stops the poller if the poll unwinds instead of
/// ending, so that a future a panicking poll dropped leaves no poller
/// polling.
pub(crate) struct PollInProgress<'a> {
  poller: &'a PipePoller,
  ended: bool,
}

impl<'a> PollInProgress<'a> {
  /// Starts watching a poll of `poller`.
  pub(crate) const fn new(poller: &'a PipePoller) -> Self {
    Self { poller, ended: false }
  }

  /// Ends the poll normally.
  pub(crate) fn end(mut self) {
    self.ended = true;
  }
}

impl Drop for PollInProgress<'_> {
  fn drop(&mut self) {
    if !self.ended {
      self.poller.stop();
    }
  }
}
