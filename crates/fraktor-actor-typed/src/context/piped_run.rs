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

//! A run of the poller of a piped future, handed to a later turn.

use alloc::sync::Arc;

use crate::internal::context::PipePoller;

/// One run of the poller of a future that `pipe_to_self` sends to its
/// actor.
///
/// A wake never polls the future on the waker's stack: it hands a run to
/// the context, which runs it on a later turn with [`run`](Self::run). A
/// run dropped without running releases the future, as nothing else will
/// poll it.
pub struct PipedRun {
  poller: Option<Arc<PipePoller>>,
}

impl PipedRun {
  pub(crate) const fn new(poller: Arc<PipePoller>) -> Self {
    Self { poller: Some(poller) }
  }

  /// Polls the piped future at most once, if this run is still the one
  /// handed over.
  pub fn run(mut self) {
    if let Some(poller) = self.poller.take() {
      poller.run();
    }
  }

  /// Returns whether a run of the same poller is being handed over, on this
  /// stack or another.
  pub(crate) fn is_handing_over(&self) -> bool {
    self.poller.as_ref().is_some_and(|poller| poller.is_handing_over())
  }
}

impl Drop for PipedRun {
  fn drop(&mut self) {
    if let Some(poller) = self.poller.take() {
      poller.drop_run();
    }
  }
}
