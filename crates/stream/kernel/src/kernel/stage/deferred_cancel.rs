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

//! Inlet cancellation deferred by `CancellationStrategy.AfterDelay` (`GraphStage.scala:775-789`).

use fraktor_stream_kernel_domain::lifecycle::DelayedCancellation;

use crate::kernel::error::StreamError;

/// One inlet whose cancellation waits for the `AfterDelay` timer.
pub(crate) struct DeferredCancel {
  inlet: usize,
  cause: Option<StreamError>,
  state: DelayedCancellation,
}

impl DeferredCancel {
  pub(crate) fn new(inlet: usize, cause: Option<StreamError>) -> Self {
    Self { inlet, cause, state: DelayedCancellation::new().schedule() }
  }

  pub(crate) const fn inlet(&self) -> usize {
    self.inlet
  }

  pub(crate) const fn is_pending(&self) -> bool {
    self.state.pending
  }

  pub(crate) fn mark_terminated(&mut self) {
    self.state = self.state.on_terminal();
  }

  /// Fires the timer and returns the cause to cancel with when the deferred cancellation must run.
  pub(crate) fn fire(&mut self) -> Option<Option<StreamError>> {
    let (next, fire) = self.state.on_timer();
    self.state = next;
    if fire {
      Some(self.cause.take())
    } else {
      None
    }
  }
}
