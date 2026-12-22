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

//! A handle on the future of a pipe, which its system releases when it stops.

use alloc::sync::{Arc, Weak};

use crate::internal::context::PipePoller;

/// A handle on the future that a `pipe_to_self` polls, which the system
/// that polls it keeps so as to release the future when it stops.
///
/// Pekko drops nothing when its system terminates: a future that never
/// completes is collected with the callback `pipeToSelf` registered on it
/// (`ActorContextImpl.scala:280-283`). A Rust future is released when it is
/// dropped, and a source that keeps its waker would keep it after the
/// system that polls it is gone, so the system releases it on its own
/// thread as it stops, and no later wake releases it on the stack of the
/// code that wakes it. The handle does not keep the future.
#[derive(Clone)]
pub struct PipeHandle {
  poller: Weak<PipePoller>,
}

impl PipeHandle {
  pub(crate) fn new(poller: &Arc<PipePoller>) -> Self {
    Self { poller: Arc::downgrade(poller) }
  }

  /// Releases the future unless it is done, here or, if it is being polled,
  /// where its poll ends; a later wake of it hands nothing over.
  pub fn release(&self) {
    if let Some(poller) = self.poller.upgrade() {
      poller.stop();
    }
  }

  /// Returns whether something still holds the poller of the future, so
  /// that the future may still need a release.
  pub fn is_held(&self) -> bool {
    self.poller.strong_count() > 0
  }
}
