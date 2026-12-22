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

//! Releases a poller's piped futures if the poller actor is torn down without
//! running `post_stop`.

use alloc::sync::Arc;

use spin::Mutex;

use crate::internal::adapter::pipe::PipeHandles;

/// Held by the poller actor's `Props` factory so that handles outlive a
/// restart, while an abrupt system teardown or unstarted-actor abort that
/// skips `post_stop` still releases every registered future and drops any
/// parked runs on the teardown stack.
pub(crate) struct PipeHandlesReleaseGuard {
  handles: Arc<Mutex<PipeHandles>>,
}

impl PipeHandlesReleaseGuard {
  /// Wraps `handles` for the poller actor's `Props` closure.
  pub(crate) const fn new(handles: Arc<Mutex<PipeHandles>>) -> Self {
    Self { handles }
  }

  /// Returns a clone of the shared handle registry for a new actor instance.
  pub(crate) fn handles(&self) -> Arc<Mutex<PipeHandles>> {
    Arc::clone(&self.handles)
  }
}

impl Drop for PipeHandlesReleaseGuard {
  fn drop(&mut self) {
    if let Some(payload) = PipeHandles::release_all(&self.handles) {
      PipeHandles::discard(payload);
    }
  }
}
