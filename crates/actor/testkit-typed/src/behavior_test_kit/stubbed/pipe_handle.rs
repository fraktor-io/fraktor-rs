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

//! Weak handle to a [`StubbedPipePoller`] kept by `StubbedActorContext`.

use std::sync::{Arc, Weak};

use super::pipe_poller::StubbedPipePoller;

/// Weak handle releasing a pending piped future when the stubbed context drops.
#[derive(Clone)]
pub(crate) struct StubbedPipeHandle {
  poller: Weak<StubbedPipePoller>,
}

impl StubbedPipeHandle {
  pub(crate) fn new(poller: &Arc<StubbedPipePoller>) -> Self {
    Self { poller: Arc::downgrade(poller) }
  }

  pub(crate) fn release(&self) {
    if let Some(poller) = self.poller.upgrade() {
      poller.release();
    }
  }

  pub(crate) fn is_held(&self) -> bool {
    self.poller.strong_count() > 0
  }
}
