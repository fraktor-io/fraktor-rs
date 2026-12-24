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

//! What the callback of a replay has seen.

use core::{cell::RefCell, sync::atomic::Ordering};

use fraktor_actor_kernel::kernel::{
  actor::supervision::ActorError,
  sync::{LendCell, SharedU64},
};

/// The number of events that a plugin has handed over, and why the replay cannot
/// go on. The plugin may hand them over on any thread.
pub(super) struct Recovered {
  events: SharedU64,
  failure: LendCell<RefCell<Option<ActorError>>>,
}

impl Recovered {
  pub(super) const fn new() -> Self {
    Self { events: SharedU64::new(0), failure: LendCell::new(RefCell::new(None)) }
  }

  pub(super) fn count_event(&self) {
    self.events.fetch_add(1, Ordering::Relaxed);
  }

  pub(super) fn events(&self) -> u64 {
    self.events.load(Ordering::Acquire)
  }

  pub(super) fn fail(&self, cause: ActorError) {
    if let Some(failure) = self.failure.lend() {
      failure.replace(Some(cause));
    }
  }

  pub(super) fn take_failure(&self) -> Option<ActorError> {
    self.failure.lend().and_then(|failure| failure.take())
  }
}
