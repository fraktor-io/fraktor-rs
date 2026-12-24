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

//! Test-only inspection helpers for [`FunctionRefState`].

use super::FunctionRefState;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::executor::SharedTables;

impl FunctionRefState {
  /// Returns whether an outside `ActorSystem::watch` watches `target`.
  pub(in super::super::super) fn is_watching_outside(&self, target: &ActorRef) -> bool {
    self
      .watch
      .with(|state| state.outside_watching.iter().any(|watched| SharedTables::same_watch_target(watched, target)))
  }

  /// Returns whether `watcher` is currently listed in `watched_by` (for tests).
  pub(in super::super::super) fn is_watched_by(&self, watcher: &ActorRef) -> bool {
    self.watch.with(|state| state.watched_by.iter().any(|(_, listed)| listed == watcher))
  }
}
