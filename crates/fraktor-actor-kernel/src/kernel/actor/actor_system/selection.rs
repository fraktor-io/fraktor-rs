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

//! The entries of an actor system that select actors by path.

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_selection::ActorSelection;
use crate::kernel::actor::actor_system::actor_system_value::ActorSystem;
use crate::kernel::executor::Executor;

impl ActorSystem {
  /// Returns a selection that resolves `path` when a message is delivered.
  ///
  /// Mirrors `ActorSystem.actorSelection`. The selection captures the
  /// shard boundary, so it never borrows the executor when it sends.
  pub fn actor_selection(&self, path: &ActorPath) -> ActorSelection {
    Executor::lend(&self.executor, |executor| executor.actor_selection(path.clone()))
  }

  /// Returns a selection for the string `path`.
  ///
  /// Mirrors `ActorSystem.actorSelection(path: String)`: a path starting
  /// with `/`, the empty path and any other relative path are all anchored at
  /// the root guardian, an absolute path at the root guardian of its address,
  /// and a malformed path selects dead letters.
  pub fn actor_selection_from_string(&self, path: &str) -> ActorSelection {
    Executor::lend(&self.executor, |executor| executor.actor_selection_from_string(executor.root_guardian(), path))
  }
}
