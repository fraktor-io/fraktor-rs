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

//! What the dead letter listener knows of the coordinated shutdown of its system.

use crate::kernel::{
  actor::actor_system::{coordinated_shutdown::CoordinatedShutdown, WeakActorSystem},
  sync::{Arc, Weak},
};

/// The coordinated shutdown the dead letter listener looks at, and what it learned from it.
///
/// Mirrors `coordinatedShutdown` and `shutdownTerminatesSystem` of Pekko's
/// `DeadLetterListener` (`DeadLetterListener.scala:47-54`): the extension is looked up at the
/// first question, and the answer for a started run is kept, because its reason never changes.
/// The handle is weak, so the listener does not keep the extension of its system alive.
#[derive(Default)]
pub(crate) struct DeadLetterShutdownRun {
  coordinated: Option<Weak<CoordinatedShutdown>>,
  terminates: Option<bool>,
}

impl DeadLetterShutdownRun {
  /// Returns whether the shutdown run that has started ends `system`, or `None` before the first
  /// run (`DeadLetterListener.scala:186-197`).
  pub(crate) fn terminates(&mut self, system: impl FnOnce() -> WeakActorSystem) -> Option<bool> {
    if self.terminates.is_none() {
      self.terminates = self.coordinated(system)?.started_run_terminates_system();
    }
    self.terminates
  }

  fn coordinated(&mut self, system: impl FnOnce() -> WeakActorSystem) -> Option<Arc<CoordinatedShutdown>> {
    if let Some(known) = self.coordinated.as_ref().and_then(Weak::upgrade) {
      return Some(known);
    }
    let found = system().coordinated_shutdown()?;
    self.coordinated = Some(Arc::downgrade(&found));
    Some(found)
  }
}
