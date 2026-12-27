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

//! How many remote references a watcher or a watched actor holds.

use portable_atomic::{AtomicUsize, Ordering};

use crate::kernel::actor::actor_ref::ActorRef;

/// The number of remote references in `watching` and `watchedBy` of one actor.
///
/// Pekko looks through both tables before and after a change
/// (`dungeon/DeathWatch.scala:242-264`). Here a change counts itself, under the same lock as
/// the table it changes, so that no reader finds it between the two.
///
/// The accesses are `Relaxed`: the lock of the
/// [`AddressTerminatedTopic`](crate::kernel::event::AddressTerminatedTopic) orders them.
pub(crate) struct RemoteReferences(AtomicUsize);

impl RemoteReferences {
  pub(crate) const fn new() -> Self {
    Self(AtomicUsize::new(0))
  }

  /// Counts `reference`, which a table has taken in, if it is remote.
  pub(crate) fn add(&self, reference: &ActorRef) {
    if !reference.is_local() {
      self.0.fetch_add(1, Ordering::Relaxed);
    }
  }

  /// Takes back what [`add`](Self::add) did for `reference`, which has left its table.
  pub(crate) fn remove(&self, reference: &ActorRef) {
    if !reference.is_local() {
      self.0.fetch_sub(1, Ordering::Relaxed);
    }
  }

  pub(crate) fn is_any(&self) -> bool {
    self.0.load(Ordering::Relaxed) != 0
  }
}
