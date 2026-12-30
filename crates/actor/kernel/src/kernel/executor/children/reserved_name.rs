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

//! RAII guard for a child name reserved in a parent's [`super::ChildrenHub`].

use super::{ChildRecord, ChildrenHub};
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::sync::Arc;

/// The name a parent keeps for a child while the child is being created.
///
/// Mirrors Pekko's `Children.reserveChild` / `unreserveChild`
/// (`actor/dungeon/Children.scala:159-167, 316-348`): dropping an uncommitted
/// reservation frees the name automatically.
pub(crate) struct ReservedName {
  hub: Arc<ChildrenHub>,
  path: ActorPath,
  used: bool,
}

impl ReservedName {
  pub(super) fn new(hub: Arc<ChildrenHub>, path: ActorPath) -> Self {
    Self { hub, path, used: false }
  }

  /// Returns the path of the child that owns this reservation.
  pub(crate) fn path(&self) -> &ActorPath {
    &self.path
  }

  /// Returns the parent [`ChildrenHub`] holding this reservation.
  pub(in super::super) fn hub(&self) -> &Arc<ChildrenHub> {
    &self.hub
  }

  /// Puts the child of `record` under this name, where others find it from now on
  /// (`dungeon/Children.scala:169-179`).
  ///
  /// # Panics
  ///
  /// Panics when the parent has ended since the name was reserved.
  pub(in super::super) fn init_child(self, record: ChildRecord) {
    let refused = self.hub.state.with(|state| state.commit_reservation(self.path.name(), record, true));
    assert!(refused.is_none(), "the parent of {} has ended", self.path);
    self.mark_used();
  }

  /// Marks this reservation as committed so dropping it does not unreserve the name.
  pub(in super::super) fn mark_used(mut self) {
    self.used = true;
  }
}

impl Drop for ReservedName {
  fn drop(&mut self) {
    if !self.used {
      self.hub.unreserve_child(self.path.name());
    }
  }
}
