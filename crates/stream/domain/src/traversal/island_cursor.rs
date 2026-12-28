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

//! Pure island slot accounting (`PhasedFusingActorMaterializer.scala:241-278`).

/// Slot offset cursor for a single active island during phased materialization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IslandCursor {
  /// Unique identifier of this island.
  pub island_id: u32,
  /// Global slot offset where this island was entered.
  pub global_base: u32,
  /// Total slots consumed by nested child islands that must be skipped in this island.
  pub skipped_slots: u32,
}

impl IslandCursor {
  /// Creates an island cursor starting at `global_base` with zero skipped slots.
  #[must_use]
  pub const fn new(island_id: u32, global_base: u32) -> Self {
    Self { island_id, global_base, skipped_slots: 0 }
  }

  /// Computes the local inlet slot index (`global_offset - global_base - skipped_slots`)
  /// (`PhasedFusingActorMaterializer.scala:278`).
  #[must_use]
  pub const fn local_in_slot(self, global_offset: u32) -> Option<u32> {
    match global_offset.checked_sub(self.global_base) {
      | Some(rel) => rel.checked_sub(self.skipped_slots),
      | None => None,
    }
  }

  /// Updates a parent island cursor when exiting a child island that consumed
  /// `child_consumed` global slots (`PhasedFusingActorMaterializer.scala:260-273`).
  #[must_use]
  pub const fn exit_to_parent(self, child_consumed: u32) -> Option<Self> {
    match self.skipped_slots.checked_add(child_consumed) {
      | Some(skipped_slots) => Some(Self { island_id: self.island_id, global_base: self.global_base, skipped_slots }),
      | None => None,
    }
  }
}
