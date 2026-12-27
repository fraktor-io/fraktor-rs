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

//! Phased materialization island slot tracker (`PhasedFusingActorMaterializer.scala:175-418`).

use alloc::{collections::BTreeMap, vec::Vec};

use fraktor_stream_kernel_domain::traversal::{IslandCursor, WireLocality};

use crate::kernel::error::StreamError;
use alloc::vec;

/// Tracks nested execution islands, local inlet slot assignment, and wire locality.
#[derive(Debug, Clone)]
pub struct IslandTracking {
  global_offset: u32,
  stack: Vec<IslandCursor>,
  slot_owners: BTreeMap<u32, u32>,
  local_slot_counts: BTreeMap<u32, u32>,
  wired_count: usize,
  last_wire_locality: Option<WireLocality>,
}

impl IslandTracking {
  /// Creates a root island tracker starting at global offset `0` on island `0`.
  #[must_use]
  pub fn new() -> Self {
    let stack = vec![IslandCursor::new(0, 0)];
    Self {
      global_offset: 0,
      stack,
      slot_owners: BTreeMap::new(),
      local_slot_counts: BTreeMap::new(),
      wired_count: 0,
      last_wire_locality: None,
    }
  }

  /// Returns the currently active island cursor.
  #[must_use]
  pub fn current_island(&self) -> IslandCursor {
    self.stack.last().copied().unwrap_or_else(|| IslandCursor::new(0, 0))
  }

  /// Returns the current global slot offset.
  #[must_use]
  pub const fn global_offset(&self) -> u32 {
    self.global_offset
  }

  /// Returns the current island nesting depth (0 = root island).
  #[must_use]
  pub fn nesting_depth(&self) -> usize {
    self.stack.len().saturating_sub(1)
  }

  /// Returns the total number of wired connections.
  #[must_use]
  pub const fn wired_count(&self) -> usize {
    self.wired_count
  }

  /// Returns the locality classification of the most recent `wire_out` call.
  #[must_use]
  pub const fn last_wire_locality(&self) -> Option<WireLocality> {
    self.last_wire_locality
  }

  /// Returns the number of local slots assigned to `island_id`.
  #[must_use]
  pub fn local_slot_count(&self, island_id: u32) -> u32 {
    self.local_slot_counts.get(&island_id).copied().unwrap_or(0)
  }

  /// Enters a nested child island at the current `global_offset`
  /// (`PhasedFusingActorMaterializer.scala:241-258`).
  pub fn enter_island(&mut self, island_id: u32) {
    self.stack.push(IslandCursor::new(island_id, self.global_offset));
  }

  /// Exits the current child island and adds its consumed slots to the parent's `skipped_slots`
  /// (`PhasedFusingActorMaterializer.scala:260-273`).
  ///
  /// # Errors
  /// Returns an error if there is no child island to exit or the parent's skipped slot count overflows.
  pub fn exit_island(&mut self) -> Result<IslandCursor, StreamError> {
    if self.stack.len() <= 1 {
      return Err(StreamError::from_message("cannot exit root island"));
    }
    let Some(child) = self.stack.pop() else {
      return Err(StreamError::from_message("island stack underflow"));
    };
    let consumed = self.global_offset.saturating_sub(child.global_base);
    if let Some(parent) = self.stack.last_mut() {
      *parent =
        parent.exit_to_parent(consumed).ok_or_else(|| StreamError::from_message("island skipped_slots overflow"))?;
    }
    Ok(child)
  }

  /// Assigns the next global inlet slot to the current island and returns its local slot index
  /// (`PhasedFusingActorMaterializer.scala:275-322`).
  ///
  /// # Errors
  /// Returns an error if the global offset precedes the next local slot.
  pub fn wire_in(&mut self) -> Result<u32, StreamError> {
    let cursor = self.current_island();
    let local_slot =
      cursor.local_in_slot(self.global_offset).ok_or_else(|| StreamError::from_message("local_in_slot underflow"))?;
    self.slot_owners.insert(self.global_offset, cursor.island_id);
    let count = self.local_slot_counts.entry(cursor.island_id).or_insert(0);
    *count = count.saturating_add(1);
    self.global_offset = self.global_offset.saturating_add(1);
    Ok(local_slot)
  }

  /// Wires an outlet in the current island to `target_global_slot` and returns `true` iff
  /// both endpoints belong to the same island and fuse directly.
  ///
  /// # Errors
  /// Returns an error if no island owns the target slot yet.
  pub fn wire_out_is_fused(&mut self, target_global_slot: u32) -> Result<bool, StreamError> {
    Ok(self.wire_out(target_global_slot)? == WireLocality::SameIslandFused)
  }

  /// Wires an outlet in the current island to a target global slot, classifying whether
  /// the connection fuses directly or requires an async boundary
  /// (`PhasedFusingActorMaterializer.scala:332-405`).
  ///
  /// # Errors
  /// Returns an error if no island owns the target slot yet.
  pub fn wire_out(&mut self, target_global_slot: u32) -> Result<WireLocality, StreamError> {
    self.wire_between(self.current_island().island_id, target_global_slot)
  }

  /// Wires an outlet of `src_island` to a target global slot that has been visited. A forward wire is
  /// resolved this way after the materializer has left the island of the outlet
  /// (`PhasedFusingActorMaterializer.scala:306-319`).
  pub(crate) fn wire_between(&mut self, src_island: u32, target_global_slot: u32) -> Result<WireLocality, StreamError> {
    let dst_island = self
      .slot_owners
      .get(&target_global_slot)
      .copied()
      .ok_or_else(|| StreamError::from_message("target slot has not been wired in"))?;
    let locality = WireLocality::classify(src_island, dst_island);
    self.wired_count += 1;
    self.last_wire_locality = Some(locality);
    Ok(locality)
  }
}

impl Default for IslandTracking {
  fn default() -> Self {
    Self::new()
  }
}
