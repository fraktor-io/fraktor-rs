// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2021-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A mutable recency list whose values move up through segments as they are
//! updated again.

use alloc::{collections::BTreeMap, vec::Vec};
use core::time::Duration;

use super::SegmentedRecencyListError;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::sync::Arc;
use crate::kernel::user_value::UserValue;
use fraktor_actor_port::Clock;

#[cfg(test)]
#[path = "segmented_recency_list_value_test.rs"]
mod tests;

/// Orders values by recency within segments, for segmented least recently
/// used eviction.
///
/// Mirrors `org.apache.pekko.util.SegmentedRecencyList`. Level 0 is the
/// probationary segment and the higher levels are protected. A new value
/// enters level 0. Updating a held value promotes it one level, or moves it to
/// the most recent end of the highest level. A level that grows over its limit
/// demotes its least recent values to the level below. Each segment orders its
/// values from the least to the most recently placed.
///
/// With a clock, the list also stamps every update and keeps the overall
/// recency across all segments, so that values not updated within a window
/// can be removed from every segment at once.
///
/// Pekko pairs doubly linked lists with a hash map. The kernel has no hash
/// map, so the port keeps each order in a map keyed by a placement sequence
/// number and looks values up in an ordered map, as
/// [`RecencyList`](crate::kernel::collections::recency_list::RecencyList) does. Values
/// therefore need `Ord` instead of a hash. Each placement, lookup and removal
/// takes logarithmic time, so an operation that demotes or removes `k` values
/// takes `O(k log n)` instead of Pekko's `O(k)`.
pub(crate) struct SegmentedRecencyList<A> {
  limits: SegmentLimits,
  segments: Vec<DropOneByOne<BTreeMap<u64, A>>>,
  nodes: DropOneByOne<BTreeMap<A, Node>>,
  overall: Option<OverallRecency<A>>,
  next_sequence: u64,
}

#[derive(Clone, Copy)]
struct Node {
  level: usize,
  sequence: u64,
  overall_sequence: u64,
}

// The limit of each segment, from the probationary level 0 up, with their
// total. A list always has at least one segment. The total saturates at
// `usize::MAX`, which no list can exceed.
struct SegmentLimits {
  per_level: Vec<usize>,
  total: usize,
}

impl SegmentLimits {
  fn new(limits: &[usize]) -> Result<Self, SegmentedRecencyListError> {
    if limits.is_empty() {
      return Err(SegmentedRecencyListError::NoSegment);
    }
    let total = limits.iter().fold(0usize, |total, limit| total.saturating_add(*limit));
    Ok(Self { per_level: limits.to_vec(), total })
  }

  fn segment_count(&self) -> usize {
    self.per_level.len()
  }

  fn of(&self, level: usize) -> usize {
    self.per_level[level]
  }

  fn total(&self) -> usize {
    self.total
  }

  fn excess_over_total(&self, len: usize) -> usize {
    len.saturating_sub(self.total)
  }
}

struct OverallRecency<A> {
  clock: Arc<dyn Clock>,
  by_recency: DropOneByOne<BTreeMap<u64, Stamped<A>>>,
}

struct Stamped<A> {
  value: A,
  timestamp: Duration,
}

impl<A: Ord + Clone> SegmentedRecencyList<A> {
  /// Creates an empty list with one segment per limit and no overall recency.
  ///
  /// # Errors
  ///
  /// Returns [`SegmentedRecencyListError::NoSegment`] if `limits` is empty.
  pub(crate) fn empty(limits: &[usize]) -> Result<Self, SegmentedRecencyListError> {
    Self::new(limits, None)
  }

  /// Creates an empty list with one segment per limit. With a clock, the list
  /// also keeps the overall recency across segments.
  ///
  /// # Errors
  ///
  /// Returns [`SegmentedRecencyListError::NoSegment`] if `limits` is empty.
  pub(crate) fn new(limits: &[usize], clock: Option<Arc<dyn Clock>>) -> Result<Self, SegmentedRecencyListError> {
    let limits = SegmentLimits::new(limits)?;
    Ok(Self {
      segments: (0..limits.segment_count()).map(|_| DropOneByOne::default()).collect(),
      limits,
      nodes: DropOneByOne::default(),
      overall: clock.map(|clock| OverallRecency { clock, by_recency: DropOneByOne::default() }),
      next_sequence: 0,
    })
  }

  /// Returns the number of values in all segments.
  pub(crate) fn len(&self) -> usize {
    self.nodes.len()
  }

  /// Returns whether the list holds no values.
  pub(crate) fn is_empty(&self) -> bool {
    self.nodes.is_empty()
  }

  /// Returns the number of values in the segment at `level`.
  ///
  /// # Panics
  ///
  /// Panics if `level` is not a segment of this list.
  pub(crate) fn len_of(&self, level: usize) -> usize {
    self.segments[level].len()
  }

  /// Returns whether the list holds the given value.
  pub(crate) fn contains(&self, value: &A) -> bool {
    self.nodes.contains_key(value)
  }

  /// Iterates the values of the segment at `level` from the least to the most
  /// recent.
  ///
  /// # Panics
  ///
  /// Panics if `level` is not a segment of this list.
  pub(crate) fn least_to_most_recent_of(&self, level: usize) -> impl Iterator<Item = &A> {
    self.segments[level].values()
  }

  /// Adds the value to the probationary segment, or promotes it if the list
  /// already holds it.
  ///
  /// When the list already holds an equal value, it keeps the value it holds
  /// and only moves it, as Pekko keeps the existing node.
  pub(crate) fn update(&mut self, value: A) -> &mut Self {
    match self.nodes.get(&value).copied() {
      | Some(node) => self.promote(&UserValue::new(value), node),
      | None => self.insert(value),
    }
    self
  }

  /// Removes the least recent values over the total limit and returns them
  /// from the least recent on.
  ///
  /// The protected segments first demote what they hold over their own
  /// limits, from the highest level down, so the removed values all come from
  /// the probationary segment.
  pub(crate) fn remove_least_recent_over_limit(&mut self) -> Vec<A> {
    if self.len() <= self.limits.total() {
      return Vec::new();
    }
    for level in (1..self.segments.len()).rev() {
      self.adjust(level);
    }
    let excess = self.limits.excess_over_total(self.len());
    let sequences: Vec<u64> = self.segments[0].keys().take(excess).copied().collect();
    let mut removed = Vec::with_capacity(sequences.len());
    for sequence in sequences {
      removed.extend(self.remove_placed(0, sequence));
    }
    removed
  }

  /// Removes the values, from any segment, last updated earlier than
  /// `duration` before now and returns them from the least recent on. A value
  /// updated exactly `duration` before now stays, and a window that reaches
  /// before the clock's epoch keeps every value.
  ///
  /// # Errors
  ///
  /// Returns [`SegmentedRecencyListError::OverallRecencyNotEnabled`] if the
  /// list was created without a clock, as Pekko throws when overall recency is
  /// not enabled.
  pub(crate) fn remove_overall_least_recent_outside(
    &mut self,
    duration: Duration,
  ) -> Result<Vec<A>, SegmentedRecencyListError> {
    let overall = self.overall.as_ref().ok_or(SegmentedRecencyListError::OverallRecencyNotEnabled)?;
    let Some(earliest_kept) = overall.clock.monotonic().checked_sub(duration) else {
      return Ok(Vec::new());
    };
    let expired: Vec<Node> = overall
      .by_recency
      .values()
      .take_while(|stamped| stamped.timestamp < earliest_kept)
      .filter_map(|stamped| self.nodes.get(&stamped.value).copied())
      .collect();
    let mut removed = Vec::with_capacity(expired.len());
    for node in expired {
      removed.extend(self.remove_placed(node.level, node.sequence));
    }
    Ok(removed)
  }

  /// Replaces the segment limits. The list applies them on the next removal
  /// over the limit.
  ///
  /// # Errors
  ///
  /// Returns [`SegmentedRecencyListError::NoSegment`] if `limits` is empty, and
  /// [`SegmentedRecencyListError::SegmentCountChanged`] if it does not have one
  /// limit per segment. The list then keeps its limits.
  pub(crate) fn update_limits(&mut self, limits: &[usize]) -> Result<(), SegmentedRecencyListError> {
    let limits = SegmentLimits::new(limits)?;
    if limits.segment_count() != self.segments.len() {
      return Err(SegmentedRecencyListError::SegmentCountChanged {
        segments: self.segments.len(),
        limits: limits.segment_count(),
      });
    }
    self.limits = limits;
    Ok(())
  }

  fn take_sequence(&mut self) -> u64 {
    let sequence = self.next_sequence;
    self.next_sequence += 1;
    sequence
  }

  fn place(&mut self, level: usize, value: A) -> u64 {
    let sequence = self.take_sequence();
    self.segments[level].insert(sequence, value);
    sequence
  }

  fn stamp(&mut self, value: A) -> u64 {
    let sequence = self.take_sequence();
    if let Some(overall) = &mut self.overall {
      let timestamp = overall.clock.monotonic();
      overall.by_recency.insert(sequence, Stamped { value, timestamp });
    }
    sequence
  }

  fn insert(&mut self, value: A) {
    let sequence = self.place(0, value.clone());
    let overall_sequence = self.stamp(value.clone());
    self.nodes.insert(value, Node { level: 0, sequence, overall_sequence });
  }

  fn promote(&mut self, value: &A, node: Node) {
    let Some(held) = self.segments[node.level].remove(&node.sequence) else {
      return;
    };
    let highest = self.segments.len() - 1;
    let level = if node.level == highest { highest } else { node.level + 1 };
    let sequence = self.place(level, held);
    self.set_placement(value, level, sequence);
    if level != node.level {
      self.adjust(level);
    }
    let held = self.overall.as_mut().and_then(|overall| overall.by_recency.remove(&node.overall_sequence));
    if let Some(stamped) = held {
      let overall_sequence = self.stamp(stamped.value);
      if let Some(node) = self.nodes.get_mut(value) {
        node.overall_sequence = overall_sequence;
      }
    }
  }

  fn adjust(&mut self, level: usize) {
    let excess = self.segments[level].len().saturating_sub(self.limits.of(level));
    let sequences: Vec<u64> = self.segments[level].keys().take(excess).copied().collect();
    for sequence in sequences {
      self.demote(level, sequence);
    }
  }

  fn demote(&mut self, level: usize, sequence: u64) {
    let Some(value) = self.segments[level].remove(&sequence) else {
      return;
    };
    let key = UserValue::new(value.clone());
    let sequence = self.place(level - 1, value);
    self.set_placement(&key, level - 1, sequence);
  }

  fn set_placement(&mut self, value: &A, level: usize, sequence: u64) {
    if let Some(node) = self.nodes.get_mut(value) {
      node.level = level;
      node.sequence = sequence;
    }
  }

  fn remove_placed(&mut self, level: usize, sequence: u64) -> Option<A> {
    let value = self.segments[level].remove(&sequence)?;
    // The caller gets this value, and no panic of the copies.
    let copy = DropOneByOne(self.nodes.remove_entry(&value));
    if let (Some((_, node)), Some(overall)) = (&*copy, &mut self.overall) {
      drop(DropOneByOne(overall.by_recency.remove(&node.overall_sequence)));
    }
    Some(value)
  }
}
