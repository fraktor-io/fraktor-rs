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

//! A mutable doubly linked list whose nodes are addressed by id.

#![cfg_attr(not(test), deny(clippy::expect_used))]

use alloc::vec::Vec;

#[cfg(target_has_atomic = "64")]
use portable_atomic::{AtomicU64, Ordering};

#[cfg(not(target_has_atomic = "64"))]
use crate::kernel::id_allocator::IdAllocator;

use super::{DoubleLinkedListError, NodeId};
use crate::kernel::drop_one_by_one::DropOneByOne;

#[cfg(test)]
#[path = "double_linked_list_value_test.rs"]
mod tests;

// Numbers each list, so that the ids of one list never name a node of another.
use core::iter;
use core::mem;
#[cfg(target_has_atomic = "64")]
static NEXT_LIST: AtomicU64 = AtomicU64::new(0);

#[cfg(not(target_has_atomic = "64"))]
static NEXT_LIST: IdAllocator = IdAllocator::new(0);

/// A mutable, non-thread-safe doubly linked list.
///
/// Mirrors `org.apache.pekko.util.DoubleLinkedList`, the internal list that
/// Pekko's recency and frequency lists build on. Pekko's list is intrusive: the
/// caller's node type carries its own previous and next links, and the list is
/// built from the four functions that read and write them. Rust has no shape
/// that matches that one to one, so the port owns its values and keeps the
/// links itself. Inserting a value returns the [`NodeId`] of its node, and the
/// operations that take or return a node in Pekko take or return that id.
/// [`get`](Self::get) and [`get_mut`](Self::get_mut) reach a node's value, and [`get_previous`](Self::get_previous) and
/// [`get_next`](Self::get_next) stand for the link getters Pekko is built with.
///
/// The operations that may insert a new node take a closure that makes its
/// value, which runs only when the node is inserted, as Pekko's by-name
/// `newNode: => Node` is evaluated only then.
///
/// [`remove`](Self::remove) takes the node out of the list and returns its
/// value. Pekko keeps the unlinked node object, which the caller can insert
/// again; here the caller inserts the returned value again and gets a new id.
///
/// An id names a node of the list that returned it. The operations that take an
/// id return [`DoubleLinkedListError::NodeNotInList`] when it does not name a
/// node in this list (it was removed, or it came from another list), where
/// Pekko's list would follow the stale links of the node it was given. Nodes live in a generational arena indexed by slot,
/// so reaching a node takes constant time.
///
/// A list numbers its nodes from zero and never reuses a number. An insertion
/// that would need a 2^64th number panics instead of wrapping around and
/// overwriting a live node.
pub(crate) struct DoubleLinkedList<A> {
  arena: NodeArena<A>,
  first: Option<NodeId>,
  last: Option<NodeId>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct SlotIndex(usize);

enum Slot<A> {
  Occupied(Node<A>),
  Vacant,
}

struct Node<A> {
  id: NodeId,
  value: A,
  previous: Option<SlotIndex>,
  next: Option<SlotIndex>,
}

struct NodeArena<A> {
  slots: DropOneByOne<Vec<Slot<A>>>,
  free_slots: Vec<usize>,
  list: u64,
  next_id: u64,
}

impl<A> NodeArena<A> {
  const fn new(list: u64) -> Self {
    Self { slots: DropOneByOne(Vec::new()), free_slots: Vec::new(), list, next_id: 0 }
  }

  fn locate(&self, id: NodeId) -> Option<SlotIndex> {
    if id.list() != self.list {
      return None;
    }
    let index = id.slot();
    match self.slots.get(index) {
      | Some(Slot::Occupied(entry)) if entry.id == id => Some(SlotIndex(index)),
      | _ => None,
    }
  }

  fn slot(&self, slot: SlotIndex) -> Option<&Node<A>> {
    match self.slots.get(slot.0) {
      | Some(Slot::Occupied(entry)) => Some(entry),
      | _ => None,
    }
  }

  fn slot_mut(&mut self, slot: SlotIndex) -> Option<&mut Node<A>> {
    match self.slots.get_mut(slot.0) {
      | Some(Slot::Occupied(entry)) => Some(entry),
      | _ => None,
    }
  }

  fn slot_id(&self, slot: SlotIndex) -> Option<NodeId> {
    self.slot(slot).map(|entry| entry.id)
  }

  fn get(&self, id: NodeId) -> Option<&Node<A>> {
    let slot = self.locate(id)?;
    self.slot(slot)
  }

  fn get_mut(&mut self, id: NodeId) -> Option<&mut Node<A>> {
    let slot = self.locate(id)?;
    self.slot_mut(slot)
  }

  fn allocate(&mut self, value: A) -> (SlotIndex, NodeId) {
    let Some(next_id) = self.next_id.checked_add(1) else {
      panic!("a list allocates fewer than 2^64 nodes: {}", u64::MAX);
    };
    let node_number = self.next_id;
    self.next_id = next_id;
    let index = self.free_slots.pop().unwrap_or(self.slots.len());
    let id = NodeId::new(self.list, node_number, index);
    let node = Node { id, value, previous: None, next: None };
    if index == self.slots.len() {
      self.slots.push(Slot::Occupied(node));
    } else if let Some(slot) = self.slots.get_mut(index) {
      *slot = Slot::Occupied(node);
    }
    (SlotIndex(index), id)
  }

  fn take(&mut self, id: NodeId) -> Option<Node<A>> {
    if id.list() != self.list {
      return None;
    }
    let index = id.slot();
    let slot = self.slots.get_mut(index)?;
    match slot {
      | Slot::Occupied(entry) if entry.id == id => {
        let Slot::Occupied(node) = mem::replace(slot, Slot::Vacant) else {
          return None;
        };
        self.free_slots.push(index);
        Some(node)
      },
      | _ => None,
    }
  }

  fn release_all(&mut self) {
    self.slots = DropOneByOne(Vec::new());
    self.free_slots = Vec::new();
  }
}

impl<A> DoubleLinkedList<A> {
  /// Creates an empty list.
  ///
  /// # Panics
  ///
  /// Panics when 2^64 - 1 lists have already been created, so that two lists
  /// never share a number.
  #[must_use]
  pub(crate) fn new() -> Self {
    #[cfg(target_has_atomic = "64")]
    let Ok(list) = NEXT_LIST.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |list| list.checked_add(1)) else {
      panic!("fewer than 2^64 lists are created: {}", u64::MAX);
    };
    #[cfg(not(target_has_atomic = "64"))]
    let list = NEXT_LIST.next_list();
    Self { arena: NodeArena::new(list), first: None, last: None }
  }

  /// Returns whether the list has no nodes.
  #[must_use]
  pub(crate) const fn is_empty(&self) -> bool {
    self.first.is_none()
  }

  /// Returns the first node, if any.
  #[must_use]
  pub(crate) const fn get_first(&self) -> Option<NodeId> {
    self.first
  }

  /// Returns the last node, if any.
  #[must_use]
  pub(crate) const fn get_last(&self) -> Option<NodeId> {
    self.last
  }

  /// Returns the value of `node`, or `None` when `node` is not in this list.
  #[must_use]
  pub(crate) fn get(&self, node: NodeId) -> Option<&A> {
    self.arena.get(node).map(|entry| &entry.value)
  }

  /// Returns the value of `node` mutably, or `None` when `node` is not in this
  /// list.
  pub(crate) fn get_mut(&mut self, node: NodeId) -> Option<&mut A> {
    self.arena.get_mut(node).map(|entry| &mut entry.value)
  }

  /// Returns the node before `node`, if any.
  ///
  /// # Errors
  ///
  /// Returns [`DoubleLinkedListError::NodeNotInList`] when `node` is not in
  /// this list.
  pub(crate) fn get_previous(&self, node: NodeId) -> Result<Option<NodeId>, DoubleLinkedListError> {
    let entry = self.arena.get(node).ok_or(DoubleLinkedListError::NodeNotInList)?;
    Ok(entry.previous.and_then(|slot| self.arena.slot_id(slot)))
  }

  /// Returns the node after `node`, if any.
  ///
  /// # Errors
  ///
  /// Returns [`DoubleLinkedListError::NodeNotInList`] when `node` is not in
  /// this list.
  pub(crate) fn get_next(&self, node: NodeId) -> Result<Option<NodeId>, DoubleLinkedListError> {
    let entry = self.arena.get(node).ok_or(DoubleLinkedListError::NodeNotInList)?;
    Ok(entry.next.and_then(|slot| self.arena.slot_id(slot)))
  }

  /// Inserts `value` at the front and returns its node.
  pub(crate) fn prepend(&mut self, value: A) -> NodeId {
    let (slot, id) = self.arena.allocate(value);
    let next = self.first.and_then(|first| self.arena.locate(first));
    self.insert_before(slot, next);
    id
  }

  /// Inserts `value` at the back and returns its node.
  pub(crate) fn append(&mut self, value: A) -> NodeId {
    let (slot, id) = self.arena.allocate(value);
    let previous = self.last.and_then(|last| self.arena.locate(last));
    self.insert_after(previous, slot);
    id
  }

  /// Takes `node` out of the list and returns its value.
  ///
  /// # Errors
  ///
  /// Returns [`DoubleLinkedListError::NodeNotInList`] when `node` is not in
  /// this list.
  pub(crate) fn remove(&mut self, node: NodeId) -> Result<A, DoubleLinkedListError> {
    let removed = self.arena.take(node).ok_or(DoubleLinkedListError::NodeNotInList)?;
    self.detach_neighbors(removed.previous, removed.next);
    if self.is_empty() {
      self.arena.release_all();
    }
    Ok(removed.value)
  }

  /// Moves `node` to the front and returns it. A node already at the front
  /// stays where it is.
  ///
  /// # Errors
  ///
  /// Returns [`DoubleLinkedListError::NodeNotInList`] when `node` is not in
  /// this list.
  pub(crate) fn move_to_front(&mut self, node: NodeId) -> Result<NodeId, DoubleLinkedListError> {
    if self.first != Some(node) {
      let slot = self.require_slot(node)?;
      self.unlink(slot);
      let next = self.first.and_then(|first| self.arena.locate(first));
      self.insert_before(slot, next);
    }
    Ok(node)
  }

  /// Moves `node` to the back and returns it. A node already at the back stays
  /// where it is.
  ///
  /// # Errors
  ///
  /// Returns [`DoubleLinkedListError::NodeNotInList`] when `node` is not in
  /// this list.
  pub(crate) fn move_to_back(&mut self, node: NodeId) -> Result<NodeId, DoubleLinkedListError> {
    if self.last != Some(node) {
      let slot = self.require_slot(node)?;
      self.unlink(slot);
      let previous = self.last.and_then(|last| self.arena.locate(last));
      self.insert_after(previous, slot);
    }
    Ok(node)
  }

  /// Returns the first node when its value passes `check`, and otherwise
  /// inserts the value `new_value` makes at the front and returns its node.
  pub(crate) fn get_first_or_else_prepend(
    &mut self,
    check: impl FnOnce(&A) -> bool,
    new_value: impl FnOnce() -> A,
  ) -> NodeId {
    match self.first {
      | Some(first) if self.arena.get(first).is_some_and(|entry| check(&entry.value)) => first,
      | _ => self.prepend(new_value()),
    }
  }

  /// Returns the last node when its value passes `check`, and otherwise inserts
  /// the value `new_value` makes at the back and returns its node.
  pub(crate) fn get_last_or_else_append(
    &mut self,
    check: impl FnOnce(&A) -> bool,
    new_value: impl FnOnce() -> A,
  ) -> NodeId {
    match self.last {
      | Some(last) if self.arena.get(last).is_some_and(|entry| check(&entry.value)) => last,
      | _ => self.append(new_value()),
    }
  }

  /// Returns the node after `node` when its value passes `check`, and otherwise
  /// inserts the value `new_value` makes right after `node` and returns its
  /// node.
  ///
  /// # Errors
  ///
  /// Returns [`DoubleLinkedListError::NodeNotInList`] when `node` is not in
  /// this list.
  pub(crate) fn get_next_or_else_insert(
    &mut self,
    node: NodeId,
    check: impl FnOnce(&A) -> bool,
    new_value: impl FnOnce() -> A,
  ) -> Result<NodeId, DoubleLinkedListError> {
    let slot = self.require_slot(node)?;
    Ok(self.get_next_or_else_insert_slot(slot, check, new_value))
  }

  /// Returns the node before `node` when its value passes `check`, and
  /// otherwise inserts the value `new_value` makes right before `node` and
  /// returns its node.
  ///
  /// # Errors
  ///
  /// Returns [`DoubleLinkedListError::NodeNotInList`] when `node` is not in
  /// this list.
  pub(crate) fn get_previous_or_else_insert(
    &mut self,
    node: NodeId,
    check: impl FnOnce(&A) -> bool,
    new_value: impl FnOnce() -> A,
  ) -> Result<NodeId, DoubleLinkedListError> {
    let slot = self.require_slot(node)?;
    Ok(self.get_previous_or_else_insert_slot(slot, check, new_value))
  }

  /// Walks forward from `node` while the next value passes `is_before`, then
  /// does [`get_next_or_else_insert`](Self::get_next_or_else_insert) from the
  /// node it stopped at.
  ///
  /// # Errors
  ///
  /// Returns [`DoubleLinkedListError::NodeNotInList`] when `node` is not in
  /// this list.
  pub(crate) fn find_next_or_else_insert(
    &mut self,
    node: NodeId,
    is_before: impl FnMut(&A) -> bool,
    check: impl FnOnce(&A) -> bool,
    new_value: impl FnOnce() -> A,
  ) -> Result<NodeId, DoubleLinkedListError> {
    let start = self.shift_while(node, |entry| entry.next, is_before)?;
    Ok(self.get_next_or_else_insert_slot(start, check, new_value))
  }

  /// Walks backward from `node` while the previous value passes `is_after`,
  /// then does [`get_previous_or_else_insert`](Self::get_previous_or_else_insert)
  /// from the node it stopped at.
  ///
  /// # Errors
  ///
  /// Returns [`DoubleLinkedListError::NodeNotInList`] when `node` is not in
  /// this list.
  pub(crate) fn find_previous_or_else_insert(
    &mut self,
    node: NodeId,
    is_after: impl FnMut(&A) -> bool,
    check: impl FnOnce(&A) -> bool,
    new_value: impl FnOnce() -> A,
  ) -> Result<NodeId, DoubleLinkedListError> {
    let start = self.shift_while(node, |entry| entry.previous, is_after)?;
    Ok(self.get_previous_or_else_insert_slot(start, check, new_value))
  }

  /// Iterates the nodes from the first to the last.
  pub(crate) fn forward_iter(&self) -> impl Iterator<Item = NodeId> + '_ {
    iter::successors(self.first.and_then(|first| self.arena.locate(first)), |slot| {
      self.arena.slot(*slot).and_then(|entry| entry.next)
    })
    .filter_map(|slot| self.arena.slot_id(slot))
  }

  /// Iterates the nodes from the last to the first.
  pub(crate) fn backward_iter(&self) -> impl Iterator<Item = NodeId> + '_ {
    iter::successors(self.last.and_then(|last| self.arena.locate(last)), |slot| {
      self.arena.slot(*slot).and_then(|entry| entry.previous)
    })
    .filter_map(|slot| self.arena.slot_id(slot))
  }

  fn require_slot(&self, node: NodeId) -> Result<SlotIndex, DoubleLinkedListError> {
    self.arena.locate(node).ok_or(DoubleLinkedListError::NodeNotInList)
  }

  fn get_next_or_else_insert_slot(
    &mut self,
    slot: SlotIndex,
    check: impl FnOnce(&A) -> bool,
    new_value: impl FnOnce() -> A,
  ) -> NodeId {
    if let Some(next_entry) = self.arena.slot(slot).and_then(|entry| entry.next).and_then(|next| self.arena.slot(next))
    {
      if check(&next_entry.value) {
        return next_entry.id;
      }
    }
    let (inserted, id) = self.arena.allocate(new_value());
    self.insert_after(Some(slot), inserted);
    id
  }

  fn get_previous_or_else_insert_slot(
    &mut self,
    slot: SlotIndex,
    check: impl FnOnce(&A) -> bool,
    new_value: impl FnOnce() -> A,
  ) -> NodeId {
    if let Some(previous_entry) =
      self.arena.slot(slot).and_then(|entry| entry.previous).and_then(|previous| self.arena.slot(previous))
    {
      if check(&previous_entry.value) {
        return previous_entry.id;
      }
    }
    let (inserted, id) = self.arena.allocate(new_value());
    self.insert_before(inserted, Some(slot));
    id
  }

  fn insert_before(&mut self, slot: SlotIndex, next: Option<SlotIndex>) {
    let previous = next.and_then(|next_slot| self.arena.slot(next_slot)).and_then(|entry| entry.previous);
    self.link(previous, slot, next);
  }

  fn insert_after(&mut self, previous: Option<SlotIndex>, slot: SlotIndex) {
    let next = previous.and_then(|previous_slot| self.arena.slot(previous_slot)).and_then(|entry| entry.next);
    self.link(previous, slot, next);
  }

  fn link(&mut self, previous: Option<SlotIndex>, slot: SlotIndex, next: Option<SlotIndex>) {
    let slot_id = self.arena.slot_id(slot);
    if let Some(entry) = self.arena.slot_mut(slot) {
      entry.previous = previous;
      entry.next = next;
    }
    match previous {
      | Some(previous_slot) => {
        if let Some(entry) = self.arena.slot_mut(previous_slot) {
          entry.next = Some(slot);
        }
      },
      | None => self.first = slot_id,
    }
    match next {
      | Some(next_slot) => {
        if let Some(entry) = self.arena.slot_mut(next_slot) {
          entry.previous = Some(slot);
        }
      },
      | None => self.last = slot_id,
    }
  }

  fn unlink(&mut self, slot: SlotIndex) {
    let Some(entry) = self.arena.slot_mut(slot) else {
      return;
    };
    let previous = entry.previous.take();
    let next = entry.next.take();
    self.detach_neighbors(previous, next);
  }

  fn detach_neighbors(&mut self, previous: Option<SlotIndex>, next: Option<SlotIndex>) {
    let previous_id = previous.and_then(|slot| self.arena.slot_id(slot));
    let next_id = next.and_then(|slot| self.arena.slot_id(slot));
    match previous {
      | Some(previous_slot) => {
        if let Some(entry) = self.arena.slot_mut(previous_slot) {
          entry.next = next;
        }
      },
      | None => self.first = next_id,
    }
    match next {
      | Some(next_slot) => {
        if let Some(entry) = self.arena.slot_mut(next_slot) {
          entry.previous = previous;
        }
      },
      | None => self.last = previous_id,
    }
  }

  fn shift_while(
    &self,
    start: NodeId,
    shift: impl Fn(&Node<A>) -> Option<SlotIndex>,
    mut check: impl FnMut(&A) -> bool,
  ) -> Result<SlotIndex, DoubleLinkedListError> {
    let mut current = self.require_slot(start)?;
    while let Some(peek) = self.arena.slot(current).and_then(&shift) {
      let Some(peek_entry) = self.arena.slot(peek) else {
        break;
      };
      if !check(&peek_entry.value) {
        break;
      }
      current = peek;
    }
    Ok(current)
  }
}

impl<A> Default for DoubleLinkedList<A> {
  fn default() -> Self {
    Self::new()
  }
}
