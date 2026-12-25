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

//! Mutable state of one parent's children container.

use alloc::collections::btree_map::Entry;
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec;
use alloc::vec::Vec;
use core::mem;

use super::{ChildRecord, ChildStats, ReserveError, WaitReason};
use crate::kernel::actor::actor_path::{ActorPath, ElementName};
use crate::kernel::actor::actor_ref::{ActorRef, ParentCell, SingleChild, UidSelector};
use crate::kernel::actor::supervision::SupervisorStrategy;
use crate::kernel::executor::executor_value::ActorKey;

#[cfg(test)]
#[path = "container_test.rs"]
mod tests;

/// Result of removing a child from [`ChildrenState`]: the removed record,
/// the completed wait reason if the last dying child left, and any remaining
/// entries cleared when transitioning to `TerminatedChildrenContainer`.
pub(super) type RemovedChildEntry = (ChildRecord, Option<WaitReason>, Vec<ChildStats>);

/// Mutable state owned by one parent's [`super::ChildrenHub`].
///
/// Mirrors Pekko's `ChildrenContainer` hierarchy (`NormalChildrenContainer`,
/// `TerminatingChildrenContainer`, `TerminatedChildrenContainer` in
/// `actor/dungeon/ChildrenContainer.scala:34-226`) together with the parent's
/// `SupervisorStrategy` and per-parent `FunctionRef` map (`Children.scala:37-46`).
#[derive(Default)]
pub(in super::super) struct ChildrenState {
  /// The strategy this parent applies to its children, or `None` until the
  /// parent entry has been opened or registered.
  pub(in super::super) strategy: Option<SupervisorStrategy>,
  /// Named children and pending name reservations, sorted by element name as
  /// Pekko's `TreeMap[String, ChildStats]` (`ChildrenContainer.scala:120`).
  by_name: BTreeMap<ElementName, ChildStats>,
  /// Count of visible `ChildStats::Child` entries (excludes reservations).
  live_children: usize,
  /// Count of installed children (`Child` + `Reserved(Some)`). Excludes
  /// unclaimed reservations (`Reserved(None)`), which a stopping parent does
  /// not wait for.
  installed_children: usize,
  /// Started children asked to stop that have not terminated yet (Pekko's
  /// `toDie` set on `TerminatingChildrenContainer`).
  dying: BTreeSet<ActorKey>,
  /// Why this parent is waiting for dying children, if any.
  waiting: Option<WaitReason>,
  /// Whether this parent has completed termination (`TerminatedChildrenContainer`).
  pub(super) terminated: bool,
  /// Function references attached to this parent, oldest first per name.
  function_refs: BTreeMap<ElementName, Vec<ActorRef>>,
  /// Whether `finishTerminate` has closed function reference registration.
  function_ref_registration_closed: bool,
}

impl ChildrenState {
  /// Creates state initialized with `strategy` (used by built-in guardians).
  pub(super) fn with_strategy(strategy: SupervisorStrategy) -> Self {
    Self { strategy: Some(strategy), ..Self::default() }
  }

  /// Returns whether this parent has entered termination (`WaitReason::Termination`)
  /// or has finished terminating.
  pub(in super::super) fn is_terminating(&self) -> bool {
    self.terminated || matches!(self.waiting, Some(WaitReason::Termination))
  }

  /// Returns whether this parent has completed termination (`TerminatedChildrenContainer`).
  pub(in super::super) fn is_terminated_final(&self) -> bool {
    self.terminated
  }

  /// Returns whether this parent is waiting for children for any reason.
  pub(super) fn is_waiting(&self) -> bool {
    self.waiting.is_some()
  }

  /// Returns whether this parent waits in `Creation` or `Recreation`
  /// (`Children.scala:203-206`, `ChildrenContainer.scala:58-60`).
  pub(super) fn waits_for_children(&self) -> bool {
    matches!(self.waiting, Some(WaitReason::Creation | WaitReason::Recreation(_)))
  }

  /// Returns whether a child or pending reservation holds `name`.
  pub(super) fn has_name(&self, name: &str) -> bool {
    self.by_name.contains_key(name)
  }

  /// Returns whether any visible cell child is currently registered.
  pub(super) fn has_cell_children(&self) -> bool {
    self.live_children > 0
  }

  /// Returns whether any installed child or live function reference (excluding
  /// `ignore_ref`, e.g. `deadLetters`) remains in this container.
  pub(super) fn has_branch_entries(&self, ignore_ref: Option<&ActorRef>) -> bool {
    if self.installed_children > 0 {
      return true;
    }
    self.function_refs.values().flatten().any(|reference| ignore_ref != Some(reference))
  }

  /// Returns whether `child` is installed in this parent's table by handle key.
  pub(super) fn holds(&self, child: &ActorRef) -> bool {
    self.record_of(child).is_some()
  }

  /// Returns the supervision record of `child`, if installed.
  pub(super) fn record_of(&self, child: &ActorRef) -> Option<&ChildRecord> {
    self.by_name.get(child.path().name())?.record().filter(|record| record.child.key() == child.key())
  }

  /// Returns a mutable reference to the supervision record of `child`, if installed.
  pub(super) fn record_of_mut(&mut self, child: &ActorRef) -> Option<&mut ChildRecord> {
    self.by_name.get_mut(child.path().name())?.record_mut().filter(|record| record.child.key() == child.key())
  }

  /// Returns the visible child at `name`, hiding pending reservations.
  pub(super) fn visible_child(&self, name: &str) -> Option<&ActorRef> {
    self.by_name.get(name)?.visible_child()
  }

  /// Returns an installed child at `name`, including one still noted inside
  /// its reservation before `initChild`.
  pub(super) fn installed_child(&self, name: &str) -> Option<&ActorRef> {
    self.by_name.get(name)?.record().map(|record| &record.child)
  }

  /// Returns all visible children in name order (`ChildrenContainer.scala:134-138`).
  pub(super) fn visible_children(&self) -> Vec<ActorRef> {
    self.by_name.values().filter_map(ChildStats::visible_child).cloned().collect()
  }

  /// Returns all installed children (visible and noted-in-reservation) in name order.
  pub(super) fn installed_children_list(&self) -> Vec<ActorRef> {
    self.by_name.values().filter_map(ChildStats::record).map(|record| record.child.clone()).collect()
  }

  /// Returns all installed children carrying an explicit `spawn_strategy`, in name order.
  pub(super) fn installed_spawned_children_list(&self) -> Vec<ActorRef> {
    self
      .by_name
      .values()
      .filter_map(ChildStats::record)
      .filter(|record| record.spawn_strategy.is_some())
      .map(|record| record.child.clone())
      .collect()
  }

  /// Returns all installed child handles whose keys are in `dying`, in name order.
  #[cfg(feature = "test-support")]
  pub(super) fn dying_children(&self) -> Vec<ActorRef> {
    self
      .by_name
      .values()
      .filter_map(ChildStats::record)
      .filter(|record| self.dying.contains(&record.child.key()))
      .map(|record| record.child.clone())
      .collect()
  }

  /// Reserves the name of `path` (`ChildrenContainer.scala:145-150, 185-190, 217`).
  pub(super) fn reserve(&mut self, path: ActorPath) -> Result<ActorPath, ReserveError> {
    if self.is_terminating() {
      return Err(ReserveError::Terminating);
    }
    let key = ElementName::of(path.clone());
    if self.by_name.contains_key(&key) {
      return Err(ReserveError::NameTaken(path));
    }
    self.by_name.insert(key, ChildStats::Reserved(None));
    Ok(path)
  }

  /// Releases an unclaimed reservation at `name` (`Children.scala:164-167`).
  pub(super) fn unreserve(&mut self, name: &str) -> Option<ChildStats> {
    if self.by_name.get(name).is_some_and(ChildStats::is_unclaimed) {
      self.by_name.remove(name)
    } else {
      None
    }
  }

  /// Commits `record` into its unclaimed reservation at `name`, making it
  /// immediately visible when `is_ready` is true or keeping it noted inside
  /// the reservation otherwise. Returns `Some(record)` if refused so the
  /// caller drops it outside the lock.
  pub(in super::super) fn commit_reservation(
    &mut self,
    name: &str,
    record: ChildRecord,
    is_ready: bool,
  ) -> Option<ChildRecord> {
    if self.terminated {
      return Some(record);
    }
    let Some(slot) = self.by_name.get_mut(name) else {
      return Some(record);
    };
    if !slot.is_unclaimed() {
      return Some(record);
    }
    *slot = if is_ready {
      self.live_children += 1;
      ChildStats::Child(record)
    } else {
      ChildStats::Reserved(Some(record))
    };
    self.installed_children += 1;
    None
  }

  /// Promotes a noted reservation for `child` to a visible child (`Children.scala:169-179`).
  /// Idempotent: does nothing if `child` is already visible, removed, or replaced.
  pub(super) fn init_child(&mut self, child: &ActorRef) -> bool {
    let Some(slot) = self.by_name.get_mut(child.path().name()) else {
      return false;
    };
    let matches_reserved = matches!(slot, ChildStats::Reserved(Some(record)) if record.child.key() == child.key());
    if !matches_reserved {
      return false;
    }
    let previous = mem::replace(slot, ChildStats::Reserved(None));
    if let Some(record) = previous.into_record() {
      *slot = ChildStats::Child(record);
      self.live_children += 1;
      return true;
    }
    false
  }

  /// Promotes a reserved child or confirms an already-visible child with the
  /// same identity (`ActorCell.scala:714`, `Children.scala:169-179`). Returns
  /// `false` when `child` is unregistered or replaced by another UID (#2651).
  pub(super) fn init_or_has_child(&mut self, child: &ActorRef) -> bool {
    if self.init_child(child) {
      return true;
    }
    matches!(
      self.by_name.get(child.path().name()),
      Some(ChildStats::Child(record)) if record.child.key() == child.key()
    )
  }

  /// Inserts a visible child directly without a prior reservation (used only
  /// for built-in system startup actors).
  pub(super) fn insert_direct(&mut self, record: ChildRecord) -> Option<ChildStats> {
    let key = ElementName::of(record.child.path());
    let displaced = self.by_name.insert(key, ChildStats::Child(record));
    self.live_children += 1;
    self.installed_children += 1;
    if let Some(prev) = &displaced {
      if prev.visible_child().is_some() {
        self.live_children -= 1;
      }
      if prev.record().is_some() {
        self.installed_children -= 1;
      }
    }
    displaced
  }

  /// Marks `child` as dying if it is installed (`Children.scala:192-194`).
  pub(super) fn mark_dying(&mut self, child: &ActorRef) {
    if self.holds(child) {
      self.dying.insert(child.key());
    }
  }

  /// Records `dying` children and transitions the wait reason to `reason`,
  /// matching Pekko's `setChildrenTerminationReason` (`Children.scala:179-185`):
  /// `TerminatedChildrenContainer` (`self.terminated`) is final and cannot be
  /// overwritten, whereas `TerminatingChildrenContainer` accepts a new reason
  /// (for example `faultCreate` replacing `Termination` with `Creation` when
  /// `Recreate` reaches a stopping failed-start actor, `FaultHandling.scala:92-97,166`).
  /// Returns any unused or displaced wait reason to drop outside the lock.
  pub(super) fn wait_for_children(&mut self, reason: WaitReason, dying: &[ActorRef]) -> Option<WaitReason> {
    if self.terminated {
      return Some(reason);
    }
    if matches!(reason, WaitReason::Termination) || !dying.is_empty() || !self.dying.is_empty() {
      self.dying.extend(dying.iter().map(ActorRef::key));
      self.waiting.replace(reason)
    } else {
      Some(reason)
    }
  }

  /// Sets the wait reason to `reason` when `dying` is non-empty and the
  /// container is not already `TerminatedChildrenContainer`
  /// (`Children.scala:179-185`), returning `(waits, displaced)` so `displaced`
  /// is dropped outside the lock.
  pub(super) fn wait_if_dying(&mut self, reason: WaitReason) -> (bool, Option<WaitReason>) {
    if self.terminated || self.dying.is_empty() {
      return (false, Some(reason));
    }
    (true, self.waiting.replace(reason))
  }

  /// Removes `child` from the container (`Children.scala:182-190`).
  /// Transitions to `TerminatedChildrenContainer` when `waiting` was
  /// `WaitReason::Termination` and `dying` becomes empty
  /// (`ChildrenContainer.scala:177-180`). Returns `(record, ended_wait_reason,
  /// cleared_entries)` when `child` was present; the caller drops and cleans
  /// up all returned values outside the lock.
  pub(super) fn remove_child(&mut self, child: &ActorRef) -> Option<RemovedChildEntry> {
    let key = ElementName::of(child.path());
    let matches =
      self.by_name.get(&key).and_then(ChildStats::record).is_some_and(|record| record.child.key() == child.key());
    if !matches {
      return None;
    }
    let removed = self.by_name.remove(&key)?;
    if removed.visible_child().is_some() {
      self.live_children -= 1;
    }
    self.installed_children -= 1;
    let record = removed.into_record()?;
    self.dying.remove(&child.key());
    if !self.dying.is_empty() {
      return Some((record, None, Vec::new()));
    }
    let ended = self.waiting.take();
    let leftovers = if matches!(&ended, Some(WaitReason::Termination)) {
      self.terminated = true;
      self.live_children = 0;
      self.installed_children = 0;
      mem::take(&mut self.by_name).into_values().collect()
    } else {
      Vec::new()
    };
    Some((record, ended, leftovers))
  }

  /// Picks a single child by `name` and `requested` uid, preferring visible
  /// cell children over function references (`Children.scala:230-243`).
  pub(super) fn get_single_child(
    &self,
    parent_is_current: bool,
    name: &str,
    requested: UidSelector,
  ) -> Option<ActorRef> {
    let parent_cell = ParentCell::from_current(parent_is_current && !self.terminated);
    let cell = self.by_name.get(name).and_then(ChildStats::visible_child);
    let function_ref = self.function_refs.get(name).and_then(|list| list.first());
    match SingleChild::pick_from(
      parent_cell,
      cell.map(ActorRef::actor_uid),
      function_ref.map(ActorRef::actor_uid),
      requested,
    ) {
      | SingleChild::Cell => cell.cloned(),
      | SingleChild::FunctionRef => function_ref.cloned(),
      | SingleChild::Nobody => None,
    }
  }

  /// Registers `reference` under its path name if registration is still open.
  pub(super) fn add_function_ref(&mut self, reference: ActorRef) -> Result<(), ActorRef> {
    if self.function_ref_registration_closed {
      return Err(reference);
    }
    let key = ElementName::of(reference.path());
    match self.function_refs.entry(key) {
      | Entry::Vacant(slot) => {
        slot.insert(vec![reference]);
      },
      | Entry::Occupied(mut slot) => slot.get_mut().push(reference),
    }
    Ok(())
  }

  /// Returns whether `reference` is registered among this parent's function references.
  pub(super) fn contains_function_ref(&self, reference: &ActorRef) -> bool {
    self
      .function_refs
      .get(reference.path().name())
      .is_some_and(|list| list.iter().any(|held| held.key() == reference.key()))
  }

  /// Removes `reference` from this parent's function references, returning the
  /// removed handle to drop outside the lock.
  pub(super) fn remove_function_ref(&mut self, reference: &ActorRef) -> Option<ActorRef> {
    let key = ElementName::of(reference.path());
    let Entry::Occupied(mut slot) = self.function_refs.entry(key) else {
      return None;
    };
    let list = slot.get_mut();
    let index = list.iter().position(|held| held.key() == reference.key())?;
    let removed = list.remove(index);
    if list.is_empty() {
      slot.remove();
    }
    Some(removed)
  }

  /// Closes function reference registration and returns a snapshot of all
  /// currently registered function references (`Children.scala:115-120`).
  pub(super) fn close_and_snapshot_function_refs(&mut self) -> Vec<ActorRef> {
    self.function_ref_registration_closed = true;
    self.function_refs.values().flatten().cloned().collect()
  }

  /// Returns a snapshot of all currently registered function references.
  pub(super) fn snapshot_function_refs(&self) -> Vec<ActorRef> {
    self.function_refs.values().flatten().cloned().collect()
  }

  /// Returns whether function reference registration is closed.
  pub(super) fn is_function_ref_registration_closed(&self) -> bool {
    self.function_ref_registration_closed
  }

  /// Transitions this container to `TerminatedChildrenContainer`, clearing and
  /// returning every owned record, strategy, wait reason, and function ref so
  /// the caller drops them outside the lock.
  pub(super) fn clear_on_terminate(
    &mut self,
  ) -> (Option<SupervisorStrategy>, Option<WaitReason>, Vec<ChildStats>, Vec<ActorRef>) {
    self.terminated = true;
    self.function_ref_registration_closed = true;
    self.live_children = 0;
    self.installed_children = 0;
    self.dying.clear();
    let strategy = self.strategy.take();
    let waiting = self.waiting.take();
    let children: Vec<ChildStats> = mem::take(&mut self.by_name).into_values().collect();
    let function_refs: Vec<ActorRef> = mem::take(&mut self.function_refs).into_values().flatten().collect();
    (strategy, waiting, children, function_refs)
  }
}
