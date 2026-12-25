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

//! Per-parent hub owning child reservations, child records, supervision
//! strategy, wait state, function references, and child-name counter.

use alloc::string::String;
use alloc::vec::Vec;
use core::time::Duration;

use fraktor_actor_kernel_domain::supervision::RetryLimit;
use fraktor_actor_port::sync::LockFactory;
use portable_atomic::{AtomicBool, Ordering};

use super::{ChildRecord, ChildStats, ChildrenState, ReserveError, ReservedName, WaitReason};
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::{ActorRef, UidSelector};
use crate::kernel::actor::supervision::SupervisorStrategy;
use crate::kernel::executor::child_names::ChildNames;
use crate::kernel::sync::{Arc, LockCell};

#[cfg(test)]
#[path = "hub_test.rs"]
mod tests;

/// Result of removing a child from [`ChildrenHub`]: the removed record,
/// the completed wait reason if the last dying child left, and any remaining
/// installed children detached on transition to `Terminated`.
pub(in super::super) type RemovedChild = (ChildRecord, Option<WaitReason>, Vec<ActorRef>);

/// Result of removing a child during `handle_child_terminated`, including the
/// parent's supervision strategy when its child-terminated hook must run.
pub(in super::super) type TerminatedChildRemoval =
  (ChildRecord, Option<WaitReason>, Option<SupervisorStrategy>, Vec<ActorRef>);

/// Values of a terminated parent that callers drop only after child teardown or
/// handoff completes (#2895): its own strategy, the spawn strategies of its
/// leftover children, and its pending wait reason. The own strategy stays out of
/// the vector, so the end of an actor without such children allocates nothing.
pub(in super::super) type DeferredDrops = (Option<SupervisorStrategy>, Vec<SupervisorStrategy>, Option<WaitReason>);

/// Result of [`ChildrenHub::clear_on_terminate`]: detached installed children,
/// detached function references, and the values to drop last.
pub(in super::super) type ClearedOnTerminate = (Vec<ActorRef>, Vec<ActorRef>, DeferredDrops);

/// Thread-safe per-parent container of children, supervision records, and
/// function references.
///
/// Attached directly to each actor (via [`super::ActorNode`]) and to each
/// built-in guardian (`/`, `/user`, `/system`). Every lock acquisition on
/// `state` is a pure leaf section: it never nests another `ChildrenHub` lock,
/// never takes `SharedTables::inner` or any `Mailbox::gate`, and always drops
/// removed values outside the lock.
pub(crate) struct ChildrenHub {
  child_names: ChildNames,
  hook_child_creation_refused: AtomicBool,
  pub(in super::super) state: LockCell<ChildrenState>,
}

impl ChildrenHub {
  /// Creates an empty parent container with no strategy opened yet.
  pub(crate) fn new(locks: &dyn LockFactory) -> Self {
    Self::with_names(locks, ChildNames::default(), ChildrenState::default())
  }

  /// Creates an empty parent container whose child-name counter starts after
  /// `taken` pre-named children (for pool router heads).
  pub(crate) fn new_after(locks: &dyn LockFactory, taken: usize) -> Self {
    Self::with_names(locks, ChildNames::after(taken), ChildrenState::default())
  }

  /// Creates a parent container initialized with `strategy` (for built-in
  /// guardians `/user` and `/system`).
  pub(crate) fn with_strategy(locks: &dyn LockFactory, strategy: SupervisorStrategy) -> Self {
    Self::with_names(locks, ChildNames::default(), ChildrenState::with_strategy(strategy))
  }

  fn with_names(locks: &dyn LockFactory, child_names: ChildNames, state: ChildrenState) -> Self {
    Self {
      child_names,
      hook_child_creation_refused: AtomicBool::new(false),
      state: LockCell::new(locks.new_lock(), "ChildrenHub::state", state),
    }
  }

  /// Returns the next generated name for an unnamed child (`$a`, `$b`, ...).
  pub(in super::super) fn next_child_name(&self) -> String {
    self.child_names.next_child()
  }

  /// Returns the next generated name for a function reference (`$$a`, ...).
  pub(in super::super) fn next_function_ref_name(&self) -> String {
    self.child_names.next_function_ref()
  }

  /// Records that a `child_terminated` hook attempted to create a child while
  /// this parent was terminating.
  pub(in super::super) fn note_hook_child_creation_refused(&self) {
    self.hook_child_creation_refused.store(true, Ordering::Release);
  }

  /// Replaces the hook-refused flag with `value`, returning its previous state.
  pub(in super::super) fn swap_hook_child_creation_refused(&self, value: bool) -> bool {
    self.hook_child_creation_refused.swap(value, Ordering::AcqRel)
  }

  /// Clears the hook-refused flag when this parent finishes terminating.
  pub(in super::super) fn clear_hook_child_creation_refused(&self) {
    self.hook_child_creation_refused.store(false, Ordering::Release);
  }

  /// Reserves the name of `path` on this parent (`Children.scala:159-162`).
  pub(in super::super) fn reserve_child(self: &Arc<Self>, path: ActorPath) -> Result<ReservedName, ReserveError> {
    let reserved = self.state.with(|state| state.reserve(path))?;
    Ok(ReservedName::new(Arc::clone(self), reserved))
  }

  /// Releases an unclaimed reservation at `name` (`Children.scala:164-167`).
  pub(super) fn unreserve_child(&self, name: &str) {
    let removed = self.state.with(|state| state.unreserve(name));
    drop(removed);
  }

  /// Promotes a noted reservation for `child` to a visible child (`Children.scala:169-179`).
  pub(in super::super) fn init_child(&self, child: &ActorRef) -> bool {
    self.state.with(|state| state.init_child(child))
  }

  /// Promotes a reserved child and returns whether its name is known here
  /// (`dungeon/Children.scala:169-179`, #2651).
  pub(in super::super) fn init_or_has_child(&self, child: &ActorRef) -> bool {
    self.state.with(|state| state.init_or_has_child(child))
  }

  /// Inserts a visible child directly without a prior reservation (startup only).
  pub(in super::super) fn insert_direct(&self, record: ChildRecord, default_strategy: &SupervisorStrategy) {
    let displaced = self.state.with(|state| {
      if state.strategy.is_none() {
        state.strategy = Some(default_strategy.clone());
      }
      state.insert_direct(record)
    });
    drop(displaced);
  }

  /// Opens this parent's strategy entry before its first start, returning
  /// `Some(true)` if newly opened, `Some(false)` if already open and not
  /// waiting, or `None` while waiting for children.
  pub(in super::super) fn open_strategy(&self) -> Option<bool> {
    self.state.with(|state| {
      if state.terminated || state.is_waiting() {
        return None;
      }
      if state.strategy.is_some() {
        Some(false)
      } else {
        state.strategy = Some(SupervisorStrategy::default_strategy());
        Some(true)
      }
    })
  }

  /// Ensures this parent has a strategy entry before running its constructor.
  pub(in super::super) fn ensure_strategy(&self) {
    self.state.with(|state| {
      if !state.terminated && state.strategy.is_none() {
        state.strategy = Some(SupervisorStrategy::default_strategy());
      }
    });
  }

  /// Installs `strategy` on this parent, dropping any previous strategy outside the lock.
  pub(in super::super) fn register_strategy(&self, strategy: SupervisorStrategy) {
    let previous = self.state.with(|state| {
      if state.terminated {
        return Some(strategy);
      }
      state.strategy.replace(strategy)
    });
    drop(previous);
  }

  /// Returns a clone of this parent's supervision strategy, if opened.
  pub(in super::super) fn strategy(&self) -> Option<SupervisorStrategy> {
    self.state.with(|state| state.strategy.clone())
  }

  /// Checks whether this parent accepts an unnamed child and returns its
  /// inherited strategy when `inherits` is true, or `None` when terminating.
  pub(in super::super) fn strategy_for_unnamed_child(&self, inherits: bool) -> Option<Option<SupervisorStrategy>> {
    self.state.with(|state| {
      if state.is_terminating() {
        return None;
      }
      Some(if inherits { state.strategy.clone() } else { None })
    })
  }

  /// Returns `(has_strategy, is_terminating, has_name)` in one leaf lock section.
  pub(in super::super) fn check_named_state(&self, name: &str) -> (bool, bool, bool) {
    self.state.with(|state| (state.strategy.is_some(), state.is_terminating(), state.has_name(name)))
  }

  /// Returns `(governing_strategy, child_spawn_strategy)` for supervision decisions.
  pub(in super::super) fn decision_strategies(
    &self,
    child: &ActorRef,
  ) -> (Option<SupervisorStrategy>, Option<SupervisorStrategy>) {
    self.state.with(|state| {
      let governing = state.strategy.clone();
      let spawn = state.record_of(child).and_then(|record| record.spawn_strategy.clone());
      (governing, spawn)
    })
  }

  /// Returns whether this parent holds `child` in its table.
  pub(in super::super) fn holds(&self, child: &ActorRef) -> bool {
    self.state.with(|state| state.holds(child))
  }

  /// Returns whether this parent is terminating or has terminated.
  pub(in super::super) fn is_terminating(&self) -> bool {
    self.state.with(|state| state.is_terminating())
  }

  /// Returns whether this parent is waiting for dying children for any reason.
  pub(in super::super) fn is_waiting(&self) -> bool {
    self.state.with(|state| state.is_waiting())
  }

  /// Returns whether this parent waits in `Creation` or `Recreation`.
  pub(in super::super) fn waits_for_children(&self) -> bool {
    self.state.with(|state| state.waits_for_children())
  }

  /// Marks `child` as dying if this parent holds it (`Children.scala:192-194`).
  pub(in super::super) fn mark_dying(&self, child: &ActorRef) {
    self.state.with(|state| state.mark_dying(child));
  }

  /// Partitions installed children into started and unstarted, records started
  /// children as dying with `reason`, drops any displaced wait reason outside
  /// the lock, and returns `(started, unstarted)`.
  pub(in super::super) fn begin_stop_children(&self, reason: WaitReason) -> (Vec<ActorRef>, Vec<ActorRef>) {
    let (started, unstarted, displaced) = self.state.with(|state| {
      let installed = state.installed_children_list();
      let mut started = Vec::with_capacity(installed.len());
      let mut unstarted = Vec::new();
      for child in installed {
        let is_started = match child.mailbox_endpoint() {
          | Some(mailbox) => mailbox.is_started(),
          | None => true,
        };
        if is_started {
          started.push(child);
        } else {
          unstarted.push(child);
        }
      }
      let displaced = state.wait_for_children(reason, &started);
      (started, unstarted, displaced)
    });
    drop(displaced);
    (started, unstarted)
  }

  /// Transitions to `reason` if any child is currently marked dying, dropping
  /// any displaced wait reason outside the lock.
  pub(in super::super) fn wait_if_dying(&self, reason: WaitReason) -> bool {
    let (waits, displaced) = self.state.with(|state| state.wait_if_dying(reason));
    drop(displaced);
    waits
  }

  fn detach_leftover_children(stats: Vec<ChildStats>) -> Vec<ActorRef> {
    let mut children = Vec::with_capacity(stats.len());
    for entry in stats {
      if let Some(record) = entry.into_record() {
        record.child.mark_left_parent();
        children.push(record.child);
      }
    }
    children
  }

  /// Removes `child` from this parent and marks `child` as having left its
  /// parent. Returns `(record, ended_wait_reason, leftover_children)` to be
  /// dropped/cleaned up outside the lock.
  pub(in super::super) fn remove_child(&self, child: &ActorRef) -> Option<RemovedChild> {
    let (record, ended, leftovers) = self.state.with(|state| state.remove_child(child))?;
    child.mark_left_parent();
    let leftover_children = Self::detach_leftover_children(leftovers);
    Some((record, ended, leftover_children))
  }

  /// Removes `child` for `handle_child_terminated`, also returning the parent's
  /// strategy clone when `is_created && strategy.has_child_terminated()`.
  pub(in super::super) fn remove_child_for_termination(
    &self,
    child: &ActorRef,
    is_created: bool,
  ) -> Option<TerminatedChildRemoval> {
    let (record, next, hook, leftovers) = self.state.with(|state| {
      let (record, next, leftovers) = state.remove_child(child)?;
      let hook = state.strategy.as_ref().filter(|strategy| is_created && strategy.has_child_terminated()).cloned();
      Some((record, next, hook, leftovers))
    })?;
    child.mark_left_parent();
    let leftover_children = Self::detach_leftover_children(leftovers);
    Some((record, next, hook, leftover_children))
  }

  /// Requests restart permission for `child` against its `RestartHistory`.
  /// Returns `None` if `child` is not in this parent's table.
  pub(in super::super) fn request_restart_permission(
    &self,
    child: &ActorRef,
    limit: RetryLimit,
    window: Option<Duration>,
    now: Duration,
  ) -> Option<bool> {
    self.state.with(|state| {
      let record = state.record_of_mut(child)?;
      Some(record.history.request_permission(limit, window, now))
    })
  }

  /// Records one plain restart on `child`'s `RestartHistory`.
  pub(in super::super) fn record_plain_restart(&self, child: &ActorRef) {
    self.state.with(|state| {
      if let Some(record) = state.record_of_mut(child) {
        record.history.record_plain();
      }
    });
  }

  /// Evaluates all-for-one restart permission across `siblings` in order,
  /// stopping at the first refusal (whose request is still counted).
  pub(in super::super) fn all_for_one_restart_permission(
    &self,
    siblings: &[ActorRef],
    limit: RetryLimit,
    window: Option<Duration>,
    now: Duration,
  ) -> bool {
    self.state.with(|state| {
      for sibling in siblings {
        let mut history = state.record_of(sibling).map(|record| record.history).unwrap_or_default();
        let allowed = history.request_permission(limit, window, now);
        if let Some(record) = state.record_of_mut(sibling) {
          record.history = history;
        }
        if !allowed {
          return false;
        }
      }
      true
    })
  }

  /// Returns a snapshot of visible children in name order.
  pub(crate) fn children(&self) -> Vec<ActorRef> {
    self.state.with(|state| state.visible_children())
  }

  /// Returns a snapshot of all installed children (including noted reservations).
  pub(in super::super) fn installed_children(&self) -> Vec<ActorRef> {
    self.state.with(|state| state.installed_children_list())
  }

  /// Returns a snapshot of installed children carrying an explicit
  /// `spawn_strategy`, in name order.
  pub(in super::super) fn installed_spawned_children(&self) -> Vec<ActorRef> {
    self.state.with(|state| state.installed_spawned_children_list())
  }

  /// Returns a snapshot of dying children in name order (calling-thread stop path).
  #[cfg(feature = "test-support")]
  pub(in super::super) fn dying_children(&self) -> Vec<ActorRef> {
    self.state.with(|state| state.dying_children())
  }

  /// Returns the visible child named `name`, hiding pending reservations.
  pub(crate) fn child(&self, name: &str) -> Option<ActorRef> {
    self.state.with(|state| state.visible_child(name).cloned())
  }

  /// Returns an installed child named `name`, including one still noted inside
  /// its reservation before `initChild`.
  pub(in super::super) fn installed_child(&self, name: &str) -> Option<ActorRef> {
    self.state.with(|state| state.installed_child(name).cloned())
  }

  /// Returns the child matching `name` and `requested` uid, preferring visible
  /// cell children over function references (`Children.scala:230-243`).
  pub(crate) fn get_single_child(
    &self,
    parent_is_current: bool,
    name: &str,
    requested: UidSelector,
  ) -> Option<ActorRef> {
    self.state.with(|state| state.get_single_child(parent_is_current, name, requested))
  }

  /// Registers `reference` among this parent's function references if open.
  /// Returns `Err(reference)` (dropped outside the lock) when closed.
  pub(in super::super) fn add_function_ref(&self, reference: ActorRef) -> Result<(), ActorRef> {
    self.state.with(|state| state.add_function_ref(reference))
  }

  /// Returns whether `reference` is registered among this parent's function references.
  pub(in super::super) fn contains_function_ref(&self, reference: &ActorRef) -> bool {
    self.state.with(|state| state.contains_function_ref(reference))
  }

  /// Removes `reference` from this parent's function references, dropping the
  /// removed handle outside the lock.
  pub(in super::super) fn remove_function_ref(&self, reference: &ActorRef) -> bool {
    let removed = self.state.with(|state| state.remove_function_ref(reference));
    let existed = removed.is_some();
    drop(removed);
    existed
  }

  /// Closes function reference registration and returns a snapshot of all
  /// currently registered function references.
  pub(in super::super) fn close_and_snapshot_function_refs(&self) -> Vec<ActorRef> {
    self.state.with(ChildrenState::close_and_snapshot_function_refs)
  }

  /// Returns whether function reference registration is closed.
  pub(in super::super) fn is_function_ref_registration_closed(&self) -> bool {
    self.state.with(|state| state.is_function_ref_registration_closed())
  }

  /// Marks this parent as terminated and empties all records, returning any
  /// removed installed children and function references alongside deferred-drop
  /// strategies and wait reasons so a panicking strategy `Drop` cannot skip
  /// child teardown or handoff to `drain_tree_for_stop_all` (#2895).
  pub(in super::super) fn clear_on_terminate(&self) -> ClearedOnTerminate {
    self.clear_hook_child_creation_refused();
    let (strategy, waiting, stats, function_refs) = self.state.with(ChildrenState::clear_on_terminate);
    let mut spawn_strategies = Vec::new();
    let mut children = Vec::with_capacity(stats.len());
    for entry in stats {
      if let Some(record) = entry.into_record() {
        record.child.mark_left_parent();
        children.push(record.child);
        if let Some(spawn_strategy) = record.spawn_strategy {
          spawn_strategies.push(spawn_strategy);
        }
      }
    }
    (children, function_refs, (strategy, spawn_strategies, waiting))
  }

  /// Replaces this parent's strategy without checking `terminated` (for
  /// `set_guardian_strategy`, matching the previous `Option::replace` semantics).
  pub(in super::super) fn replace_strategy(&self, strategy: SupervisorStrategy) {
    let previous = self.state.with(|state| state.strategy.replace(strategy));
    drop(previous);
  }
}
