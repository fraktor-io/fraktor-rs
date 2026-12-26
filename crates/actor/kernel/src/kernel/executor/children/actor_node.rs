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

//! Per-actor metadata and children hub attached directly to an actor's mailbox.

use alloc::boxed::Box;
use alloc::collections::BTreeSet;
use alloc::string::String;

use fraktor_actor_port::sync::LockFactory;
use portable_atomic::{AtomicBool, Ordering};

use super::ChildrenHub;
use crate::kernel::actor::actor_ref::WeakActorRef;
use crate::kernel::actor::logging::ActorLogClass;
use crate::kernel::actor::supervision::ActorKind;
use crate::kernel::executor::cell::{CellActivity, Watching};
use crate::kernel::executor::routing::PoolPlan;
use crate::kernel::sync::{Arc, LockCell, Weak};

/// Per-actor state attached once to a `Mailbox<ActorCell>` when the actor is
/// installed, replacing the system-wide `ActorEntry` table.
///
/// Immutable metadata is read with zero locking. Upward parent links are weak
/// (`WeakActorRef`), so stopping an actor and its subtree releases every node,
/// mailbox, and `ChildrenHub` without reference cycles.
pub(crate) struct ActorNode {
  log_class: ActorLogClass,
  actor_kind: ActorKind,
  tags: BTreeSet<String>,
  dispatcher_id: Option<String>,
  is_dead_letter_listener: bool,
  parent: WeakActorRef,
  activity: Arc<CellActivity>,
  /// The actors that this actor watches. They go with the cell.
  watching: Weak<Watching>,
  /// `true` from commit in the parent's `ChildrenHub` until the end of
  /// `finish_terminate`, `abort_unstarted_child`, or `stop_all`.
  active: AtomicBool,
  /// `true` while this actor is registered in its parent's `ChildrenHub`.
  /// Cleared when removed from the parent (`handle_child_terminated`,
  /// `child_ended_under`, `abort_unstarted_child`, or `stop_all`) so
  /// `ActorSelection` walks (`..`, `*`, `getSingleChild`) see termination
  /// immediately even if another handle still keeps the parent's `ActorRef`.
  in_parent: AtomicBool,
  /// `true` for an unparented `TestActorRef`, a detached router routee whose
  /// head was rejected, or the head of a pool that makes its first routees;
  /// lets its descendants resolve it as their live parent while `active` is
  /// `true`.
  unparented: AtomicBool,
  /// `true` once the start of this actor failed: its dispatcher refused the first
  /// run or could not make its executor, a pool failed to make its routees, or no
  /// parent took the actor. One that its parent starts later stays unstarted for
  /// ever (`RepointableActorRef.scala:129-131`).
  start_refused: AtomicBool,
  deferred_pool: LockCell<Option<Box<PoolPlan>>>,
  children: Arc<ChildrenHub>,
}

impl ActorNode {
  /// Builds the per-actor node for a newly created actor.
  #[allow(clippy::too_many_arguments)]
  pub(in super::super) fn new(
    locks: &dyn LockFactory,
    log_class: ActorLogClass,
    actor_kind: ActorKind,
    tags: BTreeSet<String>,
    dispatcher_id: Option<String>,
    is_dead_letter_listener: bool,
    parent: WeakActorRef,
    activity: Arc<CellActivity>,
    watching: Weak<Watching>,
    deferred_pool: Option<Box<PoolPlan>>,
    child_names_after: usize,
  ) -> Self {
    let children = Arc::new(ChildrenHub::new_after(locks, child_names_after));
    Self {
      log_class,
      actor_kind,
      tags,
      dispatcher_id,
      is_dead_letter_listener,
      parent,
      activity,
      watching,
      active: AtomicBool::new(false),
      in_parent: AtomicBool::new(false),
      unparented: AtomicBool::new(false),
      start_refused: AtomicBool::new(false),
      deferred_pool: LockCell::new(locks.new_lock(), "ActorNode::deferred_pool", deferred_pool),
      children,
    }
  }

  /// Returns this actor's logging class.
  pub(in super::super) const fn log_class(&self) -> ActorLogClass {
    self.log_class
  }

  /// Returns this actor's supervision kind (classic or typed).
  pub(in super::super) const fn actor_kind(&self) -> ActorKind {
    self.actor_kind
  }

  /// Returns this actor's configured tags.
  pub(in super::super) fn tags(&self) -> &BTreeSet<String> {
    &self.tags
  }

  /// Returns this actor's configured dispatcher id, if explicitly set.
  pub(in super::super) fn dispatcher_id(&self) -> Option<&str> {
    self.dispatcher_id.as_deref()
  }

  /// Returns whether this actor is the system's dead letter listener.
  pub(in super::super) const fn is_dead_letter_listener(&self) -> bool {
    self.is_dead_letter_listener
  }

  /// Records that the start of this actor failed.
  pub(in super::super) fn mark_start_refused(&self) {
    self.start_refused.store(true, Ordering::Release);
  }

  /// Returns whether the start of this actor failed.
  pub(in super::super) fn is_start_refused(&self) -> bool {
    self.start_refused.load(Ordering::Acquire)
  }

  /// Returns a weak handle to the parent that created this actor.
  pub(crate) fn parent(&self) -> &WeakActorRef {
    &self.parent
  }

  /// Returns the lock-free activity flags shared with the actor's cell.
  pub(in super::super) fn activity(&self) -> &Arc<CellActivity> {
    &self.activity
  }

  /// Returns the actors that this actor watches, also while a run has its cell, or
  /// `None` once the actor has ended.
  pub(in super::super) fn watching(&self) -> Option<Arc<Watching>> {
    self.watching.upgrade()
  }

  /// Returns this actor's per-parent [`ChildrenHub`].
  pub(crate) fn children(&self) -> &Arc<ChildrenHub> {
    &self.children
  }

  /// Marks this actor as committed and registered in its parent. Returns
  /// `true` if this call transitioned `active` from `false` to `true`.
  pub(in super::super) fn mark_entered_parent(&self) -> bool {
    self.in_parent.store(true, Ordering::Release);
    self.unparented.store(false, Ordering::Release);
    !self.active.swap(true, Ordering::AcqRel)
  }

  /// Marks the head of a pool as active while it makes its routees, before its parent
  /// holds it (`RoutedActorCell.scala:114-130`). It is the parent of its routees
  /// already (`ActorCell.parent`).
  pub(in super::super) fn mark_active_before_parent(&self) {
    self.unparented.store(true, Ordering::Release);
    self.active.store(true, Ordering::Release);
  }

  /// Marks an unparented test actor as active without entering any parent's
  /// children container.
  #[cfg(feature = "test-support")]
  pub(in super::super) fn mark_active_unparented(&self) -> bool {
    self.unparented.store(true, Ordering::Release);
    !self.active.swap(true, Ordering::AcqRel)
  }

  /// Detaches a running routee from its refused router head, or a running router head
  /// from its creator, so it continues running without a registered parent
  /// (`RoutedActorCell.scala:114-130`, #2651, `RepointableActorRef.scala:224-250`, #3056).
  pub(in super::super) fn mark_detached_unparented(&self) {
    self.in_parent.store(false, Ordering::Release);
    self.unparented.store(true, Ordering::Release);
  }

  /// Marks this actor as removed from its parent's children container.
  pub(crate) fn mark_left_parent(&self) {
    self.in_parent.store(false, Ordering::Release);
  }

  /// Atomically transitions `active` from `true` to `false`, returning `true`
  /// for the caller that claimed teardown (end of `finish_terminate`,
  /// `abort_unstarted_child`, or `stop_all`).
  pub(in super::super) fn claim_inactive(&self) -> bool {
    self.active.swap(false, Ordering::AcqRel)
  }

  /// Returns whether this actor is currently active (replaces `has_entry`).
  pub(in super::super) fn is_active(&self) -> bool {
    self.active.load(Ordering::Acquire)
  }

  /// Returns whether this actor is live as a parent in the actor hierarchy:
  /// registered in its parent's container, or an active unparented test actor.
  pub(crate) fn is_live_in_hierarchy(&self) -> bool {
    self.in_parent.load(Ordering::Acquire)
      || (self.unparented.load(Ordering::Acquire) && self.active.load(Ordering::Acquire))
  }

  /// Takes any pending deferred pool out of this node, outside every other lock.
  pub(in super::super) fn take_deferred_pool(&self) -> Option<Box<PoolPlan>> {
    self.deferred_pool.with(Option::take)
  }
}
