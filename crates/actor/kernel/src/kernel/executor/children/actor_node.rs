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

use alloc::collections::BTreeSet;
use alloc::string::String;

use fraktor_actor_port::sync::LockFactory;
use portable_atomic::{AtomicBool, Ordering};

use super::ChildrenHub;
use crate::kernel::actor::actor_ref::WeakActorRef;
use crate::kernel::actor::logging::ActorLogClass;
use crate::kernel::actor::supervision::ActorKind;
use crate::kernel::executor::cell::CellActivity;
use crate::kernel::executor::guardian::Guardian;
use crate::kernel::executor::routing::DeferredPool;
use crate::kernel::sync::{Arc, LockCell};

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
  branch: Option<Guardian>,
  parent: WeakActorRef,
  activity: Arc<CellActivity>,
  /// `true` from commit in the parent's `ChildrenHub` until the end of
  /// `finish_terminate`, `abort_unstarted_child`, or `stop_all`.
  active: AtomicBool,
  /// `true` while this actor is registered in its parent's `ChildrenHub`.
  /// Cleared when removed from the parent (`handle_child_terminated`,
  /// `child_ended_under`, `abort_unstarted_child`, or `stop_all`) so
  /// `ActorSelection` walks (`..`, `*`, `getSingleChild`) see termination
  /// immediately even if another handle still keeps the parent's `ActorRef`.
  in_parent: AtomicBool,
  /// `true` for an unparented `TestActorRef` or detached router routee whose
  /// head was rejected; keeps it out of guardian branch accounting while
  /// letting its descendants resolve it as their live parent while `active` is
  /// `true`.
  unparented: AtomicBool,
  /// Ensures `branch_hub.dec_active()` runs at most once even if a detached
  /// routee releases its branch count before `stop_all` tears it down (#2651).
  branch_released: AtomicBool,
  /// `true` once the start of this actor in its parent's run was refused. Such
  /// an actor stays unstarted for ever (`RepointableActorRef.scala:129-131`).
  start_refused: AtomicBool,
  deferred_pool: LockCell<Option<DeferredPool>>,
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
    branch: Option<Guardian>,
    parent: WeakActorRef,
    activity: Arc<CellActivity>,
    deferred_pool: Option<DeferredPool>,
    child_names_after: usize,
  ) -> Self {
    let children = Arc::new(ChildrenHub::new_after(locks, child_names_after));
    Self {
      log_class,
      actor_kind,
      tags,
      dispatcher_id,
      is_dead_letter_listener,
      branch,
      parent,
      activity,
      active: AtomicBool::new(false),
      in_parent: AtomicBool::new(false),
      unparented: AtomicBool::new(false),
      branch_released: AtomicBool::new(false),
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

  /// Returns which top-level guardian branch (`/user`, `/system`, `/`) owns this actor,
  /// or `None` for an unparented test actor (and its descendants) attached to a non-cell supervisor,
  /// and for an actor that its guardian no longer waits for. What such an actor
  /// creates later is not waited for either.
  pub(in super::super) fn branch(&self) -> Option<Guardian> {
    if self.branch_released.load(Ordering::Acquire) {
      None
    } else {
      self.branch
    }
  }

  /// Records that the start of this actor in its parent's run was refused.
  pub(in super::super) fn mark_start_refused(&self) {
    self.start_refused.store(true, Ordering::Release);
  }

  /// Returns whether the start of this actor in its parent's run was refused.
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

  /// Returns this actor's per-parent [`ChildrenHub`].
  pub(crate) fn children(&self) -> &Arc<ChildrenHub> {
    &self.children
  }

  /// Marks this actor as committed and registered in its parent. Returns
  /// `true` if this call transitioned `active` from `false` to `true`.
  pub(in super::super) fn mark_entered_parent(&self) -> bool {
    self.in_parent.store(true, Ordering::Release);
    !self.active.swap(true, Ordering::AcqRel)
  }

  /// Marks an unparented test actor as active without entering any parent's
  /// children container.
  #[cfg(feature = "test-support")]
  pub(in super::super) fn mark_active_unparented(&self) -> bool {
    self.unparented.store(true, Ordering::Release);
    !self.active.swap(true, Ordering::AcqRel)
  }

  /// Claims the one-time release of this node's guardian branch active count.
  pub(in super::super) fn claim_branch_release(&self) -> Option<Guardian> {
    if !self.branch_released.swap(true, Ordering::AcqRel) {
      self.branch
    } else {
      None
    }
  }

  /// Detaches a running routee from its refused router head so it continues
  /// running without a registered parent (`RoutedActorCell.scala:114-130`, #2651).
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
  pub(in super::super) fn take_deferred_pool(&self) -> Option<DeferredPool> {
    self.deferred_pool.with(Option::take)
  }

  /// Takes a `DeferredPool::Retry` out of this node if present.
  pub(in super::super) fn take_retry_pool(&self) -> Option<DeferredPool> {
    self.deferred_pool.with(|slot| match slot {
      | Some(DeferredPool::Retry(_)) => slot.take(),
      | _ => None,
    })
  }

  /// Stores `pool` in this node, abandoning any displaced pool outside the lock.
  /// If the node is already inactive, the pool is abandoned instead of retained.
  pub(in super::super) fn replace_deferred_pool(&self, pool: DeferredPool) {
    let displaced = self.deferred_pool.with(|slot| slot.replace(pool));
    if let Some(previous) = displaced {
      previous.abandon();
    }
    if !self.is_active() {
      if let Some(stranded) = self.take_deferred_pool() {
        stranded.abandon();
      }
    }
  }
}
