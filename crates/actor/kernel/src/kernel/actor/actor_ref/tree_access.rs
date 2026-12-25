// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Per-actor tree, parent/children hub, guardian watch, and function-reference
//! accessors on [`ActorRef`].

use alloc::vec::Vec;

use super::weak_actor_ref::WeakActorRef;
use super::{ActorRef, ActorRefKind};
use crate::kernel::{
  actor::actor_ref::{Endpoint, ParentCell, RoutedBoundary, UidSelector},
  executor::{
    children::{ActorNode, ChildrenHub},
    function_ref::FunctionRefState,
    guardian::GuardianWatches,
    ExecutorId, SharedTables,
  },
  sync::{Arc, Weak},
};

impl ActorRef {
  /// Returns this handle with `tables` recorded as the system that created it,
  /// for a handle with a system-message route, such as a function reference.
  pub(crate) fn with_owner_tables(mut self, tables: Weak<SharedTables>) -> Self {
    if let Endpoint::RoutedBoundary(routed) = &self.endpoint {
      let routed = RoutedBoundary {
        boundary: Arc::clone(&routed.boundary),
        system_route: Arc::clone(&routed.system_route),
        gate: routed.gate.clone(),
        owner: Some(tables),
        parent_key: routed.parent_key,
        parent: routed.parent.clone(),
        children: routed.children.clone(),
        function_ref: routed.function_ref.clone(),
        guardian_watches: routed.guardian_watches.clone(),
      };
      self.endpoint = Endpoint::RoutedBoundary(Arc::new(routed));
    }
    self
  }

  /// Attaches a built-in guardian's weak parent handle without recording a
  /// creator key, preserving `parent_key() == None` for built-in guardians.
  pub(crate) fn with_guardian_parent(mut self, parent: WeakActorRef) -> Self {
    if let Endpoint::RoutedBoundary(routed) = &self.endpoint {
      let routed = RoutedBoundary {
        boundary: Arc::clone(&routed.boundary),
        system_route: Arc::clone(&routed.system_route),
        gate: routed.gate.clone(),
        owner: routed.owner.clone(),
        parent_key: routed.parent_key,
        parent: Some(parent),
        children: routed.children.clone(),
        function_ref: routed.function_ref.clone(),
        guardian_watches: routed.guardian_watches.clone(),
      };
      self.endpoint = Endpoint::RoutedBoundary(Arc::new(routed));
    }
    self
  }

  /// Attaches a per-guardian [`ChildrenHub`] to a built-in guardian handle.
  pub(crate) fn with_children_hub(mut self, children: Arc<ChildrenHub>) -> Self {
    if let Endpoint::RoutedBoundary(routed) = &self.endpoint {
      let routed = RoutedBoundary {
        boundary: Arc::clone(&routed.boundary),
        system_route: Arc::clone(&routed.system_route),
        gate: routed.gate.clone(),
        owner: routed.owner.clone(),
        parent_key: routed.parent_key,
        parent: routed.parent.clone(),
        children: Some(children),
        function_ref: routed.function_ref.clone(),
        guardian_watches: routed.guardian_watches.clone(),
      };
      self.endpoint = Endpoint::RoutedBoundary(Arc::new(routed));
    }
    self
  }

  /// Attaches a per-guardian [`GuardianWatches`] table to a built-in guardian handle.
  pub(crate) fn with_guardian_watches(mut self, watches: Arc<GuardianWatches>) -> Self {
    if let Endpoint::RoutedBoundary(routed) = &self.endpoint {
      let routed = RoutedBoundary {
        boundary: Arc::clone(&routed.boundary),
        system_route: Arc::clone(&routed.system_route),
        gate: routed.gate.clone(),
        owner: routed.owner.clone(),
        parent_key: routed.parent_key,
        parent: routed.parent.clone(),
        children: routed.children.clone(),
        function_ref: routed.function_ref.clone(),
        guardian_watches: Some(watches),
      };
      self.endpoint = Endpoint::RoutedBoundary(Arc::new(routed));
    }
    self
  }

  /// Attaches a per-`FunctionRef` [`FunctionRefState`] to a function reference handle.
  pub(crate) fn with_function_ref_state(mut self, state: Arc<FunctionRefState>) -> Self {
    if let Endpoint::RoutedBoundary(routed) = &self.endpoint {
      let routed = RoutedBoundary {
        boundary: Arc::clone(&routed.boundary),
        system_route: Arc::clone(&routed.system_route),
        gate: routed.gate.clone(),
        owner: routed.owner.clone(),
        parent_key: routed.parent_key,
        parent: routed.parent.clone(),
        children: routed.children.clone(),
        function_ref: Some(state),
        guardian_watches: routed.guardian_watches.clone(),
      };
      self.endpoint = Endpoint::RoutedBoundary(Arc::new(routed));
    }
    self
  }

  /// Returns this handle with `parent` recorded as the actor that created it.
  ///
  /// Mirrors the `parent` a Pekko `ActorCell` is constructed with and that
  /// a `FunctionRef` is created with (`ActorRef.scala:387, 738`): the
  /// creator stays the same for the life of the actor, so a stopped actor
  /// still names the incarnation that created it and never a later one at
  /// the same path. An actor with a cell records it on its mailbox, which
  /// every clone of its handle shares; a function reference records it on
  /// its route. Any other handle records nothing.
  pub(crate) fn with_parent(mut self, parent: &ActorRef) -> Self {
    match &self.endpoint {
      | Endpoint::Mailbox(mailbox) => mailbox.creator.record(parent.key()),
      | Endpoint::Routed(routed) => routed.head_mailbox().creator.record(parent.key()),
      | Endpoint::RoutedBoundary(routed) => {
        let routed = RoutedBoundary {
          boundary: Arc::clone(&routed.boundary),
          system_route: Arc::clone(&routed.system_route),
          gate: routed.gate.clone(),
          owner: routed.owner.clone(),
          parent_key: Some(parent.key()),
          parent: Some(parent.downgrade()),
          children: routed.children.clone(),
          function_ref: routed.function_ref.clone(),
          guardian_watches: routed.guardian_watches.clone(),
        };
        self.endpoint = Endpoint::RoutedBoundary(Arc::new(routed));
      },
      | Endpoint::Boundary(_) | Endpoint::GatedBoundary(_) | Endpoint::DeadLetters(_) => {},
    }
    self
  }

  /// Returns this actor's attached [`ActorNode`], when it has a mailbox.
  pub(crate) fn actor_node(&self) -> Option<&Arc<ActorNode>> {
    match &self.endpoint {
      | Endpoint::Mailbox(mailbox) => mailbox.actor_node(),
      | Endpoint::Routed(routed) => routed.head_mailbox().actor_node(),
      | Endpoint::Boundary(_) | Endpoint::GatedBoundary(_) | Endpoint::RoutedBoundary(_) | Endpoint::DeadLetters(_) => {
        None
      },
    }
  }

  /// Returns the per-parent [`ChildrenHub`] owned by this actor or built-in guardian.
  pub(crate) fn children_hub(&self) -> Option<&Arc<ChildrenHub>> {
    match &self.endpoint {
      | Endpoint::Mailbox(mailbox) => mailbox.actor_node().map(|node| node.children()),
      | Endpoint::Routed(routed) => routed.head_mailbox().actor_node().map(|node| node.children()),
      | Endpoint::RoutedBoundary(routed) => routed.children.as_ref(),
      | Endpoint::Boundary(_) | Endpoint::GatedBoundary(_) | Endpoint::DeadLetters(_) => None,
    }
  }

  /// Returns the per-`FunctionRef` watch state attached to this handle, if any.
  pub(crate) fn function_ref_state(&self) -> Option<&Arc<FunctionRefState>> {
    match &self.endpoint {
      | Endpoint::RoutedBoundary(routed) => routed.function_ref.as_ref(),
      | _ => None,
    }
  }

  /// Returns the per-guardian watch table attached to a built-in guardian handle.
  pub(crate) fn guardian_watches(&self) -> Option<&Arc<GuardianWatches>> {
    match &self.endpoint {
      | Endpoint::RoutedBoundary(routed) => routed.guardian_watches.as_ref(),
      | _ => None,
    }
  }

  /// Marks this actor as removed from its parent's children container.
  pub(crate) fn mark_left_parent(&self) {
    if let Some(node) = self.actor_node() {
      node.mark_left_parent();
    }
  }

  /// Returns whether this handle is still registered in its parent container
  /// (or, for a built-in guardian, has not completed final termination).
  pub(crate) fn is_registered_in_tree(&self) -> bool {
    if let Some(node) = self.actor_node() {
      return node.is_live_in_hierarchy();
    }
    if let Endpoint::RoutedBoundary(routed) = &self.endpoint {
      if let Some(fn_state) = &routed.function_ref {
        return fn_state.is_live();
      }
      if let Some(hub) = &routed.children {
        return !hub.is_terminated_final();
      }
    }
    false
  }

  /// Returns the parent of this actor if that parent is still registered in
  /// the actor hierarchy, matching Pekko's `InternalActorRef.getParent`
  /// (`ActorRef.scala:387`).
  pub(crate) fn parent_if_live(&self) -> Option<ActorRef> {
    if self.kind == ActorRefKind::RootGuardian {
      return self.is_registered_in_tree().then(|| self.clone());
    }
    if let Some(node) = self.actor_node() {
      return node.parent().upgrade().filter(ActorRef::is_registered_in_tree);
    }
    if let Endpoint::RoutedBoundary(routed) = &self.endpoint {
      if routed.parent_key.is_none() && !self.is_registered_in_tree() {
        return None;
      }
      return routed.parent.as_ref()?.upgrade().filter(ActorRef::is_registered_in_tree);
    }
    None
  }

  /// Returns the direct parent handle weakly recorded on a function reference,
  /// without checking liveness (used when removing a function reference from
  /// its parent container).
  pub(crate) fn function_ref_parent(&self) -> Option<ActorRef> {
    match &self.endpoint {
      | Endpoint::RoutedBoundary(routed) => routed.parent.as_ref()?.upgrade(),
      | _ => None,
    }
  }

  /// Returns the visible child of this actor named `name`, hiding pending
  /// reservations.
  pub(crate) fn child_by_name(&self, name: &str) -> Option<ActorRef> {
    self.children_hub()?.child(name)
  }

  /// Returns the child of this actor matching `name` and `requested` uid,
  /// matching `Children.getSingleChild` (`dungeon/Children.scala:230-243`).
  pub(crate) fn get_single_child(&self, name: &str, requested: UidSelector) -> Option<ActorRef> {
    self.children_hub()?.get_single_child(self.is_registered_in_tree(), name, requested)
  }

  /// Returns a snapshot of every visible cell child of this actor when it is
  /// still registered at its path, or an empty list once removed.
  pub(crate) fn current_children(&self) -> Vec<ActorRef> {
    if !ParentCell::from_current(self.is_registered_in_tree()).sees_children() {
      return Vec::new();
    }
    self.children_hub().map_or_else(Vec::new, |hub| hub.children())
  }

  /// Returns a snapshot of every visible cell child of this actor, by name.
  pub(crate) fn children(&self) -> Vec<ActorRef> {
    self.children_hub().map_or_else(Vec::new, |hub| hub.children())
  }

  /// Returns the key of the actor that created this one, when it was
  /// recorded with [`with_parent`](Self::with_parent).
  pub(crate) fn parent_key(&self) -> Option<(u64, u32)> {
    match &self.endpoint {
      | Endpoint::Mailbox(mailbox) => mailbox.creator.get(),
      | Endpoint::Routed(routed) => routed.head_mailbox().creator.get(),
      | Endpoint::RoutedBoundary(routed) => routed.parent_key,
      | Endpoint::Boundary(_) | Endpoint::GatedBoundary(_) | Endpoint::DeadLetters(_) => None,
    }
  }

  /// Returns this handle with `owner` recorded as the executor that created
  /// it as a function reference.
  pub(crate) fn with_owner_executor(mut self, owner: ExecutorId) -> Self {
    self.owner_executor = Some(owner);
    self
  }

  /// Returns the identifier of the executor that created this function
  /// reference, when recorded at creation.
  pub(crate) fn owner_executor(&self) -> Option<ExecutorId> {
    self.owner_executor
  }
}
