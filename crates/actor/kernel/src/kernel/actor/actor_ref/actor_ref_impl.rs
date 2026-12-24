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

//! A handle that addresses one actor.

use super::ActorRef;
use alloc::boxed::Box;
use core::{
  any::Any,
  fmt,
  hash::{Hash, Hasher},
};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};
#[cfg(target_has_atomic = "64")]
use portable_atomic::AtomicU64;
use portable_atomic::{AtomicI32, Ordering};
use spin::Once;

use super::weak_actor_ref::WeakActorRef;
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_system::blocking::WaitDrivers;
#[cfg(feature = "blocking-api")]
use crate::kernel::executor::ActorTree;
#[cfg(not(target_has_atomic = "64"))]
use crate::kernel::id_allocator::IdAllocator;
use crate::kernel::{
  actor::{
    actor_path::{ActorPath, RootActorPath},
    actor_ref::{
      ActorUid, DeadLettersEndpoint, Endpoint, GatedBoundary, ParentCell, RoutedBoundary, SystemRoute, UidSelector,
    },
    ActorContext,
  },
  dispatch::{mailbox::Mailbox, SystemMessage},
  executor::{
    children::{ActorNode, ChildrenHub},
    function_ref::FunctionRefState,
    guardian::GuardianWatches,
    ActorCell, BoundaryGate, ExecutorId, NoOpBoundary, ShardBoundary, SharedTables, WatchKey,
  },
  message::{Envelope, Message},
  routing::routed_endpoint::RoutedEndpoint,
  sync::{Arc, Weak},
};

#[cfg(test)]
#[path = "actor_ref_impl_test.rs"]
mod tests;
/// The kind of actor a handle was created for.
use alloc::vec::Vec;
use core::cmp;

use crate::kernel::executor;
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum ActorRefKind {
  DeadLetters,
  TopLevel,
  Child,
  RootGuardian,
  RouterHead,
  TemporaryReply,
  #[cfg(feature = "test-support")]
  TestActor,
  /// A local path that resolved to no actor, as Pekko's `EmptyLocalActorRef`.
  Empty,
  /// The stand-in for Pekko's `Actor.noSender` where no dead letters stand
  /// in for it, which a function reference hands to its function as `None`.
  NoSender,
  /// An unresolved remote actor reference identified by its remote path and UID.
  Remote,
  /// A function that an actor registered on its cell, as Pekko's `FunctionRef`.
  FunctionRef,
  Unclassified,
}

impl ActorRefKind {
  /// Returns whether a test wraps the actor.
  pub(crate) const fn is_test_actor(self) -> bool {
    match self {
      #[cfg(feature = "test-support")]
      | Self::TestActor => true,
      | Self::DeadLetters
      | Self::TopLevel
      | Self::Child
      | Self::RootGuardian
      | Self::RouterHead
      | Self::TemporaryReply
      | Self::Empty
      | Self::NoSender
      | Self::Remote
      | Self::FunctionRef
      | Self::Unclassified => false,
    }
  }

  /// Returns the log class the unhandled-message forwarder publishes
  /// for a recipient of this kind.
  pub(crate) fn log_class(self) -> i32 {
    match self {
      | Self::DeadLetters => -1,
      | Self::TopLevel => -2,
      | Self::Child => -3,
      | Self::RootGuardian => -4,
      | Self::RouterHead => -5,
      #[cfg(feature = "test-support")]
      | Self::TestActor => -6,
      | Self::TemporaryReply | Self::NoSender | Self::Empty | Self::Remote | Self::FunctionRef | Self::Unclassified => {
        0
      },
    }
  }
}

/// The `uid` of a reference that names no incarnation of an actor.
///
/// Mirrors `ActorCell.undefinedUid` in Pekko: zero means "no incarnation"
/// and is left out of the `Actor[path#uid]` text, so guardians, dead
/// letters, temporary repliers and unresolved references name their path
/// alone.
pub(crate) const UNDEFINED_UID: i32 = 0;

impl ActorRef {
  pub(crate) fn new(id: u64, generation: u32, path: ActorPath, boundary: Arc<dyn ShardBoundary>) -> Self {
    Self::at_endpoint(id, generation, path, Endpoint::Boundary(boundary))
  }

  fn at_endpoint(id: u64, generation: u32, path: ActorPath, endpoint: Endpoint) -> Self {
    Self {
      id,
      generation,
      uid: ActorUid::UNDEFINED,
      path,
      endpoint,
      owner_executor: None,
      detached: false,
      kind: ActorRefKind::Unclassified,
    }
  }

  /// Returns the singleton reference that ignores all incoming messages and
  /// system messages.
  ///
  /// Mirrors Pekko's `IgnoreActorRef` (`ActorRef.scala:501-526`): its path is
  /// `fraktor://local/ignore`, its `uid` is `UNDEFINED_UID`, `is_terminated()`
  /// is `false`, `tell` silently discards messages without forwarding to dead
  /// letters, and `send_system_message` (including `Watch` and `Unwatch`) is a
  /// no-op.
  pub fn ignore() -> Self {
    IGNORE_REF
      .call_once(|| {
        let path = RootActorPath::new(Address::new("fraktor", "local")).with_child("ignore");
        next_actor_ref(path, Arc::from(Box::new(NoOpBoundary) as Box<dyn ShardBoundary>)).minimal()
      })
      .clone()
  }

  /// Creates an unresolved remote actor handle carrying `path` and its parsed
  /// incarnation `uid`.
  ///
  /// Used by remoting serializers when decoding a foreign remote path that
  /// carries a host address, preserving the remote identity rather than
  /// collapsing it to local dead letters.
  ///
  /// # Panics
  ///
  /// Panics when `path` has no host address.
  #[must_use]
  pub fn for_remote_path(path: ActorPath) -> Self {
    assert!(path.root().address().host().is_some(), "remote actor ref path must carry a host address");
    let uid = path.uid();
    next_actor_ref(path, Arc::from(Box::new(NoOpBoundary) as Box<dyn ShardBoundary>))
      .with_uid(uid)
      .with_kind(ActorRefKind::Remote)
      .minimal()
  }

  /// Returns a handle that names this actor without keeping where its
  /// messages go alive.
  ///
  /// See [`WeakActorRef`] for when to hold one instead of an `ActorRef`.
  pub fn downgrade(&self) -> WeakActorRef {
    let identity = self.with_endpoint(Endpoint::Boundary(Arc::from(Box::new(NoOpBoundary) as Box<dyn ShardBoundary>)));
    WeakActorRef::new(identity, self.endpoint.downgrade())
  }

  /// Returns this handle sending to `endpoint` instead.
  pub(crate) fn with_endpoint(&self, endpoint: Endpoint) -> Self {
    Self {
      id: self.id,
      generation: self.generation,
      uid: self.uid,
      path: self.path.clone(),
      endpoint,
      owner_executor: self.owner_executor,
      detached: self.detached,
      kind: self.kind,
    }
  }

  pub(crate) fn for_dead_letters(id: u64, path: ActorPath, endpoint: Arc<DeadLettersEndpoint>) -> Self {
    Self::at_endpoint(id, 0, path, Endpoint::DeadLetters(endpoint)).with_kind(ActorRefKind::DeadLetters)
  }

  /// Creates an ask reply address that handles its own stop and DeathWatch messages.
  pub(crate) fn for_temporary_reply(
    id: u64,
    path: ActorPath,
    boundary: Arc<dyn ShardBoundary>,
    route: SystemRoute,
  ) -> Self {
    Self::new(id, 0, path, boundary).with_system_route(route).with_kind(ActorRefKind::TemporaryReply)
  }

  /// Returns whether this handle is an ask reply address with its own stop route.
  pub(crate) fn is_temporary_reply(&self) -> bool {
    self.kind == ActorRefKind::TemporaryReply
  }

  /// Returns whether this handle names a function that an actor registered on
  /// its cell. A function below `/system` stands in for an actor of the system
  /// and is not one of them.
  pub(crate) fn is_function_ref(&self) -> bool {
    self.kind == ActorRefKind::FunctionRef
  }

  pub(crate) fn dead_letters_owner(&self) -> Option<&Weak<SharedTables>> {
    match &self.endpoint {
      | Endpoint::DeadLetters(dead_letters) => dead_letters.owner.get(),
      | _ => None,
    }
  }

  /// Attaches a system-message route to a boundary-backed handle.
  pub(crate) fn with_system_route(mut self, route: SystemRoute) -> Self {
    if let Some(boundary) = self.endpoint.boundary_ref().cloned() {
      let gate = self.endpoint.gate().cloned();
      self.endpoint = Endpoint::RoutedBoundary(Arc::new(RoutedBoundary {
        boundary,
        system_route: route,
        gate,
        owner: None,
        parent_key: None,
        parent: None,
        children: None,
        function_ref: None,
        guardian_watches: None,
      }));
    }
    self
  }

  /// Creates the handle of an actor whose messages go to `mailbox`.
  pub(crate) fn for_mailbox(id: u64, path: ActorPath, mailbox: Arc<Mailbox<ActorCell>>) -> Self {
    Self {
      id,
      generation: 0,
      uid: ActorUid::new(next_actor_uid()),
      path,
      endpoint: Endpoint::Mailbox(mailbox),
      owner_executor: None,
      detached: false,
      kind: ActorRefKind::Unclassified,
    }
  }

  /// Creates the handle of a pool router head whose messages route through `routed`.
  pub(crate) fn for_routed(id: u64, path: ActorPath, routed: Arc<RoutedEndpoint>) -> Self {
    Self {
      id,
      generation: 0,
      uid: ActorUid::new(next_actor_uid()),
      path,
      endpoint: Endpoint::Routed(routed),
      owner_executor: None,
      detached: false,
      kind: ActorRefKind::Unclassified,
    }
  }

  /// Returns this handle with its kind recorded as `kind`.
  pub(crate) fn with_kind(mut self, kind: ActorRefKind) -> Self {
    self.kind = kind;
    self
  }

  /// Returns this handle with `gate` as its way into its system.
  ///
  /// It applies to a handle that posts to a boundary without a system
  /// route. Such a handle names no actor: what it is sent goes to the dead
  /// letter rules on the sender's thread. A guardian gets its system route
  /// afterwards and keeps the gate, which then checks each post to the
  /// system's shard boundary.
  pub(crate) fn with_boundary_gate(mut self, gate: BoundaryGate) -> Self {
    if let Endpoint::Boundary(boundary) = &self.endpoint {
      let boundary = Arc::clone(boundary);
      self.endpoint = Endpoint::GatedBoundary(Arc::new(GatedBoundary { boundary, gate }));
    }
    self
  }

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
      return node.is_in_parent();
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

  /// Returns this handle with `uid` recorded as the incarnation it names.
  ///
  /// Mirrors the `uid` Pekko's `ActorCell.newUid` assigns to a local actor.
  /// A reference created through [`ActorRef::new`] starts at
  /// [`UNDEFINED_UID`]; the executor sets a fresh one for each function
  /// reference, and [`ActorRef::for_mailbox`] already carries one.
  pub(crate) fn with_uid(mut self, uid: i32) -> Self {
    self.uid = ActorUid::new(uid);
    self
  }

  /// Returns the incarnation identifier displayed with this actor's path.
  ///
  /// Mirrors `ActorPath.uid`. It is zero for a handle that names no
  /// incarnation, such as a guardian or the dead letters. The typed layer
  /// tells two incarnations at one path apart by it, as Pekko's typed
  /// `ActorRef` equality does through the classic reference it wraps.
  pub const fn uid(&self) -> i32 {
    self.uid.get()
  }

  /// Returns the incarnation this handle names, as the value a selection
  /// step matches a requested uid against.
  pub(crate) const fn actor_uid(&self) -> ActorUid {
    self.uid
  }

  /// Returns whether this handle names a dead letter reference.
  ///
  /// Mirrors `isInstanceOf[DeadLetterActorRef]` in Pekko's
  /// `DeadLetterListener.isReal`: a dead letter reference of any system is
  /// not a real sender or recipient, not just the listener's own.
  pub(crate) fn is_dead_letters(&self) -> bool {
    self.kind == ActorRefKind::DeadLetters
  }

  /// Returns whether this handle stands for no actor at all: dead letters
  /// or a local path that resolved to no actor.
  ///
  /// Mirrors Pekko's `EmptyLocalActorRef`, which `DeadLetterActorRef`
  /// extends: a handle without a cell, whose `specialHandle` takes a
  /// selection below it as a dead letter.
  pub(crate) fn is_empty_local(&self) -> bool {
    matches!(self.kind, ActorRefKind::DeadLetters | ActorRefKind::Empty)
  }

  /// Returns whether this handle stands for an actor with a cell.
  ///
  /// Mirrors Pekko's `ActorRefWithCell`, whose `LocalActorRef` and
  /// `RepointableActorRef` cover an actor, a router and a guardian: the
  /// handle posts to the actor's mailbox, to a router head, or, as a
  /// guardian, to the system's boundary behind its gate. A function
  /// reference, an ask reply address, a scatter-gather reply address, dead
  /// letters, an empty reference and a handle a caller made with a boundary
  /// of its own have no cell, as Pekko's `MinimalActorRef`s have none.
  pub(crate) fn has_cell(&self) -> bool {
    match &self.endpoint {
      | Endpoint::Mailbox(_) | Endpoint::Routed(_) => true,
      | Endpoint::RoutedBoundary(routed) => routed.gate.is_some(),
      | Endpoint::Boundary(_) | Endpoint::GatedBoundary(_) | Endpoint::DeadLetters(_) => false,
    }
  }

  /// Returns whether this handle names no running actor: dead letters, a
  /// local path that resolved to no actor, an actor that has stopped, or a
  /// function reference that has stopped.
  ///
  /// Mirrors `isTerminated` of Pekko's `DeadLetterActorRef`,
  /// `EmptyLocalActorRef`, `LocalActorRef` and `FunctionRef`. It takes no
  /// lock, so an ask made while the recipient's system runs can read it.
  pub fn is_terminated(&self) -> bool {
    matches!(self.kind, ActorRefKind::DeadLetters | ActorRefKind::Empty)
      || self.mailbox_is_closed()
      || self.boundary().is_some_and(|boundary| boundary.is_closed())
  }

  /// Returns the log class the unhandled-message forwarder publishes
  /// for a message addressed to this handle.
  pub(crate) fn unhandled_log_class(&self) -> i32 {
    self.kind.log_class()
  }

  /// Compares this reference with `other` as Pekko's `ActorRef.compareTo`
  /// does: by [`ActorPath::compare_to`], then by the `uid` of the incarnation.
  ///
  /// The order is not an [`Ord`] because it disagrees with the equality of
  /// handles, which compares the handle identity rather than the path.
  pub fn compare_to(&self, other: &ActorRef) -> cmp::Ordering {
    self.path.compare_to(&other.path).then_with(|| self.uid.get().cmp(&other.uid.get()))
  }

  /// Returns the path of the actor.
  pub fn path(&self) -> ActorPath {
    self.path.clone()
  }

  /// Returns whether this handle's mailbox is already closed, as a stopped
  /// actor's is. A handle that posts to a boundary has no mailbox to close.
  pub(crate) fn mailbox_is_closed(&self) -> bool {
    match &self.endpoint {
      | Endpoint::Mailbox(mailbox) => mailbox.is_closed(),
      | Endpoint::Boundary(_) | Endpoint::GatedBoundary(_) | Endpoint::RoutedBoundary(_) | Endpoint::DeadLetters(_) => {
        false
      },
      | Endpoint::Routed(routed) => routed.head_mailbox().is_closed(),
    }
  }

  /// Returns whether the actor behind this handle has stopped, read from
  /// its mailbox without taking any lock, as Pekko's `isTerminated`
  /// reads `mailbox.isClosed`. A handle that posts to a boundary
  /// answers false.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn is_mailbox_closed(&self) -> bool {
    self.mailbox_is_closed()
  }

  /// Returns whether this handle's mailbox is currently suspended.
  pub(crate) fn mailbox_is_suspended(&self) -> bool {
    self.mailbox_endpoint().is_some_and(|mailbox| mailbox.is_suspended())
  }

  /// Reads the mailbox's suspend state without waiting for an actor turn.
  /// A reference without a mailbox returns false.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn is_mailbox_suspended(&self) -> bool {
    self.mailbox_is_suspended()
  }

  /// Returns whether the actor behind this handle is currently processing a
  /// normal message.
  pub(crate) fn is_processing_message(&self) -> bool {
    self.mailbox_endpoint().is_some_and(|mailbox| mailbox.is_processing_message())
  }

  /// Returns whether this handle's mailbox currently holds any pending normal
  /// messages.
  pub(crate) fn has_mailbox_messages(&self) -> bool {
    self.mailbox_endpoint().is_some_and(|mailbox| mailbox.has_messages())
  }

  /// Returns how many pending normal messages this handle's mailbox holds.
  pub(crate) fn mailbox_message_count(&self) -> usize {
    self.mailbox_endpoint().map_or(0, |mailbox| mailbox.number_of_messages())
  }

  /// Sends a message to the actor, naming `sender` as the sender.
  ///
  /// If the actor has stopped, or the path named no actor, the message goes
  /// to dead letters, and a dead letter subscriber whose handler runs where it is told (a
  /// function reference) runs on this (the sender's) thread. Such a
  /// handler may tell another actor, including a stopped one: a dead
  /// letter that telling raises is delivered without nesting inside the
  /// delivery already under way. Which thread a queued delivery runs on
  /// depends on the system's trampoline: with the kernel's own, which
  /// [`ActorSystem::new`] installs, a delivery queued by one thread may
  /// run on another thread that is already running the queue, while the
  /// standard-library sender-thread trampoline delivers what was queued
  /// on the thread that raised the outermost delivery, once that
  /// delivery returns. A handler must not call back into the same
  /// system's driving calls (spawning, stopping, or running the system,
  /// or waiting for an `ask` to answer): the executor is lent for the
  /// duration of a run and those calls would wait for it. On a system
  /// whose dead letters run through the sender-thread trampoline, a
  /// handler must not drive another system either, waiting for its
  /// `ask` included: that system's dead letters are delivered only once
  /// the handler returns.
  ///
  /// [`ActorSystem::new`]: crate::kernel::actor::actor_system::ActorSystem::new
  pub fn tell<M: Any + Send + Sync>(&self, message: M, sender: ActorRef) {
    self.send_message(Message::new(message), sender);
  }

  /// Sends a message to the actor while keeping the sender being handled.
  ///
  /// Mirrors `org.apache.pekko.actor.ActorRef.forward`, which is
  /// `tell(message, context.sender())`.
  pub fn forward(&self, message: Message, context: &mut ActorContext<'_>) {
    context.forward(self, message);
  }

  /// Sends `message` from `sender` to where this handle's messages go.
  ///
  /// A message for a mailbox goes onto its queue without the handle: the
  /// mailbox is the recipient, as Pekko's `Envelope` holds only the message
  /// and the sender. Only when the mailbox turns it away (closed, or a full
  /// bounded queue) does the handle go with it: the mailbox's refused
  /// route, installed when the mailbox was created, hands it to dead
  /// letters on this (the sender's) thread, as Pekko's dead letter mailbox
  /// does.
  pub(crate) fn send_message(&self, message: Message, sender: ActorRef) {
    match &self.endpoint {
      | Endpoint::Mailbox(mailbox) => {
        self.catch_send(mailbox, || {
          mailbox.observer.dispatch(self);
          match Mailbox::send(mailbox, Envelope::without_recipient(message, sender)) {
            | Ok(dispatched) => self.report_unless(dispatched, mailbox),
            | Err(refused) => mailbox.route_refused_all(refused, self),
          }
        });
      },
      | Endpoint::Boundary(boundary) => boundary.post(Envelope::new(self.clone(), message, sender)),
      | Endpoint::GatedBoundary(gated) => gated.gate.send_to_nobody(self, message, sender),
      | Endpoint::RoutedBoundary(routed) => routed.post(Envelope::new(self.clone(), message, sender)),
      | Endpoint::DeadLetters(dead_letters) => dead_letters.boundary.post(Envelope::new(self.clone(), message, sender)),
      | Endpoint::Routed(routed) => routed.send_message(self, message, sender),
    }
  }

  /// Runs `send`, a send to this actor through `mailbox`, and logs a panic in
  /// it, which so never reaches the sender.
  ///
  /// Mirrors `catch handleException` around every send of Pekko's cell
  /// (`actor/dungeon/Dispatch.scala:136-179,226-228`): the classification of
  /// an envelope, the queue, the dispatcher, and, once the actor has stopped,
  /// the dead letters all run inside it. Pekko passes a fatal `Throwable` on to
  /// the sender (`NonFatal`, line 142). A Rust panic does not say whether it is
  /// fatal, so this catches every panic. Without a failure catcher the kernel
  /// cannot catch, and the panic unwinds to the sender.
  pub(crate) fn catch_send(&self, mailbox: &Mailbox<ActorCell>, send: impl FnOnce()) {
    let Some(catcher) = mailbox.failure_catcher() else {
      return send();
    };
    let mut send = Some(send);
    let outcome = catcher.run(&mut || {
      if let Some(send) = send.take() {
        send();
      }
    });
    if matches!(outcome, RunOutcome::Failed { .. }) {
      self.report_failed_send(mailbox, outcome, catcher);
    }
  }

  /// Logs what a send through `mailbox` threw. Once the system is gone nobody
  /// is left to log it, and only the caught value is dropped.
  #[cold]
  fn report_failed_send(&self, mailbox: &Mailbox<ActorCell>, failure: RunOutcome, catcher: &dyn FailureCatcher) {
    let shared = mailbox.executor().and_then(|executor| executor.system_tables());
    match (shared, failure) {
      | (Some(shared), failure) => shared.report_failed_send(self, failure, catcher),
      | (None, RunOutcome::Failed { payload: Some(payload), .. }) => SharedTables::drop_caught(payload, catcher),
      | (None, _) => {},
    }
  }

  /// Reports that a message sent to this actor through `mailbox` was queued
  /// but not `dispatched`, because the executor refused the run twice, as
  /// Pekko's cell catches the rejection of its own sends
  /// (`actor/dungeon/Dispatch.scala:136-179`).
  pub(crate) fn report_unless(&self, dispatched: bool, mailbox: &Mailbox<ActorCell>) {
    if dispatched {
      return;
    }
    if let Some(shared) = mailbox.executor().and_then(|executor| executor.system_tables()) {
      shared.report_rejected_send(self);
    }
  }

  /// Sends a system message to this actor's mailbox or boundary system route
  /// (Pekko's `InternalActorRef.sendSystemMessage`).
  ///
  /// Returns `Ok(true)` when the message was enqueued into an open mailbox,
  /// `Ok(false)` when handled immediately (closed mailbox refused route,
  /// boundary system route, or DeathWatch reply on an unrouted boundary), and
  /// `Err(message)` when an unrouted boundary leaves a non-DeathWatch system
  /// message to the caller's dead-letter route.
  pub(crate) fn send_system_message(&self, message: SystemMessage) -> Result<bool, SystemMessage> {
    match &self.endpoint {
      | Endpoint::Mailbox(mailbox) => Ok(self.send_system_to(mailbox, message)),
      | Endpoint::Routed(routed) => Ok(self.send_system_to(routed.head_mailbox(), message)),
      | Endpoint::RoutedBoundary(routed) => {
        (routed.system_route)(message, self.clone());
        Ok(false)
      },
      | Endpoint::Boundary(_) | Endpoint::GatedBoundary(_) | Endpoint::DeadLetters(_) => {
        if self.detached {
          return Ok(false);
        }
        match message {
          | SystemMessage::Watch { watchee, watcher } => {
            if !self.is_dead_letters() && !watchee.is_dead_letters() && !watcher.is_dead_letters() {
              drop(watcher.send_system_message(SystemMessage::DeathWatchNotification {
                actor: watchee,
                existence_confirmed: false,
                address_terminated: false,
              }));
            }
            Ok(false)
          },
          | SystemMessage::Unwatch { .. } | SystemMessage::DeathWatchNotification { .. } => Ok(false),
          | other => Err(other),
        }
      },
    }
  }

  /// Sends a system message to `mailbox` of this actor, and returns whether it
  /// was queued there. A panic after it was queued, in a run on this thread,
  /// does not take it back.
  fn send_system_to(&self, mailbox: &Arc<Mailbox<ActorCell>>, message: SystemMessage) -> bool {
    let mut queued = false;
    self.catch_send(mailbox, || match mailbox.system_enqueue(message) {
      | Ok(()) => {
        queued = true;
        self.report_unless(Mailbox::schedule(mailbox), mailbox);
      },
      | Err(refused) => mailbox.route_refused_system(refused, self.clone()),
    });
    queued
  }

  /// Sends this actor a `DeathWatchNotification` saying that `actor` has
  /// stopped, through the same route the system uses.
  ///
  /// Mirrors Pekko's internal `InternalActorRef.sendSystemMessage` for a
  /// `DeathWatchNotification(actor, existenceConfirmed, addressTerminated)`.
  /// The receiver decides what the notification means, as it does for one
  /// the system sends: an actor that does not watch `actor` drops it, and a
  /// function reference turns it into `Terminated`. Like its Pekko
  /// counterpart, this is an internal API and not a user-facing promise.
  #[doc(hidden)]
  pub fn send_death_watch_notification(&self, actor: &Self, existence_confirmed: bool, address_terminated: bool) {
    drop(self.send_system_message(SystemMessage::DeathWatchNotification {
      actor: actor.clone(),
      existence_confirmed,
      address_terminated,
    }));
  }

  /// Reports that this temporary reply address has completed.
  pub(crate) fn notify_temporary_reply_termination(&self, watcher: &Self) {
    if !watcher.is_dead_letters() {
      drop(watcher.send_system_message(SystemMessage::DeathWatchNotification {
        actor: self.clone(),
        existence_confirmed: true,
        address_terminated: false,
      }));
    }
  }

  /// Returns the shard boundary this handle posts to, when it has no
  /// mailbox.
  pub(crate) fn boundary(&self) -> Option<&Arc<dyn ShardBoundary>> {
    self.endpoint.boundary_ref()
  }

  /// Returns whether the actor's path is `path`, without copying it.
  pub(crate) fn has_path(&self, path: &ActorPath) -> bool {
    self.path == *path
  }

  /// Returns the key of the identity of the actor: its identifier and
  /// generation.
  pub(crate) fn key(&self) -> (u64, u32) {
    (self.id, self.generation)
  }

  /// Returns the key of this actor as a watch target: its identity and the
  /// address of the place its messages go.
  ///
  /// The identity keeps the same watched actor recognisable across clones,
  /// and the endpoint address keeps a detached no-op reference with the same
  /// identifier and generation distinct from the actor it collides with.
  pub(crate) fn watch_key(&self) -> WatchKey {
    let endpoint = match &self.endpoint {
      | Endpoint::Mailbox(mailbox) => Arc::as_ptr(mailbox) as usize,
      | Endpoint::Boundary(boundary) => Arc::as_ptr(boundary) as *const () as usize,
      | Endpoint::GatedBoundary(gated) => Arc::as_ptr(&gated.boundary) as *const () as usize,
      | Endpoint::RoutedBoundary(routed) => Arc::as_ptr(&routed.boundary) as *const () as usize,
      | Endpoint::DeadLetters(dead_letters) => Arc::as_ptr(&dead_letters.boundary) as *const () as usize,
      | Endpoint::Routed(routed) => Arc::as_ptr(routed) as usize,
    };
    WatchKey::new(self.id, self.generation, endpoint)
  }

  /// Returns the mailbox this handle posts to, when it has a cell.
  pub(crate) fn mailbox_endpoint(&self) -> Option<&Arc<Mailbox<ActorCell>>> {
    match &self.endpoint {
      | Endpoint::Mailbox(mailbox) => Some(mailbox),
      | Endpoint::Routed(routed) => Some(routed.head_mailbox()),
      | Endpoint::Boundary(_) | Endpoint::GatedBoundary(_) | Endpoint::RoutedBoundary(_) | Endpoint::DeadLetters(_) => {
        None
      },
    }
  }

  /// Lets a pointed router head route directly when it buffered nothing.
  pub(crate) fn open_routing_if_empty(&self) {
    if let Endpoint::Routed(routed) = &self.endpoint {
      routed.open_routing_if_empty();
    }
  }

  /// Runs `start` while keeping a deferred router head buffering, and opens
  /// direct routing only after `start` returns `true` if nothing was buffered.
  pub(crate) fn open_routing_if_empty_after(&self, start: impl FnOnce() -> bool) -> bool {
    let enqueues = match &self.endpoint {
      | Endpoint::Routed(routed) => routed.prepare_routing_open(),
      | _ => None,
    };
    let started = start();
    if started {
      if let (Endpoint::Routed(routed), Some(enqueues)) = (&self.endpoint, enqueues) {
        routed.finish_routing_open(enqueues);
      }
    }
    started
  }

  /// Clears the routee table when this handle wraps a routed endpoint,
  /// breaking any `RoutedEndpoint -> routees -> ActorSelection -> anchor`
  /// strong reference cycle upon termination.
  pub(crate) fn clear_routed_routees(&self) {
    if let Endpoint::Routed(routed) = &self.endpoint {
      routed.set_routees(Vec::new());
    }
  }

  pub(crate) fn is_detached(&self) -> bool {
    self.detached
  }

  /// Returns this handle with its system messages dropped, so a `Watch` on
  /// it never answers that it has stopped, while its messages keep their
  /// delivery.
  ///
  /// Mirrors Pekko's `MinimalActorRef`, whose `sendSystemMessage` does
  /// nothing (`ActorRef.scala:475, 489`): a reference outside every system,
  /// such as the standard out logger, is never watched to its end.
  pub(crate) fn minimal(self) -> Self {
    Self { detached: true, ..self }
  }

  /// Returns a handle with this actor's identity that posts into a delivery
  /// entity that swallows everything.
  ///
  /// The port cannot build Pekko's `EvilCollidingActorRef` on its own from a
  /// test, because the fields are private and equality already ignores the
  /// path and the endpoint. This is the limited operation that produces one:
  /// it keeps the identifier, generation, and path of the actor it is called
  /// on and swaps in a no-op shard, so the handle collides with that actor
  /// while being a distinct reference. It is only meaningful on an actor that
  /// has stopped, which [`crate::kernel::actor::ActorContext::stopped_noop_ref`]
  /// checks for.
  pub(crate) fn detached_noop(&self) -> Self {
    Self {
      id: self.id,
      generation: self.generation,
      uid: self.uid,
      path: self.path.clone(),
      endpoint: Endpoint::Boundary(Arc::from(Box::new(executor::NoOpBoundary) as Box<dyn ShardBoundary>)),
      owner_executor: None,
      detached: true,
      kind: ActorRefKind::Unclassified,
    }
  }

  /// Returns the sender a message to this handle carries when it is sent
  /// without one.
  ///
  /// Mirrors Pekko's `Actor.noSender`: `Envelope.apply` replaces a missing
  /// sender with the recipient system's `deadLetters`
  /// (`AbstractDispatcher.scala:43-51`), so the recipient reads it as its
  /// `sender()`, and a reply to it reaches dead letters. Actors, routers,
  /// guardians, dead letters and local paths that resolved to no actor reach
  /// their system's dead letters. A function reference, a temporary replier
  /// and a handle whose system is gone get a reference that drops whatever it
  /// is sent, which a function reference hands to its function as `None`, as
  /// Pekko's `FunctionRef.!` hands the `null` sender on as it is.
  pub fn no_sender(&self) -> ActorRef {
    let dead_letters = match &self.endpoint {
      | Endpoint::Mailbox(mailbox) => mailbox.executor().and_then(|executor| executor.dead_letters()),
      | Endpoint::Routed(routed) => routed.head_mailbox().executor().and_then(|executor| executor.dead_letters()),
      | Endpoint::DeadLetters(_) => Some(self.clone()),
      | Endpoint::GatedBoundary(gated) => gated.gate.dead_letters(),
      | Endpoint::RoutedBoundary(routed) => routed.gate.as_ref().and_then(BoundaryGate::dead_letters),
      | Endpoint::Boundary(_) => None,
    };
    dead_letters.unwrap_or_else(|| {
      let path = ActorPath::from_root(self.path().root().clone()).with_child("temp").with_child("no-sender");
      next_actor_ref(path, Arc::from(Box::new(NoOpBoundary) as Box<dyn ShardBoundary>))
        .with_kind(ActorRefKind::NoSender)
    })
  }

  /// Returns whether this handle is the stand-in for Pekko's `ActorRef.noSender`.
  ///
  /// Handles created by [`Self::no_sender`] when no owning system's dead letters
  /// are available (such as from [`Self::ignore`], a remote reference, a
  /// function reference, or a stopped system) carry this kind rather than a
  /// real actor path.
  #[must_use]
  pub const fn is_no_sender(&self) -> bool {
    matches!(self.kind, ActorRefKind::NoSender)
  }

  /// Returns this handle as the sender a function reference hands to its
  /// function: `None` for the stand-in of Pekko's `Actor.noSender`.
  pub(crate) fn as_sender(&self) -> Option<&ActorRef> {
    if self.is_no_sender() {
      return None;
    }
    Some(self)
  }

  /// Returns whether this handle and `other` send to the same place.
  pub(crate) fn shares_endpoint_with(&self, other: &ActorRef) -> bool {
    self.endpoint.same_as(&other.endpoint)
  }

  /// Returns the tables of the system this handle sends into, while it
  /// exists: through its mailbox, the dead letters of its system, or the gate
  /// of the boundary its system was created with. A handle to its own
  /// boundary, such as a function reference or a temporary replier, has none.
  pub(crate) fn system_tables(&self) -> Option<Arc<SharedTables>> {
    match &self.endpoint {
      | Endpoint::Mailbox(mailbox) => mailbox.executor()?.system_tables(),
      | Endpoint::GatedBoundary(gated) => gated.gate.system_tables(),
      | Endpoint::RoutedBoundary(routed) => match &routed.gate {
        | Some(gate) => gate.system_tables(),
        | None => routed.owner.as_ref()?.upgrade(),
      },
      | Endpoint::DeadLetters(dead_letters) => dead_letters.owner.get()?.upgrade(),
      | Endpoint::Routed(routed) => routed.head_mailbox().executor()?.system_tables(),
      | Endpoint::Boundary(_) => None,
    }
  }

  /// Returns the contexts whose blocking waits may drive the system this
  /// handle sends into, so that a wait for a reply from it can drive that
  /// system. A handle reaches them through its mailbox, the dead letters of
  /// its system, or the gate of the boundary its system was created with. A
  /// handle to its own boundary, such as a function reference or a temporary
  /// replier, answers on the sender's stack and has none, as has a handle to
  /// a mailbox whose system is gone.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn wait_drivers(&self) -> Option<Arc<WaitDrivers>> {
    match &self.endpoint {
      | Endpoint::Mailbox(mailbox) => mailbox.executor().and_then(|executor| executor.wait_drivers()),
      | Endpoint::GatedBoundary(gated) => gated.gate.wait_drivers(),
      | Endpoint::RoutedBoundary(routed) => routed.gate.as_ref().and_then(BoundaryGate::wait_drivers),
      | Endpoint::DeadLetters(dead_letters) => {
        dead_letters.owner.get().and_then(Weak::upgrade).map(|tables| tables.wait_drivers())
      },
      | Endpoint::Routed(routed) => routed.head_mailbox().executor().and_then(|executor| executor.wait_drivers()),
      | Endpoint::Boundary(_) => None,
    }
  }

  /// Returns the actor tree of the system this handle sends into, where an
  /// ask to it registers its reply address under `/temp`, as Pekko's
  /// `PromiseActorRef` registers with the provider of the asked actor
  /// (`pattern/AskSupport.scala` L598-599). A handle reaches it as it reaches
  /// [`Self::system_tables`]; a handle to its own boundary, or to a mailbox
  /// whose system is gone, has none.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn actor_tree(&self) -> Option<Arc<ActorTree>> {
    self.system_tables().map(|tables| tables.temp_container_tree())
  }

  /// Returns the shard key of the system this handle sends into: the
  /// address of its shard boundary. A handle to a mailbox whose system is
  /// gone has no key, and no system answers to zero.
  pub(crate) fn system_key(&self) -> usize {
    match &self.endpoint {
      | Endpoint::Mailbox(mailbox) => mailbox.executor().map_or(0, |executor| executor.key()),
      | Endpoint::Boundary(boundary) => Arc::as_ptr(boundary) as *const () as usize,
      | Endpoint::GatedBoundary(gated) => Arc::as_ptr(&gated.boundary) as *const () as usize,
      | Endpoint::RoutedBoundary(routed) => Arc::as_ptr(&routed.boundary) as *const () as usize,
      | Endpoint::DeadLetters(dead_letters) => Arc::as_ptr(&dead_letters.boundary) as *const () as usize,
      | Endpoint::Routed(routed) => routed.head_mailbox().executor().map_or(0, |executor| executor.key()),
    }
  }
}

/// The counter the fresh handles take their identifiers from.
///
/// The counter sits with the handle it numbers: the executor and the `ask`
/// adaptor both create handles through [`next_actor_ref`] and
/// [`next_actor_id`], so the factory lives here instead of behind the
/// executor's module, whose re-export nothing in the kernel used (the
/// no_std check warned on it while only the adaptor took that path).
#[cfg(target_has_atomic = "64")]
static NEXT_ID: AtomicU64 = AtomicU64::new(0);

#[cfg(not(target_has_atomic = "64"))]
static NEXT_ID: IdAllocator = IdAllocator::new(0);

/// Returns the identifier the next fresh handle carries.
pub(crate) fn next_actor_id() -> u64 {
  #[cfg(target_has_atomic = "64")]
  {
    NEXT_ID.fetch_add(1, Ordering::Relaxed)
  }
  #[cfg(not(target_has_atomic = "64"))]
  {
    NEXT_ID.next()
  }
}

/// The counter the fresh incarnations take their `uid` from.
///
/// Mirrors `ActorCell.newUid`: a signed 32-bit number that starts away from
/// zero and wraps through the whole range. [`UNDEFINED_UID`] is skipped, so
/// a returned `uid` always names an incarnation. `portable-atomic` serves
/// both the 32-bit atomic and its critical-section fallback on `no_std`
/// targets such as `thumbv7em-none-eabihf`.
static NEXT_UID: AtomicI32 = AtomicI32::new(1);

/// Returns the `uid` the next fresh incarnation carries.
///
/// The add wraps in two's complement, as Pekko's `Int` arithmetic does, and
/// a wrapped `0` is skipped and numbered again.
pub(crate) fn next_actor_uid() -> i32 {
  loop {
    let uid = NEXT_UID.fetch_add(1, Ordering::Relaxed);
    if uid != UNDEFINED_UID {
      return uid;
    }
  }
}

/// The singleton ignore reference (`fraktor://local/ignore`).
static IGNORE_REF: Once<ActorRef> = Once::new();

/// Creates one handle with a fresh identifier and generation zero.
pub(crate) fn next_actor_ref(path: ActorPath, boundary: Arc<dyn ShardBoundary>) -> ActorRef {
  ActorRef::new(next_actor_id(), 0, path, boundary)
}

impl Clone for ActorRef {
  fn clone(&self) -> Self {
    Self {
      id: self.id,
      generation: self.generation,
      uid: self.uid,
      path: self.path.clone(),
      endpoint: self.endpoint.clone(),
      owner_executor: self.owner_executor,
      detached: self.detached,
      kind: self.kind,
    }
  }
}

impl PartialEq for ActorRef {
  fn eq(&self, other: &Self) -> bool {
    match (self.kind == ActorRefKind::Remote, other.kind == ActorRefKind::Remote) {
      | (true, true) => self.path == other.path && self.uid.get() == other.uid.get(),
      | (false, false) => self.id == other.id && self.generation == other.generation,
      | (true, false) | (false, true) => false,
    }
  }
}

impl Eq for ActorRef {}

impl Hash for ActorRef {
  fn hash<H: Hasher>(&self, state: &mut H) {
    if self.kind == ActorRefKind::Remote {
      1_u8.hash(state);
      self.path.hash(state);
      self.uid.get().hash(state);
    } else {
      0_u8.hash(state);
      self.id.hash(state);
      self.generation.hash(state);
    }
  }
}

impl fmt::Debug for ActorRef {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    if self.kind == ActorRefKind::Remote {
      write!(formatter, "ActorRef(remote: {}, uid {})", self.path, self.uid.get())
    } else {
      write!(formatter, "ActorRef({}, generation {})", self.id, self.generation)
    }
  }
}

/// Mirrors `org.apache.pekko.actor.ActorRef.toString`, which writes the path
/// and adds `#<uid>` only when the reference names an incarnation. A `uid`
/// of `UNDEFINED_UID` names none, so guardians, dead letters, temporary
/// repliers and unresolved references render as `Actor[<path>]`. A handle
/// of a test actor renders as `TestActor[<path>]`, as
/// `org.apache.pekko.testkit.TestActorRef.toString` overrides it.
impl fmt::Display for ActorRef {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    #[cfg(feature = "test-support")]
    if self.kind == ActorRefKind::TestActor {
      return write!(formatter, "TestActor[{}]", self.path);
    }
    if self.uid.get() == UNDEFINED_UID {
      write!(formatter, "Actor[{}]", self.path)
    } else {
      write!(formatter, "Actor[{}#{}]", self.path, self.uid.get())
    }
  }
}
