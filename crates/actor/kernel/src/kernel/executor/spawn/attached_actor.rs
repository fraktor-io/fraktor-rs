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
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The place of a new actor below its parent, for [`SharedTables`].

use fraktor_actor_kernel_domain::supervision::RestartHistory;

use super::super::{
  children::{ActorNode, ChildRecord, ChildrenHub, ChildrenState, ReservedName},
  executor_value::SharedTables,
  ActorCell,
};
use super::{NewActor, SpawnOrigin};
use crate::kernel::{
  actor::{
    actor_ref::{ActorRef, ActorRefKind},
    error::{ActorCreationError, ActorSpawnError},
    supervision::SupervisorStrategy,
  },
  dispatch::{mailbox::Mailbox, SystemMessage},
  sync::Arc,
};

/// An actor that has its cell and its node, and that its parent does not hold yet.
pub(in super::super) struct AttachedActor {
  name: ReservedName,
  pub(in super::super) self_ref: ActorRef,
  pub(super) kind: ActorRefKind,
  pub(super) parent: Option<ActorRef>,
  pub(in super::super) mailbox: Arc<Mailbox<ActorCell>>,
  node: Arc<ActorNode>,
}

impl AttachedActor {
  /// Returns the children of the parent, where the name of this actor is reserved.
  pub(in super::super) fn parent_hub(&self) -> &Arc<ChildrenHub> {
    self.name.hub()
  }
}

impl SharedTables {
  /// Attaches the head of a pool that starts at once, which nobody can find yet, and
  /// keeps it from running while it makes its routees. Its parent hears of it as
  /// `RepointableActorRef.initialize` tells it, before `point`
  /// (`RepointableActorRef.scala:95-104`).
  ///
  /// # Errors
  ///
  /// Returns the refusal of a parent that takes no child, before any routee exists.
  pub(in super::super) fn attach_pool_head(
    &self,
    head: NewActor,
    parent: Option<ActorRef>,
    #[cfg(feature = "test-support")] strategy: &SupervisorStrategy,
    origin: SpawnOrigin,
    recheck_parent: bool,
  ) -> Result<AttachedActor, ActorCreationError> {
    let hub = Arc::clone(head.name.hub());
    hub
      .state
      .with(|state| self.check_parent_takes(state, &hub, parent.as_ref(), head.kind, origin, recheck_parent))
      .inspect_err(|_| drop(head.mailbox.1.close()))?;
    let head = self.attach_new_actor(
      head,
      parent,
      #[cfg(feature = "test-support")]
      strategy,
    );
    head.mailbox.hold_start();
    head.node.mark_active_before_parent();
    self.tell_parent_of_child(head.parent.as_ref(), &head.self_ref);
    Ok(head)
  }

  /// Gives `actor` its cell and its node. Nobody else can find it yet.
  pub(super) fn attach_new_actor(
    &self,
    actor: NewActor,
    parent: Option<ActorRef>,
    #[cfg(feature = "test-support")] strategy: &SupervisorStrategy,
  ) -> AttachedActor {
    // A top-level actor is created without a parent handle; the user
    // guardian is the parent that creates it.
    let creator = parent.as_ref().unwrap_or_else(|| self.user_guardian());
    let self_ref = actor.self_ref.with_kind(actor.kind).with_parent(creator);
    let (mailbox, node) = self.attach_cell_and_node(
      &self_ref,
      parent.clone(),
      creator,
      actor.props,
      actor.mailbox,
      actor.pool,
      actor.child_names_after,
      false,
      #[cfg(feature = "test-support")]
      strategy,
    );
    #[cfg(feature = "test-support")]
    if let Some(handle) = actor.handle {
      drop(mailbox.attach_handle(handle));
    }
    AttachedActor { name: actor.name, self_ref, kind: actor.kind, parent, mailbox, node }
  }

  /// Puts `actor` under its name below its parent, where others find it from now on
  /// (`initChild`, `dungeon/Children.scala:348`), and returns its node.
  pub(super) fn publish_actor(
    &self,
    actor: AttachedActor,
    strategy: &SupervisorStrategy,
    origin: SpawnOrigin,
    recheck_parent: bool,
  ) -> Result<Arc<ActorNode>, ActorCreationError> {
    let (parent, self_ref) = (actor.parent.clone(), actor.self_ref.clone());
    let (parent_hub, mailbox) = (Arc::clone(actor.parent_hub()), Arc::clone(&actor.mailbox));
    let deferred = origin.is_deferred();
    let is_ready = !deferred && Self::suspend_count_of(parent.as_ref()) == 0;
    let node = self.note_actor(actor, strategy, origin, recheck_parent, is_ready)?;
    if deferred {
      self.ask_to_supervise(parent.as_ref().or(Some(self.user_guardian())), &self_ref);
    }
    if !is_ready {
      Self::file_noted_child(parent.as_ref(), &parent_hub, &self_ref, &mailbox);
    }
    Ok(node)
  }

  /// Gives `child`, which [`note_actor`](Self::note_actor) has noted, one suspend for each of
  /// its parent's (`dungeon/Children.scala:339-347`), and lets others find it from now on
  /// (`initChild`, `dungeon/Children.scala:348`). A child that has ended since is not filed.
  pub(in super::super) fn file_noted_child(
    parent: Option<&ActorRef>,
    parent_hub: &ChildrenHub,
    child: &ActorRef,
    mailbox: &Arc<Mailbox<ActorCell>>,
  ) {
    for _ in 0..Self::suspend_count_of(parent) {
      Self::suspend_new_child(mailbox, child);
    }
    parent_hub.init_child(child);
  }

  /// Notes `actor` in the reservation of its name, and returns its node. Its parent holds it
  /// from now on and stops it with its other children. Others find it at once if `is_ready`,
  /// and otherwise only behind [`file_noted_child`](Self::file_noted_child).
  ///
  /// # Errors
  ///
  /// Returns the refusal of a parent that takes no child any more. The mailbox of `actor` is
  /// closed then.
  pub(in super::super) fn note_actor(
    &self,
    actor: AttachedActor,
    strategy: &SupervisorStrategy,
    origin: SpawnOrigin,
    recheck_parent: bool,
    is_ready: bool,
  ) -> Result<Arc<ActorNode>, ActorCreationError> {
    let AttachedActor { name, self_ref, kind, parent, mailbox, node } = actor;
    let parent_ref = parent.as_ref();
    let spawn_strategy = origin.has_spawn_strategy().then(|| strategy.clone());
    let record = ChildRecord { child: self_ref, history: RestartHistory::new(), spawn_strategy };
    let parent_hub = Arc::clone(name.hub());
    let name_str = name.path().name();
    let refused = parent_hub.state.with(|state| {
      if let Err(error) = self.check_parent_takes(state, &parent_hub, parent_ref, kind, origin, recheck_parent) {
        return Some((error, record));
      }
      if let Some(record) = state.commit_reservation(name_str, record, is_ready) {
        return Some((ActorSpawnError::Terminating, record));
      }
      if state.strategy.is_none() {
        state.strategy = Some(strategy.clone());
      }
      mailbox.enter_table();
      let _entered = node.mark_entered_parent();
      None
    });
    match refused {
      | None => name.mark_used(),
      | Some((error, record)) => {
        // The head of a pool has watched its routees by now, which may end at any time.
        node.mark_start_refused();
        drop(mailbox.close());
        drop(node.take_deferred_pool());
        drop(record);
        drop(name);
        return Err(error.into());
      },
    }
    Ok(node)
  }

  /// Checks that `parent` can take a new actor, in the section of `parent`'s
  /// own [`ChildrenHub`] that commits the child. Upstream nothing is refused
  /// any more once the name is reserved (`dungeon/Children.scala:316-350`).
  ///
  /// A parent that has begun to stop leaves an actor that it would start later
  /// unstarted, so only one that has ended refuses it.
  fn check_parent_takes(
    &self,
    state: &ChildrenState,
    parent_hub: &ChildrenHub,
    parent: Option<&ActorRef>,
    kind: ActorRefKind,
    origin: SpawnOrigin,
    recheck_parent: bool,
  ) -> Result<(), ActorSpawnError> {
    if self.is_terminated() || state.is_terminated_final() {
      return Err(ActorSpawnError::Terminating);
    }
    if origin.is_deferred() {
      let has_ended = match parent {
        | Some(parent) => parent.mailbox_is_closed(),
        | None => false,
      };
      return if has_ended { Err(ActorSpawnError::Terminating) } else { Ok(()) };
    }
    if !recheck_parent {
      return Ok(());
    }
    let Some(parent) = parent else {
      return if self.is_user_guardian_down() { Err(ActorSpawnError::Terminating) } else { Ok(()) };
    };
    if state.is_terminating() {
      parent_hub.note_hook_child_creation_refused();
      return Err(ActorSpawnError::Terminating);
    }
    if state.strategy.is_some() {
      return Ok(());
    }
    // Only a test actor may be the first child of its parent before the parent
    // opened its strategy entry.
    let parent_is_active = self.has_entry(parent);
    if kind.is_test_actor() && (parent_is_active || self.is_guardian(parent)) {
      return Ok(());
    }
    Err(ActorSpawnError::Terminating)
  }

  fn suspend_count_of(parent: Option<&ActorRef>) -> usize {
    parent.and_then(ActorRef::mailbox_endpoint).map_or(0, |parent| parent.suspend_count())
  }

  /// Sends `child` a suspend for one of its parent's (`dungeon/Children.scala:339-347`).
  /// It asks for a run by itself, unless the parent starts the child later. The
  /// cell of the child catches what that throws (`dungeon/Dispatch.scala:151-153`).
  fn suspend_new_child(mailbox: &Arc<Mailbox<ActorCell>>, child: &ActorRef) {
    child.catch_send(mailbox, || match Mailbox::system_send(mailbox, SystemMessage::Suspend) {
      | Ok(refusal) => child.report_refusal(refusal, mailbox),
      | Err(refused) => mailbox.route_refused_system(refused, child.clone()),
    });
  }

  /// Asks the parent of an actor to start it (`RepointableActorRef.scala:95-104`).
  fn ask_to_supervise(&self, parent: Option<&ActorRef>, child: &ActorRef) {
    if let Some(parent) = parent {
      self.send_system(parent, SystemMessage::Supervise { child: child.clone(), is_async: true });
    }
  }
}
