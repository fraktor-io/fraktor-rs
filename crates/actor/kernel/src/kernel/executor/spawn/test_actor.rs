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

//! Creation of the actors a test wraps for [`SharedTables`].

use alloc::{format, string::ToString};
#[cfg(target_has_atomic = "64")]
use portable_atomic::{AtomicU64, Ordering};

use super::{super::executor_value::SharedTables, validate_actor_name, Draft, NewActor, SpawnOrigin};
#[cfg(not(target_has_atomic = "64"))]
use crate::kernel::id_allocator::IdAllocator;
use crate::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::{ActorRef, ActorRefKind},
    error::{ActorCreationError, IllegalStateException},
    supervision::SupervisorStrategy,
    test_support::ActorHandle,
    Props,
  },
  executor::child_names::ChildNames,
  sync::Arc,
};

#[cfg(all(feature = "test-support", target_has_atomic = "64"))]
static NEXT_SPAWN: AtomicU64 = AtomicU64::new(0);

#[cfg(all(feature = "test-support", not(target_has_atomic = "64")))]
static NEXT_SPAWN: IdAllocator = IdAllocator::new(0);

/// Returns the next number from the counter that names test actors without a
/// name, which `TestActorRef` keeps for the whole process
/// (`TestActorRef.scala:161-165`).
#[cfg(feature = "test-support")]
fn next_test_actor_number() -> u64 {
  #[cfg(target_has_atomic = "64")]
  {
    NEXT_SPAWN.fetch_add(1, Ordering::Relaxed)
  }
  #[cfg(not(target_has_atomic = "64"))]
  {
    NEXT_SPAWN.next()
  }
}

impl SharedTables {
  /// Verifies `props` for the test actor at `path`. A test actor is no router,
  /// also when its recipe has one, so it gets the mailbox of that recipe itself
  /// (`TestActorRef.scala:66-71`). Its name is reserved before that
  /// (`TestActorRef.scala:36-45`).
  #[cfg(feature = "test-support")]
  fn draft_test_actor(&self, parent: &ActorRef, path: ActorPath, props: Props) -> Result<Draft, ActorCreationError> {
    let name = self.reserve_child(parent, path)?;
    let verified = self.verify_configuration(&props, name.path())?;
    let mailbox = if props.has_router() { self.plan_mailbox_of(&props) } else { verified };
    Ok(Draft { name, props, mailbox })
  }

  #[cfg(feature = "test-support")]
  fn try_spawn_test_at(
    &self,
    draft: Draft,
    parent: Option<ActorRef>,
    strategy: SupervisorStrategy,
    origin: SpawnOrigin,
    recheck_parent: bool,
    handle: ActorHandle,
  ) -> Result<ActorRef, ActorCreationError> {
    let Draft { name, props, mailbox: plan } = draft;
    let path = name.path().clone();
    let mailbox = match self.build_spawn_mailbox(plan, origin) {
      | Ok(built) => built,
      | Err(payload) => {
        let problem = Self::queue_problem(&path, &props);
        return Err(Self::refuse_queue(problem, payload).into());
      },
    };
    let self_ref = ActorRef::for_mailbox(self.spawn_actor_id(&path), path, Arc::clone(&mailbox.1));
    let actor = NewActor::new(name, self_ref, ActorRefKind::TestActor, props, mailbox).with_handle(handle);
    self.install_actor(actor, parent, strategy, origin, recheck_parent)
  }

  /// Starts an actor a test wraps, attaching `handle` to its cell.
  #[cfg(feature = "test-support")]
  pub(crate) fn try_spawn_test_actor(
    &self,
    supervisor: Option<&ActorRef>,
    props: Props,
    name: Option<&str>,
    handle: ActorHandle,
  ) -> Result<ActorRef, ActorCreationError> {
    // A test actor gets its `ActorHandle` before others can find it, so it
    // starts with its handle attached also when another thread runs it first
    // (`CallingThreadDispatcher.scala:183-191`, `:232-246`, #1224, #1831,
    // #2224).
    self.try_spawn_registered_test_actor(supervisor, props, name, handle)
  }

  /// Spawns the test actor of [`try_spawn_test_actor`](Self::try_spawn_test_actor)
  /// and attaches its handle.
  #[cfg(feature = "test-support")]
  fn try_spawn_registered_test_actor(
    &self,
    supervisor: Option<&ActorRef>,
    props: Props,
    name: Option<&str>,
    handle: ActorHandle,
  ) -> Result<ActorRef, ActorCreationError> {
    if let Some(name) = name {
      validate_actor_name(name)?;
    }
    if self.is_terminated() {
      return Err(IllegalStateException::terminating().into());
    }
    let parent = supervisor.cloned().unwrap_or_else(|| self.user_guardian().clone());
    // A provided guardian is a cell, so a test actor below it is an
    // ordinary child, as `TestActorRef` takes `system.guardian` as its
    // supervisor (`TestActorRef.scala:176`).
    let builtin_parent = self.builtin_user_guardian() == Some(&parent);
    if builtin_parent {
      if self.is_user_guardian_down() {
        return Err(IllegalStateException::terminating().into());
      }
      let guardian_strategy = self.guardian_strategy();
      self.require_restart_clock(&guardian_strategy);
    }
    let props = self.resolve_inherited_props(props, Some(&parent));
    let dispatcher_kind = self.inner.with(|s| self.dispatcher_kind_in(s, props.dispatcher()));
    let label = || name.map_or_else(|| ChildNames::test_actor_name(next_test_actor_number()), str::to_string);
    if builtin_parent {
      let draft = self.draft_test_actor(&parent, parent.path().with_child(&label()), props)?;
      handle.set_dispatcher_kind(dispatcher_kind);
      handle.set_dead_letters(self.dead_letters());
      return self.try_spawn_test_at(
        draft,
        None,
        SupervisorStrategy::default_strategy(),
        SpawnOrigin::Explicit,
        name.is_some(),
        handle,
      );
    }
    let non_actor_supervisor = !self.is_guardian(&parent) && parent.mailbox_endpoint().is_none();
    if non_actor_supervisor {
      let child_name = label();
      let path = parent.path().with_child(&child_name);
      let verified = self.verify_configuration(&props, &path)?;
      let plan = if props.has_router() { self.plan_mailbox_of(&props) } else { verified };
      let message = format!(
        "trying to attach child {} to unknown type of supervisor {}, this is not going to end well",
        child_name,
        parent.path(),
      );
      self.publish_error(&parent, &message);
      handle.set_dispatcher_kind(dispatcher_kind);
      handle.set_dead_letters(self.dead_letters());
      return self.install_unparented_test_actor(path, props, plan, parent, handle);
    }
    self.check_new_child(&parent)?;
    if let Some(name) = name {
      self.check_named_child(&parent, name, true)?;
    }
    // A provided guardian is started with the system, as Pekko's
    // `LocalActorRef` is, so only an unstarted top-level actor is refused
    // (`TestActorRef.scala:37-41` refuses only a `RepointableActorRef`).
    let provided_guardian = self.has_provided_user_guardian() && &parent == self.user_guardian();
    if let Some(created) = self.mailbox_of(&parent).and_then(|mailbox| mailbox.cell_is_created()) {
      assert!(created || self.is_running_actor(&parent) || provided_guardian, "cannot attach a TestActor to an unstarted top-level actor, ensure that it is started by sending a message and observing the reply");
    }
    let existing_strategy = parent.children_hub().and_then(|hub| hub.strategy());
    let strategy = existing_strategy
      .or_else(|| self.mailbox_of(&parent).and_then(|mailbox| mailbox.cell_strategy()))
      .unwrap_or_else(SupervisorStrategy::default_strategy);
    let draft = self.draft_test_actor(&parent, parent.path().with_child(&label()), props)?;
    handle.set_dispatcher_kind(dispatcher_kind);
    handle.set_dead_letters(self.dead_letters());
    self.try_spawn_test_at(draft, Some(parent), strategy, SpawnOrigin::Inherited, name.is_some(), handle)
  }
}
