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

use alloc::string::ToString;
#[cfg(target_has_atomic = "64")]
use portable_atomic::{AtomicU64, Ordering};

use super::{super::executor_value::SharedTables, validate_actor_name, Draft, SpawnOrigin};
#[cfg(not(target_has_atomic = "64"))]
use crate::kernel::id_allocator::IdAllocator;
use crate::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::{ActorRef, ActorRefKind},
    error::{ActorCreationError, ConfigurationException, IllegalStateException, InvalidActorNameException},
    supervision::SupervisorStrategy,
    test_support::ActorHandle,
    Props,
  },
  executor::{child_names::ChildNames, guardian::Guardian},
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
  /// (`TestActorRef.scala:66-71`).
  #[cfg(feature = "test-support")]
  fn draft_test_actor(&self, path: ActorPath, props: Props) -> Result<Draft, ConfigurationException> {
    let verified = self.verify_configuration(&props, &path)?;
    let mailbox = if props.has_router() { self.plan_mailbox_of(&props) } else { verified };
    Ok(Draft { path, props, mailbox })
  }

  #[cfg(feature = "test-support")]
  #[allow(clippy::too_many_arguments)]
  fn try_spawn_test_at(
    &self,
    draft: Draft,
    parent: Option<ActorRef>,
    strategy: SupervisorStrategy,
    origin: SpawnOrigin,
    require_unique_name: bool,
    handle: ActorHandle,
  ) -> Result<ActorRef, ActorCreationError> {
    let Draft { path, props, mailbox: plan } = draft;
    let built = self.build_spawn_mailbox(plan, origin);
    let (capacities, mailbox) = match built {
      | Ok(built) => built,
      | Err(payload) => {
        let problem = Self::queue_problem(&path, &props);
        return Err(Self::refuse_queue(problem, payload).into());
      },
    };
    let self_ref = ActorRef::for_mailbox(Self::spawn_actor_id(&self.inner, &path), path.clone(), Arc::clone(&mailbox));
    self.install_actor_inner(
      self_ref,
      mailbox,
      path,
      props,
      parent,
      strategy,
      origin,
      ActorRefKind::TestActor,
      require_unique_name,
      capacities,
      Some(handle),
    )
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
    // A calling-thread test actor attaches its `ActorHandle` to its own
    // mailbox right before `finish_installed_actor` schedules `Create`, so it
    // starts with its handle attached without holding back unrelated
    // calling-thread actors (`CallingThreadDispatcher.scala:183-191`, `:232-246`,
    // #1224, #1831, #2224).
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
      let (down, guardian_strategy) =
        self.inner.with(|s| (s.lifecycle.is_down(Guardian::User), s.guardian_strategy.clone()));
      if down {
        return Err(IllegalStateException::terminating().into());
      }
      self.require_restart_clock(&guardian_strategy);
    }
    let props = self.resolve_inherited_props(props, Some(&parent));
    let dispatcher_kind = self.inner.with(|s| Self::dispatcher_kind_in(s, props.dispatcher()));
    if builtin_parent {
      let label = match name {
        | Some(name) => name.to_string(),
        | None => ChildNames::test_actor_name(next_test_actor_number()),
      };
      let path = self.root.with_child("user").with_child(&label);
      if name.is_some() && self.tree.has_child_name(&self.user_guardian().path(), &label) {
        return Err(InvalidActorNameException::name_taken(&label).into());
      }
      let draft = self.draft_test_actor(path, props)?;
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
    let parent_check = self.inner.with(|s| match s.parent_entry(&parent) {
      | Some(entry) => {
        if entry.is_terminating() {
          Some(Err(IllegalStateException::terminating().into()))
        } else if let Some(name) = name {
          if entry.children.has_name(name) {
            Some(Err(InvalidActorNameException::name_taken(name).into()))
          } else {
            Some(Ok(()))
          }
        } else {
          Some(Ok(()))
        }
      },
      | None => None,
    });
    match parent_check {
      | Some(Err(error)) => return Err(error),
      | Some(Ok(())) => {},
      | None => {
        if !self.is_live(&parent) && !self.is_guardian(&parent) {
          return Err(IllegalStateException::terminating().into());
        }
      },
    }
    if self.is_terminating(&parent) {
      return Err(IllegalStateException::terminating().into());
    }
    let (is_function_ref, existing_strategy) = self
      .inner
      .with(|s| (s.function_refs.contains(&parent), s.parent_entry(&parent).map(|entry| entry.strategy.clone())));
    let (strategy, origin) = if is_function_ref {
      match existing_strategy {
        | Some(strategy) => (strategy, SpawnOrigin::Inherited),
        | None => (SupervisorStrategy::default_strategy(), SpawnOrigin::Explicit),
      }
    } else {
      // A provided guardian is started with the system, as Pekko's
      // `LocalActorRef` is, so only an unstarted top-level actor is refused
      // (`TestActorRef.scala:37-41` refuses only a `RepointableActorRef`).
      let provided_guardian = self.has_provided_user_guardian() && &parent == self.user_guardian();
      if let Some(created) = self.mailbox_of(&parent).and_then(|mailbox| mailbox.cell_is_created()) {
        assert!(created || self.is_running(&parent) || provided_guardian, "cannot attach a TestActor to an unstarted top-level actor, ensure that it is started by sending a message and observing the reply");
      }
      let strategy = match existing_strategy {
        | Some(strategy) => strategy,
        | None => self
          .mailbox_of(&parent)
          .and_then(|mailbox| mailbox.cell_strategy())
          .unwrap_or_else(SupervisorStrategy::default_strategy),
      };
      (strategy, SpawnOrigin::Inherited)
    };
    let path = match name {
      | Some(name) => parent.path().with_child(name),
      | None => parent.path().with_child("$generated"),
    };
    let draft = self.draft_test_actor(path, props)?;
    handle.set_dispatcher_kind(dispatcher_kind);
    handle.set_dead_letters(self.dead_letters());
    let label = match name {
      | Some(name) => name.to_string(),
      | None => ChildNames::test_actor_name(next_test_actor_number()),
    };
    let path = parent.path().with_child(&label);
    self.try_spawn_test_at(Draft { path, ..draft }, Some(parent), strategy, origin, name.is_some(), handle)
  }
}
