// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The calls of [`WeakActorSystem`] that make, watch and remove function references, and the one that
//! waits for the cell they are registered on.

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::actor::error::FunctionRefError;
use crate::kernel::actor::FunctionRef;
use crate::kernel::executor::Executor;
use crate::kernel::message::Message;

/// How many runs of hand-driven mailboxes one call of [`WeakActorSystem::drive_until_started`] makes
/// at most. Only system work that never ends, such as a `pre_start` that starts an actor like itself,
/// reaches this limit.
const MAX_START_RUNS: usize = 16_384;

impl WeakActorSystem {
  /// Returns whether `actor` has its cell, and does what the calling thread can do to give it one.
  ///
  /// An actor that is made from outside its parent has none until the parent has handled its
  /// `Supervise` (`RepointableActorRef.scala:94-136`). In Pekko another thread runs the parent. On a
  /// host without threads, or in a system that is driven by hand, only the caller can. So this runs
  /// the mailboxes of hand-driven dispatchers that hold system messages, as the start of a system does
  /// for its extensions (#2875), until `actor` has its cell or none is left. Such a run hands an actor
  /// at most one normal message. It leaves every actor that an executor runs alone.
  #[doc(hidden)]
  pub fn drive_until_started(&self, actor: &ActorRef) -> bool {
    Executor::actor_owner(actor).is_some_and(|owner| {
      Executor::lend(&owner, |executor| executor.run_system_work_until_started(actor, MAX_START_RUNS))
    })
  }

  /// Starts a handle whose shard runs `handler` for each delivered message.
  ///
  /// # Panics
  ///
  /// Panics while `/system` stops and once the system has ended, as
  /// [`ActorSystem::function_ref`](crate::kernel::actor::actor_system::ActorSystem::function_ref)
  /// does.
  pub fn function_ref<H>(&self, name: &str, handler: H) -> ActorRef
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    Executor::lend(&self.upgrade(), |executor| executor.function_ref(name, handler))
  }

  /// Registers a function on the cell of `parent` and returns its handle, while that cell
  /// accepts registrations.
  ///
  /// Mirrors `ActorCell.addFunctionRef(f, name)` called on another actor's cell, as Pekko's
  /// stream stages do on the stream supervisor's cell (`GraphStage.scala:255-271`,
  /// `ActorRefSource.scala:73-88`): the reference lives below `parent`, its path segment
  /// carries `-{name}` when `name` is non-empty, and it ends when `parent` ends or removes it.
  /// The registration goes to the system that owns `parent`, whichever system's handle this
  /// is, and a stale `parent` of a name that was created again does not reach the new actor.
  ///
  /// # Errors
  ///
  /// - [`FunctionRefError::NoCell`] until the parent of `parent` has started it. An actor that
  ///   is made from outside its parent has no cell before that (`RepointableActorRef.scala:94-136`).
  /// - [`FunctionRefError::Ended`] once `parent` has ended its function references, or when
  ///   either system is gone.
  /// - [`FunctionRefError::NotAnActor`] when `parent` is not an actor, such as a function
  ///   reference or the dead letters.
  ///
  /// # Examples
  ///
  /// ```
  /// use fraktor_actor_kernel::kernel::actor::{
  ///   actor_ref::ActorRef, actor_system::WeakActorSystem, error::FunctionRefError, FunctionRef,
  /// };
  ///
  /// fn register_stage(system: &WeakActorSystem, parent: &ActorRef) -> Result<FunctionRef, FunctionRefError> {
  ///   system.try_add_function_ref(parent, "stage", |_sender, _message| {})
  /// }
  /// ```
  pub fn try_add_function_ref<H>(
    &self,
    parent: &ActorRef,
    name: &str,
    handler: H,
  ) -> Result<FunctionRef, FunctionRefError>
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    let ended = || FunctionRefError::Ended { parent: parent.path() };
    let _caller = self.executor.upgrade().ok_or_else(ended)?;
    let owner = Executor::actor_owner(parent).ok_or_else(ended)?;
    Executor::lend(&owner, |executor| executor.try_add_function_ref(parent, name, handler))
  }

  /// Removes the function reference `target` that was registered on the
  /// cell of `parent`.
  ///
  /// Mirrors `ActorCell.removeFunctionRef`: the reference's watchers receive
  /// `Terminated` and later messages to it go to dead letters. Removing it
  /// again changes nothing, and neither does removing it once the system is
  /// gone, as Pekko's stream stages ignore a failing removal in `postStop`
  /// (`ActorRefSource.scala:92-96`).
  ///
  /// # Panics
  ///
  /// Panics when `target` is not a function reference of `parent`, as the
  /// original's `require` fails.
  pub fn remove_function_ref(&self, parent: &ActorRef, target: &FunctionRef) {
    let Some(_caller) = self.executor.upgrade() else { return };
    if let Some(owner) = Executor::actor_owner(parent) {
      Executor::lend(&owner, |executor| executor.remove_function_ref(parent, target))
        .unwrap_or_else(|error| panic!("{error}"));
    }
  }

  /// Registers the function reference `watcher` to receive the `Terminated`
  /// of `target` as a message to its function.
  ///
  /// Mirrors `FunctionRef.watch` reached through a non-owning handle.
  pub fn function_ref_watch(&self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef {
    let _caller = self.upgrade();
    Executor::actor_owner(&watcher.as_actor_ref()).map_or_else(
      || target.clone(),
      |owner| Executor::lend(&owner, |executor| executor.function_ref_watch(watcher, target)),
    )
  }

  /// Stops the function reference `watcher` from watching `target`.
  ///
  /// Mirrors `FunctionRef.unwatch`, which is idempotent.
  pub fn function_ref_unwatch(&self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef {
    let _caller = self.upgrade();
    Executor::actor_owner(&watcher.as_actor_ref()).map_or_else(
      || target.clone(),
      |owner| Executor::lend(&owner, |executor| executor.function_ref_unwatch(watcher, target)),
    )
  }

  /// Returns whether the function reference `watcher` watches `target`.
  ///
  /// Mirrors `FunctionRef.isWatching`.
  pub fn function_ref_is_watching(&self, watcher: &FunctionRef, target: &ActorRef) -> bool {
    let _caller = self.upgrade();
    Executor::actor_owner(&watcher.as_actor_ref())
      .is_some_and(|owner| Executor::lend(&owner, |executor| executor.function_ref_is_watching(watcher, target)))
  }
}
