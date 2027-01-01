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

//! The functions that an actor registers on its cell (`dungeon/Children.scala:81-112`).

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::error::ForeignFunctionRefError;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::FunctionRef;
use crate::kernel::message::Message;

impl ActorContext<'_> {
  /// Registers a function on this actor's cell and returns its handle.
  ///
  /// Mirrors `ActorCell.addFunctionRef`: the reference lives below this
  /// actor's path, runs `handler` for each message sent to it with the
  /// message's sender, ends when this actor ends, and can be removed
  /// with [`remove_function_ref`](Self::remove_function_ref).
  ///
  /// # Panics
  ///
  /// Panics when the actor system has terminated or this actor has ended.
  pub fn add_function_ref<H>(&mut self, handler: H) -> FunctionRef
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    let parent = self.self_ref();
    self.shared.add_function_ref(&parent, handler)
  }

  /// Registers a function on this actor's cell with an optional name suffix
  /// and returns its handle.
  ///
  /// Mirrors `ActorCell.addFunctionRef(f, name)`: when `name` is non-empty,
  /// the generated path segment includes `-{name}`.
  ///
  /// # Panics
  ///
  /// Panics when the actor system has terminated or this actor has ended.
  pub fn add_function_ref_with_name<H>(&mut self, name: &str, handler: H) -> FunctionRef
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    let parent = self.self_ref();
    self.shared.add_function_ref_with_name(&parent, name, handler)
  }

  /// Removes a function reference this actor created with
  /// [`add_function_ref`](Self::add_function_ref).
  ///
  /// Mirrors `ActorCell.removeFunctionRef`: the reference's watchers
  /// receive `Terminated` and later messages to it go to dead letters.
  /// Removing one's own reference again changes nothing.
  ///
  /// # Errors
  ///
  /// Returns [`ForeignFunctionRefError`] when `target` is a function reference
  /// of another actor. Returned from the actor's own hook or `receive`, it fails
  /// the actor as the original's `require` does (`Children.scala:98`).
  pub fn remove_function_ref(&mut self, target: &FunctionRef) -> Result<(), ForeignFunctionRefError> {
    let parent = self.self_ref();
    self.shared.remove_function_ref(&parent, target)
  }

  /// Removes `target` if it is a live function reference created by this actor.
  ///
  /// Mirrors the `FunctionRef` branch of Pekko's `ActorContextAdapter.stop`:
  /// when `target` is a direct child function reference of this actor, it is
  /// removed and stopped (notifying watchers and sending later messages to
  /// dead letters) and this method returns `true`. Otherwise it returns
  /// `false` without changing anything.
  pub fn try_remove_function_ref(&mut self, target: &ActorRef) -> bool {
    let parent = self.self_ref();
    self.shared.try_remove_function_ref(&parent, target)
  }

  /// Registers the function reference `watcher` to receive the
  /// `Terminated` of `target` as a message to its function.
  ///
  /// Mirrors `FunctionRef.watch`, lent through the context because the
  /// handle itself holds no executor reference.
  /// The registration survives the notice until
  /// [`function_ref_unwatch`](Self::function_ref_unwatch) or the
  /// reference's own stop.
  pub fn function_ref_watch(&mut self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef {
    self.shared.function_ref_watch(watcher, target)
  }

  /// Stops the function reference `watcher` from watching `target`.
  ///
  /// Mirrors `FunctionRef.unwatch`, which is idempotent.
  pub fn function_ref_unwatch(&mut self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef {
    self.shared.function_ref_unwatch(watcher, target)
  }

  /// Returns whether the function reference `watcher` watches `target`.
  ///
  /// Mirrors `FunctionRef.isWatching`.
  pub fn function_ref_is_watching(&self, watcher: &FunctionRef, target: &ActorRef) -> bool {
    self.shared.function_ref_is_watching(watcher, target)
  }
}
