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

//! The watches a function reference keeps itself for [`SharedTables`].

use super::super::executor_value::{Executor, SharedTables};
use crate::kernel::{
  actor::{actor_ref::ActorRef, FunctionRef},
  dispatch::SystemMessage,
};

impl SharedTables {
  /// Returns whether this executor created the function reference `watcher`
  /// and has since stopped it. A function reference from another executor is
  /// never judged stopped here, since only its owner knows.
  pub(in super::super) fn is_stopped_own_function(&self, watcher: &ActorRef) -> bool {
    watcher.owner_executor() == Some(self.id) && watcher.function_ref_state().is_some_and(|state| !state.is_live())
  }

  /// Runs `work` on the tables of the system that owns `watcher`, where its
  /// system routes live, so the strong, weak and context handles of every
  /// system share one registration. A call on the owner's own run stays on it;
  /// another system's handle lends the owner. A watcher whose system is gone
  /// keeps no table, and `gone` answers.
  fn on_watcher_owner<R>(&self, watcher: &FunctionRef, gone: R, work: impl FnOnce(&SharedTables) -> R) -> R {
    let Some(tables) = watcher.as_actor_ref().system_tables() else { return gone };
    if tables.id == self.id {
      return work(self);
    }
    match tables.self_handle.upgrade() {
      | Some(owner) => Executor::lend(&owner, |executor| work(executor)),
      | None => work(&tables),
    }
  }

  /// Registers the function reference `watcher` to receive the
  /// `Terminated` of `target` as a message.
  ///
  /// As in Pekko's `FunctionRef.watch` (`ActorRef.scala:1038-1046`), `watcher`
  /// notes `target` in its own [`super::FunctionRefState`] and then sends it a
  /// `Watch`, whether `target` is alive or not. So `target` alone decides who
  /// hears of its end: it answers a `Watch` that finds it ended (#2520).
  pub(crate) fn function_ref_watch(&self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef {
    self.on_watcher_owner(watcher, target.clone(), |owner| owner.function_ref_watch_here(watcher, target))
  }

  fn function_ref_watch_here(&self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef {
    let watcher = watcher.as_actor_ref();
    if let Some(fn_state) = watcher.function_ref_state() {
      fn_state.watch_own(&watcher, target);
    }
    self.send_system_message(target, SystemMessage::Watch { watchee: target.clone(), watcher });
    target.clone()
  }

  /// Stops the function reference `watcher` from watching `target`, which gets
  /// an `Unwatch` in any case (`ActorRef.scala:1054-1062`), unless
  /// `ActorSystem::watch` still watches it for `watcher`.
  pub(crate) fn function_ref_unwatch(&self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef {
    self.on_watcher_owner(watcher, target.clone(), |owner| owner.function_ref_unwatch_here(watcher, target))
  }

  fn function_ref_unwatch_here(&self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef {
    let watcher = watcher.as_actor_ref();
    let still_watched = watcher.function_ref_state().is_some_and(|state| state.unwatch_own(&watcher, target));
    if !still_watched {
      self.send_system_message(target, SystemMessage::Unwatch { watchee: target.clone(), watcher });
    }
    target.clone()
  }

  /// Returns whether the function reference `watcher` watches `target`.
  pub(crate) fn function_ref_is_watching(&self, watcher: &FunctionRef, target: &ActorRef) -> bool {
    self.on_watcher_owner(watcher, false, |owner| owner.function_ref_is_watching_here(watcher, target))
  }

  fn function_ref_is_watching_here(&self, watcher: &FunctionRef, target: &ActorRef) -> bool {
    let watcher = watcher.as_actor_ref();
    self.owns(&watcher) && watcher.function_ref_state().is_some_and(|state| state.is_watching_own(&watcher, target))
  }
}
