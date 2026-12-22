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

use alloc::vec::Vec;
use core::mem;

use super::super::executor_value::{Executor, ExecutorState, SharedTables};
use crate::kernel::{
  actor::{actor_ref::ActorRef, FunctionRef, Terminated},
  dispatch::SystemMessage,
  message::Message,
};

impl SharedTables {
  /// Returns whether this executor created the function reference `watcher`
  /// and has since stopped it. A function reference from another executor is
  /// never judged stopped here, since only its owner knows.
  pub(in super::super) fn is_stopped_own_function(&self, s: &ExecutorState, watcher: &ActorRef) -> bool {
    watcher.owner_executor() == Some(self.id) && !s.function_refs.contains(watcher)
  }

  /// Runs `work` on the tables of the system that owns `watcher`, where its
  /// function-ref watch table lives (`FunctionRef.watch` keeps it in the ref
  /// itself), so the strong, weak and context handles of every system share
  /// one registration. A call on the owner's own run stays on it; another
  /// system's handle lends the owner. A watcher whose system is gone keeps
  /// no table, and `gone` answers.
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
  pub(crate) fn function_ref_watch(&self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef {
    self.on_watcher_owner(watcher, target.clone(), |owner| owner.function_ref_watch_here(watcher, target))
  }

  fn function_ref_watch_here(&self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef {
    let watcher = watcher.as_actor_ref();
    let await_termination = target.is_detached() || self.is_live(target) || self.is_untold_guardian(target);
    let watching = self.inner.with(|s| {
      if self.is_stopped_own_function(s, &watcher) {
        return false;
      }
      if !s.function_watching.iter().any(|(held, watched)| held == &watcher && Self::same_watch_target(watched, target))
      {
        s.function_watching.push((watcher.clone(), target.clone()));
      }
      true
    });
    // A watch of an ended target gets its own notice even if the pair is already registered.
    if watching && !await_termination {
      if self.owns(target) {
        let notice = Terminated::new(target.clone(), false, false);
        watcher.send_message(Message::new(notice), target.clone());
      } else {
        self.send_system_message(target, SystemMessage::Watch { watchee: target.clone(), watcher });
      }
    }
    target.clone()
  }

  /// Stops the function reference `watcher` from watching `target`.
  pub(crate) fn function_ref_unwatch(&self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef {
    self.on_watcher_owner(watcher, target.clone(), |owner| owner.remove_function_watch(watcher, target, false))
  }

  /// Resends an explicit function-ref unwatch to a foreign target.
  pub(crate) fn repeatable_function_ref_unwatch(&self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef {
    self.on_watcher_owner(watcher, target.clone(), |owner| owner.remove_function_watch(watcher, target, true))
  }

  fn remove_function_watch(&self, watcher: &FunctionRef, target: &ActorRef, resend: bool) -> ActorRef {
    let watcher = watcher.as_actor_ref();
    let (dropped, still_watched) = self.inner.with(|s| {
      let mut kept = Vec::with_capacity(s.function_watching.len());
      let mut dropped = Vec::new();
      for pair in mem::take(&mut s.function_watching) {
        if pair.0 == watcher && Self::same_watch_target(&pair.1, target) {
          dropped.push(pair);
        } else {
          kept.push(pair);
        }
      }
      s.function_watching = kept;
      let still_watched = s
        .non_cell_watching
        .iter()
        .any(|entry| entry.watcher == watcher && Self::same_watch_target(&entry.watchee, target));
      (dropped, still_watched)
    });
    let removed = !dropped.is_empty();
    drop(dropped);
    if (removed || resend) && !still_watched && !self.owns(target) && !target.is_detached() {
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
    self.inner.with(|s| {
      s.function_watching.iter().any(|(held, watched)| held == &watcher && Self::same_watch_target(watched, target))
    })
  }

  /// Tells the function references registered through the dedicated table
  /// that `target` has ended.
  pub(in super::super) fn notify_function_watchers(
    &self,
    target: &ActorRef,
    existence_confirmed: bool,
    address_terminated: bool,
  ) -> Vec<ActorRef> {
    let watchers: Vec<ActorRef> = self.inner.with(|s| {
      s.function_watching
        .iter()
        .filter(|(_, watched)| Self::same_watch_target(watched, target))
        .map(|(watcher, _)| watcher.clone())
        .collect()
    });
    for watcher in &watchers {
      let notice = Terminated::new(target.clone(), existence_confirmed, address_terminated);
      self.send_terminated_to_non_cell(watcher, Message::new(notice), target.clone());
    }
    watchers
  }
}
