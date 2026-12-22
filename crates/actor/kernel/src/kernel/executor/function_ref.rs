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

//! Creation, registration, and end of function references for [`SharedTables`].

use alloc::{
  boxed::Box,
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::mem;

use super::{
  executor_value::{ParentEntry, SharedTables, WaitReason},
  FunctionBoundary, ShardBoundary,
};
use crate::kernel::{
  actor::{
    actor_ref::{next_actor_ref, next_actor_uid, ActorRef},
    FunctionRef,
  },
  message::Message,
  sync::Arc,
};

mod watch;

impl SharedTables {
  /// Creates the boundary of a function reference, which tells a waiting
  /// caller when its handler has run.
  fn function_boundary(&self, boundary: FunctionBoundary) -> Arc<dyn ShardBoundary> {
    match &self.arrivals {
      | Some(arrivals) => Arc::from(Box::new(boundary.with_arrivals(Arc::clone(arrivals))) as Box<dyn ShardBoundary>),
      | None => Arc::from(Box::new(boundary) as Box<dyn ShardBoundary>),
    }
  }

  pub(crate) fn function_ref<H>(&self, name: &str, handler: H) -> ActorRef
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    self.assert_running();
    let path = self.root.with_child("system").with_child(name);
    let dead_letters = self.dead_letters();
    let boundary = self.function_boundary(FunctionBoundary::new_naming_recipient(
      FunctionBoundary::function_handler(handler),
      dead_letters,
    ));
    let reference = next_actor_ref(path, boundary)
      .with_uid(next_actor_uid())
      .with_owner_executor(self.id)
      .with_system_route(self.non_cell_system_route())
      .with_owner_tables(self.self_shared())
      .with_parent(&self.system_guardian);
    self.inner.with(|s| s.function_refs.push(reference.clone()));
    self.tree.insert_function_ref(&self.system_guardian.path(), name.to_string(), reference.clone());
    reference
  }

  /// Registers a function reference below `parent`, running `handler`
  /// for each message it receives.
  pub(crate) fn add_function_ref<H>(&self, parent: &ActorRef, handler: H) -> FunctionRef
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    self.add_function_ref_with_name(parent, "", handler)
  }

  /// Registers a function reference below `parent` with an optional name
  /// suffix, running `handler` for each message it receives.
  pub(crate) fn add_function_ref_with_name<H>(&self, parent: &ActorRef, name_suffix: &str, handler: H) -> FunctionRef
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    self.assert_running();
    let base = self.next_function_ref_name(parent);
    let (reference, name) = self.prepare_function_ref(parent, base, name_suffix, handler);
    self.inner.with(|s| {
      s.function_refs.push(reference.clone());
      s.function_parents.push((reference.clone(), parent.clone()));
    });
    self.tree.insert_function_ref(&parent.path(), name, reference.clone());
    FunctionRef::new(reference)
  }

  /// Publishes a function reference if its owning cell still accepts registrations.
  ///
  /// A cell accepts them until its `finishTerminate` closes the table after
  /// `postStop`, which includes the wait for its children to stop. Refusing
  /// a registration after that point is this port's contract: Pekko's
  /// `addFunctionRef` adds to a cell that has already stopped its function
  /// references, and that reference is never stopped.
  pub(crate) fn try_add_function_ref<H>(&self, parent: &ActorRef, name_suffix: &str, handler: H) -> Option<FunctionRef>
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    if !self.owns(parent) || self.is_terminated() {
      return None;
    }
    let base = self.inner.with(|state| {
      let entry = state.actors.get_mut(&parent.key())?;
      (!entry.function_ref_registration_closed).then(|| entry.child_names.next_function_ref())
    })?;
    let (reference, name) = self.prepare_function_ref(parent, base, name_suffix, handler);
    let parent_path = parent.path();
    self
      .inner
      .with(|state| {
        let parent_accepts = state.entry(parent).is_some_and(|entry| !entry.function_ref_registration_closed);
        if !parent_accepts {
          return false;
        }
        state.function_refs.push(reference.clone());
        state.function_parents.push((reference.clone(), parent.clone()));
        self.tree.insert_function_ref(&parent_path, name, reference.clone());
        true
      })
      .then(|| FunctionRef::new(reference))
  }

  fn prepare_function_ref<H>(
    &self,
    parent: &ActorRef,
    base: String,
    name_suffix: &str,
    handler: H,
  ) -> (ActorRef, String)
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    let name = if name_suffix.is_empty() { base } else { format!("{base}-{name_suffix}") };
    let path = parent.path().with_child(&name);
    let dead_letters = self.dead_letters();
    let boundary = self.function_boundary(FunctionBoundary::new_with_dead_letters(
      FunctionBoundary::function_handler(handler),
      dead_letters,
    ));
    let reference = next_actor_ref(path, boundary)
      .with_uid(next_actor_uid())
      .with_owner_executor(self.id)
      .with_system_route(self.non_cell_system_route())
      .with_owner_tables(self.self_shared())
      .with_parent(parent);
    (reference, name)
  }

  /// Removes the function reference `target` that `parent` created.
  pub(crate) fn remove_function_ref(&self, parent: &ActorRef, target: &FunctionRef) {
    let target = target.as_actor_ref();
    assert!(
      target.parent_key() == Some(parent.key()),
      "removeFunctionRef: {} is not a function ref of {}",
      target.path(),
      parent.path()
    );
    let present = self.inner.with(|s| s.function_refs.contains(&target));
    if present {
      self.stop_function_ref(&target);
    }
  }

  /// Removes `target` if it is a live function reference registered under
  /// `parent`, returning `true` when it was removed.
  pub(crate) fn try_remove_function_ref(&self, parent: &ActorRef, target: &ActorRef) -> bool {
    if target.parent_key() != Some(parent.key()) {
      return false;
    }
    let present = self.inner.with(|s| s.function_refs.contains(target));
    if present {
      self.stop_function_ref(target);
      return true;
    }
    false
  }

  /// Removes `target` from the live function reference table and closes
  /// its boundary. Returns `false` when another stop took it first.
  fn close_function_ref(&self, target: &ActorRef) -> bool {
    let reference = self.inner.with(|s| {
      s.entryless_child_names.remove(&target.key());
      s.function_refs.iter().position(|reference| reference == target).map(|index| s.function_refs.remove(index))
    });
    let Some(reference) = reference else {
      return false;
    };
    self.tree.remove_function_ref(&target.path().parent(), target);
    if let Some(boundary) = reference.boundary() {
      boundary.close();
    }
    true
  }

  /// Ends one live function reference.
  ///
  /// Only the stop that takes `target` out of the live table goes on, as
  /// Pekko's `sendTerminated` empties `_watchedBy` once
  /// (`ActorRef.scala:899-927`): a parent's stop that reaches a reference a
  /// termination callback already stopped tells nobody again.
  pub(super) fn stop_function_ref(&self, target: &ActorRef) {
    if !self.close_function_ref(target) {
      return;
    }
    self.stop_function_refs_of(target);
    self.unwatch_non_cell(target);
    if self.stop_children_and_wait(target, WaitReason::Termination) || self.owned_refs_pending(target) {
      self.inner.with(|s| {
        if !s.waiting_function_refs.contains(target) {
          s.waiting_function_refs.push(target.clone());
        }
      });
      return;
    }
    self.finish_function_ref(target);
  }

  /// Returns whether a function reference owned by `target` is still unfinished.
  pub(super) fn owned_refs_pending(&self, target: &ActorRef) -> bool {
    let owned: Vec<ActorRef> = self.inner.with(|s| {
      s.function_parents
        .iter()
        .filter(|(held, owner)| owner == target && held != target)
        .map(|(held, _)| held.clone())
        .collect()
    });
    for held in owned {
      let active = self.inner.with(|s| s.function_refs.contains(&held) || s.waiting_function_refs.contains(&held));
      if active || self.tree.has_cell_children(&held.path()) {
        return true;
      }
    }
    false
  }

  /// Finishes a function reference whose children and owned references have all ended.
  pub(super) fn finish_function_ref(&self, target: &ActorRef) {
    let (owner, dropped_waiting, dropped_parents) = self.inner.with(|s| {
      let mut kept_w = Vec::with_capacity(s.waiting_function_refs.len());
      let mut dropped_w = Vec::new();
      for held in mem::take(&mut s.waiting_function_refs) {
        if &held == target {
          dropped_w.push(held);
        } else {
          kept_w.push(held);
        }
      }
      s.waiting_function_refs = kept_w;
      let owner = s.function_parents.iter().find(|(held, _)| held == target).map(|(_, owner)| owner.clone());
      let mut kept_p = Vec::with_capacity(s.function_parents.len());
      let mut dropped_p = Vec::new();
      for pair in mem::take(&mut s.function_parents) {
        if &pair.0 == target {
          dropped_p.push(pair);
        } else {
          kept_p.push(pair);
        }
      }
      s.function_parents = kept_p;
      (owner, dropped_w, dropped_p)
    });
    drop(dropped_waiting);
    drop(dropped_parents);
    self.notify_non_cell_watchers(target, true, false);
    self.run_termination_callbacks(target);
    let dropped_ref_parents: Vec<ParentEntry> = self.inner.with(|s| {
      s.hook_child_creation_refused.remove(&target.key());
      let mut kept = Vec::with_capacity(s.ref_parents.len());
      let mut dropped = Vec::new();
      for entry in mem::take(&mut s.ref_parents) {
        if &entry.parent == target {
          dropped.push(entry);
        } else {
          kept.push(entry);
        }
      }
      s.ref_parents = kept;
      dropped
    });
    drop(dropped_ref_parents);
    if let Some(owner) = owner {
      let owner_waiting = self.inner.with(|s| s.waiting_function_refs.contains(&owner));
      if owner_waiting && !self.tree.has_cell_children(&owner.path()) && !self.owned_refs_pending(&owner) {
        self.finish_function_ref(&owner);
      }
    }
    self.check_guardian_branch_progress();
  }

  /// Closes the registration table of `parent` and ends every function
  /// reference it holds, as Pekko's `finishTerminate` runs `stopFunctionRefs`
  /// after `postStop` (`FaultHandling.scala:247-260`, `Children.scala:115-120`).
  /// The table is closed and emptied under one lock, so a registration lands
  /// either before it, and ends here, or after it, and is refused.
  pub(super) fn close_and_stop_function_refs_of(&self, parent: &ActorRef) {
    self.end_function_refs_of(parent, true);
  }

  /// Ends every function reference `parent` created.
  pub(super) fn stop_function_refs_of(&self, parent: &ActorRef) {
    self.end_function_refs_of(parent, false);
  }

  fn end_function_refs_of(&self, parent: &ActorRef, close: bool) {
    let owned: Vec<ActorRef> = self.inner.with(|s| {
      if close {
        if let Some(entry) = s.actors.get_mut(&parent.key()) {
          entry.function_ref_registration_closed = true;
        }
      }
      s.function_parents
        .iter()
        .filter(|(_, owner)| owner == parent)
        .map(|(reference, _)| reference.clone())
        .filter(|reference| s.function_refs.contains(reference))
        .collect()
    });
    for reference in owned {
      self.stop_function_ref(&reference);
    }
  }
}
