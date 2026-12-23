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

use alloc::{boxed::Box, format, string::String, vec::Vec};

use super::{
  executor_value::{ExecutorState, ParentEntry, SharedTables, WaitReason},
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

/// A function reference that has been stopped and has not ended.
pub(super) struct WaitingFunctionRef {
  pub(super) reference: ActorRef,
  /// Its children have been asked to stop, and the table of them says whether
  /// one is left.
  pub(super) has_asked: bool,
}

/// A function reference that has ended, with those who watched it. Whoever
/// holds it tells them.
pub(super) struct EndedFunctionRef {
  reference: ActorRef,
  watched_by: Vec<(ActorRef, ActorRef)>,
}

impl ExecutorState {
  /// Returns whether `target` is a function reference that has not ended,
  /// whether it is live or waits for what is below it.
  pub(super) fn has_function_ref(&self, target: &ActorRef) -> bool {
    self.function_refs.contains(target) || self.waiting_function_refs.iter().any(|waiting| &waiting.reference == target)
  }

  /// Notes that the children of `target` are being asked to stop, if it is a
  /// function reference that waits for them.
  pub(super) fn note_children_asked(&mut self, target: &ActorRef) {
    if let Some(waiting) = self.waiting_function_refs.iter_mut().find(|waiting| &waiting.reference == target) {
      waiting.has_asked = true;
    }
  }

  /// Takes `target` off the references that wait for their end when nothing
  /// that it waits for is left: its stop has asked its children, they have
  /// ended, and the references it owns have too.
  ///
  /// The same section takes those who watch `target`, as Pekko's
  /// `sendTerminated` does (`ActorRef.scala:903-918`). So nobody else tells
  /// them, and the end of the system does not take them away.
  pub(super) fn take_ended_function_ref(&mut self, target: &ActorRef) -> Option<EndedFunctionRef> {
    let index =
      self.waiting_function_refs.iter().position(|waiting| waiting.has_asked && &waiting.reference == target)?;
    let waits_for_child = self.parent_entry(target).is_some_and(ParentEntry::has_dying_children);
    let waits_for_reference = self.function_parents.iter().any(|(_, owner)| owner == target);
    if waits_for_child || waits_for_reference {
      return None;
    }
    let reference = self.waiting_function_refs.remove(index).reference;
    Some(EndedFunctionRef { watched_by: self.take_non_cell_watchers(target), reference })
  }
}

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
    self.tree.insert_function_ref(reference.clone());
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
    let reference = self.prepare_function_ref(parent, base, name_suffix, handler);
    self.inner.with(|s| {
      s.function_refs.push(reference.clone());
      s.function_parents.push((reference.clone(), parent.clone()));
    });
    self.tree.insert_function_ref(reference.clone());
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
    let reference = self.prepare_function_ref(parent, base, name_suffix, handler);
    self
      .inner
      .with(|state| {
        let parent_accepts = state.entry(parent).is_some_and(|entry| !entry.function_ref_registration_closed);
        if !parent_accepts {
          return false;
        }
        state.function_refs.push(reference.clone());
        state.function_parents.push((reference.clone(), parent.clone()));
        self.tree.insert_function_ref(reference.clone());
        true
      })
      .then(|| FunctionRef::new(reference))
  }

  fn prepare_function_ref<H>(&self, parent: &ActorRef, base: String, name_suffix: &str, handler: H) -> ActorRef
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
    next_actor_ref(path, boundary)
      .with_uid(next_actor_uid())
      .with_owner_executor(self.id)
      .with_system_route(self.non_cell_system_route())
      .with_owner_tables(self.self_shared())
      .with_parent(parent)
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

  /// Moves `target` from the live function references to those that wait for
  /// their end, and closes its boundary. Returns `false` when another stop took
  /// it first.
  fn close_function_ref(&self, target: &ActorRef) -> bool {
    let reference = self.inner.with(|s| {
      s.entryless_child_names.remove(&target.key());
      let index = s.function_refs.iter().position(|reference| reference == target)?;
      let reference = s.function_refs.remove(index);
      s.waiting_function_refs.push(WaitingFunctionRef { reference: reference.clone(), has_asked: false });
      Some(reference)
    });
    let Some(reference) = reference else {
      return false;
    };
    self.tree.remove_function_ref(target);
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
  ///
  /// `target` goes from the live table to the waiting list in one section.
  /// Another thread may start to watch it, or end a child, before this stop
  /// goes on. Whoever finds that nothing is left to wait for, this stop or the
  /// last end below `target`, tells the end (#2370).
  pub(super) fn stop_function_ref(&self, target: &ActorRef) {
    if !self.close_function_ref(target) {
      return;
    }
    self.stop_function_refs_of(target);
    self.unwatch_non_cell(target);
    self.stop_children_and_wait(target, WaitReason::Termination);
    if let Some(ended) = self.inner.with(|s| s.take_ended_function_ref(target)) {
      self.finish_function_ref(ended);
    }
  }

  /// Tells the end of a function reference that
  /// [`ExecutorState::take_ended_function_ref`] gave to the caller, and then
  /// ends its owner if the owner waited for nothing else. The end of the system
  /// goes on if it waited for the reference.
  pub(super) fn finish_function_ref(&self, ended: EndedFunctionRef) {
    let EndedFunctionRef { reference: target, watched_by } = ended;
    self.tell_non_cell_watchers(&target, watched_by, true, false);
    self.run_termination_callbacks(&target);
    let (children, owners, ended_owner) = self.inner.with(|s| {
      s.hook_child_creation_refused.remove(&target.key());
      let children = s.take_ref_parents(&target);
      let owners: Vec<_> = s.function_parents.extract_if(.., |(held, _)| held == &target).collect();
      let ended_owner = owners.first().and_then(|(_, owner)| s.take_ended_function_ref(owner));
      (children, owners, ended_owner)
    });
    drop(children);
    drop(owners);
    if let Some(owner) = ended_owner {
      self.finish_function_ref(owner);
    }
    self.check_guardian_branch_progress();
    self.hand_end_to_pool();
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
