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
  executor_value::{SharedTables, TERMINATED_MESSAGE},
  FunctionBoundary, ShardBoundary,
};
use crate::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::{next_actor_ref, next_actor_uid, ActorRef, ActorRefKind},
    error::{ConfigurationError, ForeignFunctionRefError, FunctionRefError},
    FunctionRef,
  },
  message::Message,
  sync::Arc,
};

mod state;
mod watch;
mod watch_outcome;
mod watch_state;

pub(crate) use state::FunctionRefState;
pub(super) use watch_outcome::FunctionWatchOutcome;

impl SharedTables {
  /// Creates the boundary of a function reference, which tells a waiting
  /// caller when its handler has run.
  fn function_boundary(&self, boundary: FunctionBoundary) -> Arc<dyn ShardBoundary> {
    match &self.arrivals {
      | Some(arrivals) => Arc::from(Box::new(boundary.with_arrivals(Arc::clone(arrivals))) as Box<dyn ShardBoundary>),
      | None => Arc::from(Box::new(boundary) as Box<dyn ShardBoundary>),
    }
  }

  /// Registers a function below `/system`, running `handler` for each message
  /// it receives.
  ///
  /// The section that registers it also asks whether `/system` still takes
  /// children. So the guardian stops every function it has, and none comes
  /// after that (#2656).
  ///
  /// # Panics
  ///
  /// Panics when `/system` is going down or the system has ended, as Pekko's
  /// `systemActorOf` throws then (`dungeon/Children.scala:313-314`).
  pub(crate) fn function_ref<H>(&self, name: &str, handler: H) -> ActorRef
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    let reference =
      self.function_ref_at(self.root.with_child("system").with_child(name), &self.system_guardian, handler);
    let is_taken = self.inner.with(|_| {
      if self.is_system_guardian_down() {
        return false;
      }
      self.system_children.add_function_ref(reference.clone()).is_ok()
    });
    assert!(is_taken, "{TERMINATED_MESSAGE}");
    reference
  }

  /// Registers a function below `/`, next to the guardians, running `handler` for each message it receives.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigurationError`] once `/` takes no more children.
  pub(crate) fn function_ref_below_root<H>(&self, name: &str, handler: H) -> Result<ActorRef, ConfigurationError>
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    let reference = self.function_ref_at(self.root.with_child(name), self.root_guardian(), handler);
    match self.root_children.add_function_ref(reference.clone()) {
      | Ok(()) => Ok(reference),
      | Err(refused) => Err(ConfigurationError::new(format!("[{}] has no place: the system ends", refused.path()))),
    }
  }

  fn function_ref_at<H>(&self, path: ActorPath, parent: &ActorRef, handler: H) -> ActorRef
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    let dead_letters = self.dead_letters();
    let boundary = self.function_boundary(FunctionBoundary::new_naming_recipient(
      FunctionBoundary::function_handler(handler),
      dead_letters,
    ));
    let fn_state = Arc::new(FunctionRefState::new(&*self.locks));
    next_actor_ref(path, boundary)
      .with_uid(next_actor_uid())
      .with_owner_executor(self.id)
      .with_system_route(self.non_cell_system_route())
      .with_owner_tables(self.self_shared())
      .with_function_ref_state(fn_state)
      .with_parent(parent)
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
  ///
  /// # Panics
  ///
  /// Panics when `parent` is not an actor of this system, has no cell yet or
  /// has ended. Only `ActorCell` has Pekko's `addFunctionRef`
  /// (`dungeon/Children.scala:81-95`).
  pub(crate) fn add_function_ref_with_name<H>(&self, parent: &ActorRef, name_suffix: &str, handler: H) -> FunctionRef
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    self.ensure_running().unwrap_or_else(|error| panic!("{error}"));
    self.try_add_function_ref(parent, name_suffix, handler).unwrap_or_else(|refused| panic!("{refused}"))
  }

  /// Publishes a function reference if `parent` has its cell and that cell
  /// still accepts registrations.
  ///
  /// An actor that is made from outside its parent has its cell once the parent
  /// has started it, as `point` puts it in the place of the `UnstartedCell`
  /// (`RepointableActorRef.scala:112-136`).
  ///
  /// A cell accepts them until its `finishTerminate` closes the table after
  /// `postStop`, which includes the wait for its children to stop. Refusing
  /// a registration after that point is this port's contract: Pekko's
  /// `addFunctionRef` adds to a cell that has already stopped its function
  /// references, and that reference is never stopped.
  pub(crate) fn try_add_function_ref<H>(
    &self,
    parent: &ActorRef,
    name_suffix: &str,
    handler: H,
  ) -> Result<FunctionRef, FunctionRefError>
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    let (true, Some(node), Some(mailbox)) = (self.owns(parent), parent.actor_node(), parent.mailbox_endpoint()) else {
      return Err(FunctionRefError::NotAnActor { parent: parent.path() });
    };
    let ended = || FunctionRefError::Ended { parent: parent.path() };
    if self.is_terminated() || !node.is_active() || node.children().is_function_ref_registration_closed() {
      return Err(ended());
    }
    if !mailbox.is_started() {
      return Err(FunctionRefError::NoCell { parent: parent.path() });
    }
    let base = node.children().next_function_ref_name();
    let reference = self.prepare_function_ref(parent, base, name_suffix, handler);
    node.children().add_function_ref(reference.clone()).map_err(|refused| {
      drop(refused);
      ended()
    })?;
    Ok(FunctionRef::new(reference))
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
    let fn_state = Arc::new(FunctionRefState::new(&*self.locks));
    next_actor_ref(path, boundary)
      .with_kind(ActorRefKind::FunctionRef)
      .with_uid(next_actor_uid())
      .with_owner_executor(self.id)
      .with_system_route(self.non_cell_system_route())
      .with_owner_tables(self.self_shared())
      .with_function_ref_state(fn_state)
      .with_parent(parent)
  }

  /// Removes the function reference `target` that `parent` created.
  ///
  /// # Errors
  ///
  /// Returns [`ForeignFunctionRefError`] when another actor created `target`.
  pub(crate) fn remove_function_ref(
    &self,
    parent: &ActorRef,
    target: &FunctionRef,
  ) -> Result<(), ForeignFunctionRefError> {
    let target = target.as_actor_ref();
    if target.parent_key() != Some(parent.key()) {
      return Err(ForeignFunctionRefError::new(target, parent.clone()));
    }
    self.try_remove_function_ref(parent, &target);
    Ok(())
  }

  /// Removes `target` if it is a live function reference registered under
  /// `parent`, returning `true` when this call removed it.
  pub(crate) fn try_remove_function_ref(&self, parent: &ActorRef, target: &ActorRef) -> bool {
    if !self.owns(target) || target.parent_key() != Some(parent.key()) || target.function_ref_state().is_none() {
      return false;
    }
    self.stop_function_ref(target)
  }

  /// Ends `reference`, a function reference owned by this system, and returns
  /// whether this call ended it.
  ///
  /// The steps are those of Pekko's `FunctionRef.stop` (`ActorRef.scala:958-964`)
  /// and `sendTerminated` (`:899-928`). A message goes to the dead letters
  /// (`Swap`) before anybody is told. One leaf section on the reference's own
  /// [`FunctionRefState`] marks it no longer live and takes everybody who
  /// watches it and all it watches (`Take`), so another stop tells nobody again
  /// and a later `Watch` is answered at once. Outside that section the
  /// reference leaves its parent's table, lets go of those it watched
  /// (`Release`), and then tells the others (`Tell`).
  pub(super) fn stop_function_ref(&self, reference: &ActorRef) -> bool {
    if !self.owns(reference) {
      return false;
    }
    let Some(fn_state) = reference.function_ref_state() else {
      return false;
    };
    if let Some(boundary) = reference.boundary() {
      boundary.close();
    }
    let Some((watching, outside_watching, watched_by)) = fn_state.take_on_stop() else {
      return false;
    };
    if let Some(parent) = reference.function_ref_parent() {
      if self.owns(&parent) {
        if let Some(hub) = parent.children_hub() {
          hub.remove_function_ref(reference);
        }
      }
    }
    let watchers = watched_by.iter().map(|(_, watcher)| watcher);
    let released = watching.iter().chain(&outside_watching).chain(watchers);
    self.maintain_address_terminated(reference, fn_state.remote_references(), released);
    self.release_function_ref_watches(reference, outside_watching, watching);
    self.tell_non_cell_watchers(reference, watched_by, true, false);
    self.run_termination_callbacks(reference);
    true
  }

  /// Closes the registration table of `parent` and ends every function
  /// reference it holds, as Pekko's `finishTerminate` runs `stopFunctionRefs`
  /// after `postStop` (`FaultHandling.scala:247-260`, `Children.scala:115-120`).
  /// The table is closed and read under `parent`'s own lock, so a registration
  /// lands either before it, and ends here, or after it, and is refused.
  pub(super) fn close_and_stop_function_refs_of(&self, parent: &ActorRef) {
    if !self.owns(parent) {
      return;
    }
    let owned: Vec<ActorRef> =
      parent.children_hub().map(|hub| hub.close_and_snapshot_function_refs()).unwrap_or_default();
    for reference in owned.iter().filter(|reference| *reference != self.dead_letters.as_ref()) {
      self.stop_function_ref(reference);
    }
  }
}
