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
  guardian::Guardian,
  FunctionBoundary, ShardBoundary,
};
use crate::kernel::{
  actor::{
    actor_ref::{next_actor_ref, next_actor_uid, ActorRef, ActorRefKind},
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
    let is_taken = self.inner.with(|s| {
      if s.lifecycle.is_down(Guardian::System) || self.is_terminated() {
        return false;
      }
      s.function_refs.push(reference.clone());
      self.tree.insert_function_ref(reference.clone());
      true
    });
    assert!(is_taken, "{TERMINATED_MESSAGE}");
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
  ///
  /// # Panics
  ///
  /// Panics when `parent` is not an actor of this system or has ended. Only
  /// `ActorCell` has Pekko's `addFunctionRef` (`dungeon/Children.scala:81-95`).
  pub(crate) fn add_function_ref_with_name<H>(&self, parent: &ActorRef, name_suffix: &str, handler: H) -> FunctionRef
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    self.assert_running();
    self
      .try_add_function_ref(parent, name_suffix, handler)
      .unwrap_or_else(|| panic!("{} takes no function reference: it is not an actor, or it has ended", parent.path()))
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
      .with_kind(ActorRefKind::FunctionRef)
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
    self.try_remove_function_ref(parent, &target);
  }

  /// Removes `target` if it is a live function reference registered under
  /// `parent`, returning `true` when this call removed it.
  pub(crate) fn try_remove_function_ref(&self, parent: &ActorRef, target: &ActorRef) -> bool {
    if target.parent_key() != Some(parent.key()) {
      return false;
    }
    let reference = self.inner.with(|s| s.function_refs.iter().find(|reference| *reference == target).cloned());
    reference.is_some_and(|reference| self.stop_function_ref(&reference))
  }

  /// Ends `reference`, a function reference from the live table, and returns
  /// whether this call ended it.
  ///
  /// The steps are those of Pekko's `FunctionRef.stop` (`ActorRef.scala:958-964`)
  /// and `sendTerminated` (`:899-928`). A message goes to the dead letters
  /// before anybody is told. One section takes the reference out of the table
  /// with everybody who watches it and all it watches, so another stop tells
  /// nobody again, and a later `Watch` is answered at once. Outside that section
  /// the reference first lets go of those it watched and then tells the others.
  pub(super) fn stop_function_ref(&self, reference: &ActorRef) -> bool {
    self.tree.remove_function_ref(reference);
    if let Some(boundary) = reference.boundary() {
      boundary.close();
    }
    let taken = self.inner.with(|s| {
      let index = s.function_refs.iter().position(|held| held == reference)?;
      let held = s.function_refs.remove(index);
      let owner: Vec<_> = s.function_parents.extract_if(.., |(held, _)| held == reference).collect();
      Some(((held, owner), s.take_non_cell_watches(reference), s.take_non_cell_watchers(reference)))
    });
    let Some((rows, (ordinary, functions), watched_by)) = taken else {
      return false;
    };
    drop(rows);
    self.release_non_cell_watches(ordinary, functions);
    self.tell_non_cell_watchers(reference, watched_by, true, false);
    self.run_termination_callbacks(reference);
    true
  }

  /// Closes the registration table of `parent` and ends every function
  /// reference it holds, as Pekko's `finishTerminate` runs `stopFunctionRefs`
  /// after `postStop` (`FaultHandling.scala:247-260`, `Children.scala:115-120`).
  /// The table is closed and read under one lock, so a registration lands
  /// either before it, and ends here, or after it, and is refused.
  pub(super) fn close_and_stop_function_refs_of(&self, parent: &ActorRef) {
    let owned: Vec<ActorRef> = self.inner.with(|s| {
      if let Some(entry) = s.actors.get_mut(&parent.key()) {
        entry.function_ref_registration_closed = true;
      }
      let owned = s.function_parents.iter().filter(|(_, owner)| owner == parent);
      owned.map(|(reference, _)| reference.clone()).collect()
    });
    for reference in &owned {
      self.stop_function_ref(reference);
    }
  }
}
