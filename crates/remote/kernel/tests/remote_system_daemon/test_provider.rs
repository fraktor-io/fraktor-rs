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

//! What the provider does for the daemon, on a real actor system.

use std::sync::{
  atomic::{AtomicBool, AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_actor_kernel::kernel::actor::{
  actor_path::ActorPath, actor_ref::ActorRef, actor_system::WeakActorSystem, error::ActorCreationError,
};
use fraktor_remote_kernel::kernel::{
  remote_daemon::RemoteDaemonHost, serialization::remote_deployment::DaemonMsgCreate,
};

/// Returns the actor to use as the child, or `None` for a new one.
type CreationStep = Box<dyn FnOnce() -> Result<Option<ActorRef>, ActorCreationError> + Send>;

/// Creates each child as an actor below `/system`, and records the watches on supervisors.
#[derive(Clone)]
pub(crate) struct TestProvider {
  system: WeakActorSystem,
  names: Arc<AtomicUsize>,
  created: Arc<Mutex<Vec<(ActorPath, ActorRef)>>>,
  watched: Arc<Mutex<Vec<ActorRef>>>,
  during_creation: Arc<Mutex<Option<CreationStep>>>,
  refuses_watch: Arc<AtomicBool>,
  refuses_unwatch: Arc<AtomicBool>,
}

impl TestProvider {
  pub(crate) fn new(system: WeakActorSystem) -> Self {
    Self {
      system,
      names: Arc::default(),
      created: Arc::default(),
      watched: Arc::default(),
      during_creation: Arc::default(),
      refuses_watch: Arc::default(),
      refuses_unwatch: Arc::default(),
    }
  }

  /// The paths that the daemon asked for, and the actors behind them.
  pub(crate) fn created(&self) -> Vec<(ActorPath, ActorRef)> {
    self.created.lock().expect("actors").clone()
  }

  pub(crate) fn watched(&self) -> Vec<ActorRef> {
    self.watched.lock().expect("supervisors").clone()
  }

  /// The watch on a supervisor ends with the supervisor.
  pub(crate) fn end_supervisor(&self, supervisor: &ActorRef) {
    self.watched.lock().expect("supervisors").retain(|it| it != supervisor);
  }

  /// Lets the next watch unwind before it is there.
  pub(crate) fn unwind_next_watch(&self) {
    self.refuses_watch.store(true, Ordering::SeqCst);
  }

  /// Lets the next end of a watch unwind.
  pub(crate) fn unwind_next_unwatch(&self) {
    self.refuses_unwatch.store(true, Ordering::SeqCst);
  }

  /// Runs `step` in the middle of the next creation, which fails when `step` does.
  pub(crate) fn during_next_creation(
    &self,
    step: impl FnOnce() -> Result<Option<ActorRef>, ActorCreationError> + Send + 'static,
  ) {
    *self.during_creation.lock().expect("step") = Some(Box::new(step));
  }
}

impl RemoteDaemonHost for TestProvider {
  fn create_child(&self, create: &DaemonMsgCreate, path: &ActorPath) -> Result<ActorRef, ActorCreationError> {
    let step = self.during_creation.lock().expect("step").take();
    let given = step.map(|step| step()).transpose()?.flatten();
    let name = format!("deployed-{}", self.names.fetch_add(1, Ordering::SeqCst));
    let actor = match given {
      | Some(actor) => actor,
      | None => self.system.system_actor_of(create.props().props().clone(), name.as_str())?,
    };
    self.created.lock().expect("actors").push((path.clone(), actor.clone()));
    Ok(actor)
  }

  fn watch_supervisor(&self, supervisor: &ActorRef, daemon: &ActorRef) {
    assert!(!self.refuses_watch.swap(false, Ordering::SeqCst), "the provider unwinds");
    if supervisor.is_local() {
      self.system.watch(daemon, supervisor);
    }
    let mut watched = self.watched.lock().expect("supervisors");
    assert!(!watched.contains(supervisor), "{supervisor} is watched twice");
    watched.push(supervisor.clone());
  }

  fn unwatch_supervisor(&self, supervisor: &ActorRef, _daemon: &ActorRef) {
    let mut watched = self.watched.lock().expect("supervisors");
    let place = watched.iter().position(|it| it == supervisor).expect("a watched supervisor");
    watched.remove(place);
    drop(watched);
    assert!(!self.refuses_unwatch.swap(false, Ordering::SeqCst), "the provider unwinds");
  }
}
