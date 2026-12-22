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

// Tests for `ActorSystem::system_actor_of` and `WeakActorSystem::system_actor_of`
// (#1206), the port of `ExtendedActorSystem.systemActorOf` in Pekko v2.0.0
// (`ActorSystem.scala:778`, `:941-942`): the actor is a named child of the
// system guardian, its name is checked as `actorOf(props, name)` checks it, and
// it ends after the actors below `/user` when the system terminates
// (`ActorRefProvider.scala:346-377`).

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::error::IllegalStateException;
use fraktor_actor_kernel::kernel::actor::error::InvalidActorNameException;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
  fn push(&self, entry: impl Into<String>) {
    self.0.lock().expect("log lock").push(entry.into());
  }

  fn entries(&self) -> Vec<String> {
    self.0.lock().expect("log lock").clone()
  }
}

struct Recorder {
  name: &'static str,
  log: Log,
}

impl Recorder {
  fn props(name: &'static str, log: &Log) -> Props {
    let log = log.clone();
    Props::new(move || Self { name, log: log.clone() })
  }
}

impl Actor for Recorder {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.log.push(format!("{}:pre_start", self.name));
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.log.push(format!("{}:post_stop", self.name));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<&'static str>() {
      self.log.push(format!("{}:{text}", self.name));
    };
    Ok(())
  }
}

struct Spawner {
  slot: Arc<Mutex<Option<Result<ActorRef, ActorCreationError>>>>,
  log: Log,
}

impl Actor for Spawner {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let created = context.system().system_actor_of(Recorder::props("fromActor", &self.log), "fromActor");
    *self.slot.lock().expect("slot lock") = Some(created);
    Ok(())
  }
}

fn new_system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

#[test]
fn system_actor_of_starts_a_named_child_of_the_system_guardian() {
  let mut system = new_system("systemActorOfPath");
  let log = Log::default();
  let actor = system.system_actor_of(Recorder::props("service", &log), "service").expect("a free name below /system");
  let root = system.dead_letters().path().parent();
  assert_eq!(actor.path(), root.with_child("system").with_child("service"));

  actor.tell("hello", system.dead_letters());
  system.run_until_idle();

  assert_eq!(log.entries(), vec!["service:pre_start", "service:hello"]);
  assert_eq!(system.resolve_actor_ref(&actor.path()), actor);
  system.terminate();
}

#[test]
fn system_actor_of_refuses_a_name_taken_below_system_only() {
  let mut system = new_system("systemActorOfNames");
  let log = Log::default();
  system.system_actor_of(Recorder::props("first", &log), "service").expect("a free name below /system");

  let taken = system.system_actor_of(Recorder::props("second", &log), "service");
  assert!(matches!(&taken, Err(ActorCreationError::InvalidName(_))), "{taken:?}");
  assert!(taken.expect_err("refused").is::<InvalidActorNameException>());

  let user = system.actor_of_named(Recorder::props("user", &log), "service");
  assert!(user.is_ok(), "/user and /system keep separate names: {user:?}");
  system.terminate();
}

#[test]
fn system_actor_of_refuses_an_invalid_or_null_name() {
  let mut system = new_system("systemActorOfInvalid");
  let log = Log::default();

  let empty = system.system_actor_of(Recorder::props("empty", &log), "");
  assert!(matches!(empty, Err(ActorCreationError::InvalidName(_))), "{empty:?}");
  let malformed = system.system_actor_of(Recorder::props("malformed", &log), "a/b");
  assert!(matches!(malformed, Err(ActorCreationError::InvalidName(_))), "{malformed:?}");
  let null = system.system_actor_of(Recorder::props("null", &log), None);
  assert_eq!(null.expect_err("a null name is refused").to_string(), "actor name must not be null");
  system.terminate();
}

#[test]
fn system_actor_of_is_refused_once_the_system_has_terminated() {
  let mut system = new_system("systemActorOfTerminated");
  let log = Log::default();
  system.terminate();
  system.run_until_idle();
  assert!(system.is_terminated());

  let refused = system.system_actor_of(Recorder::props("late", &log), "late");
  assert!(matches!(&refused, Err(ActorCreationError::IllegalState(_))), "{refused:?}");
  assert!(refused.expect_err("refused").is::<IllegalStateException>());
  assert!(log.entries().is_empty());
}

#[test]
fn system_actor_ends_after_the_user_actors_on_termination() {
  let mut system = new_system("systemActorOfOrder");
  let log = Log::default();
  system.system_actor_of(Recorder::props("service", &log), "service").expect("a free name below /system");
  system.actor_of_named(Recorder::props("user", &log), "user").expect("a free top-level name");
  system.run_until_idle();

  system.terminate();
  system.run_until_idle();

  assert!(system.is_terminated());
  let stops: Vec<String> = log.entries().into_iter().filter(|entry| entry.ends_with(":post_stop")).collect();
  assert_eq!(stops, vec!["user:post_stop", "service:post_stop"]);
}

#[test]
fn system_actor_of_through_the_weak_handle_from_inside_an_actor() {
  let mut system = new_system("systemActorOfWeak");
  let log = Log::default();
  let slot = Arc::new(Mutex::new(None));
  let spawner = system
    .actor_of_named(
      Props::new({
        let slot = slot.clone();
        let log = log.clone();
        move || Spawner { slot: slot.clone(), log: log.clone() }
      }),
      "spawner",
    )
    .expect("a free top-level name");

  spawner.tell("spawn", system.dead_letters());
  system.run_until_idle();

  let created = slot.lock().expect("slot lock").take().expect("the spawner ran").expect("a free name below /system");
  let root = system.dead_letters().path().parent();
  assert_eq!(created.path(), root.with_child("system").with_child("fromActor"));
  assert_eq!(log.entries(), vec!["fromActor:pre_start"]);
  system.terminate();
}
