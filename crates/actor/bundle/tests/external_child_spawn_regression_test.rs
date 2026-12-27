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

// Regression tests for Issue #483: external child creation separates name
// reservation, parent `Supervise` processing (`point()`), `Create`, and
// inherited `Suspend` as in Pekko v2.0.0 (`Children.scala:279-352`,
// `RepointableActorRef.scala:95-136`, `ActorCell.scala:712-733`).

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::SuppressedDeadLetter;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{
  CapacityLimit, DispatchSettings, MailboxDefinition, PushTimeout,
};
use fraktor_actor_kernel::kernel::actor::error::{ActorCreationError, FunctionRefError};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::{Directive, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;

use fraktor_actor_kernel::kernel::actor::supervision;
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

struct RecordingActor {
  name: &'static str,
  log: Log,
  fail_on_boom: bool,
}

impl RecordingActor {
  fn props(name: &'static str, log: &Log) -> Props {
    let log = log.clone();
    Props::new(move || Self { name, log: log.clone(), fail_on_boom: false })
  }

  fn failing_props(name: &'static str, log: &Log) -> Props {
    let log = log.clone();
    Props::new(move || Self { name, log: log.clone(), fail_on_boom: true })
  }
}

impl Actor for RecordingActor {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.log.push(format!("{}:pre_start", self.name));
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.log.push(format!("{}:pre_restart", self.name));
    if let Some(child) = context.child("child") {
      context.stop(&child);
    };
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.log.push(format!("{}:post_restart", self.name));
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.log.push(format!("{}:post_stop", self.name));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<&'static str>() {
      assert!(!self.fail_on_boom || *text != "boom", "boom");
      self.log.push(format!("{}:msg:{text}", self.name));
    };
    Ok(())
  }
}

fn new_system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

#[test]
fn external_spawn_defers_create_until_parent_processes_supervise() {
  let mut system = new_system("issue-483-defer-create");
  let log = Log::default();
  let parent = system.actor_of_named(RecordingActor::props("parent", &log), "parent").expect("parent spawns");
  system.run_until_idle();
  assert_eq!(log.entries(), vec!["parent:pre_start"]);

  let weak = system.downgrade();
  let child = weak
    .try_spawn_child(
      &parent,
      RecordingActor::props("child", &log),
      Some("child"),
      SupervisorStrategy::default_strategy(),
    )
    .expect("external child spawn succeeds");

  // Name is already reserved before parent handles `Supervise`.
  let dup = weak.try_spawn_child(
    &parent,
    RecordingActor::props("dup", &log),
    Some("child"),
    SupervisorStrategy::default_strategy(),
  );
  assert!(matches!(dup, Err(ActorCreationError::InvalidName(_))));

  child.tell("hello", system.dead_letters());
  parent.tell("after_spawn", system.dead_letters());

  // First `run_one()` delivers `parent`'s normal message after `parent` handles
  // `Supervise` and points `child`. `child` must not have run `pre_start` or
  // `"hello"` yet because `child` was not scheduled until `Supervise` ran.
  assert!(system.run_one());
  assert_eq!(
    log.entries(),
    vec!["parent:pre_start", "parent:msg:after_spawn"],
    "child must not run pre_start or normal messages before parent handles Supervise and schedules child"
  );

  system.run_until_idle();
  assert_eq!(log.entries(), vec!["parent:pre_start", "parent:msg:after_spawn", "child:pre_start", "child:msg:hello"]);
}

#[test]
fn parent_terminate_before_supervise_aborts_unstarted_child_without_deadlock() {
  let mut system = new_system("issue-483-terminate-before-supervise");
  let log = Log::default();
  let grandparent = system.actor_of_named(Props::empty(), "grandparent").expect("grandparent spawns");
  let watchee = system.actor_of(Props::empty());
  let weak = system.downgrade();
  let parent = weak
    .try_spawn_child(
      &grandparent,
      RecordingActor::props("parent", &log),
      Some("parent"),
      SupervisorStrategy::default_strategy(),
    )
    .expect("parent spawns");
  system.stop(&watchee);
  system.run_until_idle();
  assert!(system.is_actor_terminated(&watchee));

  let drained = Arc::new(Mutex::new(Vec::new()));
  let observed = Arc::clone(&drained);
  let stopped = watchee.clone();
  let listener = system.function_ref("drained-notices", move |_: Option<&ActorRef>, message: Message| {
    let Some(letter) = message.downcast_ref::<SuppressedDeadLetter>() else {
      return;
    };
    if letter.message().downcast_ref::<Terminated>().is_some_and(|notice| notice.target() == &stopped) {
      observed.lock().unwrap().push(letter.sender().clone());
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<SuppressedDeadLetter>());

  // Stopping a nested actor queues Terminate directly, ahead of Supervise.
  system.stop(&parent);
  let child = weak
    .try_spawn_child(
      &parent,
      RecordingActor::props("child", &log),
      Some("child"),
      SupervisorStrategy::default_strategy(),
    )
    .expect("spawn before parent processes Terminate");
  child.tell("dropped", system.dead_letters());
  system.watch(&child, &watchee);
  assert!(drained.lock().unwrap().is_empty());

  system.run_until_idle();

  assert!(system.is_actor_terminated(&parent), "parent must terminate without deadlocking on unstarted child");
  assert!(system.is_actor_terminated(&child), "unstarted child must be closed when parent terminates first");
  assert_eq!(
    log.entries(),
    vec!["parent:pre_start", "parent:post_stop"],
    "unstarted child must never run pre_start or receive when parent terminates before Supervise"
  );
  assert_eq!(*drained.lock().unwrap(), vec![child], "the child's buffered termination notice must be drained once");
}

/// A child that its parent never supervises never has its cell, and only a cell takes a function
/// reference (`Children.scala:81-95`, `RepointableActorRef.scala:94-136`, #2773). So nothing that
/// it owns holds up the end of the system.
#[test]
fn a_child_that_never_starts_takes_no_function_ref() {
  let mut system = new_system("issue-483-function-ref-of-an-unstarted-child");
  let log = Log::default();
  let grandparent = system.actor_of_named(Props::empty(), "grandparent").expect("grandparent spawns");
  let weak = system.downgrade();
  let strategy = SupervisorStrategy::default_strategy();
  let parent = weak.try_spawn_child(&grandparent, Props::empty(), Some("parent"), strategy.clone());
  let parent = parent.expect("parent spawns");
  system.run_until_idle();

  // Stopping a nested actor queues Terminate directly, ahead of Supervise.
  system.stop(&parent);
  let child = weak.try_spawn_child(&parent, RecordingActor::props("child", &log), Some("child"), strategy);
  let child = child.expect("the parent still takes a child");
  let path = child.path().clone();
  let refused = weak.try_add_function_ref(&child, "", |_, _| {}).map(|reference| reference.as_actor_ref());
  assert_eq!(refused, Err(FunctionRefError::NoCell { parent: path.clone() }));
  system.run_until_idle();

  assert!(system.is_actor_terminated(&child));
  let refused = weak.try_add_function_ref(&child, "", |_, _| {}).map(|reference| reference.as_actor_ref());
  assert_eq!(refused, Err(FunctionRefError::Ended { parent: path }));
  assert!(system.terminate_and_run().is_completed(), "the system has ended");
  assert_eq!(log.entries(), Vec::<String>::new());
}

#[test]
fn stopping_a_deferred_child_also_stops_its_constructor_child() {
  let mut system = new_system("issue-483-487-stop-before-supervise");
  let parent = system.actor_of(Props::empty());
  system.run_until_idle();

  let log = Log::default();
  let constructor_log = log.clone();
  let props = Props::with_context(move |context| {
    context.actor_of(RecordingActor::props("grandchild", &constructor_log), "grandchild").unwrap();
    constructor_log.push("child:constructor");
    RecordingActor { name: "child", log: constructor_log.clone(), fail_on_boom: false }
  });
  let weak = system.downgrade();
  let strategy = SupervisorStrategy::default_strategy();
  let child = weak.try_spawn_child(&parent, props, Some("child"), strategy.clone()).unwrap();
  child.tell("buffered", system.dead_letters());
  system.stop(&child);
  assert!(log.entries().is_empty());

  system.run_until_idle();

  let grandchild = system.resolve_actor_ref(&child.path().with_child("grandchild"));
  assert!(system.is_actor_terminated(&grandchild));
  assert!(system.is_actor_terminated(&child));
  assert_eq!(
    log.entries(),
    ["child:constructor", "child:pre_start", "grandchild:pre_start", "grandchild:post_stop", "child:post_stop"]
  );
  assert!(weak.try_spawn_child(&parent, Props::empty(), Some("child"), strategy).is_ok());
}

#[test]
fn parent_recreate_before_supervise_converges_without_deadlock() {
  let mut system = new_system("issue-483-recreate-before-supervise");
  let log = Log::default();
  let grandparent = system.actor_of_named(Props::empty(), "grandparent").expect("grandparent spawns");
  system.run_until_idle();

  let restart_all = SupervisorStrategy::one_for_one(3).with_decider(|_, _| Directive::Restart);
  let parent = system
    .downgrade()
    .try_spawn_child(&grandparent, RecordingActor::failing_props("parent", &log), Some("parent"), restart_all)
    .expect("parent spawns");
  system.run_until_idle();

  // Trigger parent failure -> grandparent queues Recreate on parent.
  parent.tell("boom", system.dead_letters());
  // Step 1: parent fails on `"boom"` (1 normal message) and sends Failed to grandparent.
  assert!(system.run_one());
  // Queue a normal message on grandparent so step 2 stops right after grandparent
  // processes `Failed` (queueing `Recreate` on parent) and before parent runs `Recreate`.
  grandparent.tell("gp_ping", system.dead_letters());
  assert!(system.run_one());

  // Now parent has `Recreate` ahead of `Supervise` in its system queue.
  let child = system
    .downgrade()
    .try_spawn_child(
      &parent,
      RecordingActor::props("child", &log),
      Some("child"),
      SupervisorStrategy::default_strategy(),
    )
    .expect("external child spawns while parent Recreate is queued");

  system.run_until_idle();

  assert!(!system.is_actor_terminated(&parent), "parent must complete restart without deadlocking");
  let entries = log.entries();
  assert!(entries.contains(&"parent:pre_restart".to_string()), "parent must run pre_restart: {entries:?}");
  assert!(entries.contains(&"parent:post_restart".to_string()), "parent must run post_restart: {entries:?}");
  // Default `pre_restart` called `context.stop(&child)` on the unstarted child,
  // so once `Supervise` points it, the child runs `Create` then `Terminate`.
  assert!(system.is_actor_terminated(&child), "child stopped in parent pre_restart must terminate cleanly");
}

#[test]
fn parent_terminate_before_supervise_does_not_start_an_external_pools_routees() {
  let mut system = new_system("issue-483-terminate-before-pool");
  let grandparent = system.actor_of(Props::empty());
  let weak = system.downgrade();
  let strategy = SupervisorStrategy::default_strategy();
  let parent = weak.try_spawn_child(&grandparent, Props::empty(), None, strategy.clone()).unwrap();
  system.run_until_idle();

  let log = Log::default();
  let props = RecordingActor::props("routee", &log).with_router(RouterConfig::new(PoolKind::RoundRobin, 2));
  system.stop(&parent);
  let router = weak.try_spawn_child(&parent, props, None, strategy).unwrap();
  router.tell("buffered", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_actor_terminated(&router));
  assert_eq!(log.entries(), Vec::<String>::new());
}

#[test]
fn external_pool_delivers_buffered_messages_before_later_sends() {
  struct SendToPool;

  impl Actor for SendToPool {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      let pool = message.downcast_ref::<ActorRef>().unwrap();
      context.tell(pool, "second");
      Ok(())
    }
  }

  let mut system = new_system("issue-483-external-pool-order");
  let parent = system.actor_of(Props::new(|| SendToPool));
  system.run_until_idle();
  let log = Log::default();
  let props = RecordingActor::props("routee", &log).with_router(RouterConfig::new(PoolKind::RoundRobin, 1));
  let router =
    system.downgrade().try_spawn_child(&parent, props, None, SupervisorStrategy::default_strategy()).unwrap();

  router.tell("first", system.dead_letters());
  parent.tell(router, system.dead_letters());
  system.run_until_idle();

  assert_eq!(log.entries(), ["routee:pre_start", "routee:msg:first", "routee:msg:second"]);
}

#[test]
fn external_spawn_with_bounded_mailbox_delivers_after_supervise() {
  let mut settings = DispatchSettings::new();
  settings.define_mailbox(
    "bounded-2",
    MailboxDefinition::new(Some(CapacityLimit::from_count(2)), Some(CapacityLimit::Unlimited))
      .with_push_timeout(PushTimeout::ZERO),
  );
  let setup = ActorSystemSetup::empty().with_setup(settings);
  let mut system = ActorSystem::with_setup("issue-483-bounded", Arc::new(ChannelBoundary::new()), setup);
  let log = Log::default();
  let parent = system.actor_of_named(RecordingActor::props("parent", &log), "parent").expect("parent spawns");
  system.run_until_idle();

  let child_props = RecordingActor::props("child", &log).with_mailbox("bounded-2");
  let child = system
    .downgrade()
    .try_spawn_child(&parent, child_props, Some("child"), SupervisorStrategy::default_strategy())
    .expect("bounded child spawns");

  child.tell("m1", system.dead_letters());
  child.tell("m2", system.dead_letters());
  child.tell("m3-overflow", system.dead_letters());
  parent.tell("after_spawn", system.dead_letters());

  assert!(system.run_one());
  assert_eq!(log.entries(), vec!["parent:pre_start", "parent:msg:after_spawn"]);

  system.run_until_idle();
  assert_eq!(
    log.entries(),
    vec!["parent:pre_start", "parent:msg:after_spawn", "child:pre_start", "child:msg:m1", "child:msg:m2"]
  );
}
