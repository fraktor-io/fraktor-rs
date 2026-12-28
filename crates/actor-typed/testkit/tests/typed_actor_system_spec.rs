// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of Pekko v2.0.0
//! `actor-typed-tests/.../actor/typed/ActorSystemSpec.scala`.
//!
//! All three cases are ported here: L32-48 (`settings.toString` does not name
//! the user), L50-54 (`ActorSystem::close` terminates the system), and L56-62
//! (`Drop` terminates the typed `ActorSystem` automatically, mirroring Scala's
//! `Using`).

use std::sync::{mpsc, Arc};
use std::time::Duration;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, Setup};
use fraktor_actor_kernel::kernel::dispatch::Dispatchers;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Envelope;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::WakeSignal;
use fraktor_actor_typed_kernel::{
  actor_system::ActorSystem, adapter::typed::TypedActorContextOps, behavior::Behaviors, context::ActorContext,
  props::Props,
};

/// The setup that stands for the original's
/// `pekko.test.java.property.home = "${user.home}"`.
#[derive(Debug)]
struct JavaPropertyHome {
  #[expect(dead_code, reason = "read only through Debug, which renders the settings")]
  home: String,
}

impl Setup for JavaPropertyHome {}

/// The user the boundary names as running the process.
const USER_NAME: &str = "pekko-typed-spec-user";

/// A channel boundary that names [`USER_NAME`] as the user running the
/// process, in place of the JVM's `user.name`, so the case does not depend on
/// the user that runs the test.
struct NamedUserBoundary {
  transport: ChannelBoundary,
}

impl ShardBoundary for NamedUserBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    self.transport.monotonic_time()
  }

  fn user_name(&self) -> Option<String> {
    Some(String::from(USER_NAME))
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.transport.failure_catcher()
  }

  fn exit_on_fatal_error(&self) {
    self.transport.exit_on_fatal_error();
  }

  fn reentry_context_id(&self) -> Option<usize> {
    self.transport.reentry_context_id()
  }

  fn post(&self, envelope: Envelope) {
    self.transport.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.transport.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.transport.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.transport.has_pending()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    self.transport.wake_signal()
  }

  fn close(&self) {
    self.transport.close();
  }

  fn is_closed(&self) -> bool {
    self.transport.is_closed()
  }
}

// ActorSystemSpec.scala L32-48: "not include username in toString"
//
// The original reads the JVM's `user.name` and `user.home`. The port's system
// learns the user's name from its boundary, so the test runs on a boundary
// that names a fixed user, whose home holds that name.
#[test]
fn not_include_username_in_to_string() {
  let user_name = String::from(USER_NAME);
  let user_home = format!("/home/{USER_NAME}");
  let boundary = Arc::new(NamedUserBoundary { transport: ChannelBoundary::new() });
  let setup = ActorSystemSetup::empty().with_setup(JavaPropertyHome { home: user_home.clone() });
  let system = ActorSystem::with_setup(Behaviors::empty::<String>(), "config-test-system", boundary, setup);

  let debug_text = system.settings().to_string();
  assert!(!debug_text.contains(&user_name), "the settings name the user: {debug_text}");
  assert!(!debug_text.contains(&user_home), "the settings name the home directory: {debug_text}");
  assert!(debug_text.contains("<username>"), "the settings do not mark the user name: {debug_text}");

  let _terminated = system.terminate();
}

// ActorSystemSpec.scala L50-54: "close method terminates ActorSystem"
#[test]
fn close_method_terminates_actor_system() {
  let mut system =
    ActorSystem::new(Behaviors::empty::<String>(), "close-terminates-system", Arc::new(ChannelBoundary::new()));
  system.close().expect("close ends the system within its limit");
  assert!(system.when_terminated().is_completed(), "close must terminate ActorSystem");
}

// ActorSystemSpec.scala L56-62:
// "Scala's Using automatically terminates ActorSystem"
#[test]
fn drop_automatically_terminates_actor_system() {
  let when_terminated = {
    let system =
      ActorSystem::new(Behaviors::empty::<()>(), "using-terminates-system", Arc::new(ChannelBoundary::new()));
    system.when_terminated()
  };

  assert!(when_terminated.is_completed(), "dropping ActorSystem must terminate it");
}

// Not in the original (#2686): the guardian of a typed system is an actor. `/` stops once
// `/system` has stopped (`ActorRefProvider.scala:327`), and asks the guardian to stop
// (`dungeon/FaultHandling.scala:188`). The guardian starts children until its `receive` is over.
#[test]
fn guardian_stops_with_its_children_after_the_end_of_the_system_guardian() {
  let (children, started) = mpsc::channel();
  let guardian = Behaviors::setup(move |context: &mut dyn ActorContext<ClassicActorRef>| {
    context.spawn(Behaviors::empty::<()>(), "child");
    let children = children.clone();
    Behaviors::receive(move |context: &mut dyn ActorContext<ClassicActorRef>, to_stop: ClassicActorRef| {
      context.to_classic(|classic| classic.stop(&to_stop)).expect("a kernel actor runs the behavior");
      children.send(context.spawn(Behaviors::empty::<()>(), "late")).expect("the test listens");
      children.send(context.spawn_anonymous(Behaviors::empty::<()>())).expect("the test listens");
      Behaviors::same()
    })
  });
  let mut system = ActorSystem::new(guardian, "end-of-system-guardian", Arc::new(ChannelBoundary::new()));
  system.run_until_idle();

  system.tell(system.classic().system_guardian());
  system.run_until_idle();

  assert_eq!(started.try_iter().count(), 2, "the guardian starts both children");
  assert!(system.when_terminated().is_completed(), "the system waits for its guardian");
}

// ActorSystemSpec.scala L50-54, with children still stopping on a pinned dispatcher.
#[test]
fn close_method_awaits_the_stop_of_actors_on_a_pinned_dispatcher() {
  for round in 0..50 {
    let executors =
      ChannelBoundary::new().default_dispatcher_executor_factory().expect("the boundary runs dispatchers");
    let setup = ActorSystemSetup::empty()
      .with_setup(std_dispatcher_prerequisites())
      .with_setup(Dispatchers::with_defaults().with_pinned("close-pinned", executors));
    let guardian = Behaviors::setup(|context: &mut dyn ActorContext<String>| {
      for n in 0..8 {
        context.spawn_with_props(
          Behaviors::empty::<()>(),
          &format!("c{n}"),
          Props::empty().with_dispatcher_from_config("close-pinned"),
        );
      }
      Behaviors::empty()
    });
    let mut system =
      ActorSystem::with_setup(guardian, "close-pinned-children", Arc::new(ChannelBoundary::new()), setup);
    system.run_until_idle();
    system.close().expect("close ends the system within its limit");
    assert!(system.when_terminated().is_completed(), "close returned before the system terminated in round {round}");
  }
}
