// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/coexistence/TypedSupervisingClassicSpec.scala`.

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext as ClassicActorContext, Props as ClassicProps};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_actor_typed_kernel::adapter::typed::TypedActorContextOps;
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use fraktor_testkit_typed::TestError;

/// `Protocol` (`TypedSupervisingClassicSpec.scala:29-30`).
enum Protocol {
  SpawnClassicActor { props: ClassicProps, reply_to: ActorRef<SpawnedClassicActor> },
}

/// `SpawnedClassicActor` (`TypedSupervisingClassicSpec.scala:31`).
#[derive(Clone, Debug)]
struct SpawnedClassicActor {
  actor_ref: ClassicActorRef,
}

/// `classicActorOf` (`TypedSupervisingClassicSpec.scala:33-37`).
fn classic_actor_of() -> Behavior<Protocol> {
  Behaviors::receive(|ctx, message: Protocol| match message {
    | Protocol::SpawnClassicActor { props, reply_to } => {
      let child = ctx.actor_of(props).expect("a running typed actor starts classic children");
      reply_to.tell(SpawnedClassicActor { actor_ref: child });
      Behaviors::same()
    },
  })
}

/// `CLassicActor` (`TypedSupervisingClassicSpec.scala:39-51`).
struct ClassicActor {
  lifecycle_probe: ActorRef<&'static str>,
}

impl Actor for ClassicActor {
  fn pre_start(&mut self, _context: &mut ClassicActorContext<'_>) -> Result<(), ActorError> {
    self.lifecycle_probe.tell("preStart");
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.lifecycle_probe.tell("postStop");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"throw") {
      return Err(ActorError::from(TestError::new("oh dear")));
    }
    Ok(())
  }
}

// "Typed supervising classic" should "default to restart"
#[test]
fn typed_supervising_classic_defaults_to_restart() {
  let mut kit = ActorTestKit::new("TypedSupervisingClassicSpec");
  let actor = kit.spawn(classic_actor_of());
  let lifecycle_probe = kit.create_test_probe::<&'static str>();
  let probe = kit.create_test_probe::<SpawnedClassicActor>();
  let lifecycle_ref = lifecycle_probe.actor_ref().clone();
  actor.tell(Protocol::SpawnClassicActor {
    props: ClassicProps::new(move || ClassicActor { lifecycle_probe: lifecycle_ref.clone() }),
    reply_to: probe.actor_ref().clone(),
  });
  let spawned_classic = probe.receive_message().actor_ref;
  lifecycle_probe.expect_message("preStart");
  spawned_classic.tell("throw", spawned_classic.no_sender());
  lifecycle_probe.expect_message("postStop");
  // should be restarted because it is a classic actor
  lifecycle_probe.expect_message("preStart");
  kit.shutdown_test_kit();
}
