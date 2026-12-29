// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Pekko v2.0.0:
//! `actor-tests/src/test/scala/org/apache/pekko/actor/dungeon/DispatchSpec.scala`.

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, setup::ActorSystemSetup, supervision::ActorError, Actor, ActorContext, ActorIdentity,
    Identify, PoisonPill, Props, Terminated,
  },
  message::Message,
  serialization::{verification::SerializationCheckFailed, SerializationSettings},
};
use fraktor_testkit::{event_filter::EventFilter, fraktorspec::FraktorSpec};

struct UnserializableMessageClass;

struct EmptyActor;

impl Actor for EmptyActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

// The dispatcher should: log an appropriate message when pekko.actor.serialize-messages triggers a serialization error
#[test]
fn a_serialization_error_of_serialize_messages_is_logged_with_the_way_out() {
  let settings = SerializationSettings::default().with_serialize_messages(true).with_no_verification_prefixes(&[]);
  let mut spec = FraktorSpec::with_setup("DispatchSpec", ActorSystemSetup::empty().with_setup(settings));
  let actor = spec.system_mut().actor_of(Props::new(|| EmptyActor));
  let filter =
    EventFilter::of::<SerializationCheckFailed>().pattern(".*NoSerializationVerificationNeeded.*").with_occurrences(1);
  spec.intercept(&filter, |_| actor.tell(UnserializableMessageClass, actor.no_sender()));
  spec.terminate();
}

// Uses what the library sends to an actor on its own: the answer of `Identify`,
// a timer message, a `PoisonPill` and a `Terminated`.
struct LibraryUser {
  probe: ActorRef,
}

impl Actor for LibraryUser {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let child = context.actor_of(Props::new(|| EmptyActor), "child")?;
    context.watch(&child)?;
    child.tell(Identify::new(String::from("child")), context.self_ref());
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(identity) = message.downcast_ref::<ActorIdentity>() {
      let child = identity.actor_ref().expect("the child answers");
      child.tell(PoisonPill, context.self_ref());
    } else if message.is::<Terminated>() {
      context.timers().start_single_timer("timer", Message::new(String::from("tick")), Duration::from_millis(1))?;
    } else {
      self.probe.forward(message, context);
    }
    Ok(())
  }
}

fn assert_the_library_works(settings: SerializationSettings) {
  let mut spec = FraktorSpec::with_setup("LibraryMessages", ActorSystemSetup::empty().with_setup(settings));
  let probe = spec.test_actor();
  let filter = EventFilter::of::<SerializationCheckFailed>().with_occurrences(0);
  spec.intercept(&filter, |spec| {
    spec.system_mut().actor_of(Props::new(move || LibraryUser { probe: probe.clone() }));
    assert_eq!(spec.expect_msg_type::<String>(), "tick");
  });
  spec.terminate();
}

// Not in the original: the check must not stop the library's own messages.
#[test]
fn the_messages_of_the_library_pass_the_check() {
  let verifying = SerializationSettings::default().with_serialize_messages(true);
  assert_the_library_works(verifying.clone());
  assert_the_library_works(verifying.with_no_verification_prefixes(&[]));
}
