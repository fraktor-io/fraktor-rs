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
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Status replies that reach a typed receiver over the wire.
//!
//! The serializer of remoting reads each reply as a `StatusReply<Message>`, because its bytes do not tell the
//! type argument. In Pekko the type argument is erased, so the typed receiver takes the reply as it is
//! (`StatusReply.scala:39`, `MiscMessageSerializer.scala:361-364,488-495`, `AskPattern.scala:136-138`,
//! `ActorContextImpl.scala:236-243`). Each test writes a reply, reads it back, and hands the result to the
//! classic reference of the receiver, as remoting does.

use std::{fmt::Debug, sync::Mutex, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  message::Message,
  pattern::{StatusReply, StatusReplyAck},
  serialization::{Serialization, SerializationExtension, Serializers},
};
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behaviors, pattern::AskPattern};
use fraktor_remote_kernel::kernel::serialization::{
  ArterySerializationSetup, CompressionLimits, MiscMessageSerializer,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn start(name: &str) -> ActorTestKit {
  let remoting = ArterySerializationSetup::with_limits(CompressionLimits::default());
  ActorTestKit::with_setup(name, remoting.prepend_to(ActorSystemSetup::empty()))
}

fn timeout(kit: &ActorTestKit) -> Duration {
  kit.test_kit_settings().dilated(Duration::from_secs(3))
}

/// What a peer reads of `reply`.
fn over_the_wire(kit: &ActorTestKit, reply: Message) -> Message {
  let serialization = kit.system().classic().extension(&SerializationExtension).expect("the serialization extension");
  let read = write_and_read(&serialization, &reply);
  assert!(read.is::<StatusReply>(), "the bytes do not tell the type argument");
  read
}

fn write_and_read(serialization: &Serialization, reply: &Message) -> Message {
  let serializer = serialization.find_serializer_for(reply).expect("a bound serializer");
  assert_eq!(serializer.class_name(), MiscMessageSerializer::NAME);
  let manifest = Serializers::manifest_for(serializer.as_ref(), reply, serialization.types()).expect("a manifest");
  let bytes = serializer.to_binary(reply).expect("the bytes");
  serialization.deserialize(&bytes, serializer.identifier(), &manifest).expect("the reply can be read")
}

fn ack() -> Message {
  Message::new(StatusReply::ack())
}

fn failed_ack() -> Message {
  Message::new(StatusReply::<StatusReplyAck>::error_message("boho"))
}

fn text() -> Message {
  Message::new(StatusReply::success(Message::new(String::from("woho"))))
}

fn deliver<M: 'static>(receiver: &ActorRef<M>, message: Message) {
  let receiver = receiver.classic_ref().expect("a classic reference");
  receiver.tell(message, receiver.no_sender());
}

#[derive(Clone)]
struct Ask<M: 'static>(ActorRef<M>);

/// An actor whose answer is `reply` as a peer reads it.
fn responder<M: Send + Sync + 'static>(kit: &mut ActorTestKit, reply: Message) -> ActorRef<Ask<M>> {
  let reply = Mutex::new(Some(over_the_wire(kit, reply)));
  kit.spawn(Behaviors::receive_message(move |Ask(reply_to): Ask<M>| {
    deliver(&reply_to, reply.lock().unwrap().take().expect("one request"));
    Behaviors::same()
  }))
}

fn outcome<T: Clone>(reply: &StatusReply<T>) -> Result<T, String> {
  reply.get_value().cloned().map_err(|error| error.to_string())
}

fn ask_with_status<T: Clone + Send + Sync + 'static>(kit: &mut ActorTestKit, reply: Message) -> Result<T, String> {
  let target = responder::<StatusReply<T>>(kit, reply);
  let within = timeout(kit);
  let answer = AskPattern::ask_with_status(&target, within, &*kit.system().scheduler(), Ask);
  answer.try_await_result(within).map_err(|error| error.to_string())
}

fn context_ask_with_status<T: Clone + Debug + Send + Sync + 'static>(
  kit: &mut ActorTestKit,
  reply: Message,
) -> Result<T, String> {
  let target = responder::<StatusReply<T>>(kit, reply);
  let within = timeout(kit);
  let probe = kit.create_test_probe::<Result<T, String>>();
  let probe_ref = probe.actor_ref().clone();
  kit.spawn(Behaviors::setup(move |ctx| {
    ctx.ask_with_status(&target, within, Ask, |answer| answer.map_err(|error| error.to_string()));
    let probe_ref = probe_ref.clone();
    Behaviors::receive_message(move |answer| {
      probe_ref.tell(answer);
      Behaviors::stopped()
    })
  }));
  probe.receive_message()
}

#[test]
fn a_typed_ask_with_status_takes_a_reply_from_the_wire() {
  let mut kit = start("TypedAskOverTheWire");
  assert_eq!(ask_with_status(&mut kit, ack()), Ok(StatusReplyAck));
  assert_eq!(ask_with_status::<StatusReplyAck>(&mut kit, failed_ack()), Err("boho".to_owned()));
  assert_eq!(ask_with_status(&mut kit, text()), Ok("woho".to_owned()));
  // The value is not of the type that the ask names, so the cast of Pekko would fail as well.
  assert!(ask_with_status::<u32>(&mut kit, text()).expect_err("another type").contains("unexpected ask reply type"));
  kit.shutdown_test_kit();
}

#[test]
fn a_typed_ask_for_the_reply_itself_takes_an_acknowledgement_from_the_wire() {
  let mut kit = start("TypedAskForTheReplyOverTheWire");
  let within = timeout(&kit);
  for (reply, expected) in [(ack(), Ok(StatusReplyAck)), (failed_ack(), Err("boho".to_owned()))] {
    let target = responder::<StatusReply<StatusReplyAck>>(&mut kit, reply);
    let answer = AskPattern::ask(&target, within, &*kit.system().scheduler(), Ask);
    assert_eq!(outcome(&answer.try_await_result(within).expect("a reply")), expected);
  }
  kit.shutdown_test_kit();
}

#[test]
fn an_ask_of_a_context_takes_a_reply_from_the_wire() {
  let mut kit = start("ContextAskOverTheWire");
  assert_eq!(context_ask_with_status(&mut kit, ack()), Ok(StatusReplyAck));
  assert_eq!(context_ask_with_status::<StatusReplyAck>(&mut kit, failed_ack()), Err("boho".to_owned()));
  assert_eq!(context_ask_with_status(&mut kit, text()), Ok("woho".to_owned()));
  kit.shutdown_test_kit();
}

#[test]
fn a_typed_actor_takes_an_acknowledgement_from_the_wire() {
  let mut kit = start("TypedActorOverTheWire");
  let probe = kit.create_test_probe::<Result<StatusReplyAck, String>>();
  let probe_ref = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::receive_message(move |reply: StatusReply<StatusReplyAck>| {
    probe_ref.tell(outcome(&reply));
    Behaviors::same()
  }));
  for (reply, expected) in [(ack(), Ok(StatusReplyAck)), (failed_ack(), Err("boho".to_owned()))] {
    deliver(&actor, over_the_wire(&kit, reply));
    assert_eq!(probe.receive_message(), expected);
  }
  kit.shutdown_test_kit();
}

#[test]
fn the_message_adapters_take_an_acknowledgement_from_the_wire() {
  let mut kit = start("MessageAdaptersOverTheWire");
  let probe = kit.create_test_probe::<Result<StatusReplyAck, String>>();
  let adapters = kit.create_test_probe::<ActorRef<StatusReply<StatusReplyAck>>>();
  let (probe_ref, adapters_ref) = (probe.actor_ref().clone(), adapters.actor_ref().clone());
  kit.spawn(Behaviors::setup(move |ctx| {
    adapters_ref.tell(ctx.message_adapter(|reply| outcome(&reply)));
    adapters_ref.tell(ctx.spawn_message_adapter(|reply| outcome(&reply)));
    let probe_ref = probe_ref.clone();
    Behaviors::receive_message(move |reply| {
      probe_ref.tell(reply);
      Behaviors::same()
    })
  }));
  for _ in 0..2 {
    let adapter = adapters.receive_message();
    deliver(&adapter, over_the_wire(&kit, ack()));
    assert_eq!(probe.receive_message(), Ok(StatusReplyAck));
    deliver(&adapter, over_the_wire(&kit, failed_ack()));
    assert_eq!(probe.receive_message(), Err("boho".to_owned()));
  }
  kit.shutdown_test_kit();
}
