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

//! Ports `remote/src/test/scala/org/apache/pekko/remote/serialization/MessageContainerSerializerSpec.scala`.

use std::{
  collections::BTreeSet,
  mem,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_selection::{ActorSelectionMessage, InvalidSelectionElementError, SelectChildPattern, SelectionPathElement},
    deploy::Deploy,
    setup::ActorSystemSetup,
    supervision::{ActorError, Directive, SupervisorStrategy},
    Actor, ActorContext, Kill, Props,
  },
  message::Message,
  serialization::SerializationErrorKind,
};
use fraktor_remote_kernel::kernel::{
  control::ProtoWriter,
  serialization::{
    remote_deployment::{ActorFactoryRegistry, DaemonMsgCreate, DaemonMsgCreateSerializer, RemoteDeploymentAllowList},
    ArterySerializationSetup, CompressionLimits, MessageContainerSerializer,
  },
};

use crate::{start_system_from, EmptyActor, Fixture};

const ECHO_ACTOR: &str = "org.apache.pekko.testkit.TestActors$EchoActor";

fn selection(message: Message, wildcard_fan_out: bool) -> ActorSelectionMessage {
  let name = |name: &str| SelectionPathElement::ChildName(name.to_owned());
  let elements = vec![
    name("user"),
    name("a"),
    name("b"),
    SelectionPathElement::Parent,
    SelectionPathElement::ChildPattern(SelectChildPattern::new("*")),
    name("c"),
  ];
  ActorSelectionMessage::new(message, elements, wildcard_fan_out)
}

/// Lines 32-34.
#[test]
fn resolve_serializer_for_actor_selection_message() {
  let fixture = Fixture::new();
  let message = Message::new(selection(Message::new(Kill), true));
  let bound = fixture.serialization.find_serializer_for(&message).expect("a bound serializer");
  assert_eq!(bound.class_name(), MessageContainerSerializer::NAME);
}

/// Lines 36-48.
#[test]
fn serialize_and_deserialize_actor_selection_message() {
  let fixture = Fixture::new();
  for wildcard_fan_out in [true, false] {
    let sent = selection(Message::new(String::from("hello")), wildcard_fan_out);
    let read = fixture.round_trip(MessageContainerSerializer::NAME, &Message::new(sent.clone()));
    let read = read.downcast_ref::<ActorSelectionMessage>().expect("a selection");
    assert_eq!(read.message().downcast_ref::<String>().map(String::as_str), Some("hello"));
    assert_eq!((read.elements(), read.wildcard_fan_out()), (sent.elements(), wildcard_fan_out));
  }
}

/// Lines 50-55.
#[test]
fn serialize_and_deserialize_daemon_msg_create_with_tagged_actor() {
  let mut factories = ActorFactoryRegistry::new();
  let echo = |args: &[Message]| args.is_empty().then(|| Props::new(|| EmptyActor));
  factories.register(ECHO_ACTOR, echo).expect("a free name");
  let known = factories.clone();
  let fixture = Fixture::of(start_system_from(ActorSystemSetup::empty(), move |address| {
    let allow_list = RemoteDeploymentAllowList::disabled();
    ArterySerializationSetup::with_remote_deployment(CompressionLimits::default(), Some(address), known, allow_list)
  }));
  let tags: BTreeSet<String> = ["one", "two"].map(String::from).into();
  let props = factories.props(ECHO_ACTOR, vec![]).expect("a registered class").with_tags(tags.clone());
  let deploy = Deploy::default().with_tags(tags.clone());
  let sent = DaemonMsgCreate::new(props, deploy, "/user/some/path", fixture.system.dead_letters());

  let wire = fixture.serialize(DaemonMsgCreateSerializer::NAME, &Message::new(sent.clone()));
  assert_eq!(wire.serializer_id().value(), 3);
  let read = fixture.deserialize(&wire);
  let read = read.downcast_ref::<DaemonMsgCreate>().expect("a deployment");
  assert_eq!(read.deploy().tags, tags);
  assert_eq!(read.deploy(), sent.deploy());
  assert_eq!(read.props().class_name(), sent.props().class_name());
  assert!(read.props().args().is_empty());
  assert_eq!(read.props().props().deploy(), sent.props().props().deploy());
  assert_eq!(read.props().props().tags(), &tags);
  assert_eq!((read.path(), read.supervisor()), (sent.path(), sent.supervisor()));
}

/// `wildcardFanOut` is optional on the wire (`MessageContainerSerializer.scala:93`).
#[test]
fn a_selection_without_a_fan_out_flag_has_none() {
  let fixture = Fixture::new();
  let mut writer = ProtoWriter::new();
  writer.bytes::<1>(b"hello");
  writer.varint::<2>(20);
  let read = |bytes: &[u8]| fixture.serialization.deserialize(bytes, MessageContainerSerializer::DEFAULT_ID, "");
  let message = read(&writer.finish()).expect("a selection");
  let selection = message.downcast_ref::<ActorSelectionMessage>().expect("a selection");
  assert_eq!((selection.wildcard_fan_out(), selection.elements()), (false, [].as_slice()));

  let error = read(b"").expect_err("the enclosed message is required");
  assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
}

#[test]
fn other_messages_are_refused() {
  let fixture = Fixture::new();
  let serializer = fixture.serialization.serializer_by_identity(MessageContainerSerializer::DEFAULT_ID);
  let error = serializer.expect("the serializer").to_binary(&Message::new(1_i32)).expect_err("not a selection");
  assert_eq!(error.kind(), SerializationErrorKind::IllegalArgument);
}

/// Starts `target` and records each failure of it before it is resumed.
struct Boss(Arc<Mutex<Vec<(bool, String)>>>);

impl Actor for Boss {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let failures = Arc::clone(&self.0);
    SupervisorStrategy::one_for_one(10).with_decider(move |_, cause| {
      let text = cause.message().unwrap_or_default().to_owned();
      failures.lock().expect("the failures").push((cause.is::<InvalidSelectionElementError>(), text));
      Directive::Resume
    })
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.actor_of(Props::new(|| EmptyActor), "target")?;
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// The original decodes the text of an element as it stands
/// (`MessageContainerSerializer.scala:83-92`), and the actor that receives the
/// selection fails on it (`ActorCell.scala:399-403`, `ActorPath.scala:359-360`).
#[test]
fn a_malformed_element_from_the_wire_arrives_intact_and_fails_only_its_receiver() {
  let mut fixture = Fixture::new();
  let failures = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&failures);
  let boss = fixture.system.actor_of_named(Props::new(move || Boss(Arc::clone(&recorded))), "boss").expect("starts");
  fixture.system.run_until_idle();
  let target: ActorRef = fixture.system.resolve_actor_ref(&boss.path().with_child("target"));

  for (text, reason) in [
    ("child#notanint", "invalid uid after # in selection element: [child#notanint]"),
    ("child#99999999999999", "invalid uid after # in selection element: [child#99999999999999]"),
    ("child#", "invalid uid after # in selection element: [child#]"),
    ("a/b", "/ is a path separator and is not legal in ActorPath names: [a/b]"),
    ("/", "/ is a path separator and is not legal in ActorPath names: [/]"),
  ] {
    let elements = vec![SelectionPathElement::ChildName(text.to_owned())];
    let sent = Message::new(ActorSelectionMessage::new(Message::new(String::from("hello")), elements.clone(), false));
    let read = fixture.round_trip(MessageContainerSerializer::NAME, &sent);
    let selection = read.downcast_ref::<ActorSelectionMessage>().expect("a selection");
    assert_eq!(selection.elements(), elements);

    target.tell(selection.clone(), boss.clone());
    fixture.system.run_until_idle();

    let failed = mem::take(&mut *failures.lock().expect("the failures"));
    assert_eq!(failed, [(true, reason.to_owned())]);
    assert!(!target.is_terminated(), "the receiver goes on after {text:?}");
  }
}
