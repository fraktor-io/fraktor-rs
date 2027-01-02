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

//! Ports `remote/src/test/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializerAllowListSpec.scala`.

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::{
  actor::{
    deploy::Deploy,
    logging::{Error as LogError, LogEvent, LogMarker},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  event::EventClass,
  message::Message,
  serialization::{SerializationError, SerializationErrorKind, SerializationExtension},
};
use fraktor_remote_kernel::kernel::serialization::remote_deployment::{
  DaemonMsgCreate, DaemonMsgCreateSerializer, RemoteDeploymentAllowList, RemoteDeploymentError,
};

use crate::{
  factories, markers, start_system, tampered, MarkerArg, Node, WireProps, ALLOWED_ACTOR, ALLOWED_CANONICAL,
  LISTED_MISSING_ACTOR, NOT_ALLOWED_ACTOR,
};

fn node(allow_list: RemoteDeploymentAllowList) -> Node {
  Node::new(factories(&[ALLOWED_ACTOR, NOT_ALLOWED_ACTOR]), allow_list)
}

fn enabled() -> Node {
  node(RemoteDeploymentAllowList::enabled([ALLOWED_CANONICAL]))
}

fn create(node: &mut Node, class_name: &str) -> DaemonMsgCreate {
  let props = node.factories.props(class_name, markers(1)).expect("a registered class");
  DaemonMsgCreate::new(props, Deploy::default(), "foo", node.supervisor())
}

fn assert_created(node: &mut Node, class_name: &str) {
  let sent = create(node, class_name);
  let read = node.round_trip(&sent);
  assert_eq!(read.props().class_name(), class_name);
  let args: Vec<_> = read.props().args().iter().map(Message::downcast_ref::<MarkerArg>).collect();
  assert_eq!(args, [Some(&MarkerArg(String::from("payload")))]);
  assert_eq!((read.path(), read.supervisor()), ("foo", sent.supervisor()));
}

/// The text of `NotAllowedClassRemoteDeploymentAttemptException` (`RemoteDaemon.scala:318-322`), which has
/// the class itself, and so `class` before its name.
fn assert_not_allowed(error: &SerializationError) {
  assert_eq!(error.kind(), SerializationErrorKind::Other);
  let text = format!(
    "Attempted to deploy Actor class: [class {NOT_ALLOWED_ACTOR}], which is not allowed, allowed classes: \
     [{ALLOWED_CANONICAL}]"
  );
  assert!(error.to_string().contains(&text), "{error}");
}

/// Lines 93-109.
#[test]
fn daemon_msg_create_with_repeated_fields_of_different_lengths_is_refused() {
  let node = enabled();
  node.read(&tampered(&WireProps::markers(ALLOWED_ACTOR, [1, 1, 1, 1]))).expect("the fields agree");
  for (lengths, field) in [
    ([1, 1, 2, 1], "[2] constructor arguments but [1] args"),
    ([2, 1, 2, 2], "[2] constructor arguments but [1] manifests"),
    ([1, 1, 1, 0], "[1] constructor arguments but [0] hasManifest"),
  ] {
    let error = node.read(&tampered(&WireProps::markers(ALLOWED_ACTOR, lengths))).err().expect("the lengths differ");
    assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
    assert!(error.to_string().contains("same length"), "{error}");
    assert!(error.to_string().contains(field), "{error}");
  }
}

/// Lines 111-130.
#[test]
fn daemon_msg_create_of_an_old_node_with_different_lengths_is_refused() {
  let node = enabled();
  node.read(&tampered(&WireProps::markers(ALLOWED_ACTOR, [1, 1, 0, 0]))).expect("the fields agree");
  let error = node.read(&tampered(&WireProps::markers(ALLOWED_ACTOR, [1, 2, 0, 0]))).err().expect("the lengths differ");
  assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
  assert!(error.to_string().contains("same length"), "{error}");
}

/// Lines 132-137.
#[test]
fn daemon_msg_create_for_a_listed_class_is_read() {
  assert_created(&mut enabled(), ALLOWED_ACTOR);
}

/// `RemoteDaemon.scala:313-314` compares the canonical name, while the binary name is on the wire
/// (`DaemonMsgCreateSerializer.scala:93`).
#[test]
fn daemon_msg_create_for_a_class_listed_by_its_binary_name_is_refused() {
  let mut node = node(RemoteDeploymentAllowList::enabled([ALLOWED_ACTOR]));
  let sent = create(&mut node, ALLOWED_ACTOR);
  let error = node.read(&node.write(&sent)).err().expect("the canonical name is not listed");
  assert!(error.to_string().contains("which is not allowed"), "{error}");
  assert_eq!(node.reads(), 0);
}

/// Lines 139-145.
#[test]
fn daemon_msg_create_for_a_class_that_is_not_listed_is_refused() {
  let mut node = enabled();
  let sent = create(&mut node, NOT_ALLOWED_ACTOR);
  let error = node.read(&node.write(&sent)).err().expect("the class is not listed");
  assert_not_allowed(&error);
}

/// Lines 147-155.
#[test]
fn daemon_msg_create_of_a_refused_class_leaves_the_arguments_unread() {
  let mut node = enabled();
  let sent = create(&mut node, NOT_ALLOWED_ACTOR);
  let error = node.read(&node.write(&sent)).err().expect("the class is not listed");
  assert_not_allowed(&error);
  assert_eq!(node.reads(), 0);
}

/// Lines 176-185.
#[test]
fn daemon_msg_create_for_any_class_is_read_without_an_allow_list() {
  assert_created(&mut node(RemoteDeploymentAllowList::default()), NOT_ALLOWED_ACTOR);
}

/// `RemoteDeploymentAllowListSpec.scala:139`: the list may name a class that nobody has.
#[test]
fn daemon_msg_create_for_a_class_without_a_factory_is_refused() {
  for allow_list in [RemoteDeploymentAllowList::disabled(), RemoteDeploymentAllowList::enabled([LISTED_MISSING_ACTOR])]
  {
    let node = node(allow_list);
    let error =
      node.read(&tampered(&WireProps::markers(LISTED_MISSING_ACTOR, [1, 1, 1, 1]))).err().expect("no factory");
    assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
    assert!(error.to_string().contains(LISTED_MISSING_ACTOR), "{error}");
    assert_eq!(node.reads(), 0);
  }
}

#[test]
fn daemon_msg_create_is_refused_by_a_system_without_factories() {
  let system = start_system();
  let serialization = system.extension(&SerializationExtension).expect("the serialization extension");
  let bytes = tampered(&WireProps::markers(ALLOWED_ACTOR, [0; 4]));
  let error = serialization.deserialize(&bytes, DaemonMsgCreateSerializer::DEFAULT_ID, "").expect_err("no factory");
  assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
  system.terminate();
}

type Reports = Arc<Mutex<Vec<(Option<LogMarker>, String)>>>;

struct Collector(Reports);

impl Actor for Collector {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(error) = message.downcast_ref::<LogError>() {
      let text = error.message().map(String::from).unwrap_or_default();
      self.0.lock().expect("one thread").push((error.marker().cloned(), text));
    }
    Ok(())
  }
}

/// `DaemonMsgCreateSerializer.scala:248-254`.
#[test]
fn daemon_msg_create_of_a_refused_class_is_reported_under_the_security_marker() {
  let mut node = enabled();
  let reports = Reports::default();
  let own = Arc::clone(&reports);
  let collector = node.system.actor_of(Props::new(move || Collector(Arc::clone(&own))));
  assert!(node.system.event_stream().subscribe(Some(collector), EventClass::of::<LogError>()));
  assert!(node.read(&tampered(&WireProps::markers(NOT_ALLOWED_ACTOR, [1, 1, 1, 1]))).is_err());
  node.system.run_until_idle();
  let reports = reports.lock().expect("one thread");
  let [(marker, text)] = reports.as_slice() else { panic!("one report expected: {reports:?}") };
  assert_eq!(marker.as_ref(), Some(&LogMarker::security()));
  assert_eq!(
    *text,
    format!(
      "Received command to create remote Actor, but class [{NOT_ALLOWED_ACTOR}] is not allow-listed! Rejected before \
       deserializing the constructor arguments."
    )
  );
}

#[test]
fn an_actor_factory_is_registered_once() {
  let mut factories = factories(&[ALLOWED_ACTOR]);
  let again = factories.register(ALLOWED_ACTOR, |_| None);
  assert_eq!(factories.register_nested(ALLOWED_ACTOR, "sample.Other", |_| None), again);
  assert_eq!(again, Err(RemoteDeploymentError::AlreadyRegistered { class_name: ALLOWED_ACTOR.to_owned() }));
  factories.props(ALLOWED_ACTOR, markers(1)).map(drop).expect("the first factory stays");
  let unsuitable = factories.props(ALLOWED_ACTOR, vec![Message::new(1_i32)]).map(drop);
  assert_eq!(
    unsuitable,
    Err(RemoteDeploymentError::UnsuitableArguments { class_name: ALLOWED_ACTOR.to_owned(), count: 1 })
  );
}

#[test]
fn an_allow_list_has_exactly_its_names() {
  let list = RemoteDeploymentAllowList::enabled([ALLOWED_ACTOR]);
  assert!(list.is_enabled() && list.is_allowed(ALLOWED_ACTOR) && !list.is_allowed(NOT_ALLOWED_ACTOR));
  assert_eq!(list.allowed_class_names(), [ALLOWED_ACTOR.to_owned()].into());
  let nothing = RemoteDeploymentAllowList::enabled(Vec::<String>::new());
  assert!(nothing.is_enabled() && !nothing.is_allowed(ALLOWED_ACTOR));
  let disabled = RemoteDeploymentAllowList::disabled();
  assert!(!disabled.is_enabled() && disabled.is_allowed(ALLOWED_ACTOR) && disabled.allowed_class_names().is_empty());
}
