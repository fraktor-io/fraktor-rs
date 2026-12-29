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

//! The bytes of `DaemonMsgCreateData` (`WireFormats.proto:63-109`), field by field.

use std::sync::Arc;

use fraktor_actor_domain::actor::DeploySetting;
use fraktor_actor_kernel::kernel::{
  actor::{
    deploy::{Deploy, DeploymentValue, LocalScope, Scope},
    Props,
  },
  message::Message,
  serialization::{
    setup::SerializerDetails, DeserializeContext, NullSerializer, SerializableType, SerializationError,
    SerializationErrorKind, SerializationSettings, Serializer, SerializerId,
  },
};
use fraktor_remote_kernel::kernel::{
  control::ProtoWriter,
  serialization::remote_deployment::{Config, DaemonMsgCreate, DaemonMsgCreateSerializer, RemoteDeploymentAllowList},
};

use crate::{
  create_data, factories, path_data, tampered, EmptyActor, MarkerArg, MarkerArgSerializer, Node, WireProps,
  ALLOWED_ACTOR,
};

const ANY_ACTOR: &str = "sample.AnyActor";

fn node() -> Node {
  let mut factories = factories(&[ALLOWED_ACTOR]);
  factories.register(ANY_ACTOR, |_| Some(Props::new(|| EmptyActor))).expect("a free name");
  Node::new(factories, RemoteDeploymentAllowList::disabled())
}

/// `DaemonMsgCreateSerializer.scala:57-115, 260-290`.
#[test]
fn daemon_msg_create_has_the_bytes_of_pekko() {
  let node = node();
  let args = vec![
    Message::new(MarkerArg(String::from("payload"))),
    Message::new(String::from("text")),
    NullSerializer::null_message(),
  ];
  let props = node.factories.props(ANY_ACTOR, args).expect("a registered class");
  let deploy = Deploy { path: String::from("path"), ..Deploy::default() }.with_tags(["one".to_owned()].into());
  let written = node.write(&DaemonMsgCreate::new(props, deploy, "foo", node.system.dead_letters()));

  let deploy_data = |path: &str, tag: Option<&str>| {
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(path.as_bytes());
    writer.bytes::<2>(b"{}");
    writer.varint::<8>(16);
    writer.bytes::<9>(b"CF");
    tag.into_iter().for_each(|tag| writer.bytes::<12>(tag.as_bytes()));
    writer.finish()
  };
  let props = WireProps {
    class_name: ANY_ACTOR,
    args: vec![b"payload".to_vec(), b"text".to_vec(), vec![]],
    manifests: ["M", "java.lang.String", "null"].map(str::to_owned).to_vec(),
    serializer_ids: vec![MarkerArgSerializer::ID.value(), 20, 0],
    has_manifest: vec![true, false, false],
  };
  let supervisor = path_data("pekko://serializers@127.0.0.1:25520/deadLetters");
  assert_eq!(
    written,
    create_data(&props.encode(&deploy_data("", None)), &deploy_data("path", Some("one")), &supervisor)
  );
}

/// Protobuf lets a writer pack the numbers of a repeated field.
#[test]
fn daemon_msg_create_with_packed_numbers_is_read() {
  let node = node();
  let empty = path_data("");
  let read = |packed_ids: &[u8]| {
    let mut props = WireProps::markers(ALLOWED_ACTOR, [2, 2, 0, 0]).encode(&empty);
    let mut numbers = ProtoWriter::new();
    numbers.bytes::<6>(packed_ids);
    numbers.bytes::<7>(&[1, 1]);
    props.extend(numbers.finish());
    node.read(&create_data(&props, &empty, &empty))
  };
  // 987654 as a varint, twice.
  let id = [0x86, 0xA4, 0x3C];
  assert_eq!(read(&[id, id].concat()).expect("packed numbers").props().args().len(), 2);
  let error = read(&[0x86]).err().expect("a varint without its end");
  assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
}

/// `optional bool hasManifest` decides whether the manifest reaches the serializer (`:200-206`).
#[test]
fn daemon_msg_create_of_an_old_node_is_read_by_class_name() {
  let node = node();
  let props = |class: &str, bytes: &[u8]| WireProps {
    class_name: ANY_ACTOR,
    args: vec![bytes.to_vec()],
    manifests: vec![class.to_owned()],
    ..WireProps::default()
  };
  let read = node.read(&tampered(&props("java.lang.String", b"text"))).expect("a bound class");
  assert_eq!(read.props().args()[0].downcast_ref::<String>().map(String::as_str), Some("text"));
  let read = node.read(&tampered(&props("null", b""))).expect("null");
  assert!(NullSerializer::is_null_message(&read.props().args()[0]));
  let error = node.read(&tampered(&props("sample.Unknown", b"text"))).err().expect("no such class");
  assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
}

/// `DeployData` with bytes in one field, and without the id of their serializer.
fn without_serializer_id(write: impl FnOnce(&mut ProtoWriter)) -> Vec<u8> {
  let empty = path_data("");
  let mut deploy = ProtoWriter::new();
  deploy.bytes::<1>(b"");
  write(&mut deploy);
  let props = WireProps { class_name: ANY_ACTOR, ..WireProps::default() }.encode(&empty);
  create_data(&props, &deploy.finish(), &empty)
}

/// Before 2.4 the configuration, the router, and the scope had no serializer id (`:130-133`). The serializer
/// that is bound to the class reads them. The one of `reference.conf` does not know the name of the class, and
/// the failure of the first attempt is the answer when Java serialization cannot help (`:300-318`).
#[test]
fn daemon_msg_create_with_java_serialization_is_refused() {
  let node = node();
  for (bytes, class_name) in [
    (without_serializer_id(|writer| writer.bytes::<2>(b"java")), "com.typesafe.config.Config"),
    (without_serializer_id(|writer| writer.bytes::<3>(b"java")), "org.apache.pekko.routing.RouterConfig"),
    (without_serializer_id(|writer| writer.bytes::<4>(b"java")), "org.apache.pekko.actor.Scope"),
  ] {
    let error = node.read(&bytes).err().expect("Java serialization");
    assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
    assert!(error.to_string().contains(class_name), "{error}");
  }
}

/// Reads and writes nothing but one value, whatever the bytes are.
struct OnlyValue(Message);

impl Serializer for OnlyValue {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(987_655)
  }

  fn class_name(&self) -> &str {
    "sample.OnlyValueSerializer"
  }

  fn include_manifest(&self) -> bool {
    true
  }

  fn to_binary(&self, _message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(vec![])
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    assert_eq!((bytes, manifest.is_some()), (b"old".as_slice(), true));
    Ok(self.0.clone())
  }
}

/// The configuration may bind another serializer to these classes (`:120-168, 300-305`). For the same class it
/// counts before a programmatic binding (`Serialization.scala:468-476, 528-529`).
#[test]
fn daemon_msg_create_without_serializer_ids_is_read_by_the_bound_serializers() {
  let config = Config::new([(String::from("custom"), DeploymentValue::Boolean(true))].into());
  let expected = config.clone();
  let settings = SerializationSettings::default().with_binding("com.typesafe.config.Config", "old-config");
  let allow_list = RemoteDeploymentAllowList::disabled();
  let node = Node::with_settings(settings, factories(&[ANY_ACTOR]), allow_list, move |_types| {
    vec![SerializerDetails::new("old-config", Arc::new(OnlyValue(Message::new(config.clone()))), Vec::new())]
  });
  let read = node.read(&without_serializer_id(|writer| writer.bytes::<2>(b"old"))).expect("a bound serializer");
  assert_eq!(&read.deploy().section.settings, expected.root());
}

/// A scope of a user, which is unset over no other scope.
#[derive(Clone, Debug, PartialEq)]
struct RackScope(u8);

impl Scope for RackScope {
  fn with_fallback(&self, other: Option<&Arc<dyn Scope>>) -> Option<Arc<dyn Scope>> {
    other.map(|_| shared(self.clone()))
  }

  fn equals(&self, other: &dyn Scope) -> bool {
    other.downcast_ref::<Self>() == Some(self)
  }

  fn to_message(&self) -> Message {
    Message::new(self.clone())
  }
}

/// Writes the number of the rack.
struct RackScopeSerializer;

impl Serializer for RackScopeSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(987_656)
  }

  fn class_name(&self) -> &str {
    "sample.RackScopeSerializer"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(vec![message.downcast_ref::<RackScope>().expect("a rack").0])
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new(RackScope(bytes[0])))
  }
}

fn shared(scope: impl Scope) -> Arc<dyn Scope> {
  Arc::from(Box::new(scope) as Box<dyn Scope>)
}

/// Every scope that has a serializer crosses the wire (`:76-80, 154-168`).
#[test]
fn daemon_msg_create_carries_the_scope_of_a_user() {
  let node = Node::with_setup(factories(&[ANY_ACTOR]), RemoteDeploymentAllowList::disabled(), |types| {
    let class = types.register_scope::<RackScope>("sample.RackScope");
    vec![SerializerDetails::new("rack", Arc::new(RackScopeSerializer), vec![class])]
  });
  for rack in [0, 7, u8::MAX] {
    let props = node.factories.props(ANY_ACTOR, vec![]).expect("a registered class");
    let deploy = Deploy { scope: DeploySetting::Given(shared(RackScope(rack))), ..Deploy::default() };
    let bytes = node.write(&DaemonMsgCreate::new(props, deploy.clone(), "foo", node.system.dead_letters()));
    assert_eq!(node.read(&bytes).expect("a bound serializer").deploy(), &deploy);
  }
}

/// `Props(deploy, actorClass, args)` takes the scope of the recipe as it was written (`:222`), also one that is unset
/// over no other scope.
#[test]
fn daemon_msg_create_keeps_the_scope_of_the_recipe_as_it_is() {
  let node = Node::with_setup(factories(&[ANY_ACTOR]), RemoteDeploymentAllowList::disabled(), |types| {
    let class = types.register_scope::<RackScope>("sample.RackScope");
    vec![SerializerDetails::new("rack", Arc::new(RackScopeSerializer), vec![class])]
  });
  let local = Deploy { scope: LocalScope.into(), ..Deploy::default() };
  let rack = Deploy { scope: DeploySetting::Given(shared(RackScope(7))), ..Deploy::default() };
  let props = node.factories.props(ANY_ACTOR, vec![]).expect("a registered class");
  let props = props.with_deploy(&local).expect("the routers layer").with_deploy(&rack).expect("the routers layer");
  assert_eq!(props.props().deploy().scope, rack.scope, "the rack is kept over a scope");
  let bytes = node.write(&DaemonMsgCreate::new(props, Deploy::default(), "foo", node.system.dead_letters()));
  let read = node.read(&bytes).expect("a bound serializer");
  assert_eq!(read.props().props().deploy().scope, rack.scope);
}

/// `deserialize(..., classOf[Scope])` fails when the serializer answers with something else (`:154-168`).
#[test]
fn daemon_msg_create_with_a_scope_that_is_none_is_refused() {
  let node = node();
  let bytes = without_serializer_id(|writer| {
    writer.bytes::<4>(b"");
    writer.varint::<6>(16);
    writer.bytes::<7>(b"P");
  });
  let error = node.read(&bytes).err().expect("a poison pill is no scope");
  assert_eq!(error.kind(), SerializationErrorKind::ClassCast);
  assert!(error.to_string().contains("cannot be cast to class [org.apache.pekko.actor.Scope]"), "{error}");
}

/// A required field that is missing fails the whole message before an argument is read (`:118`).
#[test]
fn daemon_msg_create_without_a_required_field_is_refused() {
  let node = node();
  let empty = path_data("");
  let markers = WireProps::markers(ALLOWED_ACTOR, [1, 1, 1, 1]);
  let whole = tampered(&markers);
  node.read(&whole).expect("nothing is missing");
  let reads = node.reads();
  let props = markers.encode(&empty);
  let class_only = {
    let mut writer = ProtoWriter::new();
    writer.bytes::<3>(ALLOWED_ACTOR.as_bytes());
    writer.finish()
  };
  let supervisor = 2 + empty.len();
  for (bytes, field) in [
    (whole[..whole.len() - supervisor].to_vec(), "supervisor"),
    (create_data(&props, &empty, &[]), "path"),
    (create_data(&props, &[], &empty), "path"),
    (create_data(&markers.encode(&[]), &empty, &empty), "path"),
    (create_data(&class_only, &empty, &empty), "deploy"),
    (create_data(&path_data(""), &empty, &empty), "deploy"),
    (vec![], "props"),
  ] {
    let error = node.read(&bytes).err().expect("a field is missing");
    assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
    assert!(error.to_string().contains(field), "{field}: {error}");
  }
  assert_eq!(node.reads(), reads);
}

/// `DaemonMsgCreateSerializer.scala:112-114`.
#[test]
fn daemon_msg_create_serializer_refuses_other_messages() {
  let node = node();
  let serializer = node.serialization.serializer_by_identity(DaemonMsgCreateSerializer::DEFAULT_ID);
  let error = serializer.expect("the serializer").to_binary(&Message::new(1_i32)).expect_err("another message");
  assert_eq!(error.kind(), SerializationErrorKind::IllegalArgument);
}
