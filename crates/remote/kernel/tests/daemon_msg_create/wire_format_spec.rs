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

use fraktor_actor_kernel::kernel::{
  actor::{deploy::Deploy, Props},
  message::Message,
  serialization::{NullSerializer, SerializationErrorKind},
};
use fraktor_remote_kernel::kernel::{
  control::ProtoWriter,
  serialization::remote_deployment::{DaemonMsgCreate, DaemonMsgCreateSerializer, RemoteDeploymentAllowList},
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

/// Before 2.4 the configuration, the router, and the scope were in Java serialization (`:130-133`).
#[test]
fn daemon_msg_create_with_java_serialization_is_refused() {
  let node = node();
  let empty = path_data("");
  let props = WireProps { class_name: ANY_ACTOR, ..WireProps::default() }.encode(&empty);
  let field = |write: fn(&mut ProtoWriter)| {
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(b"");
    write(&mut writer);
    writer.finish()
  };
  for deploy in [
    field(|writer| writer.bytes::<2>(b"java")),
    field(|writer| writer.bytes::<3>(b"java")),
    field(|writer| writer.bytes::<4>(b"java")),
  ] {
    let error = node.read(&create_data(&props, &deploy, &empty)).err().expect("Java serialization");
    assert_eq!(error.kind(), SerializationErrorKind::JavaSerializationDisabled);
  }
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
