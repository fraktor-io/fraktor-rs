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

//! Ports `remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala`.
//!
//! The scenarios of lines 95-151 are in `misc_message_scenarios.rs`. More of `Config` is in `daemon_msg_create/config_spec.rs`, and the exceptions are in
//! `throwable_support_spec.rs`.

use std::{
  borrow::Cow,
  env, fs,
  path::{Path, PathBuf},
  process,
  time::Duration,
};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    deploy::{DefaultResizer, DeploymentValue, LocalScope},
    error::ActorInitializationError,
    supervision::ActorError,
    ActorIdentity, Identify, Kill, PoisonPill, Status,
  },
  message::Message,
  pattern::{ErrorMessage, StatusReply, StatusReplyAck},
  routing::router_config::{FromConfig, PoolKind, RouterConfig},
  serialization::{
    NullSerializer, SerializationError, SerializationErrorKind, Serializer, SerializerWithStringManifest,
  },
  Done,
};
use fraktor_remote_kernel::kernel::{
  control::{ProtoWriter, UniqueAddress},
  remote_deployer::RemoteScope,
  remote_watcher::heartbeat_message::{RemoteWatcherHeartbeat, RemoteWatcherHeartbeatRsp},
  routing::RemoteRouterConfig,
  serialization::{remote_deployment::Config, JavaOptional, MiscMessageSerializer, ThrowableNotSerializableError},
};
use fraktor_stream_kernel::kernel::traversal::NotUsed;

use super::misc_message_scenarios::{scenarios, setup, Scenario};
use crate::{
  assert_replaced, start_system_with,
  support::{failure_setup, BoundError, UnboundError},
  Fixture, TestError,
};

const NAME: &str = MiscMessageSerializer::NAME;

/// Sends `message` through its bytes. It must be written with `manifest`.
fn round_trip<T: Clone + Send + Sync + 'static>(fixture: &Fixture, manifest: &str, message: T) -> T {
  read_back(fixture, manifest, &Message::new(message)).downcast_ref::<T>().expect("the type is kept").clone()
}

fn read_back(fixture: &Fixture, manifest: &str, message: &Message) -> Message {
  let written = fixture.serialize(NAME, message);
  assert_eq!((written.serializer_id().value(), written.manifest()), (16, manifest));
  fixture.deserialize(&written)
}

fn text(message: &Message) -> Option<&str> {
  message.downcast_ref::<String>().map(String::as_str)
}

fn address() -> Address {
  Address::with_host_port("pekko", "system", "host", 1337)
}

/// A system with the configuration of the original, and its 47 scenarios.
fn start_scenarios() -> (Fixture, Vec<Scenario>) {
  let mut fixture = Fixture::of(start_system_with(setup()));
  let scenarios = scenarios(fixture.actor(), fixture.actor());
  assert_eq!(scenarios.len(), 47);
  (fixture, scenarios)
}

/// Lines 153-156, for every scenario.
#[test]
fn resolve_serializer_for_every_scenario() {
  let (fixture, scenarios) = start_scenarios();
  for scenario in &scenarios {
    let bound = fixture.serialization.find_serializer_for(&scenario.item);
    let bound = bound.unwrap_or_else(|error| panic!("{}: {error}", scenario.name));
    assert_eq!(bound.class_name(), NAME, "{}", scenario.name);
  }
}

/// Lines 158-160 and 194-207, for every scenario.
#[test]
fn serialize_and_de_serialize_every_scenario() {
  let (fixture, scenarios) = start_scenarios();
  let serializer = MiscMessageSerializer::new(fixture.system.downgrade(), MiscMessageSerializer::DEFAULT_ID, None);
  let send = |message: &Message| -> Result<Message, SerializationError> {
    let (bytes, manifest) = (serializer.to_binary(message)?, serializer.try_manifest(message)?);
    fixture.serialization.deserialize(&bytes, MiscMessageSerializer::DEFAULT_ID, &manifest)
  };
  for scenario in &scenarios {
    let read = send(&scenario.item).unwrap_or_else(|error| panic!("{}: {error}", scenario.name));
    scenario.assert_read_back(&read);
  }
}

#[test]
fn identify_and_actor_identity() {
  let mut fixture = Fixture::new();
  let reference = fixture.actor();
  let identify = round_trip(&fixture, "A", Identify::new(String::from("some-message")));
  assert_eq!(text(identify.message_id()), Some("some-message"));
  let identify = round_trip(&fixture, "A", Identify::new(None::<Message>));
  assert!(identify.message_id().downcast_ref::<Option<Message>>().expect("an option").is_none());

  for sent in [None, Some(reference)] {
    let identity = round_trip(&fixture, "B", ActorIdentity::new(String::from("some-message"), sent.clone()));
    assert_eq!(text(identity.correlation_id()), Some("some-message"));
    assert_eq!(identity.actor_ref(), sent.as_ref());
  }
}

#[test]
fn options_and_actor_refs() {
  let mut fixture = Fixture::new();
  let value = Message::new(String::from("value"));
  let some = round_trip(&fixture, "C", Some(value)).expect("a value");
  assert_eq!(text(&some), Some("value"));
  assert!(round_trip(&fixture, "C", None::<Message>).is_none());

  let reference = fixture.actor();
  assert_eq!(round_trip(&fixture, "G", reference.clone()), reference);
  let written = fixture.serialize(NAME, &Message::new(reference));
  let path = String::from_utf8_lossy(&written.message()[2..]).into_owned();
  assert!(path.starts_with("pekko://serializers@127.0.0.1:25520/user/"), "{path}");
}

/// Lines 115-116. An `Optional` has the bytes of an `Option` and a manifest of its own, which it keeps when it is
/// sent back (`MiscMessageSerializer.scala:114-119, 396-397, 473-480`).
#[test]
fn optionals_keep_their_manifest() {
  let fixture = Fixture::new();
  let value = Message::new(String::from("value2"));
  let present = Message::new(JavaOptional::of(value.clone()).expect("a value"));
  let bound = fixture.serialization.find_serializer_for(&present).expect("a bound serializer");
  assert_eq!(bound.class_name(), NAME);
  let option = fixture.serialize(NAME, &Message::new(Some(value)));
  let written = fixture.serialize(NAME, &present);
  assert_eq!((option.manifest(), written.manifest()), ("C", "H"));
  assert_eq!(written.message(), option.message());

  let read = read_back(&fixture, "H", &present);
  let again = round_trip(&fixture, "H", read.downcast_ref::<JavaOptional>().expect("an Optional").clone());
  assert_eq!(again.get().and_then(text), Some("value2"));
  assert!(fixture.serialize(NAME, &Message::new(JavaOptional::empty())).message().is_empty());
  assert!(round_trip(&fixture, "H", JavaOptional::empty()).get().is_none());
}

/// `Optional.of` refuses null, and `Some` does not (`MiscMessageSerializer.scala:469, 478`).
#[test]
fn only_an_option_holds_null() {
  let fixture = Fixture::new();
  let written = fixture.serialize(NAME, &Message::new(Some(NullSerializer::null_message())));
  // The second one is an `Option` message without its field 1.
  for bytes in [written.message(), b"\x10\x01"] {
    let read = |manifest| fixture.serialization.deserialize(bytes, MiscMessageSerializer::DEFAULT_ID, manifest);
    let option = read("C").expect("an Option");
    let value = option.downcast_ref::<Option<Message>>().expect("an option").as_ref().expect("a value");
    assert!(NullSerializer::is_null_message(value));
    let error = read("H").expect_err("no Optional holds null");
    assert_eq!(error.kind(), SerializationErrorKind::IllegalArgument);
    assert_eq!(error.message(), "An Optional cannot hold null");
  }
}

#[test]
fn an_optional_of_null_is_refused() {
  let error = JavaOptional::of(NullSerializer::null_message()).expect_err("no Optional holds null");
  assert_eq!(error.kind(), SerializationErrorKind::IllegalArgument);
  assert_eq!(error.message(), "An Optional cannot hold null");
}

/// Line 120. `setUid` widens the `Int` with its sign, and `getUid.toInt` keeps the low 32 bits
/// (`MiscMessageSerializer.scala:124-126, 523-525`).
#[test]
fn a_heartbeat_response_carries_the_uid() {
  let fixture = Fixture::new();
  for uid in [65_537, 0, 1, -1, i32::MAX, i32::MIN] {
    let sent = RemoteWatcherHeartbeatRsp::new(uid);
    assert_eq!(round_trip(&fixture, "RWHR", sent).address_uid(), uid);
  }
  let written = |uid| fixture.serialize(NAME, &Message::new(RemoteWatcherHeartbeatRsp::new(uid)));
  assert_eq!(written(65_537).message(), b"\x08\x81\x80\x04");
  assert_eq!(written(-1).message(), b"\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01");

  let mut long = ProtoWriter::new();
  long.varint::<1>((7 << 32) | 0x8000_0001);
  let read = fixture.serialization.deserialize(&long.finish(), MiscMessageSerializer::DEFAULT_ID, "RWHR");
  let read = read.expect("a response");
  let read = read.downcast_ref::<RemoteWatcherHeartbeatRsp>().expect("the type is kept");
  assert_eq!(read.address_uid(), i32::MIN + 1);
}

#[test]
fn messages_without_content() {
  let fixture = Fixture::new();
  assert_eq!(round_trip(&fixture, "P", PoisonPill), PoisonPill);
  assert_eq!(round_trip(&fixture, "K", Kill), Kill);
  assert_eq!(round_trip(&fixture, "LS", LocalScope), LocalScope);
  assert_eq!(round_trip(&fixture, "DONE", Done), Done);
  assert_eq!(round_trip(&fixture, "NU", NotUsed), NotUsed);
  assert_eq!(round_trip(&fixture, "RWHB", RemoteWatcherHeartbeat), RemoteWatcherHeartbeat);
  for message in [
    Message::new(PoisonPill),
    Message::new(Kill),
    Message::new(LocalScope),
    Message::new(Done),
    Message::new(NotUsed),
    Message::new(RemoteWatcherHeartbeat),
  ] {
    assert!(fixture.serialize(NAME, &message).message().is_empty());
  }
}

#[test]
fn status_and_status_reply() {
  let fixture = Fixture::new();
  let success = round_trip(&fixture, "D", Status::success(String::from("value")));
  assert_eq!(success.value().and_then(text), Some("value"));
  let failure = round_trip(&fixture, "E", Status::failure(ActorInitializationError::new(String::from("late"))));
  assert!(failure.cause().expect("a cause").is::<ActorInitializationError>());

  let reply = |manifest: &str, reply: StatusReply| read_back(&fixture, manifest, &Message::new(reply));
  let value =
    |message: &Message| message.downcast_ref::<StatusReply>().and_then(|reply| reply.get_value().ok().cloned());
  let success = value(&reply("S", StatusReply::success(Message::new(String::from("woho!"))))).expect("a success");
  assert_eq!(text(&success), Some("woho!"));
  assert!(value(&reply("SA", StatusReply::success(Message::new(StatusReplyAck))))
    .expect("a success")
    .is::<StatusReplyAck>());
  let refused = reply("SM", StatusReply::error_message("boho!"));
  let error = refused.downcast_ref::<StatusReply>().and_then(StatusReply::get_error).expect("an error");
  assert_eq!(error.downcast_ref::<ErrorMessage>().expect("a text").message(), "boho!");
  let failed = reply("SE", StatusReply::error(TestError("boho!")));
  let error = failed.downcast_ref::<StatusReply>().and_then(StatusReply::get_error).expect("an error");
  assert_replaced(error.downcast_ref::<ThrowableNotSerializableError>().expect("the replacement"), "boho!");
}

/// `StatusReply.ack` returns `StatusReply.Ack` (`StatusReply.scala:80-85`), which crosses the wire without
/// content (`MiscMessageSerializer.scala:62,488`). Its Rust type is not that of the other replies.
#[test]
fn an_acknowledgement_crosses_the_wire_as_the_reply_of_a_message_does() {
  let fixture = Fixture::new();
  let written = |message: Message| {
    let written = fixture.serialize(NAME, &message);
    (written.serializer_id().value(), written.manifest().to_owned(), written.message().to_vec())
  };
  let by_message = |reply: StatusReply| written(Message::new(reply));
  let by_ack = |reply: StatusReply<StatusReplyAck>| written(Message::new(reply));

  let ack = by_ack(StatusReply::ack());
  assert_eq!(ack, (16, "SA".to_owned(), Vec::new()));
  assert_eq!(ack, by_message(StatusReply::success(Message::new(StatusReplyAck))));
  assert_eq!(by_ack(StatusReply::error_message("boho!")), by_message(StatusReply::error_message("boho!")));
  assert_eq!(by_ack(StatusReply::error(TestError("boho!"))), by_message(StatusReply::error(TestError("boho!"))));

  let read = read_back(&fixture, "SA", &Message::new(StatusReply::ack()));
  let value = StatusReply::from_message(&read).and_then(|reply| reply.into_result().ok()).expect("a success");
  assert!(value.is::<StatusReplyAck>());
}

/// Recorded in `docs/pekko-differences/3757-status-reply-type-argument.yaml`.
#[test]
fn a_reply_of_another_type_has_no_serializer() {
  let fixture = Fixture::new();
  let serializer = MiscMessageSerializer::new(fixture.system.downgrade(), MiscMessageSerializer::DEFAULT_ID, None);
  for reply in [StatusReply::success(42_u32), StatusReply::error_message("boho!")] {
    let message = Message::new(reply);
    let error = fixture.serialization.find_serializer_for(&message).err().expect("no binding");
    assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
    let refused = [serializer.try_manifest(&message).err(), serializer.to_binary(&message).err()];
    assert_eq!(
      refused.map(|error| error.map(|error| error.kind())),
      [Some(SerializationErrorKind::IllegalArgument); 2]
    );
  }
}

#[test]
fn addresses() {
  let fixture = Fixture::new();
  assert_eq!(round_trip(&fixture, "AD", address()), address());
  let unique = UniqueAddress::new(address(), 82_751);
  assert_eq!(round_trip(&fixture, "UD", unique.clone()), unique);

  let serializer = fixture.serialization.serializer_by_identity(MiscMessageSerializer::DEFAULT_ID).expect("bound");
  let local = Address::new("pekko", "system");
  for message in [Message::new(local.clone()), Message::new(UniqueAddress::new(local, 1))] {
    let error = serializer.to_binary(&message).expect_err("no host");
    assert_eq!(error.kind(), SerializationErrorKind::IllegalArgument);
    assert!(error.message().ends_with("could not be serialized: host or port missing."), "{error}");
  }
}

/// Line 126, with the bytes of `serializeRemoteScope` (`MiscMessageSerializer.scala:128-132`): `AddressData` has the
/// system, the host, the port, and the protocol, in this order.
#[test]
fn a_remote_scope_encloses_its_node() {
  let fixture = Fixture::new();
  let scope = RemoteScope { node: Address::with_host_port("pekko", "system", "localhost", 2525) };
  assert_eq!(round_trip(&fixture, "RS", scope.clone()), scope);
  let written = fixture.serialize(NAME, &Message::new(scope));
  assert_eq!(written.message(), b"\x0a\x1d\x0a\x06system\x12\x09localhost\x18\xdd\x13\x22\x05pekko");

  let serializer = fixture.serialization.serializer_by_identity(MiscMessageSerializer::DEFAULT_ID).expect("bound");
  let local = Message::new(RemoteScope { node: Address::new("pekko", "system") });
  let error = serializer.to_binary(&local).expect_err("no host");
  assert_eq!(error.kind(), SerializationErrorKind::IllegalArgument);
  assert!(error.message().ends_with("could not be serialized: host or port missing."), "{error}");
  let error = fixture.serialization.deserialize(b"", MiscMessageSerializer::DEFAULT_ID, "RS").expect_err("no node");
  assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
}

/// Lines 210-214.
#[test]
fn resolve_serializer_for_actor_initialization_exception() {
  let fixture = Fixture::new();
  let message = Message::new(ActorInitializationError::new(String::from("test")));
  let bound = fixture.serialization.find_serializer_for(&message).expect("a bound serializer");
  assert_eq!(bound.class_name(), NAME);
}

/// Sends an `ActorInitializationException` through its bytes, whose text and actor must be kept.
fn send_initialization(has_actor: bool, cause: Option<ActorError>) -> Option<ActorError> {
  let mut fixture = Fixture::of(start_system_with(failure_setup()));
  let actor = has_actor.then(|| fixture.actor());
  let sent = ActorInitializationError::from_parts(actor, String::from("test"), cause);
  let read = round_trip(&fixture, "AIEX", sent.clone());
  assert_eq!((read.to_string(), read.actor()), (sent.to_string(), sent.actor()));
  read.cause().cloned()
}

/// Asserts that the cause has the type and the text of the upstream `TestException("err")`.
fn assert_test_exception(cause: Option<ActorError>) {
  assert_eq!(cause.expect("a cause").downcast_ref::<BoundError>().expect("the type is kept").to_string(), "err");
}

/// Lines 216-229.
#[test]
fn serialize_and_deserialize_actor_initialization_exception() {
  assert_test_exception(send_initialization(true, Some(BoundError::new(String::from("err")).into())));
}

/// Lines 231-244.
#[test]
fn serialize_and_deserialize_actor_initialization_exception_if_ref_is_null() {
  assert_test_exception(send_initialization(false, Some(BoundError::new(String::from("err")).into())));
}

/// Lines 246-258.
#[test]
fn serialize_and_deserialize_actor_initialization_exception_if_cause_is_null() {
  assert!(send_initialization(true, None).is_none());
}

/// Lines 260-272.
#[test]
fn serialize_and_deserialize_actor_initialization_exception_when_cause_is_not_serializable() {
  let cause = send_initialization(true, Some(UnboundError::new(String::from("err")).into())).expect("a cause");
  let cause = cause.downcast_ref::<ThrowableNotSerializableError>().expect("the replacement");
  assert_eq!((cause.original_message(), cause.original_class_name()), ("err", UnboundError::NAME));
}

/// Lines 274-287.
#[test]
fn serialize_and_deserialize_throwable_not_serializable_exception() {
  let fixture = Fixture::new();
  let sent = ThrowableNotSerializableError::new("test", "java.lang.IllegalStateException");
  let read = round_trip(&fixture, "TNSEX", sent.clone());
  assert_eq!(read.original_message(), sent.original_message());
  assert_eq!(read.original_class_name(), sent.original_class_name());
  assert_eq!(read.to_string(), sent.to_string());
}

/// Lines 289-299.
#[test]
fn serialize_and_deserialize_status_failure_with_unknown_exception() {
  let fixture = Fixture::new();
  let failure = round_trip(&fixture, "E", Status::failure(TestError("test")));
  let cause = failure.cause().expect("a cause").downcast_ref::<ThrowableNotSerializableError>();
  assert_replaced(cause.expect("the replacement"), "test");
}

#[derive(Debug, PartialEq)]
struct Pool {
  kind: PoolKind,
  size: usize,
  written_size: Option<i32>,
  dispatcher: Option<String>,
  use_pool_dispatcher: bool,
  resizes: bool,
}

fn pool(router: &RouterConfig) -> Pool {
  Pool {
    kind: router.pool.clone(),
    size: router.nr_of_instances,
    written_size: router.negative_nr_of_instances(),
    dispatcher: router.router_dispatcher.clone(),
    use_pool_dispatcher: router.use_pool_dispatcher(),
    resizes: router.resizer().is_some(),
  }
}

#[test]
fn pools() {
  let fixture = Fixture::new();
  let within = Duration::from_secs(3);
  let chopping = PoolKind::TailChopping { within, interval: Duration::from_millis(1) };
  let full = |kind| {
    RouterConfig::new(kind, 25)
      .with_router_dispatcher("my-dispatcher")
      .with_pool_dispatcher(true)
      .with_resizer(DefaultResizer::defaults())
  };
  for (manifest, router) in [
    ("ROBAP", RouterConfig::new(PoolKind::Balancing, 25)),
    ("ROBAP", RouterConfig::new(PoolKind::Balancing, 25).with_router_dispatcher("my-dispatcher")),
    ("ROBP", RouterConfig::new(PoolKind::Broadcast, 25)),
    ("ROBP", full(PoolKind::Broadcast)),
    ("RORP", RouterConfig::new(PoolKind::Random, 25)),
    ("RORP", RouterConfig::new(PoolKind::Random, 25).with_router_dispatcher("my-dispatcher")),
    ("RORRP", RouterConfig::new(PoolKind::RoundRobin, 25)),
    ("RORRP", RouterConfig::with_written_size(PoolKind::RoundRobin, -3)),
    ("ROSGP", RouterConfig::new(PoolKind::ScatterGatherFirstCompleted { within }, 25)),
    ("ROTCP", full(chopping)),
  ] {
    assert_eq!(pool(&round_trip(&fixture, manifest, router.clone())), pool(&router), "{manifest}");
  }
}

/// `MiscMessageSerializer.scala:568-573, 608-620` do not read everything that was written.
#[test]
fn what_pekko_does_not_read_of_a_pool() {
  let fixture = Fixture::new();
  let full = |kind| RouterConfig::new(kind, 2).with_pool_dispatcher(true).with_resizer(DefaultResizer::defaults());
  let balancing = pool(&round_trip(&fixture, "ROBAP", full(PoolKind::Balancing)));
  assert_eq!((balancing.use_pool_dispatcher, balancing.resizes), (false, false));
  let within = Duration::from_nanos(1);
  let gathering = pool(&round_trip(&fixture, "ROSGP", full(PoolKind::ScatterGatherFirstCompleted { within })));
  assert_eq!((gathering.use_pool_dispatcher, gathering.resizes), (false, true));
  assert_eq!(gathering.kind, PoolKind::ScatterGatherFirstCompleted { within });
}

/// The `RemoteRouterConfig` scenario of lines 145-147, and pools that the example does not show.
#[test]
fn a_remote_router_config_encloses_its_local_pool() {
  let fixture = Fixture::new();
  let on = |host: &str| Address::with_host_port("pekko", "system", host, 2525);
  let remote = |local, nodes| RouterConfig::from(RemoteRouterConfig::new(local, nodes).expect("there are nodes"));
  let random = RouterConfig::new(PoolKind::Random, 25);
  for router in [
    remote(random.clone(), vec![on("localhost")]),
    remote(random.clone().with_router_dispatcher("my-dispatcher"), vec![on("b"), on("a"), on("b")]),
    remote(remote(random.clone(), vec![on("a")]), vec![on("b")]),
  ] {
    assert_eq!(round_trip(&fixture, "RORRC", router.clone()), router);
  }

  // `WireFormats.proto:217-221`: field 1 is the payload of the pool, and field 2 repeats the nodes.
  let written = fixture.serialize(NAME, &Message::new(remote(random.clone(), vec![on("a")])));
  let pool = fixture.serialize(NAME, &Message::new(random));
  let mut payload = ProtoWriter::new();
  payload.bytes::<1>(pool.message());
  payload.varint::<2>(16);
  payload.bytes::<4>(b"RORP");
  let mut expected = ProtoWriter::new();
  expected.bytes::<1>(&payload.finish());
  expected.bytes::<2>(fixture.serialize(NAME, &Message::new(on("a"))).message());
  assert_eq!(written.message(), expected.finish());
}

/// A pool that the wire does not know, a node without a host, and bytes without a node.
#[test]
fn an_unfit_remote_router_config_is_refused() {
  let fixture = Fixture::new();
  let refuse = |local: PoolKind, node: Address| {
    let router = RemoteRouterConfig::new(RouterConfig::new(local, 2), vec![node]).expect("there is a node");
    let message = Message::new(RouterConfig::from(router));
    fixture.serialization.serialize(&message).expect_err("not writable").kind()
  };
  assert_eq!(refuse(PoolKind::SmallestMailbox, address()), SerializationErrorKind::IllegalArgument);
  assert_eq!(refuse(PoolKind::Random, Address::new("pekko", "system")), SerializationErrorKind::IllegalArgument);

  let read = |local: &Message| {
    let written = fixture.serialize(NAME, local);
    let mut payload = ProtoWriter::new();
    payload.bytes::<1>(written.message());
    payload.varint::<2>(16);
    payload.bytes::<4>(written.manifest().as_bytes());
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(&payload.finish());
    fixture.serialization.deserialize(&writer.finish(), MiscMessageSerializer::DEFAULT_ID, "RORRC")
  };
  let error = read(&Message::new(RouterConfig::new(PoolKind::Random, 2))).expect_err("no nodes");
  assert_eq!(error.kind(), SerializationErrorKind::IllegalArgument);
  assert!(error.to_string().contains("Must specify list of remote target.nodes"), "{error}");
  assert_eq!(read(&Message::new(Kill)).expect_err("no pool").kind(), SerializationErrorKind::ClassCast);
}

#[test]
fn from_config_and_the_default_resizer() {
  let fixture = Fixture::new();
  assert!(fixture.serialize(NAME, &Message::new(FromConfig::default())).message().is_empty());
  let plain = round_trip(&fixture, "FC", FromConfig::default());
  assert_eq!((plain.router_dispatcher.as_deref(), plain.resizer().is_some()), (None, false));
  let mut config = FromConfig::default().with_resizer(DefaultResizer::defaults());
  config.router_dispatcher = Some(String::from("my-dispatcher"));
  let read = round_trip(&fixture, "FC", config);
  assert_eq!((read.router_dispatcher.as_deref(), read.resizer().is_some()), (Some("my-dispatcher"), true));

  let sent = DefaultResizer::new(2, 20, 3, 0.25, 0.5, 0.125, 7).expect("valid bounds");
  let read = round_trip(&fixture, "DR", sent);
  assert_eq!((read.lower_bound(), read.upper_bound(), read.pressure_threshold()), (2, 20, 3));
  assert_eq!((read.rampup_rate(), read.backoff_threshold(), read.backoff_rate()), (0.25, 0.5, 0.125));
  assert_eq!(read.messages_per_resize(), 7);
}

/// `FiniteDuration` of `WireFormats.proto` as a unit and a count of it.
#[test]
fn unreadable_durations_are_refused() {
  let fixture = Fixture::new();
  let read = |value: u64, unit: u64| {
    let mut generic = ProtoWriter::new();
    generic.varint::<1>(1);
    generic.varint::<3>(0);
    let mut duration = ProtoWriter::new();
    duration.varint::<1>(value);
    duration.varint::<2>(unit);
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(&generic.finish());
    writer.bytes::<2>(&duration.finish());
    fixture.serialization.deserialize(&writer.finish(), MiscMessageSerializer::DEFAULT_ID, "ROSGP")
  };
  for (unit, nanos) in [(1, 1), (2, 1_000), (3, 1_000_000), (4, 1_000_000_000), (5, 60_000_000_000)] {
    let message = read(2, unit).expect("a known unit");
    let router = message.downcast_ref::<RouterConfig>().expect("a pool");
    let within = Duration::from_nanos(2 * nanos);
    assert_eq!(router.pool, PoolKind::ScatterGatherFirstCompleted { within });
  }
  for (value, unit) in [(1, 0), (1, 8), (u64::MAX, 1), (i64::MAX as u64, 2), (1 << 40, 7)] {
    let error = read(value, unit).expect_err("not a duration");
    assert_eq!(error.kind(), SerializationErrorKind::NotSerializable, "{value} {unit}");
  }
}

/// A file that is deleted when the test ends.
struct TemporaryFile(PathBuf);

impl TemporaryFile {
  fn new(content: &str) -> Self {
    let file = Self(env::temp_dir().join(format!("misc-message-serializer-spec-{}.conf", process::id())));
    fs::write(&file.0, content).expect("a writable directory");
    file
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TemporaryFile {
  fn drop(&mut self) {
    fs::remove_file(&self.0).unwrap_or_else(|error| eprintln!("{} stays: {error}", self.0.display()));
  }
}

/// Lines 163-178.
#[test]
fn not_resolve_includes_in_a_serialized_config() {
  let secret = TemporaryFile::new(r#"secret = "leaked""#);
  let fixture = Fixture::new();
  let hocon = format!("include file({:?})\n a = 1", secret.path());
  let read = fixture.serialization.deserialize(hocon.as_bytes(), MiscMessageSerializer::DEFAULT_ID, "CF");
  let read = read.expect("a Config");
  let root = read.downcast_ref::<Config>().expect("a Config").root();
  assert!(!root.contains_key("secret"), "{root:?}");
  assert_eq!(root.get("a"), Some(&DeploymentValue::Number(String::from("1"))));
}

/// Lines 180-185.
#[test]
fn reject_invalid_manifest() {
  let fixture = Fixture::new();
  let serializer = MiscMessageSerializer::new(fixture.system.downgrade(), MiscMessageSerializer::DEFAULT_ID, None);
  let error = serializer.try_manifest(&Message::new(String::from("INVALID"))).expect_err("not its message");
  assert_eq!(error.kind(), SerializationErrorKind::IllegalArgument);
}

/// Lines 187-192, and the known manifests whose message has required fields.
#[test]
fn reject_deserialization_with_invalid_manifest() {
  let fixture = Fixture::new();
  for manifest in [
    "INVALID", "A", "B", "D", "E", "F", "G", "AD", "UD", "DR", "RORP", "ROSGP", "ROTCP", "S", "SM", "SE", "AIEX",
    "RWHR",
  ] {
    let read = fixture.serialization.deserialize(&[], MiscMessageSerializer::DEFAULT_ID, manifest);
    assert_eq!(read.expect_err("refused").kind(), SerializationErrorKind::NotSerializable, "{manifest}");
  }
}

#[test]
fn borrows_static_manifests() {
  let fixture = Fixture::new();
  let serializer = MiscMessageSerializer::new(fixture.system.downgrade(), MiscMessageSerializer::DEFAULT_ID, None);
  assert!(matches!(serializer.try_manifest(&Message::new(Kill)), Ok(Cow::Borrowed("K"))));
}
