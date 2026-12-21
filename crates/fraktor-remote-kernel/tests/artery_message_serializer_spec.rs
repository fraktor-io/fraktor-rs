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

//! Ports `remote/src/test/scala/org/apache/pekko/remote/serialization/ArteryMessageSerializerSpec.
//! scala`.

use core::fmt::Debug;
use std::{
  collections::{hash_map::RandomState, VecDeque},
  hash::{BuildHasher, Hasher},
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath, actor_ref::ActorRef, actor_system::ActorSystem, setup::ActorSystemSetup,
    supervision::ActorError, Actor, ActorContext, Props,
  },
  executor::ShardBoundary,
  message::{Envelope, Message},
  serialization::{
    Serialization, SerializationErrorKind, SerializationExtension, Serializer, SerializerWithStringManifest,
  },
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_port::{
  define_execution_host, DeadlineDecision, DeadlineJob, DeadlineTimer, ExecutionHost, PanicPayload,
};
use fraktor_remote_kernel::kernel::{
  compression::CompressionTable,
  control::{ControlPayload, HandshakeReq, HandshakeRsp, ProtoWriter, UniqueAddress},
  serialization::{
    artery::{
      ActorRefCompressionAdvertisement, ActorRefCompressionAdvertisementAck, ActorSystemTerminating,
      ActorSystemTerminatingAck, ArteryHeartbeat, ArteryHeartbeatRsp, ClassManifestCompressionAdvertisement,
      ClassManifestCompressionAdvertisementAck, Flush, FlushAck, Quarantined, SystemMessageDeliveryAck,
      SystemMessageDeliveryEnvelope, SystemMessageDeliveryNack,
    },
    ArteryMessageSerializer, ArterySerializationSetup, CompressionLimits,
  },
};
use fraktor_remote_kernel_domain::{
  compression_table::TableVersion,
  envelope_header::{Varint, WireType},
};

struct TestHost;

impl ExecutionHost for TestHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(1)
  }

  fn random_u64(&self) -> u64 {
    RandomState::new().build_hasher().finish()
  }
}

impl DeadlineTimer for TestHost {
  fn schedule_after(&self, _delay: Duration, _decide: DeadlineDecision) -> DeadlineJob {
    panic!("ArteryMessageSerializerSpec does not schedule deadlines")
  }
}

define_execution_host!(TestHost, deadlines);

#[derive(Default)]
struct TestBoundary {
  queue: Mutex<(bool, VecDeque<Envelope>)>,
}

impl ShardBoundary for TestBoundary {
  fn post(&self, envelope: Envelope) {
    let mut queue = self.queue.lock().expect("boundary lock");
    if !queue.0 {
      queue.1.push_back(envelope);
    }
  }

  fn poll(&self) -> Option<Envelope> {
    self.queue.lock().expect("boundary lock").1.pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.queue.lock().expect("boundary lock").1.is_empty()
  }

  fn close(&self) {
    self.queue.lock().expect("boundary lock").0 = true;
  }

  fn is_closed(&self) -> bool {
    self.queue.lock().expect("boundary lock").0
  }
}

struct EmptyActor;

impl Actor for EmptyActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn default_address() -> Address {
  Address::with_host_port("pekko", "artery-serializer-spec", "127.0.0.1", 25520)
}

fn start_system(limits: CompressionLimits) -> ActorSystem {
  let setup = ArterySerializationSetup::with_config(limits, default_address()).prepend_to(ActorSystemSetup::empty());
  ActorSystem::with_setup("artery-serializer-spec", Arc::new(TestBoundary::default()), setup)
}

fn new_serializer(system: &ActorSystem) -> ArteryMessageSerializer {
  ArteryMessageSerializer::new(system.downgrade()).with_default_address(default_address())
}

fn unique_address() -> UniqueAddress {
  UniqueAddress::new(Address::with_host_port("abc", "def", "host", 12345), 2342)
}

fn round_trip_typed<T: Clone + PartialEq + Debug + Send + Sync + 'static>(
  serialization: &Serialization,
  serializer: &ArteryMessageSerializer,
  item: T,
) -> T {
  let message = Message::new(item);
  let manifest = serializer.manifest(&message);
  let bytes = serializer.to_binary(&message).expect("serialize");
  let decoded = serialization.deserialize(&bytes, serializer.identifier(), &manifest).expect("deserialize");
  decoded.downcast_ref::<T>().expect("decoded type matches").clone()
}

#[test]
fn resolve_serializer_for_all_artery_control_messages() {
  let mut system = start_system(CompressionLimits::default());
  let serialization = system.extension(&SerializationExtension).expect("serialization extension");
  let actor_a = system.actor_of(Props::new(|| EmptyActor));
  let actor_b = system.actor_of(Props::new(|| EmptyActor));

  let cases: Vec<(&str, Message)> = vec![
    ("Quarantined", Message::new(Quarantined::new(unique_address(), unique_address()))),
    ("ActorSystemTerminating", Message::new(ActorSystemTerminating::new(unique_address()))),
    ("ActorSystemTerminatingAck", Message::new(ActorSystemTerminatingAck::new(unique_address()))),
    ("Flush", Message::new(Flush)),
    ("FlushAck", Message::new(FlushAck::new(3))),
    ("HandshakeReq", Message::new(HandshakeReq::new(unique_address(), unique_address().address().clone()))),
    ("HandshakeRsp", Message::new(HandshakeRsp::new(unique_address()))),
    (
      "ActorRefCompressionAdvertisement",
      Message::new(ActorRefCompressionAdvertisement::new(
        unique_address(),
        17,
        123,
        vec![(actor_a, 123), (actor_b, 456), (system.dead_letters(), 0)],
      )),
    ),
    (
      "ActorRefCompressionAdvertisementAck",
      Message::new(ActorRefCompressionAdvertisementAck::new(unique_address(), 23)),
    ),
    (
      "ClassManifestCompressionAdvertisement",
      Message::new(ClassManifestCompressionAdvertisement::new(
        unique_address(),
        17,
        42,
        vec![(String::from("a"), 535), (String::from("b"), 23)],
      )),
    ),
    (
      "ClassManifestCompressionAdvertisementAck",
      Message::new(ClassManifestCompressionAdvertisementAck::new(unique_address(), 23)),
    ),
    (
      "SystemMessageDelivery.SystemMessageEnvelope",
      Message::new(SystemMessageDeliveryEnvelope::new(
        Message::new(String::from("test")),
        1_234_567_890_123,
        unique_address(),
      )),
    ),
    ("SystemMessageDelivery.Ack", Message::new(SystemMessageDeliveryAck::new(98_765_432_109_876, unique_address()))),
    ("SystemMessageDelivery.Nack", Message::new(SystemMessageDeliveryNack::new(98_765_432_109_876, unique_address()))),
    ("RemoteWatcher.ArteryHeartbeat", Message::new(ArteryHeartbeat)),
    ("RemoteWatcher.ArteryHeartbeatRsp", Message::new(ArteryHeartbeatRsp::new(i64::MAX as u64))),
  ];

  for (scenario, message) in &cases {
    let resolved = serialization.find_serializer_for(message).unwrap_or_else(|e| panic!("{scenario}: {e}"));
    assert_eq!(resolved.class_name(), ArteryMessageSerializer::NAME, "scenario: {scenario}");
    assert_eq!(resolved.identifier(), ArteryMessageSerializer::DEFAULT_ID, "scenario: {scenario}");
  }
  system.terminate();
}

#[test]
fn serialize_and_deserialize_all_artery_control_messages() {
  let mut system = start_system(CompressionLimits::default());
  let serialization = system.extension(&SerializationExtension).expect("serialization extension");
  let serializer = new_serializer(&system);
  let actor_a = system.actor_of(Props::new(|| EmptyActor));
  let actor_b = system.actor_of(Props::new(|| EmptyActor));

  let q = Quarantined::new(unique_address(), unique_address());
  assert_eq!(round_trip_typed(&serialization, &serializer, q.clone()), q);

  let term = ActorSystemTerminating::new(unique_address());
  assert_eq!(round_trip_typed(&serialization, &serializer, term.clone()), term);

  let term_ack = ActorSystemTerminatingAck::new(unique_address());
  assert_eq!(round_trip_typed(&serialization, &serializer, term_ack.clone()), term_ack);

  assert_eq!(round_trip_typed(&serialization, &serializer, Flush), Flush);

  let flush_ack = FlushAck::new(3);
  assert_eq!(round_trip_typed(&serialization, &serializer, flush_ack), flush_ack);

  let legacy_flush_ack_msg = serialization
    .deserialize(&[], serializer.identifier(), ArteryMessageSerializer::FLUSH_ACK_MANIFEST)
    .expect("legacy empty FlushAck");
  let legacy_flush_ack = legacy_flush_ack_msg.downcast_ref::<FlushAck>().expect("FlushAck");
  assert_eq!(*legacy_flush_ack, FlushAck::new(1));

  let req = HandshakeReq::new(unique_address(), unique_address().address().clone());
  assert_eq!(round_trip_typed(&serialization, &serializer, req.clone()), req);

  let rsp = HandshakeRsp::new(unique_address());
  assert_eq!(round_trip_typed(&serialization, &serializer, rsp.clone()), rsp);

  let ref_adv = ActorRefCompressionAdvertisement::new(
    unique_address(),
    17,
    123,
    vec![(actor_a, 123), (actor_b, 456), (system.dead_letters(), 0)],
  );
  assert_eq!(round_trip_typed(&serialization, &serializer, ref_adv.clone()), ref_adv);

  let ref_ack = ActorRefCompressionAdvertisementAck::new(unique_address(), 23);
  assert_eq!(round_trip_typed(&serialization, &serializer, ref_ack.clone()), ref_ack);

  let manifest_adv = ClassManifestCompressionAdvertisement::new(
    unique_address(),
    17,
    42,
    vec![(String::from("a"), 535), (String::from("b"), 23)],
  );
  assert_eq!(round_trip_typed(&serialization, &serializer, manifest_adv.clone()), manifest_adv);

  let manifest_ack = ClassManifestCompressionAdvertisementAck::new(unique_address(), 23);
  assert_eq!(round_trip_typed(&serialization, &serializer, manifest_ack.clone()), manifest_ack);

  let env = SystemMessageDeliveryEnvelope::new(Message::new(String::from("test")), 1_234_567_890_123, unique_address());
  let env_msg = Message::new(env);
  let env_bytes = serializer.to_binary(&env_msg).expect("encode SystemMessageDeliveryEnvelope");
  let env_decoded_msg = serialization
    .deserialize(&env_bytes, serializer.identifier(), &serializer.manifest(&env_msg))
    .expect("decode SystemMessageDeliveryEnvelope");
  let env_decoded =
    env_decoded_msg.downcast_ref::<SystemMessageDeliveryEnvelope>().expect("SystemMessageDeliveryEnvelope");
  assert_eq!(env_decoded.seq_no(), 1_234_567_890_123);
  assert_eq!(env_decoded.ack_reply_to(), &unique_address());
  assert_eq!(env_decoded.message().downcast_ref::<String>().map(String::as_str), Some("test"));

  let ack = SystemMessageDeliveryAck::new(98_765_432_109_876, unique_address());
  assert_eq!(round_trip_typed(&serialization, &serializer, ack.clone()), ack);

  let nack = SystemMessageDeliveryNack::new(98_765_432_109_876, unique_address());
  assert_eq!(round_trip_typed(&serialization, &serializer, nack.clone()), nack);

  assert_eq!(round_trip_typed(&serialization, &serializer, ArteryHeartbeat), ArteryHeartbeat);

  let hb_rsp = ArteryHeartbeatRsp::new(i64::MAX as u64);
  assert_eq!(round_trip_typed(&serialization, &serializer, hb_rsp), hb_rsp);

  system.terminate();
}

#[test]
fn not_support_unique_addresses_without_host_or_port() {
  let system = start_system(CompressionLimits::default());
  let serializer = ArteryMessageSerializer::new(system.downgrade());
  let local_only = UniqueAddress::new(Address::new("pekko", "local-sys"), 42);
  let error = serializer
    .to_binary(&Message::new(HandshakeRsp::new(local_only)))
    .expect_err("address without host/port must fail");
  assert_eq!(error.kind(), SerializationErrorKind::IllegalArgument);
  system.terminate();
}

#[test]
fn reject_compression_table_advertisement_with_more_entries_than_configured_maximum() {
  let max = 16;
  let system = start_system(CompressionLimits::new(max, max));
  let serialization = system.extension(&SerializationExtension).expect("serialization extension");

  let build_adv = |entries: usize| -> Vec<u8> {
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(&unique_address().encode().expect("encode UniqueAddress"));
    writer.varint::<2>(17);
    writer.varint::<3>(1);
    for i in 0..entries {
      let key = format!("pekko://sys@host:1234/user/a{i}");
      writer.bytes::<4>(key.as_bytes());
      writer.varint::<5>(i as u64);
    }
    writer.finish()
  };

  let ok = serialization
    .deserialize(
      &build_adv(max),
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::ACTOR_REF_COMPRESSION_ADVERTISEMENT_MANIFEST,
    )
    .expect("table at configured maximum must succeed");
  assert!(ok.downcast_ref::<ActorRefCompressionAdvertisement>().is_some());

  let err = serialization
    .deserialize(
      &build_adv(max + 1),
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::ACTOR_REF_COMPRESSION_ADVERTISEMENT_MANIFEST,
    )
    .expect_err("table above configured maximum must fail");
  assert_eq!(err.kind(), SerializationErrorKind::NotSerializable);
  assert!(err.message().contains(&format!("more than the configured maximum of [{max}]")), "{}", err.message());

  system.terminate();
}

#[test]
fn reject_compression_table_advertisement_whose_keys_and_values_disagree_in_length() {
  let system = start_system(CompressionLimits::default());
  let serialization = system.extension(&SerializationExtension).expect("serialization extension");

  let mut writer = ProtoWriter::new();
  writer.bytes::<1>(&unique_address().encode().expect("encode UniqueAddress"));
  writer.varint::<2>(17);
  writer.varint::<3>(1);
  writer.bytes::<4>(b"a");
  writer.bytes::<4>(b"b");
  writer.varint::<5>(0);
  let bytes = writer.finish();

  let err = serialization
    .deserialize(
      &bytes,
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::CLASS_MANIFEST_COMPRESSION_ADVERTISEMENT_MANIFEST,
    )
    .expect_err("mismatched keys and values must fail");
  assert_eq!(err.kind(), SerializationErrorKind::NotSerializable);
  assert!(err.message().contains("must match"), "{}", err.message());

  system.terminate();
}

#[test]
fn reject_compression_table_version_that_does_not_fit_in_a_byte() {
  let system = start_system(CompressionLimits::default());
  let serialization = system.extension(&SerializationExtension).expect("serialization extension");

  let mut adv = ProtoWriter::new();
  adv.bytes::<1>(&unique_address().encode().expect("encode UniqueAddress"));
  adv.varint::<2>(17);
  adv.varint::<3>(128);
  let adv_err = serialization
    .deserialize(
      &adv.finish(),
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::CLASS_MANIFEST_COMPRESSION_ADVERTISEMENT_MANIFEST,
    )
    .expect_err("version 128 in advertisement must fail");
  assert_eq!(adv_err.kind(), SerializationErrorKind::NotSerializable);
  assert!(adv_err.message().contains("outside the range"), "{}", adv_err.message());

  let mut ack = ProtoWriter::new();
  ack.bytes::<1>(&unique_address().encode().expect("encode UniqueAddress"));
  ack.varint::<2>(128);
  let ack_err = serialization
    .deserialize(
      &ack.finish(),
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::CLASS_MANIFEST_COMPRESSION_ADVERTISEMENT_ACK_MANIFEST,
    )
    .expect_err("version 128 in ack must fail");
  assert_eq!(ack_err.kind(), SerializationErrorKind::NotSerializable);
  assert!(ack_err.message().contains("outside the range"), "{}", ack_err.message());

  system.terminate();
}

#[test]
fn accept_the_whole_byte_range_of_compression_table_versions() {
  let system = start_system(CompressionLimits::default());
  let serialization = system.extension(&SerializationExtension).expect("serialization extension");
  let serializer = ArteryMessageSerializer::new(system.downgrade());

  for version in [i8::MIN, -1, 0, 1, i8::MAX] {
    let msg = ClassManifestCompressionAdvertisementAck::new(unique_address(), version);
    let decoded = round_trip_typed(&serialization, &serializer, msg.clone());
    assert_eq!(decoded, msg, "version {version}");
  }

  system.terminate();
}

#[test]
fn reject_invalid_manifest() {
  let system = start_system(CompressionLimits::default());
  let serializer = ArteryMessageSerializer::new(system.downgrade());
  let invalid = Message::new(String::from("INVALID"));
  let err = serializer.manifest_for(&invalid).expect_err("invalid manifest must fail");
  assert_eq!(err.kind(), SerializationErrorKind::IllegalArgument);
  system.terminate();
}

#[test]
fn reject_deserialization_with_invalid_manifest() {
  let system = start_system(CompressionLimits::default());
  let serialization = system.extension(&SerializationExtension).expect("serialization extension");
  let err = serialization
    .deserialize(&[], ArteryMessageSerializer::DEFAULT_ID, "INVALID")
    .expect_err("invalid manifest must fail");
  assert_eq!(err.kind(), SerializationErrorKind::NotSerializable);
  system.terminate();
}

#[test]
fn local_actor_ref_advertisement_includes_host_address_and_uid_on_the_wire() {
  let mut system = start_system(CompressionLimits::default());
  let serialization = system.extension(&SerializationExtension).expect("serialization extension");
  let serializer = new_serializer(&system);
  assert_eq!(serializer.default_address(), Some(&default_address()));

  let actor_a = system.actor_of_named(Props::new(|| EmptyActor), "local-worker").expect("spawn local-worker");
  let adv = ActorRefCompressionAdvertisement::new(
    unique_address(),
    17,
    1,
    vec![(actor_a.clone(), 10), (system.dead_letters(), 0)],
  );
  let bytes = serializer.to_binary(&Message::new(adv.clone())).expect("encode advertisement");

  let mut wire_keys = Vec::new();
  ControlPayload::Message(&bytes)
    .for_each_field(|field, message| {
      if field.key.field() == 4 && field.key.wire_type() == WireType::LengthDelimited {
        wire_keys.push(String::from_utf8_lossy(&message[field.value_start..field.value_end]).into_owned());
      }
    })
    .expect("scan protobuf fields");

  let expected_key = format!("pekko://artery-serializer-spec@127.0.0.1:25520/user/local-worker#{}", actor_a.uid());
  assert_eq!(wire_keys, vec![expected_key, String::new()]);

  let decoded = serialization
    .deserialize(
      &bytes,
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::ACTOR_REF_COMPRESSION_ADVERTISEMENT_MANIFEST,
    )
    .expect("decode advertisement");
  let decoded = decoded.downcast_ref::<ActorRefCompressionAdvertisement>().expect("ActorRefCompressionAdvertisement");
  assert_eq!(*decoded, adv);
  system.terminate();
}

#[test]
fn remote_and_unresolved_actor_refs_preserve_identity_and_uid_in_compression_advertisement() {
  let mut system = start_system(CompressionLimits::default());
  let serialization = system.extension(&SerializationExtension).expect("serialization extension");
  let serializer = new_serializer(&system);

  let live_actor = system.actor_of_named(Props::new(|| EmptyActor), "reborn").expect("spawn reborn");
  let stale_uid = if live_actor.uid() == 1 { 2 } else { 1 };

  let remote_with_uid = "pekko://peer@10.0.0.2:2552/user/remote-worker#77";
  let remote_without_uid = "pekko://peer@10.0.0.2:2552/user/remote-plain";
  let stopped_local = "pekko://artery-serializer-spec@127.0.0.1:25520/user/stopped#42";
  let stale_local = format!("pekko://artery-serializer-spec@127.0.0.1:25520/user/reborn#{stale_uid}");
  let foreign_hostless = "pekko://other-local/user/unreachable#9";

  let mut writer = ProtoWriter::new();
  writer.bytes::<1>(&unique_address().encode().expect("encode UniqueAddress"));
  writer.varint::<2>(17);
  writer.varint::<3>(2);
  for (index, key) in
    [remote_with_uid, remote_without_uid, stopped_local, stale_local.as_str(), foreign_hostless].into_iter().enumerate()
  {
    writer.bytes::<4>(key.as_bytes());
    writer.varint::<5>(index as u64);
  }
  let bytes = writer.finish();

  let decoded = serialization
    .deserialize(
      &bytes,
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::ACTOR_REF_COMPRESSION_ADVERTISEMENT_MANIFEST,
    )
    .expect("decode advertisement");
  let decoded = decoded.downcast_ref::<ActorRefCompressionAdvertisement>().expect("ActorRefCompressionAdvertisement");
  let entries = decoded.entries();
  assert_eq!(entries.len(), 5);

  let (ref remote_a, _) = entries[0];
  assert_ne!(*remote_a, system.dead_letters());
  assert!(!remote_a.is_terminated());
  assert_eq!(remote_a.uid(), 77);
  assert_eq!(remote_a.path(), ActorPath::from_string(remote_with_uid).expect("remote path"));
  assert_eq!(remote_a.path().to_serialization_format(), remote_with_uid);

  let (ref remote_b, _) = entries[1];
  assert_ne!(*remote_b, system.dead_letters());
  assert!(!remote_b.is_terminated());
  assert_eq!(remote_b.uid(), 0);
  assert_eq!(remote_b.path().to_serialization_format(), remote_without_uid);

  let (ref stopped_ref, _) = entries[2];
  assert_ne!(*stopped_ref, system.dead_letters());
  assert!(stopped_ref.is_terminated());
  assert_eq!(stopped_ref.uid(), 42);
  assert_eq!(stopped_ref.path().to_string_without_address(), "/user/stopped");

  let (ref stale_ref, _) = entries[3];
  assert_ne!(*stale_ref, live_actor);
  assert_ne!(*stale_ref, system.dead_letters());
  assert!(stale_ref.is_terminated());
  assert_eq!(stale_ref.uid(), stale_uid);
  assert_eq!(stale_ref.path().to_string_without_address(), "/user/reborn");

  let (ref foreign_ref, _) = entries[4];
  assert_eq!(*foreign_ref, system.dead_letters());

  let reencoded = serializer
    .to_binary(&Message::new(ActorRefCompressionAdvertisement::new(
      unique_address(),
      17,
      2,
      vec![
        (ActorRef::for_remote_path(ActorPath::from_string(remote_with_uid).expect("path")), 0),
        (stopped_ref.clone(), 1),
        (stale_ref.clone(), 2),
      ],
    )))
    .expect("re-encode decoded refs");

  let mut roundtripped_keys = Vec::new();
  ControlPayload::Message(&reencoded)
    .for_each_field(|field, message| {
      if field.key.field() == 4 && field.key.wire_type() == WireType::LengthDelimited {
        roundtripped_keys.push(String::from_utf8_lossy(&message[field.value_start..field.value_end]).into_owned());
      }
    })
    .expect("scan re-encoded protobuf fields");
  assert_eq!(roundtripped_keys, vec![String::from(remote_with_uid), String::from(stopped_local), stale_local]);

  system.terminate();
}

fn split_unique_address_parts(expected: &UniqueAddress) -> (Vec<u8>, Vec<u8>) {
  let addr = expected.address();
  let mut addr_first = ProtoWriter::new();
  addr_first.bytes::<1>(addr.protocol().as_bytes());
  addr_first.bytes::<2>(b"stale-system");
  let mut addr_second = ProtoWriter::new();
  addr_second.bytes::<2>(addr.system().as_bytes());
  addr_second.bytes::<3>(addr.host().expect("host").as_bytes());
  addr_second.varint::<4>(u64::from(addr.port().expect("port")));

  let mut first = ProtoWriter::new();
  first.bytes::<1>(&addr_first.finish());
  first.varint::<2>(expected.uid().wrapping_add(99));

  let mut second = ProtoWriter::new();
  second.bytes::<1>(&addr_second.finish());
  second.varint::<2>(expected.uid());
  (first.finish(), second.finish())
}

fn split_unique_address_then_uid(expected: &UniqueAddress) -> (Vec<u8>, Vec<u8>) {
  let mut first = ProtoWriter::new();
  first.bytes::<1>(&UniqueAddress::encode_address(expected.address()).expect("encode address"));
  let mut second = ProtoWriter::new();
  second.varint::<2>(expected.uid());
  (first.finish(), second.finish())
}

#[test]
fn merges_repeated_embedded_unique_addresses_in_lifecycle_and_delivery_messages() {
  let system = start_system(CompressionLimits::default());
  let serialization = system.extension(&SerializationExtension).expect("serialization extension");
  let serializer = new_serializer(&system);
  let from = unique_address();
  let to = UniqueAddress::new(Address::with_host_port("pekko", "peer", "10.0.0.5", 25521), 9876);
  let (from_a, from_b) = split_unique_address_parts(&from);
  let (to_a, to_b) = split_unique_address_then_uid(&to);

  let mut quarantined = ProtoWriter::new();
  quarantined.bytes::<1>(&from_a);
  quarantined.bytes::<2>(&to_a);
  quarantined.bytes::<1>(&from_b);
  quarantined.bytes::<2>(&to_b);
  let decoded_q = serialization
    .deserialize(
      &quarantined.finish(),
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::QUARANTINED_MANIFEST,
    )
    .expect("decode split Quarantined");
  assert_eq!(decoded_q.downcast_ref::<Quarantined>(), Some(&Quarantined::new(from.clone(), to)));

  let mut terminating = ProtoWriter::new();
  terminating.bytes::<1>(&from_a);
  terminating.bytes::<1>(&from_b);
  let terminating_bytes = terminating.finish();
  let decoded_term = serialization
    .deserialize(
      &terminating_bytes,
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::ACTOR_SYSTEM_TERMINATING_MANIFEST,
    )
    .expect("decode split ActorSystemTerminating");
  assert_eq!(decoded_term.downcast_ref::<ActorSystemTerminating>(), Some(&ActorSystemTerminating::new(from.clone())));

  let decoded_term_ack = serialization
    .deserialize(
      &terminating_bytes,
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::ACTOR_SYSTEM_TERMINATING_ACK_MANIFEST,
    )
    .expect("decode split ActorSystemTerminatingAck");
  assert_eq!(
    decoded_term_ack.downcast_ref::<ActorSystemTerminatingAck>(),
    Some(&ActorSystemTerminatingAck::new(from.clone()))
  );

  let (addr_only, uid_only) = split_unique_address_then_uid(&from);
  let mut ack = ProtoWriter::new();
  ack.bytes::<2>(&addr_only);
  ack.varint::<1>(42);
  ack.bytes::<2>(&uid_only);
  let ack_bytes = ack.finish();
  let decoded_ack = serialization
    .deserialize(
      &ack_bytes,
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::SYSTEM_MESSAGE_DELIVERY_ACK_MANIFEST,
    )
    .expect("decode split SystemMessageDeliveryAck");
  assert_eq!(
    decoded_ack.downcast_ref::<SystemMessageDeliveryAck>(),
    Some(&SystemMessageDeliveryAck::new(42, from.clone()))
  );

  let decoded_nack = serialization
    .deserialize(
      &ack_bytes,
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::SYSTEM_MESSAGE_DELIVERY_NACK_MANIFEST,
    )
    .expect("decode split SystemMessageDeliveryNack");
  assert_eq!(
    decoded_nack.downcast_ref::<SystemMessageDeliveryNack>(),
    Some(&SystemMessageDeliveryNack::new(42, from.clone()))
  );

  let enclosed = serializer.to_binary(&Message::new(FlushAck::new(5))).expect("encode nested FlushAck");
  let mut envelope = ProtoWriter::new();
  envelope.bytes::<1>(&enclosed);
  envelope.varint::<2>(i64::from(ArteryMessageSerializer::DEFAULT_ID.value()) as u64);
  envelope.bytes::<3>(ArteryMessageSerializer::FLUSH_ACK_MANIFEST.as_bytes());
  envelope.varint::<4>(77);
  envelope.bytes::<5>(&addr_only);
  envelope.bytes::<5>(&uid_only);
  let decoded_env = serialization
    .deserialize(
      &envelope.finish(),
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::SYSTEM_MESSAGE_ENVELOPE_MANIFEST,
    )
    .expect("decode split SystemMessageDeliveryEnvelope");
  let env = decoded_env.downcast_ref::<SystemMessageDeliveryEnvelope>().expect("SystemMessageDeliveryEnvelope");
  assert_eq!(env.seq_no(), 77);
  assert_eq!(env.ack_reply_to(), &from);
  assert_eq!(env.message().downcast_ref::<FlushAck>(), Some(&FlushAck::new(5)));

  let mut incomplete = ProtoWriter::new();
  incomplete.bytes::<1>(&addr_only);
  let err = serialization
    .deserialize(
      &incomplete.finish(),
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::ACTOR_SYSTEM_TERMINATING_MANIFEST,
    )
    .expect_err("split UniqueAddress missing uid must fail");
  assert_eq!(err.kind(), SerializationErrorKind::NotSerializable);

  system.terminate();
}

#[test]
fn merges_repeated_embedded_unique_addresses_in_compression_messages() {
  let system = start_system(CompressionLimits::default());
  let serialization = system.extension(&SerializationExtension).expect("serialization extension");
  let from = unique_address();
  let (addr_only, uid_only) = split_unique_address_then_uid(&from);
  let (from_a, from_b) = split_unique_address_parts(&from);

  let mut ref_adv = ProtoWriter::new();
  ref_adv.bytes::<1>(&addr_only);
  ref_adv.varint::<2>(17);
  ref_adv.varint::<3>(5);
  ref_adv.bytes::<1>(&uid_only);
  ref_adv.bytes::<4>(b"");
  ref_adv.varint::<5>(0);
  let decoded_ref_adv = serialization
    .deserialize(
      &ref_adv.finish(),
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::ACTOR_REF_COMPRESSION_ADVERTISEMENT_MANIFEST,
    )
    .expect("decode split ActorRefCompressionAdvertisement");
  assert_eq!(
    decoded_ref_adv.downcast_ref::<ActorRefCompressionAdvertisement>(),
    Some(&ActorRefCompressionAdvertisement::new(from.clone(), 17, 5, vec![(system.dead_letters(), 0)]))
  );

  let mut manifest_adv = ProtoWriter::new();
  manifest_adv.bytes::<1>(&from_a);
  manifest_adv.varint::<2>(19);
  manifest_adv.varint::<3>(6);
  manifest_adv.bytes::<4>(b"m");
  manifest_adv.varint::<5>(1);
  manifest_adv.bytes::<1>(&from_b);
  let decoded_manifest_adv = serialization
    .deserialize(
      &manifest_adv.finish(),
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::CLASS_MANIFEST_COMPRESSION_ADVERTISEMENT_MANIFEST,
    )
    .expect("decode split ClassManifestCompressionAdvertisement");
  assert_eq!(
    decoded_manifest_adv.downcast_ref::<ClassManifestCompressionAdvertisement>(),
    Some(&ClassManifestCompressionAdvertisement::new(from.clone(), 19, 6, vec![(String::from("m"), 1)]))
  );

  let mut ack = ProtoWriter::new();
  ack.bytes::<1>(&addr_only);
  ack.varint::<2>(9);
  ack.bytes::<1>(&uid_only);
  let ack_bytes = ack.finish();
  let decoded_ref_ack = serialization
    .deserialize(
      &ack_bytes,
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::ACTOR_REF_COMPRESSION_ADVERTISEMENT_ACK_MANIFEST,
    )
    .expect("decode split ActorRefCompressionAdvertisementAck");
  assert_eq!(
    decoded_ref_ack.downcast_ref::<ActorRefCompressionAdvertisementAck>(),
    Some(&ActorRefCompressionAdvertisementAck::new(from.clone(), 9))
  );

  let decoded_manifest_ack = serialization
    .deserialize(
      &ack_bytes,
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::CLASS_MANIFEST_COMPRESSION_ADVERTISEMENT_ACK_MANIFEST,
    )
    .expect("decode split ClassManifestCompressionAdvertisementAck");
  assert_eq!(
    decoded_manifest_ack.downcast_ref::<ClassManifestCompressionAdvertisementAck>(),
    Some(&ClassManifestCompressionAdvertisementAck::new(from, 9))
  );

  let mut incomplete_ack = ProtoWriter::new();
  incomplete_ack.bytes::<1>(&uid_only);
  incomplete_ack.varint::<2>(9);
  let err = serialization
    .deserialize(
      &incomplete_ack.finish(),
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::CLASS_MANIFEST_COMPRESSION_ADVERTISEMENT_ACK_MANIFEST,
    )
    .expect_err("split UniqueAddress missing address must fail");
  assert_eq!(err.kind(), SerializationErrorKind::NotSerializable);

  system.terminate();
}

#[test]
fn round_trip_remote_actor_ref_advertisement_preserves_equality_and_compression_lookup() {
  let system = start_system(CompressionLimits::default());
  let serialization = system.extension(&SerializationExtension).expect("serialization extension");
  let serializer = new_serializer(&system);

  let remote_a =
    ActorRef::for_remote_path(ActorPath::from_string("pekko://peer@10.0.0.2:2552/user/worker#77").expect("path"));
  let remote_b =
    ActorRef::for_remote_path(ActorPath::from_string("pekko://peer@10.0.0.2:2552/user/plain").expect("path"));
  let other_uid =
    ActorRef::for_remote_path(ActorPath::from_string("pekko://peer@10.0.0.2:2552/user/worker#78").expect("path"));

  let adv =
    ActorRefCompressionAdvertisement::new(unique_address(), 17, 3, vec![(remote_a.clone(), 0), (remote_b.clone(), 1)]);
  let decoded = round_trip_typed(&serialization, &serializer, adv.clone());
  assert_eq!(decoded, adv, "decoded remote advertisement must compare equal to the original");

  let table = CompressionTable::new(decoded.origin_uid(), TableVersion::FIRST, decoded.entries().to_vec());
  assert_eq!(table.compress(&remote_a), Some(0));
  assert_eq!(table.compress(&remote_b), Some(1));
  assert_eq!(table.compress(&other_uid), None);

  system.terminate();
}

fn encode_packed_u32(values: &[u32]) -> Vec<u8> {
  let mut bytes = Vec::new();
  let mut buf = [0_u8; Varint::MAX_WIDTH];
  for value in values {
    let width = Varint::encode(u64::from(*value), &mut buf);
    bytes.extend_from_slice(&buf[..width]);
  }
  bytes
}

#[test]
fn decode_packed_and_mixed_compression_dictionary_values() {
  let system = start_system(CompressionLimits::default());
  let serialization = system.extension(&SerializationExtension).expect("serialization extension");

  let mut manifest_adv = ProtoWriter::new();
  manifest_adv.bytes::<1>(&unique_address().encode().expect("encode UniqueAddress"));
  manifest_adv.varint::<2>(17);
  manifest_adv.varint::<3>(4);
  manifest_adv.bytes::<4>(b"alpha");
  manifest_adv.bytes::<4>(b"beta");
  manifest_adv.bytes::<5>(&encode_packed_u32(&[0, 535]));
  let decoded_manifest = serialization
    .deserialize(
      &manifest_adv.finish(),
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::CLASS_MANIFEST_COMPRESSION_ADVERTISEMENT_MANIFEST,
    )
    .expect("packed ClassManifestCompressionAdvertisement must decode");
  assert_eq!(
    decoded_manifest.downcast_ref::<ClassManifestCompressionAdvertisement>(),
    Some(&ClassManifestCompressionAdvertisement::new(
      unique_address(),
      17,
      4,
      vec![(String::from("alpha"), 0), (String::from("beta"), 535)],
    ))
  );

  let remote_a =
    ActorRef::for_remote_path(ActorPath::from_string("pekko://peer@10.0.0.2:2552/user/a#11").expect("path"));
  let remote_b =
    ActorRef::for_remote_path(ActorPath::from_string("pekko://peer@10.0.0.2:2552/user/b#22").expect("path"));
  let remote_c =
    ActorRef::for_remote_path(ActorPath::from_string("pekko://peer@10.0.0.2:2552/user/c#33").expect("path"));

  let mut ref_adv = ProtoWriter::new();
  ref_adv.bytes::<1>(&unique_address().encode().expect("encode UniqueAddress"));
  ref_adv.varint::<2>(19);
  ref_adv.varint::<3>(5);
  ref_adv.bytes::<4>(b"pekko://peer@10.0.0.2:2552/user/a#11");
  ref_adv.bytes::<4>(b"pekko://peer@10.0.0.2:2552/user/b#22");
  ref_adv.bytes::<4>(b"pekko://peer@10.0.0.2:2552/user/c#33");
  ref_adv.bytes::<5>(&encode_packed_u32(&[0, 1]));
  ref_adv.varint::<5>(2);
  let decoded_refs = serialization
    .deserialize(
      &ref_adv.finish(),
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::ACTOR_REF_COMPRESSION_ADVERTISEMENT_MANIFEST,
    )
    .expect("packed+unpacked ActorRefCompressionAdvertisement must decode");
  assert_eq!(
    decoded_refs.downcast_ref::<ActorRefCompressionAdvertisement>(),
    Some(&ActorRefCompressionAdvertisement::new(
      unique_address(),
      19,
      5,
      vec![(remote_a, 0), (remote_b, 1), (remote_c, 2)]
    ))
  );

  let mut truncated_packed = ProtoWriter::new();
  truncated_packed.bytes::<1>(&unique_address().encode().expect("encode UniqueAddress"));
  truncated_packed.varint::<2>(19);
  truncated_packed.varint::<3>(5);
  truncated_packed.bytes::<4>(b"alpha");
  truncated_packed.bytes::<5>(&[0x80]);
  let err = serialization
    .deserialize(
      &truncated_packed.finish(),
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::CLASS_MANIFEST_COMPRESSION_ADVERTISEMENT_MANIFEST,
    )
    .expect_err("truncated varint inside packed values must fail");
  assert_eq!(err.kind(), SerializationErrorKind::NotSerializable);

  system.terminate();
}

#[test]
fn default_compression_limits_match_pekko_reference_conf_default_of_256() {
  assert_eq!(CompressionLimits::DEFAULT_MAX_ENTRIES, 256);
  assert_eq!(CompressionLimits::default(), CompressionLimits::new(256, 256));

  let setup = ArterySerializationSetup::setup().prepend_to(ActorSystemSetup::empty());
  let system = ActorSystem::with_setup("artery-default-limit-spec", Arc::new(TestBoundary::default()), setup);
  let serialization = system.extension(&SerializationExtension).expect("serialization extension");
  let serializer = ArteryMessageSerializer::new(system.downgrade());
  assert_eq!(serializer.limits(), CompressionLimits::new(256, 256));

  let build_adv = |entries: usize, prefix: &str| -> Vec<u8> {
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(&unique_address().encode().expect("encode UniqueAddress"));
    writer.varint::<2>(17);
    writer.varint::<3>(1);
    for i in 0..entries {
      let key = format!("{prefix}{i}");
      writer.bytes::<4>(key.as_bytes());
      writer.varint::<5>(i as u64);
    }
    writer.finish()
  };

  let ref_at_limit = build_adv(256, "pekko://sys@host:1234/user/a");
  assert!(serialization
    .deserialize(
      &ref_at_limit,
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::ACTOR_REF_COMPRESSION_ADVERTISEMENT_MANIFEST,
    )
    .is_ok());

  let ref_over_limit = build_adv(257, "pekko://sys@host:1234/user/a");
  let ref_err = serialization
    .deserialize(
      &ref_over_limit,
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::ACTOR_REF_COMPRESSION_ADVERTISEMENT_MANIFEST,
    )
    .expect_err("257 actor-ref entries must exceed the default limit of 256");
  assert_eq!(ref_err.kind(), SerializationErrorKind::NotSerializable);

  let manifest_at_limit = build_adv(256, "manifest.");
  assert!(serialization
    .deserialize(
      &manifest_at_limit,
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::CLASS_MANIFEST_COMPRESSION_ADVERTISEMENT_MANIFEST,
    )
    .is_ok());

  let manifest_over_limit = build_adv(257, "manifest.");
  let manifest_err = serialization
    .deserialize(
      &manifest_over_limit,
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::CLASS_MANIFEST_COMPRESSION_ADVERTISEMENT_MANIFEST,
    )
    .expect_err("257 class-manifest entries must exceed the default limit of 256");
  assert_eq!(manifest_err.kind(), SerializationErrorKind::NotSerializable);

  system.terminate();

  let expanded_system = start_system(CompressionLimits::new(300, 300));
  let expanded_serialization = expanded_system.extension(&SerializationExtension).expect("serialization extension");
  assert!(expanded_serialization
    .deserialize(
      &ref_over_limit,
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::ACTOR_REF_COMPRESSION_ADVERTISEMENT_MANIFEST,
    )
    .is_ok());
  expanded_system.terminate();
}

#[test]
fn no_sender_stand_in_encodes_as_empty_representation_and_decodes_to_dead_letters() {
  let mut system = start_system(CompressionLimits::default());
  let serialization = system.extension(&SerializationExtension).expect("serialization extension");
  let serializer = new_serializer(&system);

  let actor = system.actor_of_named(Props::new(|| EmptyActor), "sender-owner").expect("spawn sender-owner");
  let ignore_no_sender = ActorRef::ignore().no_sender();
  let remote_no_sender =
    ActorRef::for_remote_path(ActorPath::from_string("pekko://peer@10.0.0.2:2552/user/worker#77").expect("path"))
      .no_sender();
  let function_ref_no_sender = system.downgrade().function_ref("fn-owner", |_sender, _message| {}).no_sender();
  assert!(ignore_no_sender.is_no_sender());
  assert!(remote_no_sender.is_no_sender());
  assert!(function_ref_no_sender.is_no_sender());

  let adv = ActorRefCompressionAdvertisement::new(
    unique_address(),
    17,
    6,
    vec![
      (ignore_no_sender, 0),
      (remote_no_sender, 1),
      (function_ref_no_sender, 2),
      (actor.no_sender(), 3),
      (system.dead_letters(), 4),
      (ActorRef::ignore(), 5),
    ],
  );
  let bytes = serializer.to_binary(&Message::new(adv)).expect("encode advertisement");

  let mut wire_keys = Vec::new();
  ControlPayload::Message(&bytes)
    .for_each_field(|field, message| {
      if field.key.field() == 4 && field.key.wire_type() == WireType::LengthDelimited {
        wire_keys.push(String::from_utf8_lossy(&message[field.value_start..field.value_end]).into_owned());
      }
    })
    .expect("scan protobuf fields");

  assert_eq!(
    wire_keys,
    vec![
      String::new(),
      String::new(),
      String::new(),
      String::new(),
      String::new(),
      String::from("pekko://artery-serializer-spec@127.0.0.1:25520/ignore"),
    ]
  );

  let decoded = serialization
    .deserialize(
      &bytes,
      ArteryMessageSerializer::DEFAULT_ID,
      ArteryMessageSerializer::ACTOR_REF_COMPRESSION_ADVERTISEMENT_MANIFEST,
    )
    .expect("decode advertisement");
  let decoded = decoded.downcast_ref::<ActorRefCompressionAdvertisement>().expect("ActorRefCompressionAdvertisement");
  let entries = decoded.entries();
  assert_eq!(entries.len(), 6);
  for (index, (actor_ref, code)) in entries.iter().enumerate().take(5) {
    assert_eq!(*actor_ref, system.dead_letters(), "entry {index} must decode to dead_letters");
    assert_eq!(*code, index as u32);
  }
  assert_ne!(entries[5].0, system.dead_letters(), "ActorRef::ignore() itself is not no-sender");
  assert_eq!(entries[5].1, 5);

  system.terminate();
}
