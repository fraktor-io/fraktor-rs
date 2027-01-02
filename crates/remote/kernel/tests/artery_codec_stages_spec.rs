// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Artery codec stream behavior with demand for one element at a time.

extern crate fraktor_remote_testkit;

mod support {
  mod codec_pipeline;
  pub(super) use codec_pipeline::{Binding, Failures, Packet, Pipeline};
  mod flush_serializer;
  mod scripted_failure;
  pub(super) use scripted_failure::FailureKind;
  mod serializing_system;
  mod stage_pipe;
  mod system_envelopes;
  pub(super) use system_envelopes::{compresses, encode_system_envelope, log_of_sent, FailedStep, Refusal};
}
use fraktor_actor_kernel::kernel::{actor::logging::LogLevel, bytes::ByteBufferError, message::Message};
use fraktor_remote_domain::artery_codec_stage::partition_inbound_lane;
use fraktor_remote_kernel::kernel::{
  envelope::{EnvelopeHeader, HeaderRef},
  serialization::artery::{Flush, SystemMessageDeliveryEnvelope},
};
use std::{
  any::type_name,
  fmt::{Display, Formatter, Result as FmtResult},
  time::Duration,
};
use support::{
  compresses, encode_system_envelope, log_of_sent, Binding, FailedStep, FailureKind, Failures, Packet, Pipeline,
  Refusal,
};

#[test]
fn initial_handshake_and_flush_repeat_in_lane_order() {
  let mut stream = Pipeline::new(3, None);
  for marker in [Packet::Handshake, Packet::Flush] {
    for _ in 0..2 {
      assert_eq!(stream.send(marker), vec![(0, marker), (1, marker), (2, marker)]);
      assert_eq!(stream.send(Packet::Data(1)).len(), 1);
      stream.assert_returned();
    }
  }
}

#[test]
fn completed_handshake_is_not_duplicated() {
  let mut stream = Pipeline::new(3, None);
  stream.associate();
  assert_eq!(stream.send(Packet::Handshake), vec![(0, Packet::Handshake)]);
  assert_eq!(stream.send(Packet::Flush).len(), 3);
  stream.clear_association();
  assert_eq!(stream.send(Packet::Handshake).len(), 3);
  stream.assert_returned();
}

#[test]
fn failed_frames_release_the_buffer_and_resume() {
  let mut stream = Pipeline::new(2, None);
  for failed in [Packet::EncodeError, Packet::BadPayload, Packet::Data(253)] {
    assert!(stream.send(failed).is_empty());
    stream.assert_returned();
    for n in 1..=2 {
      assert_eq!(stream.send(Packet::Data(n)), vec![(partition_inbound_lane(2, 2, 4), Packet::Data(n))]);
      stream.assert_returned();
    }
  }
}

#[test]
fn cancellation_reclaims_each_pending_copy() {
  let mut stream = Pipeline::new(3, None);
  let frame = stream.encode(Packet::Flush).unwrap();
  stream.cancel_flush(frame);
  stream.assert_returned();
}

/// `Codecs.scala:175-210, 693-710`: the buffer goes back, and the next message passes on the same stream.
#[test]
fn serializer_and_deserializer_unwind_return_their_buffers_and_resume() {
  for (failed, calls) in [(Packet::EncodePanic, &["write"][..]), (Packet::DecodePanic, &["write", "sent"])] {
    let mut stream = Pipeline::new(2, None);
    assert!(stream.send(failed).is_empty());
    stream.assert_returned();
    assert_eq!(stream.events.lock().unwrap().as_slice(), calls);
    let reports = stream.take_reports();
    let [(text, Some(FailureKind::IllegalState))] = reports.as_slice() else { panic!("{failed:?}: {reports:?}") };
    assert!(text.ends_with("serializer unwound"), "{text}");
    for n in 1..=2 {
      assert_eq!(stream.send(Packet::Data(n)), [(partition_inbound_lane(2, 2, 4), Packet::Data(n))]);
      stream.assert_returned();
    }
  }
}

#[test]
fn sampled_headers_compress_and_resolve_before_lane_deserialization() {
  let mut stream = Pipeline::new(2, None);
  stream.associate();
  assert_eq!(stream.send(Packet::Data(1)), [(1, Packet::Data(1))]);
  stream.advertise();
  let frame = stream.encode(Packet::Data(2)).unwrap();
  let (header, _) = EnvelopeHeader::decode(&frame.bytes()[4..]).unwrap();
  assert!(matches!(header.sender, Some(HeaderRef::Compressed(_))));
  assert!(matches!(header.recipient, Some(HeaderRef::Compressed(_))));
  assert!(matches!(header.manifest, HeaderRef::Compressed(_)));
  assert_eq!(stream.consume(frame), [(1, Packet::Data(2))]);
  assert_eq!(stream.events.lock().unwrap().as_slice(), ["write", "sent", "read", "received"].repeat(2));
  let unknown = stream.encode(Packet::Data(3)).unwrap();
  stream.clear_association();
  assert!(stream.consume(unknown).is_empty());
  stream.assert_returned();
}

#[test]
fn markers_reach_every_lane_under_a_configured_serializer_identifier() {
  let mut stream = Pipeline::new(3, Some(Binding::Artery(42)));
  let frame = stream.encode(Packet::Flush).unwrap();
  assert_eq!(EnvelopeHeader::decode(&frame.bytes()[4..]).unwrap().0.serializer, 42);
  drop(frame);
  for marker in [Packet::Handshake, Packet::Flush] {
    assert_eq!(stream.send(marker), [(0, marker), (1, marker), (2, marker)]);
  }
  stream.associate();
  assert_eq!(stream.send(Packet::Handshake), [(0, Packet::Handshake)]);
  assert_eq!(stream.send(Packet::Flush).len(), 3);
  assert_eq!(stream.send(Packet::Data(1)).len(), 1);
  stream.advertise();
  let frame = stream.encode(Packet::Flush).unwrap();
  let (header, _) = EnvelopeHeader::decode(&frame.bytes()[4..]).unwrap();
  assert!(matches!(header.manifest, HeaderRef::Literal(_)), "control frames never use the tables");
  assert_eq!(stream.consume(frame).len(), 3);
  stream.assert_returned();
}

const RETRY_INTERVAL: Duration = Duration::from_millis(50);

#[test]
fn a_message_waits_for_the_actor_that_a_peer_deploys() {
  let mut stream = Pipeline::new(2, None);
  assert!(stream.send(Packet::Deployed(1)).is_empty());
  assert!(stream.is_waiting());
  assert_eq!(stream.held(), 1);
  assert!(stream.advance(RETRY_INTERVAL).is_empty());
  stream.deploy();
  assert!(stream.advance(RETRY_INTERVAL - Duration::from_nanos(1)).is_empty());
  assert_eq!(stream.advance(Duration::from_nanos(1)).len(), 1);
  assert!(stream.reached);
  assert!(!stream.is_waiting());
  assert_eq!(stream.send(Packet::Deployed(2)).len(), 1, "a known actor needs no wait");
  assert_eq!(stream.send(Packet::Data(3)).len(), 1);
  stream.assert_returned();
}

#[test]
fn a_recipient_that_never_appears_is_given_up_once() {
  let mut stream = Pipeline::new(2, None);
  assert!(stream.send(Packet::Deployed(1)).is_empty());
  for _ in 0..20 {
    assert!(stream.advance(RETRY_INTERVAL).is_empty());
  }
  assert_eq!(stream.advance(RETRY_INTERVAL).len(), 1);
  assert!(!stream.reached);
  assert_eq!(stream.send(Packet::Deployed(2)).len(), 1, "a banned recipient is not waited for");
  assert!(!stream.reached);
  stream.deploy();
  assert_eq!(stream.send(Packet::Deployed(3)).len(), 1);
  assert!(stream.reached, "a banned recipient is still looked up");
  stream.assert_returned();
}

#[test]
fn cancellation_reclaims_a_waiting_envelope() {
  let mut stream = Pipeline::new(2, None);
  assert!(stream.send(Packet::Deployed(1)).is_empty());
  assert_eq!(stream.held(), 1);
  stream.cancel_decoder();
  assert!(!stream.is_waiting());
  stream.assert_returned();
}

#[test]
fn sampling_is_adapted_every_second_without_a_frame() {
  let mut stream = Pipeline::new(2, None);
  for _ in 0..10_000 {
    assert_eq!(stream.send(Packet::Data(1)).len(), 1);
  }
  stream.associate();
  for step in [1000, 1000, 100].map(Duration::from_millis) {
    assert!(stream.advance(step).is_empty());
  }
  assert_eq!(stream.send(Packet::Data(1)).len(), 1);
  stream.advertise();
  let frame = stream.encode(Packet::Data(2)).unwrap();
  let (header, _) = EnvelopeHeader::decode(&frame.bytes()[4..]).unwrap();
  assert!(matches!(header.recipient, Some(HeaderRef::Compressed(_))), "the idle second turned sampling off");
}

#[test]
fn sampling_uses_up_no_retry_of_a_waiting_envelope() {
  let mut stream = Pipeline::new(2, None);
  assert!(stream.advance(Duration::from_millis(980)).is_empty());
  assert!(stream.send(Packet::Deployed(1)).is_empty());
  stream.deploy();
  assert!(stream.advance(Duration::from_millis(20)).is_empty(), "the sampling tick retries nothing");
  assert!(stream.is_waiting());
  assert_eq!(stream.advance(Duration::from_millis(30)).len(), 1);
  stream.assert_returned();
}

#[test]
fn an_encoding_failure_is_reported_before_the_next_message() {
  let mut stream = Pipeline::new(2, None);
  let name = type_name::<Packet>();
  for (failed, reason) in [
    (Packet::Data(250), ("no serializer", Some(FailureKind::NotSerializable))),
    (Packet::Data(251), ("no manifest", Some(FailureKind::NotSerializable))),
    (Packet::Data(252), ("a literal is too long or not US-ASCII", None)),
    (Packet::EncodeError, ("not serializable", Some(FailureKind::NotSerializable))),
  ] {
    let (reason, kind) = reason;
    assert!(stream.encode(failed).is_none());
    assert_eq!(stream.take_reports(), [(format!("Failed to serialize message [{name}]. {reason}"), kind)]);
    stream.assert_returned();
  }
  assert_eq!(stream.send(Packet::Data(1)).len(), 1);
  assert!(stream.take_reports().is_empty());
}

#[test]
fn an_oversized_message_is_reported_and_published_as_dropped() {
  let mut stream = Pipeline::new(2, None);
  let name = type_name::<Packet>();
  assert!(stream.encode(Packet::Data(253)).is_none());
  let reason = format!(
    "Discarding oversized payload sent to pekko://peer@remote:2500/user/target#2: \
     max allowed size 512 bytes. Message type [{name}]."
  );
  assert_eq!(
    stream.take_reports(),
    [
      (format!("Failed to serialize oversized message [{name}]. {reason}"), None),
      (format!("Data(253) from Some(7) to 2: {reason}"), None),
    ]
  );
  stream.assert_returned();
  assert_eq!(stream.send(Packet::Data(1)).len(), 1);
}

#[test]
fn every_encoding_failure_of_a_system_message_fails_the_stage() {
  let name = type_name::<SystemMessageDeliveryEnvelope>();
  let overflow = ByteBufferError::Overflow.to_string();
  for (step, reason, kind) in [
    (FailedStep::Identifier, "refused", Some(FailureKind::NotSerializable)),
    (FailedStep::Manifest, "refused", Some(FailureKind::NotSerializable)),
    (FailedStep::Payload, "refused", Some(FailureKind::NotSerializable)),
    (FailedStep::Size, overflow.as_str(), None),
  ] {
    for panics in [false, true] {
      let (failed, reports) = encode_system_envelope(Refusal { step, panics, failures: Failures::default() });
      let kind = if panics { kind.map(|_| FailureKind::IllegalState) } else { kind };
      assert_eq!(reports, [(format!("Failed to serialize system message [{name}]. {reason}"), kind)]);
      assert!(failed, "the stage goes on after {reason}");
    }
  }
}

#[test]
fn a_flush_with_its_own_serializer_reaches_every_lane() {
  let mut stream = Pipeline::new(3, Some(Binding::OwnFlush));
  for marker in [Packet::Handshake, Packet::Flush] {
    assert_eq!(stream.send(marker), [(0, marker), (1, marker), (2, marker)]);
  }
  stream.associate();
  assert_eq!(stream.send(Packet::Handshake), [(0, Packet::Handshake)]);
  assert_eq!(stream.send(Packet::Flush).len(), 3);
  assert_eq!(stream.send(Packet::Data(1)).len(), 1);
  stream.assert_returned();
}

#[test]
fn a_control_message_is_never_compressed_whatever_serializer_it_has() {
  assert!(!compresses(Message::new(Flush)));
  assert!(compresses(Message::new(String::from("user"))));
}

#[test]
fn a_rejected_payload_is_reported_before_the_next_frame() {
  let mut stream = Pipeline::new(2, None);
  for from in ["unknown", "pekko://peer@remote:2500"] {
    assert!(stream.send(Packet::BadPayload).is_empty());
    stream.assert_returned();
    let report = format!(
      "Failed to deserialize message from [{from}] with serializer id [71] and manifest [data]. \
       unreadable"
    );
    assert_eq!(stream.take_reports(), [(report, Some(FailureKind::NotSerializable))]);
    assert_eq!(stream.send(Packet::Data(1)).len(), 1);
    assert!(stream.take_reports().is_empty());
    stream.associate();
  }
}

/// `BadMsg` of `MessageLoggingSpec.scala:33-36`: it must not be asked for its text.
struct BadMsg;

impl Display for BadMsg {
  fn fmt(&self, _: &mut Formatter<'_>) -> FmtResult {
    panic!("nobody may ask for this text")
  }
}

/// `MessageLoggingSpec.scala:78-85`.
#[test]
fn encoder_stage_asks_no_text_of_a_sent_message_without_debug_logging() {
  for (asked, level, later) in [
    (true, LogLevel::Info, LogLevel::Info),
    (true, LogLevel::Info, LogLevel::Debug),
    (true, LogLevel::Debug, LogLevel::Info),
    (false, LogLevel::Debug, LogLevel::Debug),
  ] {
    let entries = log_of_sent(Message::with_display(BadMsg), asked, level, later);
    assert_eq!(entries, [""; 0], "log-sent-messages: {asked}, {level:?}, then {later:?}");
  }
}

/// `Codecs.scala:166-171`.
#[test]
fn encoder_stage_logs_a_sent_message_at_debug_level() {
  let entries = log_of_sent(Message::new("hello"), true, LogLevel::Debug, LogLevel::Debug);
  let [entry] = entries.as_slice() else { panic!("one entry: {entries:?}") };
  let (_, text) = entry.split_once(": ").expect("a source");
  assert_eq!(text, "sending remote message [hello] to [Actor[pekko://peer@remote:2500/user/a]] from []");
}
