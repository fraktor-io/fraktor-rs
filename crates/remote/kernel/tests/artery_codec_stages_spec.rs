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
  pub(super) use codec_pipeline::{Packet, Pipeline};
  mod serializing_system;
}
use fraktor_remote_kernel::kernel::envelope::{EnvelopeHeader, HeaderRef};
use fraktor_remote_kernel_domain::artery_codec_stage::partition_inbound_lane;
use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  time::Duration,
};
use support::{Packet, Pipeline};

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

#[test]
fn serializer_and_deserializer_unwind_return_their_buffers() {
  for n in [254, 255] {
    let mut stream = Pipeline::new(2, None);
    let outcome = catch_unwind(AssertUnwindSafe(|| stream.send(Packet::Data(n))));
    assert!(outcome.is_err() || outcome.unwrap().is_empty());
    stream.assert_returned();
    let events = stream.events.lock().unwrap();
    assert_eq!(events.as_slice(), if n == 254 { &["write"][..] } else { &["write", "sent"][..] });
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
  let mut stream = Pipeline::new(3, Some(42));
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
