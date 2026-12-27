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
use std::panic::{catch_unwind, AssertUnwindSafe};
use support::{Packet, Pipeline};

#[test]
fn initial_handshake_and_flush_repeat_in_lane_order() {
  let mut stream = Pipeline::new(3);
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
  let mut stream = Pipeline::new(3);
  stream.associate();
  assert_eq!(stream.send(Packet::Handshake), vec![(0, Packet::Handshake)]);
  assert_eq!(stream.send(Packet::Flush).len(), 3);
  stream.clear_association();
  assert_eq!(stream.send(Packet::Handshake).len(), 3);
  stream.assert_returned();
}

#[test]
fn failed_frames_release_the_buffer_and_resume() {
  let mut stream = Pipeline::new(2);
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
  let mut stream = Pipeline::new(3);
  let frame = stream.encode(Packet::Flush).unwrap();
  stream.cancel_flush(frame);
  stream.assert_returned();
}

#[test]
fn serializer_and_deserializer_unwind_return_their_buffers() {
  for n in [254, 255] {
    let mut stream = Pipeline::new(2);
    let outcome = catch_unwind(AssertUnwindSafe(|| stream.send(Packet::Data(n))));
    assert!(outcome.is_err() || outcome.unwrap().is_empty());
    stream.assert_returned();
    let events = stream.events.lock().unwrap();
    assert_eq!(events.as_slice(), if n == 254 { &["write"][..] } else { &["write", "sent"][..] });
  }
}

#[test]
fn sampled_headers_compress_and_resolve_before_lane_deserialization() {
  let mut stream = Pipeline::new(2);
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
