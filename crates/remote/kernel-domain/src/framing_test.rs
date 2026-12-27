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

use super::{FrameBodyPart, FrameLength, FrameLengthError, FrameLimits, StreamId, TcpMagic, TlsRecordPart};

#[test]
fn connection_header_is_magic_then_stream() {
  // Pekko v2.0.0 TcpFraming.scala:38-60 writes the magic followed by one stream byte.
  for (magic, stream, expected) in [
    (TcpMagic::DEFAULT, StreamId::Control, *b"PEKK\x01"),
    (TcpMagic::DEFAULT, StreamId::Ordinary, *b"PEKK\x02"),
    (TcpMagic::LEGACY, StreamId::Large, *b"AKKA\x03"),
  ] {
    assert_eq!(magic.connection_header(stream), expected);
  }
}

#[test]
fn magic_is_accepted_only_when_configured() {
  let custom = TcpMagic::new(*b"TEST");
  assert!(TcpMagic::DEFAULT.is_accepted_by(&[TcpMagic::DEFAULT, TcpMagic::LEGACY]));
  assert!(TcpMagic::LEGACY.is_accepted_by(&[TcpMagic::DEFAULT, TcpMagic::LEGACY]));
  assert!(custom.is_accepted_by(&[custom, TcpMagic::LEGACY]));
  assert!(!TcpMagic::new(*b"WRON").is_accepted_by(&[TcpMagic::DEFAULT, TcpMagic::LEGACY]));
  assert!(!TcpMagic::DEFAULT.is_accepted_by(&[]));
}

#[test]
fn a_setting_takes_its_first_four_bytes_and_shorter_settings_are_rejected() {
  assert_eq!(TcpMagic::from_setting(b"PEKK"), Some(TcpMagic::DEFAULT));
  assert_eq!(TcpMagic::from_setting(b"AKKAX"), Some(TcpMagic::LEGACY));
  assert_eq!(TcpMagic::from_setting("ÄÖ".as_bytes()), Some(TcpMagic::new(*b"\xc3\x84\xc3\x96")));
  assert_eq!(TcpMagic::from_setting(b"PEK"), None);
  assert_eq!(TcpMagic::from_setting(b""), None);
}

#[test]
fn only_the_first_occurrence_of_a_magic_is_kept() {
  let values = [TcpMagic::DEFAULT, TcpMagic::LEGACY, TcpMagic::DEFAULT, TcpMagic::new(*b"TEST")];
  assert!(TcpMagic::is_first_occurrence(&values, 0));
  assert!(TcpMagic::is_first_occurrence(&values, 1));
  assert!(!TcpMagic::is_first_occurrence(&values, 2));
  assert!(TcpMagic::is_first_occurrence(&values, 3));
  assert!(!TcpMagic::is_first_occurrence(&values, 4));
  assert!(!TcpMagic::is_first_occurrence(&[], 0));
}

#[test]
fn stream_bytes_round_trip_and_unknown_streams_are_rejected() {
  for stream in [StreamId::Control, StreamId::Ordinary, StreamId::Large] {
    assert_eq!(StreamId::from_byte(stream.to_byte()), Some(stream));
  }
  assert_eq!(StreamId::from_byte(0), None);
  assert_eq!(StreamId::from_byte(4), None);
}

#[test]
fn large_limit_applies_only_to_the_large_stream() {
  let limits = FrameLimits::DEFAULT;
  assert_eq!(limits.limit_for(StreamId::Control), 262_144);
  assert_eq!(limits.limit_for(StreamId::Ordinary), 262_144);
  assert_eq!(limits.limit_for(StreamId::Large), 2_097_152);
}

#[test]
fn envelope_capacity_includes_the_boundary_and_stays_rejected() {
  let room = FrameLimits::remaining_after(Some(37), 35);
  assert_eq!(room, Some(2));
  assert_eq!(FrameLimits::remaining_after(room, 2), Some(0));
  assert_eq!(FrameLimits::remaining_after(Some(0), 0), Some(0));
  let rejected = FrameLimits::remaining_after(room, 3);
  assert_eq!(rejected, None);
  assert_eq!(FrameLimits::remaining_after(rejected, 0), None);
  assert_eq!(FrameLimits::remaining_after(Some(usize::MAX), usize::MAX), Some(0));
}

#[test]
fn frame_lengths_are_range_checked() {
  assert_eq!(FrameLength::decode([0, 0, 0, 0], 10).map(FrameLength::value), Ok(0));
  assert_eq!(FrameLength::decode([5, 0, 0, 0], 10).map(FrameLength::value), Ok(5));
  assert_eq!(FrameLength::decode([0, 0, 4, 0], 262_144).map(FrameLength::value), Ok(262_144));
  assert_eq!(FrameLength::decode([1, 0, 4, 0], 262_144), Err(FrameLengthError::TooLarge));
  assert_eq!(FrameLength::decode([255, 255, 255, 255], u32::MAX), Err(FrameLengthError::Negative));
  assert_eq!(FrameLength::decode([255, 255, 255, 127], u32::MAX).map(FrameLength::value), Ok(i32::MAX as u32));
}

#[test]
fn frame_header_round_trips() {
  for value in [0_u32, 1, 255, 256, 262_144, 0x0102_0304, i32::MAX as u32] {
    assert_eq!(FrameLength::encode_header(value), value.to_le_bytes());
    let decoded = FrameLength::decode(FrameLength::encode_header(value), u32::MAX).map(FrameLength::value);
    assert_eq!(decoded, Ok(value));
  }
}

#[test]
fn a_tls_record_ends_where_its_header_says() {
  // Pekko v2.0.0 TlsEngineHelpers.scala:69-84: five header bytes and a big-endian length.
  let next =
    |left, length, available| TlsRecordPart::next(left, length, available).map(|part| (part.taken(), part.left()));
  assert_eq!(next(0, None, 4), None);
  assert_eq!(next(0, Some([0, 0]), 9), Some((5, 0)));
  assert_eq!(next(0, Some([1, 2]), 100), Some((100, 163)));
  assert_eq!(next(163, None, 3), Some((3, 160)));
  assert_eq!(next(160, Some([9, 9]), 200), Some((160, 0)));
  assert_eq!(next(0, Some([255, 255]), usize::MAX), Some((65_540, 0)));
}

#[test]
fn the_buffer_of_a_body_doubles_up_to_the_frame() {
  let next = |declared, buffered, capacity, available| {
    let part = FrameBodyPart::next(declared, buffered, capacity, available);
    (part.taken(), part.capacity())
  };
  assert_eq!(next(0, 0, 0, 9), (0, 0));
  assert_eq!(next(1000, 0, 0, 0), (0, 0), "a declared length alone allocates nothing");
  assert_eq!(next(1000, 0, 0, 300), (300, 300));
  assert_eq!(next(1000, 300, 300, 1), (1, 600));
  assert_eq!(next(1000, 300, 300, 500), (500, 800));
  assert_eq!(next(1000, 600, 600, 1), (1, 1000));
  assert_eq!(next(1000, 900, 1000, 300), (100, 1000));
  assert_eq!(next(7, 3, 3, 1), (1, 6), "half of an odd length");
  assert_eq!(next(7, 4, 4, 1), (1, 7));
  assert_eq!(next(3, 0, 64, 9), (3, 64), "a larger buffer is kept");
  assert_eq!(next(3, 5, 4, 9), (0, 5));
  let half = usize::MAX / 2;
  assert_eq!(next(usize::MAX, half, half, 1), (1, usize::MAX - 1));
  assert_eq!(next(usize::MAX, half + 1, half + 1, 1), (1, usize::MAX));
  assert_eq!(next(usize::MAX, 0, 0, usize::MAX), (usize::MAX, usize::MAX));
}
