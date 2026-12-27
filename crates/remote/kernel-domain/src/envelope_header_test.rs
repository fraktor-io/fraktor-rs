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

use super::{
  ControlManifest, EnvelopeHeaderError, FixedHeader, HeaderTag, KeySet, LeWord, ProtoField, ProtoKey, Varint, WireType,
};

fn example() -> FixedHeader {
  FixedHeader {
    version: 0,
    flags: 0,
    actor_ref_table_version: 127,
    manifest_table_version: 255,
    origin_uid: 578_437_695_752_307_201,
    serializer: 258,
    sender_tag: HeaderTag::compressed(7),
    recipient_tag: 28,
    manifest_tag: 33,
  }
}

#[test]
fn fixed_header_layout_matches_the_wire() {
  // Pekko v2.0.0 EnvelopeBufferPool.scala:45-46,102-114,427-435,449-465 defines these offsets.
  let encoded = example().encode();
  assert_eq!(encoded, [0, 0, 127, 255, 1, 2, 3, 4, 5, 6, 7, 8, 2, 1, 0, 0, 7, 0, 0, 255, 28, 0, 0, 0, 33, 0, 0, 0]);
  assert_eq!(FixedHeader::decode(&encoded), Ok(example()));
}

#[test]
fn short_or_newer_headers_are_rejected() {
  let encoded = example().encode();
  assert_eq!(FixedHeader::decode(&encoded[..27]), Err(EnvelopeHeaderError::TooShort));
  let newer = FixedHeader { version: 1, ..example() }.encode();
  assert_eq!(FixedHeader::decode(&newer), Err(EnvelopeHeaderError::UnsupportedVersion));
  let negative = FixedHeader { version: 200, ..example() };
  assert_eq!(FixedHeader::decode(&negative.encode()), Ok(negative));
}

#[test]
fn tags_and_words() {
  assert!(HeaderTag::is_compressed(HeaderTag::compressed(65_535)));
  assert_eq!(HeaderTag::compressed_index(HeaderTag::compressed(8)), 8);
  assert!(!HeaderTag::is_compressed(28));
  for value in [0, 1, 0x1234_5678, u32::MAX] {
    assert_eq!(LeWord::decode(LeWord::encode(value)), value);
    assert_eq!(LeWord::encode(value), value.to_le_bytes());
  }
  assert!(FixedHeader { flags: 1, ..example() }.has_metadata());
}

#[test]
fn varints_round_trip_and_reject_malformed_input() {
  let mut out = [0_u8; 10];
  for value in [0_u64, 1, 127, 128, 300, u32::MAX as u64, u64::MAX] {
    let width = Varint::encode(value, &mut out);
    assert_eq!(Varint::decode(&out[..width], 0).map(|read| (read.value, read.next)), Some((value, width)));
  }
  assert_eq!(Varint::decode(&[0x80], 0), None);
  assert_eq!(Varint::decode(&[0xff; 10], 0), None);
}

#[test]
fn varint_tenth_byte_keeps_only_the_last_value_bit() {
  let mut bytes = [0xff; 10];
  for (last, value) in [(0, u64::MAX >> 1), (1, u64::MAX), (2, u64::MAX >> 1), (3, u64::MAX)] {
    bytes[9] = last;
    assert_eq!(Varint::decode(&bytes, 0).map(|read| (read.value, read.next)), Some((value, bytes.len())));
  }
}

#[test]
fn protobuf_tags_and_lengths_use_32_bits_while_values_keep_64_bits() {
  for (tag_high, length_high, uid_high) in [(0, 0, 0), (1, 1, 1), (2, 7, 3), (7, 2, 6)] {
    let message = [
      0x8a,
      0x80,
      0x80,
      0x80,
      tag_high << 4,
      0x81,
      0x80,
      0x80,
      0x80,
      length_high << 4,
      b'x',
      16,
      0x81,
      0x80,
      0x80,
      0x80,
      uid_high << 4,
    ];
    let literal = ProtoField::read(&message, 0).expect("tag 10 and length 1");
    assert_eq!(
      (literal.key.raw(), literal.value, &message[literal.value_start..literal.value_end]),
      (10, 1, &b"x"[..])
    );
    let uid = ProtoField::read(&message, literal.value_end).expect("uint64 field");
    assert_eq!((uid.key.raw(), uid.value, uid.value_end), (16, (u64::from(uid_high) << 32) + 1, message.len()));
  }
  assert_eq!(ProtoField::read(&[10, 0x80, 0x80, 0x80, 0x80, 8], 0), None);
  assert_eq!(ProtoField::read(&[0x80, 0x80, 0x80, 0x80, 0x10, 0], 0), None);
}

#[test]
fn fields_and_required_keys() {
  let message = [10, 3, b'a', b'b', b'c', 16, 150, 1];
  let address = ProtoField::read(&message, 0).expect("address field");
  assert_eq!((address.key.field(), address.value_start, address.value_end), (1, 2, 5));
  let uid = ProtoField::read(&message, address.value_end).expect("uid field");
  assert_eq!((uid.key.wire_type(), uid.value, uid.value_end), (WireType::Varint, 150, 8));
  assert_eq!(ProtoField::read(&[10, 5, 1], 0), None);
  assert_eq!(ProtoField::read(&[0, 0], 0), None);
  let keys = KeySet::EMPTY.with(address.key).with(uid.key);
  assert!(keys.contains_all(KeySet::UNIQUE_ADDRESS));
  assert!(!KeySet::EMPTY.with(address.key).contains_all(KeySet::UNIQUE_ADDRESS));
  assert_eq!(ProtoKey::new(1, WireType::LengthDelimited).map(ProtoKey::raw), Some(10));
  for byte in *b"adefghijkl" {
    assert_eq!(ControlManifest::from_byte(byte).map(ControlManifest::to_byte), Some(byte));
  }
  assert!(ControlManifest::HandshakeReq.has_destination());
  assert!(!ControlManifest::Quarantined.has_destination());
  assert!(ControlManifest::Quarantined.has_unique_destination());
  assert!(!ControlManifest::HandshakeReq.has_unique_destination());
  assert_eq!(ControlManifest::SystemMessageEnvelope.sender_field(), 5);
  assert_eq!(ControlManifest::SystemMessageDeliveryNack.sender_field(), 2);
  assert_eq!(ControlManifest::HandshakeReq.sender_field(), 1);
}

#[test]
fn unknown_groups_are_skipped_as_protobuf_java_skips_them() {
  // Field 5 as a group holding a varint and a nested group of field 6, then field 1.
  let message = [43, 8, 1, 51, 52, 44, 10, 1, b'a'];
  let group = ProtoField::read(&message, 0).expect("a matched group is skipped");
  assert_eq!((group.key.field(), group.key.wire_type(), group.value_end), (5, WireType::StartGroup, 6));
  let next = ProtoField::read(&message, group.value_end).expect("the field after the group");
  assert_eq!((next.key.field(), next.value_start, next.value_end), (1, 8, 9));
  let mut deep = [43_u8; ProtoField::MAX_GROUP_DEPTH + 1].to_vec();
  deep.extend([44_u8; ProtoField::MAX_GROUP_DEPTH + 1]);
  let rejected: [(&[u8], &str); 6] = [
    (&[43, 52], "an end-group of another field"),
    (&[44], "a lone end-group"),
    (&[43, 8, 1], "an unclosed group"),
    (&[14, 0], "wire type 6"),
    (&[15, 0], "wire type 7"),
    (&deep, "deeper than the recursion limit"),
  ];
  for (bytes, case) in rejected {
    assert_eq!(ProtoField::read(bytes, 0), None, "{case}");
  }
  let mut limit = [43_u8; ProtoField::MAX_GROUP_DEPTH].to_vec();
  limit.extend([44_u8; ProtoField::MAX_GROUP_DEPTH]);
  assert_eq!(ProtoField::read(&limit, 0).map(|field| field.value_end), Some(limit.len()));
}
