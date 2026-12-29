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

use alloc::vec::Vec;

use super::{
  Crc32,
  GzipHeader::{self, ChecksumMismatch, Complete, NotGzip, Truncated, UnsupportedMethod},
};

const PLAIN: [u8; 10] = [0x1F, 0x8B, 8, 0, 0, 0, 0, 0, 0, 0xFF];

fn header(flags: u8, fields: &[u8]) -> Vec<u8> {
  let mut bytes = PLAIN.to_vec();
  bytes[3] = flags;
  bytes.extend(fields);
  bytes
}

fn with_checksum(mut bytes: Vec<u8>) -> Vec<u8> {
  let checksum = Crc32::EMPTY.update(&bytes).value() as u16;
  bytes.extend(checksum.to_le_bytes());
  bytes
}

#[test]
fn each_optional_field_is_skipped() {
  for (flags, fields) in [
    (0, &[][..]),
    (4, &[0, 0]),
    (4, &[3, 0, 9, 9, 9]),
    (8, b"\0"),
    (8, b"name\0"),
    (16, b"comment\0"),
    (4 | 8 | 16, b"\x01\0\x05name\0comment\0"),
    (0b1110_0001, &[]),
  ] {
    let mut bytes = header(flags, fields);
    let length = bytes.len();
    assert_eq!(GzipHeader::read(&bytes), Complete(length), "{flags} {fields:?}");
    bytes.extend([0, 1, 2]);
    assert_eq!(GzipHeader::read(&bytes), Complete(length), "{flags} {fields:?} before other bytes");
  }
}

#[test]
fn a_header_that_ends_early_is_truncated() {
  let bytes = with_checksum(header(2 | 4 | 8 | 16, b"\x01\0\x05name\0comment\0"));
  assert_eq!(GzipHeader::read(&bytes), Complete(bytes.len()));
  for length in 0..bytes.len() {
    assert_eq!(GzipHeader::read(&bytes[..length]), Truncated, "{length} bytes");
  }
}

#[test]
fn the_length_of_the_extra_field_has_two_bytes() {
  let mut bytes = header(4, &[1, 1]);
  bytes.extend([7; 256]);
  assert_eq!(GzipHeader::read(&bytes), Truncated);
  bytes.push(7);
  assert_eq!(GzipHeader::read(&bytes), Complete(12 + 257));
}

#[test]
fn magic_number_and_method_are_told_before_the_rest_is_there() {
  for (bytes, expected) in [
    (&[0x1E, 0x8B][..], NotGzip),
    (&[0x1F, 0x8A], NotGzip),
    (&[0x1F, 0x8B, 7], UnsupportedMethod),
    (&[0x1E, 0x8B, 7], NotGzip),
    (&[0x1E], Truncated),
  ] {
    assert_eq!(GzipHeader::read(bytes), expected, "{bytes:?}");
  }
}

#[test]
fn the_checksum_covers_every_byte_before_it() {
  let bytes = with_checksum(header(2 | 8, b"name\0"));
  assert_eq!(GzipHeader::read(&bytes), Complete(17));
  for at in [4, 9, 10, 15, 16] {
    let mut damaged = bytes.clone();
    damaged[at] ^= 1;
    assert_eq!(GzipHeader::read(&damaged), ChecksumMismatch, "byte {at}");
  }
}

#[test]
fn only_a_whole_header_with_room_for_a_member_follows() {
  let mut bytes = PLAIN.to_vec();
  bytes.extend([0; 8]);
  assert_eq!(GzipHeader::read_following(&bytes), None);
  bytes.push(0);
  assert_eq!(GzipHeader::read_following(&bytes), Some(10));
  bytes[2] = 7;
  assert_eq!(GzipHeader::read_following(&bytes), None);
  assert_eq!(GzipHeader::read_following(&[]), None);
}
