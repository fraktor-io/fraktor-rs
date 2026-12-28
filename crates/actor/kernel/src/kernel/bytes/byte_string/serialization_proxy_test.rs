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

use alloc::{string::ToString, vec::Vec};

use super::super::{ByteString, SerializationProxyError};

fn lengths(value: &ByteString) -> Vec<usize> {
  value.as_non_empty_byte_slices().map(<[u8]>::len).collect()
}

fn part(bytes: &[u8]) -> ByteString {
  ByteString::from_array(bytes, 0, bytes.len())
}

// The identities of `ByteString.scala:170`, `:527`, `:1049` and `:1071`.
#[test]
fn each_representation_writes_its_own_identity() {
  let two = part(&[1]).concat(&part(&[2, 3]));
  let cases: [(ByteString, &[u8]); 5] = [
    (ByteString::empty(), &[1, 0, 0, 0, 0]),
    (part(&[7, 8]), &[1, 0, 0, 0, 2, 7, 8]),
    (part(&[7, 8, 9]).drop(1), &[0, 0, 0, 0, 2, 8, 9]),
    (two.clone(), &[3, 0, 0, 0, 1, 1, 0, 0, 0, 2, 2, 3]),
    (two.concat(&part(&[4])), &[2, 0, 0, 0, 3, 0, 0, 0, 1, 1, 0, 0, 0, 2, 2, 3, 0, 0, 0, 1, 4]),
  ];
  for (value, expected) in cases {
    let bytes = value.to_serialized_bytes().unwrap();
    assert_eq!(bytes, expected, "{value}");
    let restored = ByteString::from_serialized_bytes(&bytes).unwrap();
    assert_eq!(restored, value);
    assert_eq!(lengths(&restored), lengths(&value), "{value}");
  }
}

#[test]
fn every_cut_of_the_input_is_an_end_of_stream() {
  let value = part(&[1]).concat(&part(&[2, 3])).concat(&part(&[4]));
  let bytes = value.to_serialized_bytes().unwrap();
  for end in 0..bytes.len() {
    assert_eq!(
      ByteString::from_serialized_bytes(&bytes[..end]),
      Err(SerializationProxyError::EndOfStream),
      "the first {end} bytes"
    );
  }
}

#[test]
fn input_that_pekko_rejects_is_an_error() {
  let cases: [(&[u8], SerializationProxyError); 6] = [
    (&[4, 0, 0, 0, 0], SerializationProxyError::InvalidIdentity(4)),
    (&[1, 0xff, 0xff, 0xff, 0xff], SerializationProxyError::NegativeLength(-1)),
    (&[1, 0x7f, 0xff, 0xff, 0xff, 1], SerializationProxyError::EndOfStream),
    (&[2, 0x7f, 0xff, 0xff, 0xff], SerializationProxyError::EndOfStream),
    (&[2, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0], SerializationProxyError::EmptyFirstPart),
    (&[2, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 0], SerializationProxyError::EndOfStream),
  ];
  for (bytes, expected) in cases {
    assert_eq!(ByteString::from_serialized_bytes(bytes), Err(expected), "{bytes:?}");
  }
  assert_eq!(SerializationProxyError::InvalidIdentity(0xff).to_string(), "Invalid serialization id -1");
}

// `ByteStrings.apply(Vector, Int)` (`ByteString.scala:950-962`) and
// `ByteString2.apply` (`:1085-1101`) leave empty parts out.
#[test]
fn input_with_few_or_empty_parts_reads_as_the_simpler_form() {
  let cases: [(&[u8], &[usize]); 7] = [
    (&[0, 0, 0, 0, 0], &[]),
    (&[2, 0xff, 0xff, 0xff, 0xff], &[]),
    (&[2, 0, 0, 0, 0], &[]),
    (&[2, 0, 0, 0, 1, 0, 0, 0, 1, 9], &[1]),
    (&[2, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 1, 9], &[1]),
    (&[3, 0, 0, 0, 1, 9, 0, 0, 0, 0], &[1]),
    (&[1, 0, 0, 0, 1, 9, 5, 5], &[1]),
  ];
  for (bytes, expected) in cases {
    assert_eq!(lengths(&ByteString::from_serialized_bytes(bytes).unwrap()), expected, "{bytes:?}");
  }
}
