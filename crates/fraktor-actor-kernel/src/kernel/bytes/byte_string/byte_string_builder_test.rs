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

//! Unit tests for [`ByteStringBuilder`](super::ByteStringBuilder).

use alloc::{vec, vec::Vec};

use super::{ByteString, ByteStringBuilder};

fn bytes(string: &ByteString) -> Vec<u8> {
  string.iterator().collect()
}

#[test]
fn an_empty_builder_results_in_the_empty_byte_string() {
  assert_eq!(ByteStringBuilder::default().result(), ByteString::empty());
}

#[test]
fn add_all_and_append_keep_the_order_they_are_called_in() {
  let mut builder = ByteString::new_builder()
    .add_all(vec![b'a', b'b'])
    .append(&ByteString::from_string("cd"))
    .add_all(vec![b'e'])
    .clone();
  assert_eq!(bytes(&builder.result()), b"abcde");
}

#[test]
fn a_result_can_be_followed_by_more_bytes() {
  let mut builder = ByteString::new_builder();
  builder.add_all(vec![b'a']);

  let first = builder.result();
  assert_eq!(bytes(&first), b"a");

  builder.add_all(vec![b'b']);
  builder.append(&ByteString::from_string("c"));

  assert_eq!(bytes(&first), b"a");
  assert_eq!(bytes(&builder.result()), b"abc");
}

#[test]
fn appending_an_empty_byte_string_changes_nothing() {
  let mut builder = ByteString::new_builder().add_all(vec![b'a']).append(&ByteString::empty()).clone();
  assert_eq!(bytes(&builder.result()), b"a");

  let mut empty = ByteString::new_builder().append(&ByteString::empty()).clone();
  assert_eq!(empty.result(), ByteString::empty());
}

#[test]
fn a_clone_hands_over_its_buffer_exactly_when_the_original_does() {
  // In a 16-byte buffer, 9 bytes fill more than half and the buffer is handed
  // over, 5 do not and are copied; 17 bytes sit in a 32-byte buffer.
  for written in [5_u8, 9, 17] {
    let mut original = ByteString::new_builder();
    for byte in 0..written {
      original.put_byte(byte);
    }
    let mut clone = original.clone();
    assert_eq!(clone.result().is_compact(), original.result().is_compact(), "written={written}");
  }
}
