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

//! Boundary tests of `ByteReader` (`ByteStringParser.scala:185-264`, #1900).

extern crate fraktor_actor;

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::io::{ByteReader, NeedMoreData};

#[test]
fn oversized_take_and_skip_need_more_data_without_moving_the_cursor() {
  let mut reader = ByteReader::new(ByteString::from_string("ab"));
  assert_eq!(reader.read_byte(), Ok(b'a'));
  assert_eq!(reader.take(usize::MAX), Err(NeedMoreData));
  assert_eq!(reader.skip(usize::MAX), Err(NeedMoreData));
  assert_eq!(reader.current_offset(), 1);
  assert_eq!(reader.take(1).unwrap(), ByteString::from_string("b"));
  assert_eq!(reader.take(0).unwrap(), ByteString::empty());
  assert_eq!(reader.skip(0), Ok(()));
}

#[test]
fn zero_terminated_string_is_skipped_across_fragments() {
  let mut builder = ByteString::new_builder();
  for byte in b"xyz\0rest" {
    builder.append(&ByteString::from_array(&[*byte], 0, 1));
  }
  let mut reader = ByteReader::new(builder.result());
  assert_eq!(reader.skip_zero_terminated_string(), Ok(()));
  assert_eq!(reader.current_offset(), 4);
  assert_eq!(reader.take_all(), ByteString::from_string("rest"));
}

#[test]
fn unterminated_string_needs_more_data_and_consumes_what_it_read() {
  let mut reader = ByteReader::new(ByteString::from_string("abc"));
  assert_eq!(reader.skip_zero_terminated_string(), Err(NeedMoreData));
  assert_eq!(reader.current_offset(), 3);
}
