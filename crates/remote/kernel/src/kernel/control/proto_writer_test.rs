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

use alloc::{vec, vec::Vec};

use super::ProtoWriter;

/// `nested` writes the bytes of `bytes` at both ends of each width of the length.
#[test]
fn a_nested_message_has_the_bytes_of_a_copied_one() {
  for length in [0, 1, 127, 128, 16_383, 16_384] {
    let content: Vec<u8> = (0..length).map(|at| (at % 251) as u8).collect();
    let mut inner = ProtoWriter::new();
    inner.bytes::<1>(&content);
    inner.varint::<2>(300);
    let mut copied = ProtoWriter::new();
    copied.varint::<1>(7);
    copied.bytes::<5>(&inner.finish());
    copied.varint::<3>(1);

    let mut nested = ProtoWriter::new();
    nested.varint::<1>(7);
    nested.nested::<5>(|writer| {
      writer.nested::<1>(|innermost| innermost.bytes.extend_from_slice(&content));
      writer.varint::<2>(300);
    });
    nested.varint::<3>(1);

    assert_eq!(nested.finish(), copied.finish(), "{length} bytes");
  }
}

#[test]
fn an_empty_nested_message_is_written_with_its_length() {
  let mut writer = ProtoWriter::new();
  writer.nested::<2>(|_| {});
  assert_eq!(writer.finish(), vec![0x12, 0]);
}
