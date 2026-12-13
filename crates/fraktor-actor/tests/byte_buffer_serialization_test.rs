// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use fraktor_actor_kernel::kernel::{
  bytes::{byte_iterator::ByteOrder, ByteBuffer, ByteBufferError},
  message::Message,
  serialization::{
    ByteArraySerializer, ByteBufferSerializer, SerializationError, SerializationErrorKind, SerializerId,
  },
};

#[test]
fn cursor_and_wire_bytes_agree_for_each_byte_order() {
  for value in (-255_i32..=255).chain([i32::MIN, i32::MAX, 0x0123_4567]) {
    for order in [ByteOrder::BigEndian, ByteOrder::LittleEndian] {
      check_wire_bytes(value, order);
    }
  }
}

fn check_wire_bytes(value: i32, order: ByteOrder) {
  let long = (i64::from(value) << 35) | 0x0102_0304;
  let wide = match order {
    | ByteOrder::BigEndian => long.to_be_bytes(),
    | ByteOrder::LittleEndian => long.to_le_bytes(),
  };
  let short = match order {
    | ByteOrder::BigEndian => value.to_be_bytes(),
    | ByteOrder::LittleEndian => value.to_le_bytes(),
  };
  let mut expected = Vec::from([0xA5]);
  expected.extend_from_slice(&short);
  expected.extend_from_slice(&wide);
  let mut buffer = ByteBuffer::allocate(expected.len() + 1).with_order(order);
  buffer.put_u8(0xA5).unwrap();
  buffer.put_i32(value).unwrap();
  buffer.put_i64(long).unwrap();
  assert_eq!(buffer.position(), expected.len());
  buffer.flip();
  assert_eq!(buffer.get_u8().unwrap(), 0xA5);
  assert_eq!(buffer.get_i32().unwrap(), value);
  assert_eq!(buffer.get_i64().unwrap(), long);
  assert_eq!(buffer.remaining(), 0);
  buffer.rewind();
  assert_eq!(buffer.take_remaining(), expected);
}

#[test]
fn out_of_bounds_operations_do_not_move_the_cursor() {
  for capacity in 0..32 {
    let mut buffer = ByteBuffer::allocate(capacity);
    buffer.put_slice(&vec![7; capacity]).unwrap();
    let overflow = buffer.put_u8(8).unwrap_err();
    assert_eq!(overflow, ByteBufferError::Overflow);
    let serializer_error =
      ByteArraySerializer::new(SerializerId::BYTES).to_binary_into(&Message::new(vec![8_u8]), &mut buffer).unwrap_err();
    assert_eq!(serializer_error.kind(), SerializationErrorKind::BufferOverflow);
    assert_eq!(serializer_error.message(), "byte buffer overflow");
    assert_eq!(buffer.position(), capacity);
    buffer.flip();
    assert_eq!(buffer.take_remaining(), vec![7; capacity]);
    let underflow = buffer.get_u8().unwrap_err();
    assert_eq!(underflow, ByteBufferError::Underflow);
    let serializer_error = SerializationError::from(underflow);
    assert_eq!(serializer_error.kind(), SerializationErrorKind::BufferUnderflow);
    assert_eq!(serializer_error.message(), "byte buffer underflow");
    assert_eq!(buffer.position(), capacity);
    buffer.clear();
    assert_eq!(buffer.remaining(), capacity);
    assert_eq!(buffer.position(), 0);
  }
}

#[test]
fn wire_format_check_distinguishes_the_opposite_byte_order() {
  let mut buffer = ByteBuffer::allocate(4).with_order(ByteOrder::LittleEndian);
  let distinct = 0x0123_4567_i32;
  buffer.put_i32(distinct).unwrap();
  buffer.flip();
  assert_ne!(buffer.take_remaining(), distinct.to_be_bytes());
}
