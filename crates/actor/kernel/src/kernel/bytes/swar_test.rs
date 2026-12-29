// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Copyright 2024 The Netty Project
//
// The Netty Project licenses this file to you under the Apache License,
// version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/scala/org/apache/pekko/util/SWARUtilSpec.scala
//
// The original's eighteen cases under "SWARUtil must" are kept as one test
// each, in the original order and with the original name as a comment.
//
// The original names a second set of functions, `getLongBEWithoutMethodHandle`
// and so on, for a JVM without `MethodHandles.byteArrayViewVarHandle`. Here the
// functions named after a byte order, such as `get_long_be`, take their place.

use crate::kernel::bytes::byte_iterator::ByteOrder::{BigEndian, LittleEndian};

use super::{
  get_int, get_int_be, get_int_le, get_long, get_long_be, get_long_le, get_short, get_short_be, get_short_le, put_int,
  put_int_be, put_int_le, put_long, put_long_be, put_long_le, put_short, put_short_be, put_short_le,
};

const TEST_DATA: [u8; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];

// "getLong"
#[test]
fn swar_util_get_long() {
  assert_eq!(get_long(&TEST_DATA, 0, BigEndian), 0x0001_0203_0405_0607);
  assert_eq!(get_long(&TEST_DATA, 0, LittleEndian), 0x0706_0504_0302_0100);
  assert_eq!(get_long_be(&TEST_DATA, 0), 0x0001_0203_0405_0607);
  assert_eq!(get_long_le(&TEST_DATA, 0), 0x0706_0504_0302_0100);
  assert_eq!(get_long(&TEST_DATA, 8, BigEndian), 0x0809_0A0B_0C0D_0E0F);
  assert_eq!(get_long(&TEST_DATA, 8, LittleEndian), 0x0F0E_0D0C_0B0A_0908);
  assert_eq!(get_long_be(&TEST_DATA, 8), 0x0809_0A0B_0C0D_0E0F);
  assert_eq!(get_long_le(&TEST_DATA, 8), 0x0F0E_0D0C_0B0A_0908);
}

// "getInt"
#[test]
fn swar_util_get_int() {
  assert_eq!(get_int(&TEST_DATA, 0, BigEndian), 0x0001_0203);
  assert_eq!(get_int(&TEST_DATA, 0, LittleEndian), 0x0302_0100);
  assert_eq!(get_int_be(&TEST_DATA, 0), 0x0001_0203);
  assert_eq!(get_int_le(&TEST_DATA, 0), 0x0302_0100);
  assert_eq!(get_int(&TEST_DATA, 4, BigEndian), 0x0405_0607);
  assert_eq!(get_int(&TEST_DATA, 4, LittleEndian), 0x0706_0504);
  assert_eq!(get_int_be(&TEST_DATA, 4), 0x0405_0607);
  assert_eq!(get_int_le(&TEST_DATA, 4), 0x0706_0504);
}

// "getShort"
#[test]
fn swar_util_get_short() {
  assert_eq!(get_short(&TEST_DATA, 0, BigEndian), 0x0001);
  assert_eq!(get_short(&TEST_DATA, 0, LittleEndian), 0x0100);
  assert_eq!(get_short_be(&TEST_DATA, 0), 0x0001);
  assert_eq!(get_short_le(&TEST_DATA, 0), 0x0100);
  assert_eq!(get_short(&TEST_DATA, 2, BigEndian), 0x0203);
  assert_eq!(get_short(&TEST_DATA, 2, LittleEndian), 0x0302);
  assert_eq!(get_short_be(&TEST_DATA, 2), 0x0203);
  assert_eq!(get_short_le(&TEST_DATA, 2), 0x0302);
}

// "putInt"
#[test]
fn swar_util_put_int() {
  let mut arr = [0; 8];

  put_int(&mut arr, 0, 0x0001_0203, BigEndian);
  assert_eq!(arr[..4], [0x00, 0x01, 0x02, 0x03]);
  put_int(&mut arr, 4, 0x0405_0607, BigEndian);
  assert_eq!(arr[4..], [0x04, 0x05, 0x06, 0x07]);

  put_int(&mut arr, 0, 0x0001_0203, LittleEndian);
  assert_eq!(arr[..4], [0x03, 0x02, 0x01, 0x00]);
  put_int(&mut arr, 4, 0x0405_0607, LittleEndian);
  assert_eq!(arr[4..], [0x07, 0x06, 0x05, 0x04]);

  // All-zero pattern.
  put_int(&mut arr, 0, 0, BigEndian);
  assert_eq!(arr[..4], [0x00; 4]);
  put_int(&mut arr, 0, 0, LittleEndian);
  assert_eq!(arr[..4], [0x00; 4]);

  // All-ones pattern.
  put_int(&mut arr, 0, -1, BigEndian);
  assert_eq!(arr[..4], [0xFF; 4]);
  put_int(&mut arr, 0, -1, LittleEndian);
  assert_eq!(arr[..4], [0xFF; 4]);
}

// "putIntBEWithoutMethodHandle"
#[test]
fn swar_util_put_int_be_without_method_handle() {
  let mut arr = [0; 8];

  put_int_be(&mut arr, 0, 0x0001_0203);
  assert_eq!(arr[..4], [0x00, 0x01, 0x02, 0x03]);
  put_int_be(&mut arr, 4, 0x0405_0607);
  assert_eq!(arr[4..], [0x04, 0x05, 0x06, 0x07]);

  // Round trip.
  put_int_be(&mut arr, 0, i32::MAX);
  assert_eq!(get_int_be(&arr, 0), i32::MAX);
  put_int_be(&mut arr, 0, i32::MIN);
  assert_eq!(get_int_be(&arr, 0), i32::MIN);
}

// "putIntLEWithoutMethodHandle"
#[test]
fn swar_util_put_int_le_without_method_handle() {
  let mut arr = [0; 8];

  put_int_le(&mut arr, 0, 0x0001_0203);
  assert_eq!(arr[..4], [0x03, 0x02, 0x01, 0x00]);
  put_int_le(&mut arr, 4, 0x0405_0607);
  assert_eq!(arr[4..], [0x07, 0x06, 0x05, 0x04]);

  // Round trip.
  put_int_le(&mut arr, 0, i32::MAX);
  assert_eq!(get_int_le(&arr, 0), i32::MAX);
  put_int_le(&mut arr, 0, i32::MIN);
  assert_eq!(get_int_le(&arr, 0), i32::MIN);
}

// "putLong"
#[test]
fn swar_util_put_long() {
  let mut arr = [0; 16];

  put_long(&mut arr, 0, 0x0001_0203_0405_0607, BigEndian);
  assert_eq!(arr[..8], [0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07]);
  put_long(&mut arr, 8, 0x0809_0A0B_0C0D_0E0F, BigEndian);
  assert_eq!(arr[8..], [0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F]);

  put_long(&mut arr, 0, 0x0001_0203_0405_0607, LittleEndian);
  assert_eq!(arr[..8], [0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01, 0x00]);
  put_long(&mut arr, 8, 0x0809_0A0B_0C0D_0E0F, LittleEndian);
  assert_eq!(arr[8..], [0x0F, 0x0E, 0x0D, 0x0C, 0x0B, 0x0A, 0x09, 0x08]);

  // All-zero pattern.
  put_long(&mut arr, 0, 0, BigEndian);
  assert_eq!(arr[..8], [0x00; 8]);
  put_long(&mut arr, 0, 0, LittleEndian);
  assert_eq!(arr[..8], [0x00; 8]);

  // All-ones pattern.
  put_long(&mut arr, 0, -1, BigEndian);
  assert_eq!(arr[..8], [0xFF; 8]);
  put_long(&mut arr, 0, -1, LittleEndian);
  assert_eq!(arr[..8], [0xFF; 8]);
}

// "putLongBEWithoutMethodHandle"
#[test]
fn swar_util_put_long_be_without_method_handle() {
  let mut arr = [0; 16];

  put_long_be(&mut arr, 0, 0x0001_0203_0405_0607);
  assert_eq!(arr[..8], [0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07]);
  put_long_be(&mut arr, 8, 0x0809_0A0B_0C0D_0E0F);
  assert_eq!(arr[8..], [0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F]);

  // Round trip.
  put_long_be(&mut arr, 0, i64::MAX);
  assert_eq!(get_long_be(&arr, 0), i64::MAX);
  put_long_be(&mut arr, 0, i64::MIN);
  assert_eq!(get_long_be(&arr, 0), i64::MIN);
}

// "putLongLEWithoutMethodHandle"
#[test]
fn swar_util_put_long_le_without_method_handle() {
  let mut arr = [0; 16];

  put_long_le(&mut arr, 0, 0x0001_0203_0405_0607);
  assert_eq!(arr[..8], [0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01, 0x00]);
  put_long_le(&mut arr, 8, 0x0809_0A0B_0C0D_0E0F);
  assert_eq!(arr[8..], [0x0F, 0x0E, 0x0D, 0x0C, 0x0B, 0x0A, 0x09, 0x08]);

  // Round trip.
  put_long_le(&mut arr, 0, i64::MAX);
  assert_eq!(get_long_le(&arr, 0), i64::MAX);
  put_long_le(&mut arr, 0, i64::MIN);
  assert_eq!(get_long_le(&arr, 0), i64::MIN);
}

// "putInt and getInt are inverses"
#[test]
fn swar_util_put_int_and_get_int_are_inverses() {
  let mut arr = [0; 4];
  for value in [0, 1, -1, i32::MAX, i32::MIN, 0x1234_5678] {
    put_int(&mut arr, 0, value, BigEndian);
    assert_eq!(get_int(&arr, 0, BigEndian), value);
    put_int(&mut arr, 0, value, LittleEndian);
    assert_eq!(get_int(&arr, 0, LittleEndian), value);
  }
}

// "putLong and getLong are inverses"
#[test]
fn swar_util_put_long_and_get_long_are_inverses() {
  let mut arr = [0; 8];
  for value in [0, 1, -1, i64::MAX, i64::MIN, 0x1234_5678_9ABC_DEF0] {
    put_long(&mut arr, 0, value, BigEndian);
    assert_eq!(get_long(&arr, 0, BigEndian), value);
    put_long(&mut arr, 0, value, LittleEndian);
    assert_eq!(get_long(&arr, 0, LittleEndian), value);
  }
}

// "putInt writes at correct offset"
#[test]
fn swar_util_put_int_writes_at_correct_offset() {
  let mut arr = [0; 6];
  put_int(&mut arr, 1, 0x0102_0304, BigEndian);
  assert_eq!(arr, [0x00, 0x01, 0x02, 0x03, 0x04, 0x00]);
}

// "putLong writes at correct offset"
#[test]
fn swar_util_put_long_writes_at_correct_offset() {
  let mut arr = [0; 10];
  put_long(&mut arr, 1, 0x0102_0304_0506_0708, BigEndian);
  assert_eq!(arr, [0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x00]);
}

// "putShort"
#[test]
fn swar_util_put_short() {
  let mut arr = [0; 4];

  put_short(&mut arr, 0, 0x0102, BigEndian);
  assert_eq!(arr[..2], [0x01, 0x02]);
  put_short(&mut arr, 2, 0x0304, BigEndian);
  assert_eq!(arr[2..], [0x03, 0x04]);

  put_short(&mut arr, 0, 0x0102, LittleEndian);
  assert_eq!(arr[..2], [0x02, 0x01]);
  put_short(&mut arr, 2, 0x0304, LittleEndian);
  assert_eq!(arr[2..], [0x04, 0x03]);
}

// "putShortBEWithoutMethodHandle"
#[test]
fn swar_util_put_short_be_without_method_handle() {
  let mut arr = [0; 4];

  put_short_be(&mut arr, 0, 0x0102);
  assert_eq!(arr[..2], [0x01, 0x02]);
  put_short_be(&mut arr, 2, 0x0304);
  assert_eq!(arr[2..], [0x03, 0x04]);

  // Round trip.
  put_short_be(&mut arr, 0, i32::from(i16::MAX));
  assert_eq!(get_short_be(&arr, 0), i16::MAX);
  put_short_be(&mut arr, 0, i32::from(i16::MIN));
  assert_eq!(get_short_be(&arr, 0), i16::MIN);
}

// "putShortLEWithoutMethodHandle"
#[test]
fn swar_util_put_short_le_without_method_handle() {
  let mut arr = [0; 4];

  put_short_le(&mut arr, 0, 0x0102);
  assert_eq!(arr[..2], [0x02, 0x01]);
  put_short_le(&mut arr, 2, 0x0304);
  assert_eq!(arr[2..], [0x04, 0x03]);

  // Round trip.
  put_short_le(&mut arr, 0, i32::from(i16::MAX));
  assert_eq!(get_short_le(&arr, 0), i16::MAX);
  put_short_le(&mut arr, 0, i32::from(i16::MIN));
  assert_eq!(get_short_le(&arr, 0), i16::MIN);
}

// "putShort and getShort are inverses"
#[test]
fn swar_util_put_short_and_get_short_are_inverses() {
  let mut arr = [0; 2];
  for value in [0, 1, -1, i16::MAX, i16::MIN, 0x0102] {
    put_short(&mut arr, 0, i32::from(value), BigEndian);
    assert_eq!(get_short(&arr, 0, BigEndian), value);
    put_short(&mut arr, 0, i32::from(value), LittleEndian);
    assert_eq!(get_short(&arr, 0, LittleEndian), value);
  }
}

// "putShort writes at correct offset"
#[test]
fn swar_util_put_short_writes_at_correct_offset() {
  let mut arr = [0; 4];
  put_short(&mut arr, 1, 0x0102, BigEndian);
  assert_eq!(arr, [0x00, 0x01, 0x02, 0x00]);
}
