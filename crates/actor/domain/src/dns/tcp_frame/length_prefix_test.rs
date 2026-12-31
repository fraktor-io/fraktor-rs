// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The bytes of the lengths at both ends of each byte.

use super::LengthPrefix;

#[test]
fn the_larger_byte_comes_first() {
  for (length, bytes) in [(0, [0, 0]), (255, [0, 255]), (256, [1, 0]), (0xABCD, [0xAB, 0xCD]), (65535, [255, 255])] {
    let prefix = LengthPrefix::of_length(length);
    assert_eq!(prefix.bytes(), bytes, "length {length}");
    assert_eq!(prefix.length(), length);
    assert_eq!(LengthPrefix::new(bytes[0], bytes[1]), prefix);
  }
}

#[test]
fn a_length_above_16_bits_loses_the_upper_ones() {
  assert_eq!(LengthPrefix::of_length(65536).length(), 0);
  assert_eq!(LengthPrefix::of_length(65536 + 258).length(), 258);
}
