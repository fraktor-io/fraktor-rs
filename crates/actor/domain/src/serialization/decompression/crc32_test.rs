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

use super::Crc32;

#[test]
fn the_check_value_of_the_algorithm() {
  assert_eq!(Crc32::EMPTY.value(), 0);
  assert_eq!(Crc32::EMPTY.update(b"123456789").value(), 0xCBF4_3926);
}

#[test]
fn chunks_give_the_checksum_of_the_whole() {
  let bytes = b"123456789";
  for at in 0..=bytes.len() {
    let (head, tail) = bytes.split_at(at);
    assert_eq!(Crc32::EMPTY.update(head).update(tail), Crc32::EMPTY.update(bytes), "split at {at}");
  }
}

#[test]
fn a_prefix_ends_with_the_bytes() {
  let bytes = b"123456789";
  assert_eq!(Crc32::EMPTY.update_prefix(bytes, 4), Crc32::EMPTY.update(b"1234"));
  assert_eq!(Crc32::EMPTY.update_prefix(bytes, usize::MAX), Crc32::EMPTY.update(bytes));
}
