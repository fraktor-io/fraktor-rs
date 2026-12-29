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
  GzipTrailer::{self, Mismatch, Truncated, Valid},
};

const CHECKSUM: u32 = 0xCBF4_3926;

fn trailer(checksum: u32, length: u32) -> Vec<u8> {
  [checksum.to_le_bytes(), length.to_le_bytes()].concat()
}

fn read(bytes: &[u8], length: u64) -> GzipTrailer {
  GzipTrailer::read(bytes, Crc32::EMPTY.update(b"123456789"), length)
}

#[test]
fn both_fields_have_to_match() {
  assert_eq!(read(&trailer(CHECKSUM, 9), 9), Valid);
  for bit in 0..32 {
    assert_eq!(read(&trailer(CHECKSUM ^ (1 << bit), 9), 9), Mismatch, "CRC32 bit {bit}");
    assert_eq!(read(&trailer(CHECKSUM, 9 ^ (1 << bit)), 9), Mismatch, "ISIZE bit {bit}");
  }
}

#[test]
fn the_length_counts_modulo_four_gibibytes() {
  assert_eq!(read(&trailer(CHECKSUM, 9), (1 << 32) + 9), Valid);
  assert_eq!(read(&trailer(CHECKSUM, u32::MAX), u64::MAX), Valid);
}

#[test]
fn a_wrong_checksum_is_told_before_a_missing_length() {
  let valid = trailer(CHECKSUM, 9);
  let wrong = trailer(!CHECKSUM, 9);
  for length in 0..GzipTrailer::LENGTH {
    assert_eq!(read(&valid[..length], 9), Truncated, "{length} bytes");
    let expected = if length < 4 { Truncated } else { Mismatch };
    assert_eq!(read(&wrong[..length], 9), expected, "{length} bytes with a wrong checksum");
  }
}
