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

//! Every byte, and every representation there and back.

use super::ProxyIdentity::{self, ByteString1, ByteString1C, ByteString2, ByteStrings};

#[test]
fn the_first_four_bytes_name_a_representation_and_no_other_does() {
  let known = [ByteString1, ByteString1C, ByteStrings, ByteString2];
  for byte in 0..=u8::MAX {
    let identity = ProxyIdentity::from_byte(byte);
    assert_eq!(identity, known.get(usize::from(byte)).copied(), "{byte}");
    assert!(identity.is_none_or(|identity| identity.to_byte() == byte), "{byte} is written as it was read");
  }
}

#[test]
fn the_number_of_fragments_chooses_the_representation() {
  for (fragments, is_whole_array, expected) in [
    (0, false, ByteString1C),
    (0, true, ByteString1C),
    (1, false, ByteString1),
    (1, true, ByteString1C),
    (2, true, ByteString2),
    (3, true, ByteStrings),
    (usize::MAX, false, ByteStrings),
  ] {
    assert_eq!(ProxyIdentity::of_fragments(fragments, is_whole_array), expected, "{fragments} fragments");
  }
}

#[test]
fn only_the_general_form_reads_its_number_of_fragments() {
  let counts = [ByteString1, ByteString1C, ByteString2, ByteStrings].map(ProxyIdentity::fixed_count);
  assert_eq!(counts, [Some(1), Some(1), Some(2), None]);
}
