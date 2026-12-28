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

use super::{EntryMatch, InstrumentId, MetadataEntry};

fn id(value: u8) -> InstrumentId {
  InstrumentId::new(value).expect("an identifier")
}

#[test]
fn identifiers_fit_the_key() {
  for value in 0..=u8::MAX {
    assert_eq!(InstrumentId::new(value).map(InstrumentId::value), (value < 32).then_some(value));
  }
}

#[test]
fn a_length_is_cut_to_26_bits() {
  assert_eq!(MetadataEntry::new(id(31), 0x03FF_FFFF).word(), 0x7FFF_FFFF);
  for (length, cut) in [(0x0400_0000, 0), (0x0400_0001, 1), (u32::MAX, 0x03FF_FFFF)] {
    let entry = MetadataEntry::new(id(3), length);
    assert_eq!((entry.id(), entry.length(), entry.word()), (id(3), cut, 3 << 26 | cut));
  }
}

#[test]
fn a_word_with_the_top_bit_has_no_entry() {
  for word in [0x8000_0000, 0x8000_0001, u32::MAX] {
    assert_eq!(MetadataEntry::from_word(word), None);
  }
}

#[test]
fn data_ends_inside_the_container() {
  let entry = MetadataEntry::new(id(1), 4);
  assert_eq!(entry.data_end(4, 8), Some(8));
  for (start, limit) in [(4, 7), (8, 4), (usize::MAX, usize::MAX)] {
    assert_eq!(entry.data_end(start, limit), None);
  }
}

#[test]
fn the_smaller_identifier_is_skipped() {
  assert_eq!(EntryMatch::decide(id(7), id(7)), EntryMatch::Read);
  assert_eq!(EntryMatch::decide(id(7), id(10)), EntryMatch::SkipLocal);
  assert_eq!(EntryMatch::decide(id(10), id(7)), EntryMatch::SkipEntry);
}
