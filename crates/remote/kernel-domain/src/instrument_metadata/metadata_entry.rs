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

//! The key and length in front of the data of one metadata entry.

use super::InstrumentId;

/// The word before an entry: five bits of identifier above 26 bits of length
/// (`RemoteInstrument.scala:435-440`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetadataEntry {
  id: InstrumentId,
  length: u32,
}

impl MetadataEntry {
  /// The first length that 26 bits do not hold.
  pub const LENGTH_LIMIT: u32 = 67_108_864;

  /// The entry of `id` for `length` bytes of data. A longer length is cut to its lowest 26 bits, and
  /// the entry then names fewer bytes than were written (`RemoteInstrument.scala:436-437`).
  #[must_use]
  pub const fn new(id: InstrumentId, length: u32) -> Self {
    Self { id, length: length % Self::LENGTH_LIMIT }
  }

  /// The instrument that wrote the entry.
  #[must_use]
  pub const fn id(self) -> InstrumentId {
    self.id
  }

  /// The bytes of data after the word.
  #[must_use]
  pub const fn length(self) -> u32 {
    self.length
  }

  /// The word on the wire (`combineKeyLength`).
  #[must_use]
  pub const fn word(self) -> u32 {
    self.id.value() as u32 * Self::LENGTH_LIMIT + self.length
  }

  /// The entry of a word (`getKey`, `getLength`). The top bit belongs to no identifier: the key is
  /// then above all of them, and no instrument reads the entry.
  #[must_use]
  pub const fn from_word(word: u32) -> Option<Self> {
    match InstrumentId::new((word / Self::LENGTH_LIMIT) as u8) {
      | Some(id) => Some(Self { id, length: word % Self::LENGTH_LIMIT }),
      | None => None,
    }
  }

  /// Where the data ends when it starts at `start` of a container of `limit` bytes; `None` when it
  /// would run past the container.
  #[must_use]
  pub const fn data_end(self, start: usize, limit: usize) -> Option<usize> {
    if start <= limit && self.length as usize <= limit - start {
      Some(start + self.length as usize)
    } else {
      None
    }
  }
}
