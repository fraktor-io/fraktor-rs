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

//! The entries of a metadata section (`RemoteInstrument.scala:165-187`).

use core::fmt;

use fraktor_remote_kernel_domain::{
  envelope_header::LeWord,
  instrument_metadata::{InstrumentId, MetadataEntry},
};

/// The bytes of the word in front of an entry.
const WORD: usize = 4;

/// The entries of a metadata section, in order.
///
/// As in Pekko, an entry that starts in the section is read to its end even when that lies behind the
/// section, but never beyond the received bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataEntries<'a> {
  received: &'a [u8],
  length: usize,
  position: usize,
}

impl<'a> MetadataEntries<'a> {
  /// The entries of the section in the first `length` bytes of `received`, which starts after the
  /// length field and holds the rest of the frame.
  #[must_use]
  pub const fn new(received: &'a [u8], length: usize) -> Self {
    Self { received, length, position: 0 }
  }

  /// Whether the section is read to its end. It never is when an entry runs past the frame.
  #[must_use]
  pub const fn is_finished(&self) -> bool {
    self.position >= self.length
  }

  /// The word of the next entry; `None` when the frame ends in it.
  pub(crate) fn word(&self) -> Option<u32> {
    let (word, _) = self.received.get(self.position..)?.split_first_chunk::<WORD>()?;
    Some(LeWord::decode(*word))
  }

  /// The frame behind the word of the next entry: its data and all that follows.
  pub(crate) fn rest(&self) -> &'a [u8] {
    self.received.get(self.position + WORD..).unwrap_or_default()
  }

  /// The data of the next entry, whose word is `entry`, as far as the frame holds it.
  fn data(&self, entry: MetadataEntry) -> &'a [u8] {
    let start = self.position + WORD;
    let limit = self.received.len();
    self.received.get(start..entry.data_end(start, limit).unwrap_or(limit)).unwrap_or_default()
  }

  /// Moves behind the next entry, whose word is `entry`; `None` when it runs past the frame.
  pub(crate) fn advance(&mut self, entry: MetadataEntry) -> Option<()> {
    self.position = entry.data_end(self.position + WORD, self.received.len())?;
    Some(())
  }
}

/// Ends at the first entry that runs past the frame or has no valid identifier.
impl<'a> Iterator for MetadataEntries<'a> {
  type Item = (InstrumentId, &'a [u8]);

  fn next(&mut self) -> Option<Self::Item> {
    if self.is_finished() {
      return None;
    }
    let entry = MetadataEntry::from_word(self.word()?)?;
    let data = self.data(entry);
    self.advance(entry)?;
    Some((entry.id(), data))
  }
}

/// The identifiers of the entries, as `[1, 10, 31]`.
impl fmt::Display for MetadataEntries<'_> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("[")?;
    for (index, (id, _)) in self.clone().enumerate() {
      write!(f, "{}{}", if index == 0 { "" } else { ", " }, id.value())?;
    }
    f.write_str("]")
  }
}
