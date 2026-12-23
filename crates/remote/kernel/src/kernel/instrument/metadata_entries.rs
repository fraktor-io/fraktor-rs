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

/// Reads the entries of a metadata section in order. A malformed entry ends the section.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataEntries<'a> {
  section: &'a [u8],
  position: usize,
}

impl<'a> MetadataEntries<'a> {
  /// The entries of `section`, which starts after its length field.
  #[must_use]
  pub const fn new(section: &'a [u8]) -> Self {
    Self { section, position: 0 }
  }

  /// Whether no byte is left; bytes that hold no entry are left when the section is malformed.
  #[must_use]
  pub const fn is_finished(&self) -> bool {
    self.position == self.section.len()
  }
}

impl<'a> Iterator for MetadataEntries<'a> {
  type Item = (InstrumentId, &'a [u8]);

  fn next(&mut self) -> Option<Self::Item> {
    let (word, _) = self.section.get(self.position..)?.split_first_chunk::<4>()?;
    let entry = MetadataEntry::from_word(LeWord::decode(*word))?;
    let start = self.position + word.len();
    let end = entry.data_end(start, self.section.len())?;
    self.position = end;
    Some((entry.id(), &self.section[start..end]))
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
