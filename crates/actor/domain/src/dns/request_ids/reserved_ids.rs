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

//! The ids that no other question may use.

use alloc::vec;
use alloc::vec::Vec;

#[cfg(test)]
#[path = "reserved_ids_test.rs"]
mod tests;

/// The number of ids that one word holds, a bit for each.
const IDS_PER_WORD: usize = 32;
/// The number of words for all the 65,536 ids.
const WORDS: usize = 2048;

/// The ids that no other question may use.
///
/// Mirrors `activeRequestIds` of `AsyncDnsResolver.RequestIdInjector`. It has one bit for each id, so the
/// cost of a draw does not grow when ids stay reserved.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReservedIds {
  words: Vec<u32>,
}

impl ReservedIds {
  /// Reserves no id.
  #[must_use]
  pub fn new() -> Self {
    Self { words: vec![0; WORDS] }
  }

  /// Returns whether `id` is reserved.
  #[must_use]
  pub fn contains(&self, id: i16) -> bool {
    self.words[Self::word_of(id)] & Self::bit_of(id) != 0
  }

  /// Reserves `id` and returns whether it was free.
  pub fn reserve(&mut self, id: i16) -> bool {
    if self.contains(id) {
      return false;
    }
    let word = Self::word_of(id);
    self.words[word] |= Self::bit_of(id);
    true
  }

  /// Releases `id`. An id that is not reserved stays free.
  pub fn release(&mut self, id: i16) {
    let word = Self::word_of(id);
    self.words[word] &= !Self::bit_of(id);
  }

  const fn word_of(id: i16) -> usize {
    id as u16 as usize / IDS_PER_WORD
  }

  const fn bit_of(id: i16) -> u32 {
    1 << (id as u16 as usize % IDS_PER_WORD)
  }
}

impl Default for ReservedIds {
  fn default() -> Self {
    Self::new()
  }
}
