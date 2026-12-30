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

//! Scans over the UTF-8 bytes of an identifier.
//!
//! A byte search finds the same places as a character search, because no character of valid UTF-8
//! starts inside another one.

/// The default separator (`PersistenceId.scala:21`, `ReplicationId.scala:17`).
pub(super) const SEPARATOR: u8 = b'|';

/// Returns the first index at or after `from` that holds the default separator, or the length of
/// `text` when none does.
pub(super) const fn separator_index(text: &[u8], from: usize) -> usize {
  let mut index = from;
  while index < text.len() {
    if text[index] == SEPARATOR {
      return index;
    }
    index += 1;
  }
  index
}

/// Returns the length of `text` without the separators at its end. `String.split` drops the empty
/// pieces that they make.
pub(super) const fn length_without_last_separators(text: &[u8]) -> usize {
  let mut length = text.len();
  while length > 0 {
    if text[length - 1] != SEPARATOR {
      return length;
    }
    length -= 1;
  }
  length
}

/// Returns whether `part` stands in `text` at `at`.
const fn stands_at(text: &[u8], part: &[u8], at: usize) -> bool {
  if part.len() > text.len() - at {
    return false;
  }
  let mut offset = 0;
  while offset < part.len() {
    if text[at + offset] != part[offset] {
      return false;
    }
    offset += 1;
  }
  true
}

/// Returns whether `text` contains `separator`. An empty separator is never contained, because Pekko
/// checks only a separator that is not empty (`PersistenceId.scala:61`).
pub(super) const fn contains_separator(text: &[u8], separator: &[u8]) -> bool {
  if separator.is_empty() {
    return false;
  }
  let mut at = 0;
  while at < text.len() {
    if stands_at(text, separator, at) {
      return true;
    }
    at += 1;
  }
  false
}

/// Returns whether `String.trim` leaves nothing of `text`: it removes every character up to U+0020.
pub(super) const fn is_blank(text: &[u8]) -> bool {
  let mut index = 0;
  while index < text.len() {
    if text[index] > b' ' {
      return false;
    }
    index += 1;
  }
  true
}
