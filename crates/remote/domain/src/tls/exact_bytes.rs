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

//! Bytes that are compared as `String.equals` compares characters.

/// A subject name in UTF-8, or the content of an object identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExactBytes<'a> {
  bytes: &'a [u8],
}

impl<'a> ExactBytes<'a> {
  /// Wraps the bytes as they are.
  #[must_use]
  pub const fn new(bytes: &'a [u8]) -> Self {
    Self { bytes }
  }

  /// Whether `other` has the same bytes, with the same case and nothing before or after them.
  #[must_use]
  pub const fn is(self, other: &[u8]) -> bool {
    if self.bytes.len() != other.len() {
      return false;
    }
    let mut index = 0;
    while index < other.len() {
      if self.bytes[index] != other[index] {
        return false;
      }
      index += 1;
    }
    true
  }

  /// Whether one of `others` has the same bytes (`Set.contains`).
  #[must_use]
  pub fn is_among<N: AsRef<[u8]>>(self, others: &[N]) -> bool {
    let mut index = 0;
    while index < others.len() {
      if self.is(others[index].as_ref()) {
        return true;
      }
      index += 1;
    }
    false
  }
}
