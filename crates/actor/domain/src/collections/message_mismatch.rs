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

#[cfg(test)]
#[path = "message_mismatch_test.rs"]
mod tests;

/// Unmatched positions in the two sequences compared by Pekko's
/// `expectMsgAllOf` (TestKit.scala:648-665). Positions preserve diagnostic
/// order without copying values or requiring the two types to be the same.
pub struct MessageMismatch {
  /// Expected entries with no equal received value.
  pub missing: Vec<usize>,
  /// Received entries with no equal expected value.
  pub unexpected: Vec<usize>,
}

impl MessageMismatch {
  /// Whether the received message equals any candidate (TestKit.scala:599-604).
  #[must_use]
  pub fn any_of<M, E>(message: &M, expected: &[E], equal: &impl Fn(&M, &E) -> bool) -> bool {
    let mut i = 0;
    while i < expected.len() {
      if equal(message, &expected[i]) {
        return true;
      }
      i += 1;
    }
    false
  }

  /// Compares membership in both directions. A witness can match several
  /// equal entries. The caller has already received one message per entry.
  #[must_use]
  pub fn all_of<M, E>(expected: &[E], received: &[M], equal: &impl Fn(&M, &E) -> bool) -> Option<Self> {
    let mut missing = Vec::new();
    let mut i = 0;
    while i < expected.len() {
      if !Self::was_received(&expected[i], received, equal) {
        missing.push(i);
      }
      i += 1;
    }
    let mut unexpected = Vec::new();
    let mut j = 0;
    while j < received.len() {
      if !Self::any_of(&received[j], expected, equal) {
        unexpected.push(j);
      }
      j += 1;
    }
    if missing.is_empty() && unexpected.is_empty() {
      None
    } else {
      Some(Self { missing, unexpected })
    }
  }

  fn was_received<M, E>(expected: &E, received: &[M], equal: &impl Fn(&M, &E) -> bool) -> bool {
    let mut i = 0;
    while i < received.len() {
      if equal(&received[i], expected) {
        return true;
      }
      i += 1;
    }
    false
  }
}
