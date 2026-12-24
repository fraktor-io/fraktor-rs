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

use alloc::string::String;
#[cfg(target_has_atomic = "64")]
use portable_atomic::{AtomicU64, Ordering};

#[cfg(not(target_has_atomic = "64"))]
use crate::kernel::id_allocator::IdAllocator;

#[cfg(test)]
#[path = "child_names_test.rs"]
mod tests;

/// The digits of a generated name, lowest six bits first (Pekko's
/// `Helpers.base64chars`).
const BASE64_CHARS: &[u8; 64] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789+~";

/// The digits of the longest name: six bits each, for the 64 bits of a number.
const MAX_DIGITS: usize = 11;

/// The numbers one parent draws the names of its unnamed children and
/// function references from.
///
/// Mirrors the `nextName` field of Pekko's `ActorCell` with `randomName`
/// (`Children.scala:122-130`): each parent counts from zero on its own and
/// keeps counting across its restarts, and a number becomes a name through
/// `Helpers.base64` (`Helpers.scala:120-125`). Stored per parent with an
/// atomic counter so drawing a name takes no lock.
pub(super) struct ChildNames {
  #[cfg(target_has_atomic = "64")]
  next: AtomicU64,
  #[cfg(not(target_has_atomic = "64"))]
  next: IdAllocator,
}

impl Default for ChildNames {
  fn default() -> Self {
    Self::after(0)
  }
}

impl ChildNames {
  /// Returns the numbers of a parent that has already named `taken`
  /// children, as a pool head whose first routees were named before it
  /// was registered.
  pub(super) fn after(taken: usize) -> Self {
    #[cfg(target_has_atomic = "64")]
    {
      Self { next: AtomicU64::new(taken as u64) }
    }
    #[cfg(not(target_has_atomic = "64"))]
    {
      Self { next: IdAllocator::new(taken as u64) }
    }
  }

  /// Returns the name for the next unnamed child, `$a`, `$b`, and so on.
  pub(super) fn next_child(&self) -> String {
    Self::child_name(self.take())
  }

  /// Returns the name for the next function reference, `$$a`, `$$b`, and so
  /// on, from the same numbers as the children (`Children.scala:82`).
  pub(super) fn next_function_ref(&self) -> String {
    Self::encode("$$", self.take())
  }

  /// Returns the name of the child with `number`.
  pub(super) fn child_name(number: u64) -> String {
    Self::encode("$", number)
  }

  /// Returns the name `TestActorRef` gives an actor from its own counter,
  /// `"$" + Helpers.base64(number)` (`TestActorRef.scala:161-165`).
  #[cfg(feature = "test-support")]
  pub(super) fn test_actor_name(number: u64) -> String {
    Self::encode("$$", number)
  }

  fn take(&self) -> u64 {
    #[cfg(target_has_atomic = "64")]
    {
      self.next.fetch_add(1, Ordering::Relaxed)
    }
    #[cfg(not(target_has_atomic = "64"))]
    {
      self.next.next()
    }
  }

  fn encode(prefix: &str, number: u64) -> String {
    let mut name = String::with_capacity(prefix.len() + MAX_DIGITS);
    name.push_str(prefix);
    let mut rest = number;
    loop {
      name.push(char::from(BASE64_CHARS[(rest & 63) as usize]));
      rest >>= 6;
      if rest == 0 {
        return name;
      }
    }
  }
}
