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

//! The name of an actor under its parent, as the key of an ordered map.

use core::borrow::Borrow;
use core::cmp::Ordering;

use crate::kernel::actor::actor_path::ActorPath;

#[cfg(test)]
#[path = "element_name_test.rs"]
mod tests;

/// The last element of an actor path, which compares and is found as the text
/// of its name.
///
/// The key a parent holds a child under by name. It shares the child's path
/// instead of copying the name out of it, so registering a child allocates no
/// text. The first bytes of the name stand in the key itself, so that a search
/// among many siblings reads another child's path only when both names begin
/// alike.
pub(crate) struct ElementName {
  start: NameStart,
  path: ActorPath,
}

impl ElementName {
  /// Returns the last element of `path`.
  pub(crate) fn of(path: ActorPath) -> Self {
    Self { start: NameStart::of(path.name()), path }
  }
}

impl Borrow<str> for ElementName {
  fn borrow(&self) -> &str {
    self.path.name()
  }
}

impl PartialEq for ElementName {
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other).is_eq()
  }
}

impl Eq for ElementName {}

impl PartialOrd for ElementName {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for ElementName {
  fn cmp(&self, other: &Self) -> Ordering {
    self.start.cmp(&other.start).then_with(|| self.path.name().cmp(other.path.name()))
  }
}

/// The first eight bytes of a name as one number, the first byte highest, with
/// zeros after a shorter name.
///
/// Two names whose starts differ are in the order of their starts: a zero after
/// the shorter name is not above the byte the longer one has there. Equal starts
/// leave the order open.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct NameStart(u64);

impl NameStart {
  fn of(name: &str) -> Self {
    let mut bytes = [0; 8];
    for (to, from) in bytes.iter_mut().zip(name.bytes()) {
      *to = from;
    }
    Self(u64::from_be_bytes(bytes))
  }
}
