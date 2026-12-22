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

/// The last element of an actor path, which compares and is found as the text
/// of its name.
///
/// The key a parent holds a child under by name. It shares the child's path
/// instead of copying the name out of it, so registering a child allocates no
/// text.
pub(crate) struct ElementName(ActorPath);

impl ElementName {
  /// Returns the last element of `path`.
  pub(crate) fn of(path: &ActorPath) -> Self {
    Self(path.clone())
  }
}

impl Borrow<str> for ElementName {
  fn borrow(&self) -> &str {
    self.0.name()
  }
}

impl PartialEq for ElementName {
  fn eq(&self, other: &Self) -> bool {
    self.0.name() == other.0.name()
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
    self.0.name().cmp(other.0.name())
  }
}
