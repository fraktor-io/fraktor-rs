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

//! One route a subclass declaration adds, with its recipe.

/// A route `from -> to` added by [`SubclassLinks::declare`](crate::eventstream::SubclassLinks::declare),
/// and how it is made from the declared link `child -> parent`.
///
/// The route continues an existing route `from -> child` when
/// [`continues_below`](Self::continues_below) is `true` (otherwise `from` is
/// `child`), then follows the declared link, then continues an existing
/// route `parent -> to` when [`continues_above`](Self::continues_above) is
/// `true` (otherwise `to` is `parent`). The typed event stream composes an
/// event's conversion along the same three parts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SubclassRoute<K> {
  from: K,
  to: K,
  below: bool,
  above: bool,
}

impl<K: Copy> SubclassRoute<K> {
  pub(crate) const fn new(from: K, to: K, below: bool, above: bool) -> Self {
    Self { from, to, below, above }
  }

  /// Returns the class the route starts at.
  #[must_use]
  pub const fn from(&self) -> K {
    self.from
  }

  /// Returns the class the route ends at.
  #[must_use]
  pub const fn to(&self) -> K {
    self.to
  }

  /// Returns whether the route starts with an existing route into `child`.
  #[must_use]
  pub const fn continues_below(&self) -> bool {
    self.below
  }

  /// Returns whether the route ends with an existing route out of `parent`.
  #[must_use]
  pub const fn continues_above(&self) -> bool {
    self.above
  }
}
