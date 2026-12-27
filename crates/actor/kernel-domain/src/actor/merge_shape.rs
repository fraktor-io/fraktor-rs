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

//! What a value of one key does to the values below it.

#[cfg(test)]
#[path = "merge_shape_test.rs"]
mod tests;

/// A value of one key, as far as a merge that waits for a substitution tells values apart.
///
/// `Config.withFallback` (`Deployer.scala:112`) merges an object with an object below it. A substitution may
/// become an object, so it needs what is below it until it is resolved. Any other value stands alone.
#[derive(Clone, Copy)]
#[cfg_attr(test, derive(PartialEq, Eq, Debug))]
pub enum MergeShape {
  /// A resolved value but an object: a string, a number, a list, or `null`.
  Scalar,
  /// An object.
  Object,
  /// A substitution that is not resolved, or a concatenation with one.
  Substitution,
  /// Several values of the key, of which a substitution decides how they are merged.
  DelayedMerge,
}

impl MergeShape {
  /// Whether this value hides every value below it, whatever its substitutions become.
  ///
  /// `lowest` is the lowest value of a [`DelayedMerge`](Self::DelayedMerge), `None` when it has none. It alone
  /// decides there, since the merge would have ended at any higher value that hides the ones below. The other
  /// values do not read it.
  #[must_use]
  pub const fn hides_fallback(self, lowest: Option<Self>) -> bool {
    match self {
      | Self::Scalar => true,
      | Self::Object | Self::Substitution => false,
      | Self::DelayedMerge => matches!(lowest, Some(Self::Scalar)),
    }
  }
}
