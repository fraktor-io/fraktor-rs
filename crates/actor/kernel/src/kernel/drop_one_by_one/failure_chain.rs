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

//! A failure with the causes below it, as values to drop one by one.

use alloc::vec::{self, Vec};
use core::iter::{self, Successors};

use crate::kernel::actor::supervision::{ActorError, FailureCause};

#[cfg(test)]
#[path = "failure_chain_test.rs"]
mod tests;

/// A failure, if there is one, and every failure that it keeps alive, each one before the ones below
/// it.
///
/// An error that was given a cause holds the values of both, and its drop takes both along. When
/// the first one panics, the second one goes while that panic unwinds, and a panic of it ends the
/// process. The same goes for a failed restart, whose
/// [`original_cause`](FailureCause::original_cause) may be a failed restart as well: all of them
/// share one chain, which goes as a whole.
///
/// The iterator of this collection holds every failure behind the one that it hands out. So in a
/// [`DropOneByOne`](super::DropOneByOne) each drop frees one value of the user.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FailureChain<F>(Option<F>);

impl<F> FailureChain<F> {
  /// Returns the chain of `failure`.
  pub const fn new(failure: Option<F>) -> Self {
    Self(failure)
  }

  /// Returns the failure itself, which is around every other one.
  pub const fn outermost(&self) -> Option<&F> {
    self.0.as_ref()
  }
}

impl<F> Default for FailureChain<F> {
  fn default() -> Self {
    Self(None)
  }
}

impl IntoIterator for FailureChain<ActorError> {
  type IntoIter = Successors<ActorError, fn(&ActorError) -> Option<ActorError>>;
  type Item = ActorError;

  fn into_iter(self) -> Self::IntoIter {
    iter::successors(self.0, |failure| failure.cause().cloned())
  }
}

impl IntoIterator for FailureChain<FailureCause> {
  type IntoIter = vec::IntoIter<FailureCause>;
  type Item = FailureCause;

  /// Hands out each failure with nothing below it: neither a [`cause`](FailureCause::cause) nor an
  /// [`original_cause`](FailureCause::original_cause).
  fn into_iter(self) -> Self::IntoIter {
    self.0.map_or_else(Vec::new, FailureCause::taken_apart).into_iter()
  }
}
