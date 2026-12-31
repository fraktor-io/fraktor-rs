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

use core::iter::{self, Successors};

use crate::kernel::actor::supervision::{ActorError, FailureCause};

#[cfg(test)]
#[path = "failure_chain_test.rs"]
mod tests;

/// A failure, if there is one, and every cause below it, the outermost first.
///
/// An error that was given a cause holds the values of both, and its drop takes both along. When
/// the first one panics, the second one goes while that panic unwinds, and a panic of it ends the
/// process. The iterator of this collection holds the next cause before it hands out the failure
/// around it. So in a [`DropOneByOne`](super::DropOneByOne) each drop frees one value of the user.
#[derive(Clone, Debug)]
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
  type IntoIter = Successors<FailureCause, fn(&FailureCause) -> Option<FailureCause>>;
  type Item = FailureCause;

  fn into_iter(self) -> Self::IntoIter {
    iter::successors(self.0, |failure| failure.cause().cloned())
  }
}
