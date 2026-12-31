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

//! The release of a collection of user values.

use super::StreamError;

/// User values that a cleanup hands out, and that go one at a time.
///
/// Pekko only clears a reference where a stream ends, and the JVM runs no code of the user for that. In Rust the last
/// handle runs the destructor of the user, which may panic. A collection that is dropped in one step then drops the
/// rest while the panic unwinds, and the next panic aborts the process. Here every value goes in a
/// [`StreamError::run_cleanup`] of its own, also when the loop over the values ends early.
pub(crate) struct OneByOne<I: Iterator>(I);

impl<I: Iterator> OneByOne<I> {
  pub(crate) fn new(values: impl IntoIterator<IntoIter = I>) -> Self {
    Self(values.into_iter())
  }

  /// Drops each of `values`.
  pub(crate) fn release(values: impl IntoIterator<IntoIter = I>) {
    drop(Self::new(values));
  }
}

impl<I: Iterator> Iterator for OneByOne<I> {
  type Item = I::Item;

  fn next(&mut self) -> Option<Self::Item> {
    self.0.next()
  }
}

impl<I: Iterator> Drop for OneByOne<I> {
  fn drop(&mut self) {
    for value in self.0.by_ref() {
      StreamError::run_cleanup(move || value);
    }
  }
}
