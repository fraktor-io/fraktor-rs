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

//! A collection of values of the user whose drops may panic.

mod failure_chain;
mod one_by_one;

pub use failure_chain::FailureChain;
pub use one_by_one::OneByOne;

use core::mem;
use core::ops::{Deref, DerefMut};

#[cfg(test)]
#[path = "drop_one_by_one_test.rs"]
mod tests;

/// A collection that drops what it still holds one value at a time, and keeps the panic of each
/// drop inside.
///
/// A plain collection drops its values in one go. When one of them panics, the rest go while that
/// panic unwinds, and a second panic aborts the process. No catcher around the collection helps.
/// Pekko leaves such values to the garbage collector, which fails nobody.
///
/// A value that is taken out belongs to the caller. So a `for` loop over the collection lets a
/// panic of its body through, and only the values behind it are dropped here.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct DropOneByOne<C: Default + IntoIterator>(pub C);

impl<C: Default + IntoIterator> DropOneByOne<C> {
  /// Hands the collection to the caller, who owns the drop of its values from here on.
  pub fn into_inner(mut self) -> C {
    mem::take(&mut self.0)
  }

  /// Drops every value. It takes the place of the `clear` of the collection, which drops them in
  /// one go.
  pub fn clear(&mut self) {
    drop(OneByOne::new(mem::take(&mut self.0).into_iter()));
  }
}

impl<C: Default + IntoIterator> IntoIterator for DropOneByOne<C> {
  type IntoIter = OneByOne<C::IntoIter>;
  type Item = C::Item;

  fn into_iter(mut self) -> Self::IntoIter {
    OneByOne::new(mem::take(&mut self.0).into_iter())
  }
}

impl<C: Default + IntoIterator> Deref for DropOneByOne<C> {
  type Target = C;

  fn deref(&self) -> &C {
    &self.0
  }
}

impl<C: Default + IntoIterator> DerefMut for DropOneByOne<C> {
  fn deref_mut(&mut self) -> &mut C {
    &mut self.0
  }
}

impl<C: Default + IntoIterator> Drop for DropOneByOne<C> {
  fn drop(&mut self) {
    self.clear();
  }
}
