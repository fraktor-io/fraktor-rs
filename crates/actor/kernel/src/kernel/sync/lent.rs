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

//! A value while a reader has it out of its cell.

use core::marker::PhantomData;
use core::ops::Deref;

use super::LendCell;

/// The value of a [`LendCell`] while one reader has it.
///
/// Dropping it gives the value back, on an unwinding too. A reader that
/// forgets it instead keeps the value for good: everybody who asks for it
/// afterwards waits for ever.
#[must_use = "the value goes back as soon as this is dropped"]
pub struct Lent<'a, T> {
  cell: &'a LendCell<T>,
  /// This lends the value to one context at a time, as a `&mut T` does. So it
  /// may cross threads where that may, and two threads may read through it
  /// only when `T` is `Sync`.
  lent_as: PhantomData<&'a mut T>,
}

impl<'a, T> Lent<'a, T> {
  /// The caller has just taken the value of `cell` out to read it.
  pub(super) const fn new(cell: &'a LendCell<T>) -> Self {
    Self { cell, lent_as: PhantomData }
  }
}

impl<T> Deref for Lent<'_, T> {
  type Target = T;

  fn deref(&self) -> &T {
    // SAFETY: only `LendCell::lend` makes a `Lent`, once it has claimed the
    // value, and only the drop of this `Lent` gives the claim up.
    unsafe { self.cell.claimed() }
  }
}

impl<T> Drop for Lent<'_, T> {
  fn drop(&mut self) {
    self.cell.give_back();
  }
}
