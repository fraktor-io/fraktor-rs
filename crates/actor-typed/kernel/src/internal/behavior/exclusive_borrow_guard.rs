// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A single handler's claim, released even when it unwinds.

use core::{
  marker::PhantomData,
  ops::{Deref, DerefMut},
};

use super::ExclusiveBorrowCell;

/// The raw pointer marker prevents sending or sharing the guard across threads.
#[must_use = "dropping the guard releases the borrow"]
pub(crate) struct ExclusiveBorrowGuard<'a, S> {
  cell: &'a ExclusiveBorrowCell<S>,
  marker: PhantomData<(*const (), &'a mut S)>,
}

impl<'a, S> ExclusiveBorrowGuard<'a, S> {
  /// # Safety
  /// The caller must transfer a unique, acquired claim on `cell` to this guard.
  pub(super) const unsafe fn new(cell: &'a ExclusiveBorrowCell<S>) -> Self {
    Self { cell, marker: PhantomData }
  }
}

impl<S> Deref for ExclusiveBorrowGuard<'_, S> {
  type Target = S;

  fn deref(&self) -> &S {
    // SAFETY: The reference borrows the guard and cannot outlive its claim.
    unsafe { &*self.cell.value_ptr() }
  }
}

impl<S> DerefMut for ExclusiveBorrowGuard<'_, S> {
  fn deref_mut(&mut self) -> &mut S {
    // SAFETY: This is the sole guard and it is exclusively borrowed here.
    unsafe { &mut *self.cell.value_ptr() }
  }
}

impl<S> Drop for ExclusiveBorrowGuard<'_, S> {
  fn drop(&mut self) {
    // SAFETY: All references projected through the guard have expired.
    unsafe { self.cell.release() }
  }
}
