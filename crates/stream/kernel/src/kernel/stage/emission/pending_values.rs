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

//! What an emission still holds of the user (`EmittingIterator.elems`, `Emitting.andThen`,
//! `GraphStage.scala:1278-1373`).

use alloc::boxed::Box;
use core::any::Any;

use crate::kernel::error::StreamError;

type Element = Box<dyn Any + Send>;

/// An iterator of the user, or a function as an iterator of one, whose drop never lets a panic out.
///
/// It goes as a whole, in one step, and `next` runs for no element that nobody asked for: Pekko never advances the
/// iterator of an emission that ends early (`GraphStage.scala:1192-1203,1266-1270`). So two elements that wait in one
/// iterator and panic in their destructors abort the process, as in the drop of any iterator.
pub(crate) struct PendingValues<I: Iterator>(Option<I>);

impl<I: Iterator> PendingValues<I> {
  pub(crate) fn new(values: impl IntoIterator<IntoIter = I>) -> Self {
    Self(Some(values.into_iter()))
  }

  /// Drops the iterator with what nobody took. `outcome` keeps the first panic of a destructor.
  pub(crate) fn release(&mut self, outcome: &mut Result<(), StreamError>) {
    StreamError::release_each(outcome, self.0.take());
  }

  /// Drops what nobody took, and goes on with the first panic after that.
  pub(crate) fn discard(mut self) {
    let mut dropped = Ok(());
    self.release(&mut dropped);
    StreamError::raise(dropped);
  }
}

impl<I> PendingValues<I>
where
  I: Iterator<Item: Send> + Send + 'static,
{
  /// Forgets the type of the elements.
  pub(crate) fn boxed(mut self) -> PendingValues<Box<dyn Iterator<Item = Element> + Send>> {
    PendingValues(self.0.take().map(|values| Box::new(values.map(|value| Box::new(value) as Element)) as _))
  }
}

impl<I: Iterator> Iterator for PendingValues<I> {
  type Item = I::Item;

  fn next(&mut self) -> Option<I::Item> {
    self.0.as_mut()?.next()
  }
}

impl<I: Iterator> Drop for PendingValues<I> {
  /// Another panic may be unwinding, so none leaves this drop.
  fn drop(&mut self) {
    let mut dropped = Ok(());
    self.release(&mut dropped);
    StreamError::run_cleanup(move || dropped);
  }
}
