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
use core::{any::Any, mem::needs_drop};

use crate::kernel::error::StreamError;

type Element = Box<dyn Any + Send>;

/// More elements than this are not dropped one by one, so that a long iterator that creates its elements does not
/// hold up the end of its stage.
const MOST_CALLS: usize = 1 << 16;

/// An iterator of the user whose values go one by one if nobody takes them.
///
/// Pekko forgets the iterator of an emission that ends early. Here the destructors of its elements run, and the
/// second one that panics in the drop of the whole iterator aborts the process. So the elements are taken out first,
/// each in a step of its own, if the iterator knows how many it has. One that does not may be endless or wait for
/// the next element. It is dropped as it is, like what is left behind [`MOST_CALLS`] elements.
pub(crate) struct PendingValues<I: Iterator> {
  values: Option<I>,
  /// Whether the iterator has a destructor. Without one, it has no value to drop.
  owns_values: bool,
}

impl<I: Iterator> PendingValues<I> {
  pub(crate) fn new(values: impl IntoIterator<IntoIter = I>) -> Self {
    Self { values: Some(values.into_iter()), owns_values: needs_drop::<I>() }
  }

  /// Drops what nobody took. `outcome` keeps the first panic of a destructor.
  pub(crate) fn release(&mut self, outcome: &mut Result<(), StreamError>) {
    let Some(mut values) = self.values.take() else {
      return;
    };
    if self.owns_values {
      let known = match StreamError::catching(|| values.size_hint()) {
        | Ok((least, Some(most))) if least == most => most.min(MOST_CALLS),
        | _ => 0,
      };
      for _ in 0..known {
        // The stage did not ask for this element, so a panic of `next` is no failure of the stage.
        let mut value = None;
        StreamError::run_cleanup(|| value = values.next());
        StreamError::release_each(outcome, value);
      }
    }
    StreamError::release(outcome, || drop(values));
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
    let values = self.values.take().map(|values| Box::new(values.map(|value| Box::new(value) as Element)) as _);
    PendingValues { values, owns_values: self.owns_values }
  }
}

impl<I: Iterator> Iterator for PendingValues<I> {
  type Item = I::Item;

  fn next(&mut self) -> Option<I::Item> {
    self.values.as_mut()?.next()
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
