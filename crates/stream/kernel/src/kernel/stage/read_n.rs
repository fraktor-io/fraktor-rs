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

//! Reading a number of elements from an inlet (`readN`, `GraphStage.scala:1021-1045`).

use alloc::{boxed::Box, format, vec::Vec};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use super::{Reading, StageContext};
use crate::kernel::{error::StreamError, io::IllegalStateError, shape::InletId};

/// The elements read so far, and what goes on with them.
struct ReadN<T, A, C> {
  count: usize,
  elements: DropOneByOne<Vec<T>>,
  and_then: A,
  on_close: C,
}

impl<T, A, C> Reading for ReadN<T, A, C>
where
  T: Send + 'static,
  A: FnOnce(&mut StageContext<'_>, Vec<T>) -> Result<(), StreamError> + Send + 'static,
  C: FnOnce(&mut StageContext<'_>, Vec<T>) -> Result<(), StreamError> + Send + 'static,
{
  fn on_push(mut self: Box<Self>, cx: &mut StageContext<'_>, inlet: InletId) -> Result<(), StreamError> {
    self.elements.push(cx.grab(inlet)?);
    if self.elements.len() == self.count {
      return (self.and_then)(cx, self.elements.into_inner());
    }
    cx.pull(inlet).map_err(StreamError::from_protocol)?;
    *cx.reading_mut(inlet) = Some(self);
    Ok(())
  }

  fn on_upstream_finish(self: Box<Self>, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    (self.on_close)(cx, self.elements.into_inner())
  }

  fn release(self: Box<Self>, outcome: &mut Result<(), StreamError>) {
    let Self { elements, and_then, on_close, .. } = *self;
    StreamError::release_each(outcome, elements);
    StreamError::release(outcome, || drop(and_then));
    StreamError::release(outcome, || drop(on_close));
  }
}

impl StageContext<'_> {
  /// Reads `count` elements from `inlet` and goes on with `and_then`, at once if they are there already.
  ///
  /// Until then the elements go to this reading, and the handler of `inlet` does not see them. If the inlet
  /// completes first, `on_close` gets the elements that were read, and after it the handler hears of the
  /// completion. If the inlet fails first, only the handler hears of it.
  ///
  /// # Errors
  ///
  /// Returns an [`IllegalStateError`] if `inlet` is being read already, the error of a pull of a closed inlet,
  /// and the error of an `and_then` that runs at once. An error of a later function fails the stage.
  pub fn read_n<T: Send + 'static>(
    &mut self,
    inlet: InletId,
    count: usize,
    and_then: impl FnOnce(&mut StageContext<'_>, Vec<T>) -> Result<(), StreamError> + Send + 'static,
    on_close: impl FnOnce(&mut StageContext<'_>, Vec<T>) -> Result<(), StreamError> + Send + 'static,
  ) -> Result<(), StreamError> {
    let mut elements = Vec::new();
    if count > 0 && self.is_available_in(inlet) {
      elements.push(self.grab(inlet)?);
    }
    if elements.len() == count {
      return and_then(self, elements);
    }
    if self.reading_mut(inlet).is_some() {
      let message = format!("already reading on inlet {}", inlet.index());
      return Err(StreamError::from_error(IllegalStateError::new(message)));
    }
    if !self.has_been_pulled(inlet) {
      self.pull(inlet).map_err(StreamError::from_protocol)?;
    }
    *self.reading_mut(inlet) = Some(Box::new(ReadN { count, elements: DropOneByOne(elements), and_then, on_close }));
    Ok(())
  }
}
