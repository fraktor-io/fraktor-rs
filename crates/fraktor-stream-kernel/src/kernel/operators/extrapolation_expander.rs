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

//! Expander of `extrapolate(extrapolator)`: `Iterator.single(u) ++ extrapolator(u)`
//! (`Flow.scala:2586-2593`).

use alloc::boxed::Box;
use core::{iter::Fuse, mem};

use super::Expander;
use crate::kernel::error::StreamError;

type ExtrapolateIter<T> = Box<dyn Iterator<Item = Result<T, StreamError>> + Send>;
pub(crate) type ExtrapolateFn<T> = Box<dyn FnMut(&T) -> Result<ExtrapolateIter<T>, StreamError> + Send>;

/// Position in `Iterator.single(u) ++ extrapolator(u)`.
enum Extrapolation<T> {
  Empty,
  /// `u` itself is next.
  Head(T),
  /// `u` was emitted; `extrapolator(u)` runs only when the next element is needed, like the
  /// by-name argument of Scala's `++`.
  Seeded(T),
  Tail(Fuse<ExtrapolateIter<T>>),
}

/// Emits each upstream element first, then its extrapolation.
pub(crate) struct ExtrapolationExpander<T> {
  extrapolator: ExtrapolateFn<T>,
  current: Extrapolation<T>,
}

impl<T> ExtrapolationExpander<T> {
  pub(crate) fn new(extrapolator: ExtrapolateFn<T>) -> Self {
    Self { extrapolator, current: Extrapolation::Empty }
  }
}

impl<T: Clone + Send> Expander<T, T> for ExtrapolationExpander<T> {
  fn expand(&mut self, elem: T) -> Result<(), StreamError> {
    self.current = Extrapolation::Head(elem);
    Ok(())
  }

  fn next(&mut self) -> Option<Result<T, StreamError>> {
    match mem::replace(&mut self.current, Extrapolation::Empty) {
      | Extrapolation::Empty => None,
      | Extrapolation::Head(elem) => {
        let emitted = elem.clone();
        self.current = Extrapolation::Seeded(elem);
        Some(Ok(emitted))
      },
      | Extrapolation::Seeded(seed) => {
        let extrapolator = &mut self.extrapolator;
        match StreamError::catching(|| extrapolator(&seed)) {
          | Ok(Ok(tail)) => {
            self.current = Extrapolation::Tail(tail.fuse());
            self.next()
          },
          | Ok(Err(error)) | Err(error) => Some(Err(error)),
        }
      },
      | Extrapolation::Tail(mut tail) => {
        let item = match StreamError::catching(|| tail.next()) {
          | Ok(item) => item,
          | Err(panic) => Some(Err(panic)),
        };
        self.current = Extrapolation::Tail(tail);
        item
      },
    }
  }

  fn clear(&mut self) {
    self.current = Extrapolation::Empty;
  }
}
