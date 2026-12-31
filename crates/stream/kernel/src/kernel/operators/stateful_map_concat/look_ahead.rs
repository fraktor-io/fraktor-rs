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

//! An iterator that tells whether it has a next element (`Iterator.hasNext`).

#[cfg(test)]
#[path = "look_ahead_test.rs"]
mod tests;

use super::StatefulMapConcatElements;
use crate::kernel::{buffer::release, error::StreamError};

/// Elements with an answer to `hasNext`.
///
/// The bounds of the iterator answer first, so an element that is certain to come is not computed before
/// it is asked for. Only if they leave it open, the next element is computed and kept.
pub(crate) struct LookAhead<Out> {
  /// `None` behind the end, as `hasNext` stays false once it was, but an iterator may go on behind its `None`.
  elements: Option<StatefulMapConcatElements<Out>>,
  peeked: Option<Result<Out, StreamError>>,
}

impl<Out> LookAhead<Out> {
  pub(crate) fn new(elements: StatefulMapConcatElements<Out>) -> Self {
    Self { elements: Some(elements), peeked: None }
  }

  /// Drops the element that was computed ahead, and then the iterator, each in a step of its own.
  pub(crate) fn release(self) {
    release(self.peeked);
    release(self.elements);
  }

  /// Returns whether there is another element. An element that is an error counts, as it fails only when
  /// it is taken; a panic of the iterator is the error of this call.
  pub(crate) fn has_next(&mut self) -> Result<bool, StreamError> {
    if self.peeked.is_some() {
      return Ok(true);
    }
    let Some(elements) = &self.elements else { return Ok(false) };
    match StreamError::catching(|| elements.size_hint())? {
      | (_, Some(0)) => Ok(false),
      | (0, _) => {
        self.peeked = self.advance()?;
        Ok(self.peeked.is_some())
      },
      | _ => Ok(true),
    }
  }

  /// Runs the iterator, and lets go of it at its end without a panic of its destructor.
  fn advance(&mut self) -> Result<Option<Result<Out, StreamError>>, StreamError> {
    let Some(elements) = &mut self.elements else { return Ok(None) };
    let next = StreamError::catching(|| elements.next())?;
    if next.is_none() {
      release(self.elements.take());
    }
    Ok(next)
  }

  /// Takes the next element.
  pub(crate) fn next(&mut self) -> Result<Out, StreamError> {
    match self.peeked.take() {
      | Some(element) => element,
      | None => self.advance()?.ok_or_else(|| StreamError::from_message("next on empty iterator"))?,
    }
  }
}
