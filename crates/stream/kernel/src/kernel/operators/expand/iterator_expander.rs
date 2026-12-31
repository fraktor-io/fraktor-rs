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

//! Expander of `expand(expander)` (`Flow.scala:2555`).

use alloc::boxed::Box;

use super::Expander;
use crate::kernel::{buffer::release, error::StreamError};

pub(crate) type ExpandIter<Out> = Box<dyn Iterator<Item = Result<Out, StreamError>> + Send>;
pub(crate) type ExpandFn<In, Out> = Box<dyn FnMut(In) -> Result<ExpandIter<Out>, StreamError> + Send>;

/// Replays the iterator that the user function returned for the last element.
pub(crate) struct IteratorExpander<In, Out> {
  expander: ExpandFn<In, Out>,
  /// `None` behind the end, also if the iterator would go on there.
  current: Option<ExpandIter<Out>>,
}

impl<In, Out> IteratorExpander<In, Out> {
  pub(crate) fn new(expander: ExpandFn<In, Out>) -> Self {
    Self { expander, current: None }
  }
}

impl<In: Send, Out: Send> Expander<In, Out> for IteratorExpander<In, Out> {
  fn expand(&mut self, elem: In) -> Result<(), StreamError> {
    let iter = (self.expander)(elem)?;
    release(self.current.replace(iter));
    Ok(())
  }

  fn next(&mut self) -> Option<Result<Out, StreamError>> {
    let current = self.current.as_mut()?;
    let item = StreamError::catching(|| current.next()).unwrap_or_else(|panic| Some(Err(panic)));
    if item.is_none() {
      release(self.current.take());
    }
    item
  }

  fn clear(&mut self) {
    release(self.current.take());
  }
}
