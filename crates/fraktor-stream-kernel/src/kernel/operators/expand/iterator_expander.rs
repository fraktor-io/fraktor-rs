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
use core::iter::Fuse;

use super::Expander;
use crate::kernel::error::StreamError;

pub(crate) type ExpandIter<Out> = Box<dyn Iterator<Item = Result<Out, StreamError>> + Send>;
pub(crate) type ExpandFn<In, Out> = Box<dyn FnMut(In) -> Result<ExpandIter<Out>, StreamError> + Send>;

/// Replays the iterator that the user function returned for the last element.
pub(crate) struct IteratorExpander<In, Out> {
  expander: ExpandFn<In, Out>,
  current: Option<Fuse<ExpandIter<Out>>>,
}

impl<In, Out> IteratorExpander<In, Out> {
  pub(crate) fn new(expander: ExpandFn<In, Out>) -> Self {
    Self { expander, current: None }
  }
}

impl<In: Send, Out: Send> Expander<In, Out> for IteratorExpander<In, Out> {
  fn expand(&mut self, elem: In) -> Result<(), StreamError> {
    let iter = (self.expander)(elem)?;
    self.current = Some(iter.fuse());
    Ok(())
  }

  fn next(&mut self) -> Option<Result<Out, StreamError>> {
    let current = self.current.as_mut()?;
    match StreamError::catching(|| current.next()) {
      | Ok(item) => item,
      | Err(panic) => Some(Err(panic)),
    }
  }

  fn clear(&mut self) {
    self.current = None;
  }
}
