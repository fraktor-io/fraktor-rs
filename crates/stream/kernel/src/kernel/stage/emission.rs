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

//! An emission that waits for the demand of its outlet (`Emitting`, `GraphStage.scala:1278-1382`).

mod pending_values;

pub(crate) use pending_values::PendingValues;

use alloc::boxed::Box;
use core::any::Any;

use super::StageContext;
use crate::kernel::error::StreamError;

type Element = Box<dyn Any + Send>;
type Rest = PendingValues<Box<dyn Iterator<Item = Element> + Send>>;
type AndThen = Box<dyn FnOnce(&mut StageContext<'_>) -> Result<(), StreamError> + Send>;

/// One entry of the emit queue of an outlet.
pub(crate) enum Emission {
  /// The elements of one `emit` or `emit_multiple` call that are not pushed yet.
  Elements {
    next: Element,
    /// The elements behind `next` (`EmittingIterator`).
    rest: Option<Rest>,
    /// Runs once the last element is pushed (`andThen`).
    and_then: Option<AndThen>,
  },
  /// The elements of an `emit_multiple_spliterator` call that are not pushed yet (`EmittingSpliterator`).
  Advancing { elements: Rest, and_then: AndThen },
  /// `EmittingCompletion`.
  Completion,
}

impl Emission {
  /// `EmittingSingle`.
  pub(crate) fn single(element: Element) -> Self {
    Self::Elements { next: element, rest: None, and_then: None }
  }

  /// Drops what will not be pushed any more: `next`, the iterator behind it and `and_then`, each in a step of its own.
  pub(crate) fn release(self, outcome: &mut Result<(), StreamError>) {
    let (next, rest, and_then) = match self {
      | Self::Elements { next, rest, and_then } => (Some(next), rest, and_then),
      | Self::Advancing { elements, and_then } => (None, Some(elements), Some(and_then)),
      | Self::Completion => return,
    };
    StreamError::release_each(outcome, next);
    rest.into_iter().for_each(|mut rest| rest.release(outcome));
    StreamError::release_each(outcome, and_then);
  }
}
