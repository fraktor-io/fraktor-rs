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

//! Alternative source returned by a `recoverWith` handler (`Ops.scala:2375-2435`).

use alloc::{boxed::Box, vec::Vec};
use core::iter;

use crate::kernel::error::StreamError;

type ElementIter<T> = Box<dyn Iterator<Item = T> + Send>;
type ResultIter<T> = Box<dyn Iterator<Item = Result<T, StreamError>> + Send>;

/// Shape of an alternative source, mirroring how `RecoverWith` treats each `Source` kind.
pub(crate) enum RecoverSourceKind<T> {
  /// `Source.empty`: completes the stage without counting an attempt.
  Empty,
  /// `Source.single` / iterable sources: emitted directly without counting an attempt.
  Presented(ElementIter<T>),
  /// `Source.failed`: counts an attempt and recovers again from its failure.
  Failed(StreamError),
  /// Any other source graph: counts an attempt and is run element by element; its failure is
  /// recovered again.
  Switched(ResultIter<T>),
  /// A source graph whose materialization fails: counts an attempt and fails the stage.
  MaterializationFailure(StreamError),
}

/// An alternative source for `recoverWith` / `recoverWithRetries`.
pub struct RecoverSource<T> {
  kind: RecoverSourceKind<T>,
}

impl<T: Send + 'static> RecoverSource<T> {
  /// `Source.empty`.
  #[must_use]
  pub const fn empty() -> Self {
    Self { kind: RecoverSourceKind::Empty }
  }

  /// `Source.single(element)`.
  #[must_use]
  pub fn single(element: T) -> Self {
    Self::from_iterator(iter::once(element))
  }

  /// `Source(elements)`: an iterable source emitted in order.
  #[must_use]
  pub fn from_vec(elements: Vec<T>) -> Self {
    Self::from_iterator(elements.into_iter())
  }

  /// `Source.fromIterator`: an iterator source emitted lazily on demand.
  #[must_use]
  pub fn from_iterator(elements: impl Iterator<Item = T> + Send + 'static) -> Self {
    Self { kind: RecoverSourceKind::Presented(Box::new(elements)) }
  }

  /// `Source.failed(error)`.
  #[must_use]
  pub const fn failed(error: StreamError) -> Self {
    Self { kind: RecoverSourceKind::Failed(error) }
  }

  /// A composed source graph (for example `Source(list).map(f)`) run element by element; the
  /// first `Err` fails it.
  #[must_use]
  pub fn from_graph(elements: impl Iterator<Item = Result<T, StreamError>> + Send + 'static) -> Self {
    Self { kind: RecoverSourceKind::Switched(Box::new(elements)) }
  }

  /// A source graph whose materialization fails with `error` (`createLogic` throws).
  #[must_use]
  pub const fn failing_materialization(error: StreamError) -> Self {
    Self { kind: RecoverSourceKind::MaterializationFailure(error) }
  }

  pub(crate) fn into_kind(self) -> RecoverSourceKind<T> {
    self.kind
  }
}
