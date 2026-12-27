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

//! The state of one operator of a context flow in one materialization.

use super::ContextStep;
use crate::kernel::error::StreamError;

/// One operator of a [`FlowWithContext`](super::FlowWithContext), run by a
/// [`ContextStage`](super::ContextStage).
///
/// The stage asks for the next element only when downstream has a demand and the operator holds
/// nothing. An `Err` is the failure of a callback of the user; the supervision strategy decides about
/// it, and the operator has to be ready for the next element.
pub(crate) trait ContextOperator<I, T>: Send {
  /// Handles one element of upstream.
  ///
  /// # Errors
  ///
  /// Fails when a callback of the user panicked; the element is dropped.
  fn push(&mut self, element: I) -> Result<ContextStep<T>, StreamError>;

  /// Lets a panic of [`push`](Self::push) unwind instead of turning it into an `Err`, and returns
  /// whether the operator can do so. The stage asks for it when every failure stops the stream.
  ///
  /// An operator that keeps a failure for a later demand always catches it itself.
  fn let_panics_unwind(&mut self) -> bool {
    false
  }

  /// Forgets what `Supervision.Restart` resets. Most operators keep nothing that it resets.
  fn restart(&mut self) {}

  /// Returns whether another element can lead to an output; the stage completes on demand otherwise.
  fn wants_input(&self) -> bool {
    true
  }

  /// Takes the next value the operator holds, for one downstream demand.
  ///
  /// # Errors
  ///
  /// Fails when a callback of the user panicked while it made the value.
  fn next(&mut self) -> Result<Option<T>, StreamError> {
    Ok(None)
  }

  /// Returns whether [`next`](Self::next) has a value or a failure.
  fn has_next(&mut self) -> bool {
    false
  }

  /// Takes what the operator emits when upstream has completed.
  ///
  /// Only an operator that always has a downstream demand while it holds such a value returns one.
  fn finish(&mut self) -> Option<T> {
    None
  }
}
