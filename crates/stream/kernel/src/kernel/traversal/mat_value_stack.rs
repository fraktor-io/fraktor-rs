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

//! The `matValueStack` of a materialization (`PhasedFusingActorMaterializer.scala:517,538-566,590`).

use alloc::vec::Vec;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_domain::traversal::{MatOpKind, MatStackDelta};

use super::MatValue;
use crate::kernel::error::StreamError;

#[cfg(test)]
#[path = "mat_value_stack_test.rs"]
mod tests;

/// Materialized values of the modules visited so far, with the proven depth of the stack.
#[derive(Default)]
pub(crate) struct MatValueStack {
  values: DropOneByOne<Vec<MatValue>>,
  depth: u32,
}

impl MatValueStack {
  /// Pushes the materialized value of an atomic module.
  pub(crate) fn push_atomic(&mut self, value: MatValue) -> Result<(), StreamError> {
    self.advance(MatOpKind::MaterializeAtomic, "matValueStack overflow")?;
    self.values.push(value);
    Ok(())
  }

  /// Pushes [`NotUsed`](super::NotUsed).
  pub(crate) fn push_not_used(&mut self) -> Result<(), StreamError> {
    self.advance(MatOpKind::PushNotUsed, "matValueStack overflow on PushNotUsed")?;
    self.values.push(MatValue::not_used());
    Ok(())
  }

  /// Drops the top value.
  pub(crate) fn pop(&mut self) -> Result<(), StreamError> {
    self.advance(MatOpKind::Pop, "matValueStack underflow on Pop")?;
    drop(self.values.pop());
    Ok(())
  }

  /// Replaces the top value by its transformation.
  pub(crate) fn transform(
    &mut self,
    transform: &dyn Fn(MatValue) -> Result<MatValue, StreamError>,
  ) -> Result<(), StreamError> {
    self.advance(MatOpKind::Transform, "matValueStack underflow on Transform")?;
    let top = self.take("matValueStack empty on Transform")?;
    self.values.push(transform(top)?);
    Ok(())
  }

  /// Replaces the two top values by their combination; `reverse` passes the lower one first.
  pub(crate) fn compose(
    &mut self,
    combine: &dyn Fn(MatValue, MatValue) -> Result<MatValue, StreamError>,
    reverse: bool,
  ) -> Result<(), StreamError> {
    self.advance(MatOpKind::Compose, "matValueStack underflow on Compose")?;
    let first = self.take("matValueStack empty on Compose")?;
    let second = self.take("matValueStack missing second operand on Compose")?;
    self.values.push(if reverse { combine(second, first)? } else { combine(first, second)? });
    Ok(())
  }

  /// Returns the only value left, the materialized value of the graph.
  pub(crate) fn finish(mut self) -> Result<MatValue, StreamError> {
    if self.values.len() != 1 {
      return Err(StreamError::from_message("matValueStack must contain exactly one final materialized value"));
    }
    self.take("matValueStack unexpectedly empty")
  }

  fn advance(&mut self, operation: MatOpKind, failure: &'static str) -> Result<(), StreamError> {
    self.depth = MatStackDelta::apply_delta(self.depth, operation).ok_or_else(|| StreamError::from_message(failure))?;
    Ok(())
  }

  fn take(&mut self, failure: &'static str) -> Result<MatValue, StreamError> {
    self.values.pop().ok_or_else(|| StreamError::from_message(failure))
  }
}
