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

//! What a context operator does with the element it was given.

use crate::kernel::error::StreamError;

/// The answer of a [`ContextOperator`](super::ContextOperator) to one element.
pub(crate) enum ContextStep<T> {
  /// Emit this value.
  Emit(T),
  /// Drop the element and pull the next one.
  Skip,
  /// Emit this value and complete the stage.
  EmitAndFinish(T),
  /// Complete the stage without emitting.
  Finish,
  /// Fail the stage, whatever the supervision strategy is.
  Fail(StreamError),
}
