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

//! The upstream a context pipeline pulls from.

use super::ContextPoll;

/// The input of a context pipeline: the stage's inlet, or the pipeline in front of a `via`.
pub(crate) trait ContextSource<T> {
  /// Takes the next input value, or tells why there is none.
  fn poll(&mut self) -> ContextPoll<T>;

  /// Returns whether upstream failed: operators that buffer drop what they hold, as Pekko's
  /// operators do when they fail the stage.
  fn is_failing(&self) -> bool;

  /// Tells upstream that no more input is needed, as a truncating operator cancels its
  /// inlet when it completes.
  fn cancel(&mut self);
}
