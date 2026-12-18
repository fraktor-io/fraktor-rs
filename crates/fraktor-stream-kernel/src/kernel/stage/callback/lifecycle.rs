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

//! The start and the stop of one async callback, whatever its event type
//! (`ConcurrentAsyncCallback.onStart`, `GraphStageLogic.afterPostStop`).

use super::StopLeftovers;
use crate::kernel::stage::AsyncBinding;

/// What the stage does with each of its async callbacks when it starts and when it stops.
pub(crate) trait AsyncCallbackLifecycle: Send {
  /// Binds the callback to the started stage and hands its early events to the interpreter.
  fn start(&self, binding: &AsyncBinding);

  /// Closes the intake of the callback (later events are rejected) and returns what it held,
  /// without dropping or notifying anything.
  fn close(&self) -> StopLeftovers;
}
