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

//! The reading that has taken the place of the handler of an inlet (`Reading`, `GraphStage.scala:1112-1138`).

use alloc::boxed::Box;

use super::StageContext;
use crate::kernel::{error::StreamError, shape::InletId};

/// What an inlet does while a stage reads from it. The handler of the inlet stays where it is, and gets the
/// events again once the reading is gone.
pub(crate) trait Reading: Send {
  /// Takes the element that `inlet` has got, and pulls the next one or ends the reading.
  fn on_push(self: Box<Self>, cx: &mut StageContext<'_>, inlet: InletId) -> Result<(), StreamError>;

  /// Ends the reading of an inlet that completed too early. The handler hears of the completion after this.
  fn on_upstream_finish(self: Box<Self>, cx: &mut StageContext<'_>) -> Result<(), StreamError>;

  /// Drops a reading that does not end, each value of the user in a step of its own.
  fn release(self: Box<Self>, outcome: &mut Result<(), StreamError>);
}
