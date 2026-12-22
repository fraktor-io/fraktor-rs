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

//! Timer callback of a stage (`TimerGraphStageLogic.onTimer`).

use super::TimerKey;
use crate::kernel::{error::StreamError, stage::StageContext};

/// Receives the timers of one stage that fire while their generation is still active.
pub trait TimerHandler: Send {
  /// Invoked inside the stage's interpreter when the timer `key` fires (`onTimer`).
  ///
  /// # Errors
  ///
  /// An error fails the stage, as an exception thrown from `onTimer` does.
  fn on_timer(&mut self, cx: &mut StageContext<'_>, key: TimerKey) -> Result<(), StreamError>;
}
