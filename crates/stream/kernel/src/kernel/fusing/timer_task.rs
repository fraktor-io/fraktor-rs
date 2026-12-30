// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! One registered scheduler task of a stage (`TimerMessages.Timer`, `GraphStage.scala:1997-2006`).

use fraktor_actor_kernel::kernel::actor::scheduler::Cancellable;

use crate::kernel::sync::Arc;

/// Owns the task of one timer. The task is cancelled when its owner lets go of it, whatever the reason:
/// the timer fired for the last time, was replaced or cancelled, or its stage, shell or actor ended.
///
/// Drop it outside every lock, because the scheduler takes locks of its own.
pub(crate) struct TimerTask(Arc<dyn Cancellable>);

impl TimerTask {
  pub(crate) const fn new(task: Arc<dyn Cancellable>) -> Self {
    Self(task)
  }
}

impl Drop for TimerTask {
  fn drop(&mut self) {
    self.0.cancel();
  }
}
