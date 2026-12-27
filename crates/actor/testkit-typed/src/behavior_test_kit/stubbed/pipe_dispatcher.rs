// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The dispatcher of the futures piped in a `BehaviorTestKit`.

use std::{any::Any, sync::Arc};

use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_actor_port::ExecutionFailure;

use super::pipe::StubbedPipe;
use crate::behavior_test_kit::piped_run_envelope::{PipedRunEnvelope, ReadySlot};

type PushRun = Box<dyn Fn(Box<dyn Any + Send>) + Send + Sync>;

/// Queues each later poll of one piped future in the self inbox, where
/// `BehaviorTestKit::run_one` runs it.
pub(crate) struct StubbedPipeDispatcher {
  pipe: Arc<StubbedPipe>,
  ready: ReadySlot,
  push: PushRun,
}

impl StubbedPipeDispatcher {
  pub(crate) fn new(pipe: Arc<StubbedPipe>, ready: ReadySlot, push: PushRun) -> Self {
    Self { pipe, ready, push }
  }
}

impl TaskExecutor for StubbedPipeDispatcher {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    (self.push)(Box::new(PipedRunEnvelope::new(task, Arc::clone(&self.pipe), Arc::clone(&self.ready))));
    Ok(())
  }
}
