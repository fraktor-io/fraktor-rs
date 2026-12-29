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

//! The executor of a calling-thread dispatcher.

use alloc::boxed::Box;

use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};

/// Runs each task on the thread that hands it over, before the call returns
/// (`CallingThreadDispatcher.executeTask`, `CallingThreadDispatcher.scala:248`).
///
/// It has no threads to end, as `CallingThreadDispatcher.shutdown` does
/// nothing (`:172`).
pub(crate) struct CallerExecutor;

impl DispatcherExecutor for CallerExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    task.run();
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for CallerExecutor {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(CallerExecutor)
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(CallerExecutor)
  }
}
