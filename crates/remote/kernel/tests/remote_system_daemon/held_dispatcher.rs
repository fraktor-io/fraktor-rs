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

//! A dispatcher that runs nothing until the test asks for it.

use std::{
  collections::VecDeque,
  sync::{Arc, Mutex},
};

use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};

/// Holds back an actor below each child, so that the child cannot end before the test lets it.
#[derive(Clone, Default)]
pub(crate) struct HeldDispatcher(Arc<Mutex<VecDeque<Runnable>>>);

impl HeldDispatcher {
  /// Runs what has been handed over so far. Returns whether there was anything.
  pub(crate) fn run(&self) -> bool {
    let tasks: Vec<Runnable> = self.0.lock().expect("tasks").drain(..).collect();
    let has_run = !tasks.is_empty();
    for task in tasks {
      task.run();
    }
    has_run
  }
}

impl DispatcherExecutor for HeldDispatcher {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.0.lock().expect("tasks").push_back(task);
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for HeldDispatcher {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}
