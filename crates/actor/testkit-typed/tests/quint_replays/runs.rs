// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A dispatcher whose runs a replay takes one by one.

use std::{
  collections::VecDeque,
  result,
  sync::{Arc, Mutex},
};

use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable};

/// The runs that a dispatcher has been given.
#[derive(Clone, Default)]
pub(crate) struct Runs(Arc<Mutex<VecDeque<Runnable>>>);

impl Runs {
  pub(crate) fn is_empty(&self) -> bool {
    self.0.lock().unwrap().is_empty()
  }

  /// Runs the next one, and returns whether there was one.
  pub(crate) fn run_next(&self) -> bool {
    let next = self.0.lock().unwrap().pop_front();
    next.map(Runnable::run).is_some()
  }
}

impl DispatcherExecutor for Runs {
  fn execute(&self, task: Runnable) -> result::Result<(), RejectedExecution> {
    self.0.lock().unwrap().push_back(task);
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for Runs {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}
