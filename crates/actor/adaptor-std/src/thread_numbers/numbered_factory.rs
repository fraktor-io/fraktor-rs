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

//! A factory of executors that share the counter of an actor system.

use alloc::boxed::Box;
use std::sync::Arc;

use fraktor_actor_port::{
  executor::ExecutorSettings, thread::ThreadNumbers, DispatcherExecutor, DispatcherExecutorFactory,
};

use super::NumberedExecutors;
use crate::thread_pool::ThreadPoolExecutor;

/// Makes the executors of `F`, whose threads all take their numbers from one
/// counter.
///
/// Plays the part of the copies of a system's `MonitorableThreadFactory` that
/// the executors of the system get (`AbstractDispatcher.scala:517-520`,
/// `ThreadPoolBuilder.scala:253`).
pub(crate) struct NumberedFactory<F> {
  factory: F,
  numbers: Arc<dyn ThreadNumbers>,
}

impl<F> NumberedFactory<F> {
  pub(crate) fn new(factory: F, numbers: Box<dyn ThreadNumbers>) -> Self {
    Self { factory, numbers: Arc::from(numbers) }
  }
}

impl<F: NumberedExecutors + Clone + 'static> DispatcherExecutorFactory for NumberedFactory<F> {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.factory.make(name, None, Arc::clone(&self.numbers))
  }

  fn create_with_settings(&self, name: &str, settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    self.factory.make(name, Some(settings), Arc::clone(&self.numbers))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ThreadPoolExecutor::pinned(name, None, Arc::clone(&self.numbers)))
  }

  fn create_pinned_with_settings(&self, name: &str, settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    Box::new(ThreadPoolExecutor::pinned(name, self.factory.pinned_config(settings), Arc::clone(&self.numbers)))
  }

  fn makes_thread_pool(&self, settings: &ExecutorSettings) -> bool {
    self.factory.pinned_config(settings).is_some()
  }

  fn numbered_by(&self, numbers: Box<dyn ThreadNumbers>) -> Option<Box<dyn DispatcherExecutorFactory>> {
    Some(Box::new(Self::new(self.factory.clone(), numbers)))
  }
}
