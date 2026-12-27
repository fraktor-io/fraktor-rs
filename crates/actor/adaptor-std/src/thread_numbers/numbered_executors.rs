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

//! How a factory makes an executor whose threads a counter numbers.

use alloc::boxed::Box;
use std::sync::Arc;

use fraktor_actor_port::{executor::ExecutorSettings, thread::ThreadNumbers, DispatcherExecutor};

use crate::thread_pool::ThreadPoolConfig;

/// Makes executors whose threads take their numbers from a given counter.
pub(crate) trait NumberedExecutors: Send + Sync {
  /// Returns a new executor named after `name`, with `settings` ahead of what
  /// the factory has.
  fn make(
    &self,
    name: &str,
    settings: Option<&ExecutorSettings>,
    numbers: Arc<dyn ThreadNumbers>,
  ) -> Box<dyn DispatcherExecutor>;

  /// Returns the pool of a pinned dispatcher with the section `settings`, or
  /// `None` when the executor of that section is not a thread pool
  /// (`Dispatchers.scala:383-393`).
  fn pinned_config(&self, settings: &ExecutorSettings) -> Option<ThreadPoolConfig>;
}
