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

//! The one counter of the threads of an actor system.

use alloc::boxed::Box;

use fraktor_actor_port::{thread::ThreadNumbers, DispatcherExecutorFactory};
use portable_atomic::{AtomicUsize, Ordering};

use crate::kernel::sync::Arc;

/// The counter that the thread factory of a system shares with its copies and
/// with the executors of the system.
#[derive(Clone)]
pub(crate) struct SystemThreadNumbers {
  /// The last number that a thread took.
  last: Arc<AtomicUsize>,
}

impl SystemThreadNumbers {
  /// A counter that has given no number yet.
  pub(super) fn new() -> Self {
    Self { last: Arc::new(AtomicUsize::new(0)) }
  }

  /// Returns the factory with which the system makes the executors of
  /// `factory`, whose threads take their numbers here
  /// (`AbstractDispatcher.scala:517-520`).
  pub(crate) fn for_threads_of(
    &self,
    factory: Arc<dyn DispatcherExecutorFactory>,
  ) -> Arc<dyn DispatcherExecutorFactory> {
    factory.numbered_by(Box::new(self.clone())).map_or(factory, Arc::from)
  }
}

impl ThreadNumbers for SystemThreadNumbers {
  fn next_number(&self) -> usize {
    self.last.fetch_add(1, Ordering::Relaxed).wrapping_add(1)
  }
}
