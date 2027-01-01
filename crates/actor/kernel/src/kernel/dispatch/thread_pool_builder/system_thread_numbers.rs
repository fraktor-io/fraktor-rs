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

//! The one counter of the threads of an actor system, and their uncaught failures.

use alloc::boxed::Box;

use fraktor_actor_port::{thread::ThreadNumbers, DispatcherExecutorFactory, PanicPayload};
use portable_atomic::{AtomicUsize, Ordering};

use crate::kernel::sync::Arc;

/// Logs what ended the thread of this name, and returns what is left to drop.
pub(super) type UncaughtReport = dyn Fn(&str, PanicPayload) -> Option<PanicPayload> + Send + Sync;

/// The counter and the handler of uncaught failures that the thread factory of a
/// system shares with its copies and with the executors of the system.
#[derive(Clone)]
pub(crate) struct SystemThreadNumbers {
  /// The last number that a thread took.
  last: Arc<AtomicUsize>,
  /// `None` when the platform cannot catch panics.
  uncaught: Option<Arc<UncaughtReport>>,
}

impl SystemThreadNumbers {
  /// A counter that has given no number yet.
  pub(super) fn new() -> Self {
    Self { last: Arc::new(AtomicUsize::new(0)), uncaught: None }
  }

  /// Returns this counter with `uncaught` as the handler of uncaught failures.
  pub(super) fn reporting_to(self, uncaught: Arc<UncaughtReport>) -> Self {
    Self { uncaught: Some(uncaught), ..self }
  }

  /// Returns the factory with which the system makes the executors of
  /// `factory`, whose threads take their numbers here and report here what
  /// ends them (`AbstractDispatcher.scala:517-520`).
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

  fn uncaught(&self, thread_name: &str, payload: PanicPayload) -> Option<PanicPayload> {
    match &self.uncaught {
      | Some(uncaught) => uncaught(thread_name, payload),
      | None => Some(payload),
    }
  }
}
