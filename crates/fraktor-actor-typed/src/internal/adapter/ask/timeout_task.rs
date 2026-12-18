// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Scheduler task that completes a pending typed `ask` with a timeout.

use alloc::{boxed::Box, sync::Arc};

use fraktor_actor_kernel::kernel::{actor::scheduler::SchedulerTask, actor::FunctionRef};
use spin::Mutex;

use crate::internal::adapter::ask::AskSlot;

/// What the task runs once it completes the ask, given the reply reference to
/// remove.
type OnTimeout = Box<dyn FnOnce(Option<FunctionRef>) + Send>;

/// Fires once when a typed `ask` reaches its deadline and no reply has
/// claimed completion yet.
pub(crate) struct AskTimeoutTask {
  slot: Arc<Mutex<AskSlot>>,
  on_timeout: Mutex<Option<OnTimeout>>,
}

impl AskTimeoutTask {
  /// Creates a timeout task guarded by `slot`.
  pub(crate) fn new(slot: Arc<Mutex<AskSlot>>, on_timeout: impl FnOnce(Option<FunctionRef>) + Send + 'static) -> Self {
    Self { slot, on_timeout: Mutex::new(Some(Box::new(on_timeout))) }
  }
}

impl SchedulerTask for AskTimeoutTask {
  fn run(&self) {
    let completion = self.slot.lock().complete();
    drop(completion.cancellable);
    if completion.won {
      let action = self.on_timeout.lock().take();
      if let Some(run) = action {
        run(completion.reply);
      }
    }
  }
}
