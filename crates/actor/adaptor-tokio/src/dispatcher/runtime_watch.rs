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

//! What tells the threads of an executor that their runtime has ended.

use core::future::pending;
use std::sync::{Arc, Weak};

use tokio::{runtime::Handle, task::AbortHandle};

use super::run_queue::RunQueue;

/// Tells a queue in its drop that the runtime has ended.
///
/// A task of the runtime holds it and never ends by itself, so the runtime drops
/// it when it ends. The task holds it before its first poll, because a runtime can
/// end without one.
pub(super) struct RuntimeWatch(Weak<RunQueue>);

impl RuntimeWatch {
  /// Watches the runtime of `handle` for `queue`, until the task of the returned
  /// handle is aborted. On a runtime that has ended, the queue hears of it at once.
  pub(super) fn start(queue: &Arc<RunQueue>, handle: &Handle) -> AbortHandle {
    let watch = Self(Arc::downgrade(queue));
    let task = handle.spawn(async move {
      let _watch = watch;
      pending::<()>().await;
    });
    task.abort_handle()
  }
}

impl Drop for RuntimeWatch {
  fn drop(&mut self) {
    if let Some(queue) = self.0.upgrade() {
      queue.retire();
    }
  }
}
