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

//! The message that hands a run of a piped future's poller to the poller
//! actor.

use alloc::sync::Arc;

use spin::Mutex;

use crate::{context::PipedRun, internal::adapter::pipe::PipeHandles};

/// Carries one [`PipedRun`] to the system's poller actor, taken once.
///
/// If dropped without being taken (for example when a tell is refused after
/// the poller mailbox closed before `post_stop` ran), the run is parked in
/// `handles` until all registered futures are released rather than dropped
/// on the caller's stack.
pub(crate) struct PollPiped {
  run: Mutex<Option<PipedRun>>,
  handles: Arc<Mutex<PipeHandles>>,
}

impl PollPiped {
  pub(crate) fn new(run: PipedRun, handles: Arc<Mutex<PipeHandles>>) -> Self {
    Self { run: Mutex::new(Some(run)), handles }
  }

  /// Takes the run out, leaving the message empty.
  pub(crate) fn take(&self) -> Option<PipedRun> {
    self.run.lock().take()
  }
}

impl Drop for PollPiped {
  fn drop(&mut self) {
    let run = self.run.lock().take();
    if let Some(run) = run {
      let refused = self.handles.lock().park_or_reject(run);
      drop(refused);
    }
  }
}
