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

//! A run of a piped future's poller, handed back to the poller actor on a
//! later scheduler tick.

use alloc::sync::Arc;

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef as ClassicActorRef, scheduler::SchedulerTask};
use spin::Mutex;

use crate::{
  context::PipedRun,
  internal::adapter::{pipe::PipeHandles, pipe::PipePollActor},
};

/// Hands a [`PipedRun`] back to the poller actor on a later scheduler tick,
/// so that the poll runs in the actor's receive, under the failure boundary
/// every receive has, and a future that panics fails the poller actor
/// instead of the task that drives the scheduler.
pub(crate) struct DeferredPipedRun {
  poller: ClassicActorRef,
  handles: Arc<Mutex<PipeHandles>>,
  run: Mutex<Option<PipedRun>>,
}

impl DeferredPipedRun {
  pub(crate) fn new(poller: ClassicActorRef, handles: Arc<Mutex<PipeHandles>>, run: PipedRun) -> Self {
    Self { poller, handles, run: Mutex::new(Some(run)) }
  }
}

impl SchedulerTask for DeferredPipedRun {
  fn run(&self) {
    let run = self.run.lock().take();
    if let Some(run) = run {
      PipePollActor::hand_deferred(&self.poller, &self.handles, run);
    }
  }
}
