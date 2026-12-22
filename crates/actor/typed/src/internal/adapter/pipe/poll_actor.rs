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

//! The system actor that runs the polls of piped futures.

use alloc::{boxed::Box, sync::Arc};
use core::{
  sync::atomic::{AtomicUsize, Ordering},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    scheduler::{Scheduler, SchedulerTask, TaskExecutor},
    supervision::{ActorError, FailureCause},
    Actor, ActorContext as ClassicActorContext,
  },
  message::Message,
};
use fraktor_actor_port::execution_host;
use spin::Mutex;

use crate::{
  context::PipedRun,
  internal::{
    adapter::{pipe::DeferredPipedRun, pipe::PipeHandles, pipe::PollPiped},
    context::HandOverMark,
  },
};

/// Runs the polls that wakes of piped futures hand over, one poll per
/// message, so that no future is polled on the stack of the code that wakes
/// it, and releases the futures piped in its system when it stops.
///
/// A message reaches the actor on a later turn of its dispatcher. A
/// dispatcher whose execution context runs a task on the caller's stack
/// could deliver it — or another already-queued run — while a hand-off is
/// still on the stack; the actor then defers the run to the next scheduler
/// tick instead of polling.
pub(crate) struct PipePollActor {
  handles: Arc<Mutex<PipeHandles>>,
  handing: Arc<AtomicUsize>,
}

impl PipePollActor {
  /// The poller actor that releases the futures of `handles` when it stops.
  pub(crate) const fn new(handles: Arc<Mutex<PipeHandles>>, handing: Arc<AtomicUsize>) -> Self {
    Self { handles, handing }
  }

  /// Hands `run` from a wake to `poller`, marking the poller's hand-off so
  /// an inline execution context defers any queued run rather than polling
  /// on the waker's stack, and parking `run` if `poller` is already
  /// terminated before all registered futures are released.
  pub(crate) fn hand(
    poller: &ClassicActorRef,
    handles: &Arc<Mutex<PipeHandles>>,
    handing: &AtomicUsize,
    run: PipedRun,
  ) {
    if poller.is_terminated() {
      let refused = handles.lock().park_or_reject(run);
      drop(refused);
    } else {
      let marked = HandOverMark::new(handing);
      poller.tell(PollPiped::new(run, Arc::clone(handles)), poller.no_sender());
      drop(marked);
    }
  }

  /// Hands a deferred `run` back to `poller` on a scheduler tick, without
  /// marking a wake hand-off.
  pub(crate) fn hand_deferred(poller: &ClassicActorRef, handles: &Arc<Mutex<PipeHandles>>, run: PipedRun) {
    if poller.is_terminated() {
      let refused = handles.lock().park_or_reject(run);
      drop(refused);
    } else {
      poller.tell(PollPiped::new(run, Arc::clone(handles)), poller.no_sender());
    }
  }

  fn defer(
    scheduler: &Arc<dyn Scheduler>,
    executor: &Arc<dyn TaskExecutor>,
    poller: ClassicActorRef,
    handles: Arc<Mutex<PipeHandles>>,
    run: PipedRun,
  ) {
    let task: Arc<dyn SchedulerTask> =
      Arc::from(Box::new(DeferredPipedRun::new(poller, handles, run)) as Box<dyn SchedulerTask>);
    // The scheduler rounds a positive delay up to its next tick.
    match scheduler.schedule_once(Duration::from_nanos(1), task, Arc::clone(executor)) {
      | Ok(cancellable) => drop(cancellable),
      | Err(refused) => drop(refused),
    }
  }
}

impl Actor for PipePollActor {
  fn receive(&mut self, context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(run) = message.downcast_ref::<PollPiped>().and_then(PollPiped::take) {
      if self.handing.load(Ordering::SeqCst) > 0 || run.is_handing_over() {
        Self::defer(
          &context.scheduler(),
          &context.default_task_executor(),
          context.self_ref(),
          Arc::clone(&self.handles),
          run,
        );
      } else {
        run.run();
      }
    }
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    match PipeHandles::release_all(&self.handles) {
      | Some(payload) => execution_host().resume(payload),
      | None => Ok(()),
    }
  }

  fn pre_restart(
    &mut self,
    _context: &mut ClassicActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    // The handles outlive a restart: only a stop releases the futures.
    Ok(())
  }
}
