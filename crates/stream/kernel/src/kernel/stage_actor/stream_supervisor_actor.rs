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

//! The actor whose cell hosts stream island actors and stage actors
//! (`StreamSupervisor`, `ActorMaterializerImpl.scala:223-251`).

use alloc::{string::String, vec::Vec};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    supervision::{ActorError, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  message::Message,
};
use portable_atomic::{AtomicBool, Ordering};

use super::{SnapshotCollector, StreamSupervisorCommand, StreamSupervisorReply, SupervisorAborts};
use crate::kernel::{
  materializer::RetainedRegistry,
  sync::{Arc, LockCell},
};

/// The collector is done (`CollectorCompleted`, `ActorMaterializerImpl.scala:213`).
#[derive(PartialEq)]
struct CollectorCompleted(ActorRef);

/// The stream supervisor actor; island actors are its children and stage actors are function
/// references on its cell.
pub(crate) struct StreamSupervisorActor {
  dispatcher: String,
  snapshot_collectors: Vec<ActorRef>,
  aborts: Arc<LockCell<SupervisorAborts>>,
  have_shut_down: Arc<AtomicBool>,
  retained_registry: Arc<RetainedRegistry>,
}

impl StreamSupervisorActor {
  pub(crate) const fn new(
    dispatcher: String,
    aborts: Arc<LockCell<SupervisorAborts>>,
    have_shut_down: Arc<AtomicBool>,
    retained_registry: Arc<RetainedRegistry>,
  ) -> Self {
    Self { dispatcher, snapshot_collectors: Vec::new(), aborts, have_shut_down, retained_registry }
  }

  /// Marks the materializer shut down, aborts retained boundaries, and runs non-actor abort hooks
  /// outside the lock (`ActorMaterializerImpl.scala:250`, `ActorGraphInterpreter.scala:1074-1079`).
  pub(crate) fn shutdown_state(
    aborts: &LockCell<SupervisorAborts>,
    have_shut_down: &AtomicBool,
    retained_registry: &RetainedRegistry,
  ) {
    have_shut_down.store(true, Ordering::Release);
    retained_registry.shutdown_all();
    let hooks = aborts.with(SupervisorAborts::take_all);
    for hook in hooks {
      hook();
    }
  }
}

impl Actor for StreamSupervisorActor {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::stopping_strategy()
  }

  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.aborts.with(SupervisorAborts::reopen);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(CollectorCompleted(collector)) = message.downcast_ref::<CollectorCompleted>() {
      self.snapshot_collectors.retain(|running| running != collector);
      return Ok(());
    }
    let Some(command) = message.downcast_ref::<StreamSupervisorCommand>() else {
      context.unhandled(message);
      return Ok(());
    };
    let sender = context.sender();
    let self_ref = context.self_ref();
    match command {
      | StreamSupervisorCommand::Materialize { props, name } => {
        let child = context.actor_of(props.as_ref().clone(), name).map_err(ActorError::custom)?;
        sender.tell(child, self_ref);
      },
      | StreamSupervisorCommand::GetChildren => {
        let children = context.children();
        sender.tell(StreamSupervisorReply::Children(children), self_ref);
      },
      | StreamSupervisorCommand::GetChildrenSnapshots(timeout) => {
        let mut streams = context.children();
        streams.retain(|child| !self.snapshot_collectors.contains(child));
        let timeout = *timeout;
        let props = Props::new(move || SnapshotCollector::new(streams.clone(), timeout, sender.clone()))
          .with_dispatcher(&self.dispatcher);
        let collector = context.actor_of_anonymous(props);
        context.watch_with(&collector, CollectorCompleted(collector.clone()))?;
        self.snapshot_collectors.push(collector);
      },
      | StreamSupervisorCommand::StopChildren => {
        for child in context.children() {
          context.stop(&child);
        }
        sender.tell(StreamSupervisorReply::StoppedChildren, self_ref);
      },
    }
    Ok(())
  }

  /// Marks the materializer shut down and runs any remaining non-actor abort hooks
  /// (`ActorMaterializerImpl.scala:250`, `ActorGraphInterpreter.scala:1074-1079`).
  fn post_stop(&mut self) -> Result<(), ActorError> {
    Self::shutdown_state(&self.aborts, &self.have_shut_down, &self.retained_registry);
    Ok(())
  }
}
