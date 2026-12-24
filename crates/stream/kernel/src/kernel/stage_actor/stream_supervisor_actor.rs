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

use fraktor_actor_kernel::kernel::{
  actor::{
    supervision::{ActorError, SupervisorStrategy},
    Actor, ActorContext,
  },
  message::Message,
};
use portable_atomic::{AtomicBool, Ordering};

use super::{StreamSupervisorCommand, StreamSupervisorReply, SupervisorAborts};
use crate::kernel::{
  materializer::RetainedRegistry,
  sync::{Arc, LockCell},
};

/// The stream supervisor actor; island actors are its children and stage actors are function
/// references on its cell.
pub(crate) struct StreamSupervisorActor {
  aborts: Arc<LockCell<SupervisorAborts>>,
  have_shut_down: Arc<AtomicBool>,
  retained_registry: Arc<RetainedRegistry>,
}

impl StreamSupervisorActor {
  pub(crate) const fn new(
    aborts: Arc<LockCell<SupervisorAborts>>,
    have_shut_down: Arc<AtomicBool>,
    retained_registry: Arc<RetainedRegistry>,
  ) -> Self {
    Self { aborts, have_shut_down, retained_registry }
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
    self.have_shut_down.store(true, Ordering::Release);
    self.retained_registry.shutdown_all();
    let hooks = self.aborts.with(SupervisorAborts::take_all);
    for hook in hooks {
      hook();
    }
    Ok(())
  }
}
