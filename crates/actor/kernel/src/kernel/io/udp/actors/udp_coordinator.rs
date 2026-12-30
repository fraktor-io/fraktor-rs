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

//! The manager of UDP.

use super::original_command::OriginalCommand;
use super::udp_listener::UdpListener;
use super::udp_sender::UdpSender;
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    supervision::{ActorError, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  io::{
    selection_handler::{ChannelRegistry, WorkerForCommand},
    udp::protocol::UdpCommand,
    udp_shared::UdpShared,
  },
  message::Message,
  sync::Arc,
};

/// The manager of UDP, which has a worker started for each [`Bind`](UdpCommand::Bind) and each
/// [`SimpleSender`](UdpCommand::SimpleSender). Mirrors `UdpManager`.
pub(in super::super) struct UdpCoordinator {
  shared: Arc<UdpShared>,
  selectors: Option<ActorRef>,
}

impl UdpCoordinator {
  pub(in super::super) fn props(shared: Arc<UdpShared>) -> Props {
    let dispatcher = shared.settings.clone();
    let props = Props::new(move || Self { shared: Arc::clone(&shared), selectors: None });
    props.with_dispatcher(dispatcher.management_dispatcher())
  }

  fn worker(&self, command: &UdpCommand, original: Message, commander: ActorRef) -> Option<WorkerForCommand> {
    let (shared, requester) = (Arc::clone(&self.shared), commander.clone());
    let failing = OriginalCommand(original);
    let command_of_worker = failing.clone();
    match command {
      | UdpCommand::Bind(bind) => {
        let bind = bind.clone();
        Some(WorkerForCommand::new(failing, commander, move |registry: &ChannelRegistry| {
          UdpListener::props(&shared, registry, &requester, &command_of_worker, &bind)
        }))
      },
      | UdpCommand::SimpleSender(simple_sender) => {
        let simple_sender = simple_sender.clone();
        Some(WorkerForCommand::new(failing, commander, move |registry: &ChannelRegistry| {
          UdpSender::props(&shared, registry, &requester, &command_of_worker, &simple_sender)
        }))
      },
      | _ => None,
    }
  }
}

impl Actor for UdpCoordinator {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let pool = self.shared.selector_pool()?;
    self.selectors = Some(context.actor_of(pool, "selectors").map_err(ActorError::from)?);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let command = message.downcast_ref::<UdpCommand>();
    let worker = command.and_then(|command| self.worker(command, message.clone(), context.sender()));
    match (worker, &self.selectors) {
      | (Some(worker), Some(selectors)) => context.tell(selectors, worker),
      | _ => context.unhandled(message),
    }
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::stopping_strategy()
  }
}
