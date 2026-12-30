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

//! The manager of TCP.

use core::num::NonZeroU32;

use super::original_command::OriginalCommand;
use super::shared::Shared;
use super::tcp_listener::TcpListener;
use super::tcp_outgoing_connection::TcpOutgoingConnection;
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    supervision::{ActorError, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  io::{
    selection_handler::{ChannelRegistry, SelectionHandler, SelectionHandlerSettings, WorkerForCommand},
    tcp::protocol::{CloseCommand, ConnectionClosed, TcpCommand},
  },
  message::Message,
  sync::Arc,
};

/// The manager of TCP, which has a worker started for each [`Bind`](TcpCommand::Bind) and each
/// [`Connect`](TcpCommand::Connect). Mirrors `TcpManager`.
pub(in super::super) struct TcpCoordinator {
  shared: Arc<Shared>,
  selection: SelectionHandlerSettings,
  selectors: Option<ActorRef>,
}

impl TcpCoordinator {
  pub(in super::super) fn props(shared: Arc<Shared>, selection: SelectionHandlerSettings) -> Props {
    let dispatcher = shared.settings.management_dispatcher.clone();
    let props = Props::new(move || Self { shared: Arc::clone(&shared), selection: selection.clone(), selectors: None });
    props.with_dispatcher(&dispatcher)
  }

  fn worker(&self, command: &TcpCommand, original: Message, commander: ActorRef) -> Option<WorkerForCommand> {
    let shared = Arc::clone(&self.shared);
    let failing = OriginalCommand(original.clone());
    match command {
      | TcpCommand::Bind(bind) => {
        let (bind, selectors, requester) = (bind.clone(), self.selectors.clone()?, commander.clone());
        Some(WorkerForCommand::new(failing, commander, move |registry: &ChannelRegistry| {
          let command = OriginalCommand(original.clone());
          TcpListener::props(&shared, &selectors, registry, &requester, command, &bind)
        }))
      },
      | TcpCommand::Connect(connect) => {
        let (connect, requester) = (connect.clone(), commander.clone());
        Some(WorkerForCommand::new(failing, commander, move |registry: &ChannelRegistry| {
          let command = OriginalCommand(original.clone());
          TcpOutgoingConnection::props(&shared, registry, &requester, command, &connect)
        }))
      },
      | _ => None,
    }
  }
}

impl Actor for TcpCoordinator {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let system = context.system();
    system.register_dead_letter_suppression::<CloseCommand>();
    system.register_dead_letter_suppression::<ConnectionClosed>();
    let settings = &self.shared.settings;
    let selectors = usize::try_from(NonZeroU32::get(settings.nr_of_selectors)).map_err(ActorError::from)?;
    let pool = SelectionHandler::pool_props(self.selection.clone(), selectors, &settings.management_dispatcher);
    self.selectors = Some(context.actor_of(pool, "selectors").map_err(ActorError::from)?);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let command = message.downcast_ref::<TcpCommand>();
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
