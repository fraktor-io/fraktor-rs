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

//! The manager of UDP with one peer.

use super::original_command::OriginalCommand;
use super::udp_connection::UdpConnection;
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    supervision::{ActorError, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  io::{
    selection_handler::{ChannelRegistry, WorkerForCommand},
    udp_connected::protocol::UdpConnectedCommand,
    udp_shared::UdpShared,
  },
  message::Message,
  sync::Arc,
};

/// The manager of UDP with one peer, which has a connection started for each
/// [`Connect`](UdpConnectedCommand::Connect). Mirrors `UdpConnectedManager`.
pub(in super::super) struct UdpConnectedCoordinator {
  shared: Arc<UdpShared>,
  selectors: Option<ActorRef>,
}

impl UdpConnectedCoordinator {
  pub(in super::super) fn props(shared: Arc<UdpShared>) -> Props {
    let settings = shared.settings.clone();
    let props = Props::new(move || Self { shared: Arc::clone(&shared), selectors: None });
    props.with_dispatcher(settings.management_dispatcher())
  }
}

impl Actor for UdpConnectedCoordinator {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let pool = self.shared.selector_pool()?;
    self.selectors = Some(context.actor_of(pool, "selectors").map_err(ActorError::from)?);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match (message.downcast_ref::<UdpConnectedCommand>(), &self.selectors) {
      | (Some(UdpConnectedCommand::Connect(connect)), Some(selectors)) => {
        let (shared, connect, commander) = (Arc::clone(&self.shared), connect.clone(), context.sender());
        let (command, requester) = (OriginalCommand(message.clone()), commander.clone());
        let failing = command.clone();
        let worker = WorkerForCommand::new(failing, commander, move |registry: &ChannelRegistry| {
          UdpConnection::props(&shared, registry, &requester, &command, &connect)
        });
        context.tell(selectors, worker);
      },
      | _ => context.unhandled(message),
    }
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::stopping_strategy()
  }
}
