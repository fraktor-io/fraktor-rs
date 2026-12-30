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

//! The actor of a socket that only sends.

use alloc::boxed::Box;
use alloc::format;

use fraktor_actor_port::io::udp::{UdpOpenRequest, UdpSocketChannel};
use fraktor_actor_port::io::IoEvent;

use super::datagram_sender::DatagramSender;
use super::original_command::OriginalCommand;
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    dispatch_settings::{MailboxRequirement, MailboxSemantics},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  io::{
    selection_handler::{ChannelRegistration, ChannelRegistry, HasFailureMessage},
    udp::protocol::{SimpleSender, UdpEvent},
    udp_shared::UdpShared,
  },
  message::Message,
  sync::Arc,
};

/// The actor of a socket that only sends. Mirrors `UdpSender`.
pub(super) struct UdpSender {
  shared: Arc<UdpShared>,
  registry: ChannelRegistry,
  commander: ActorRef,
  command: OriginalCommand,
  simple_sender: SimpleSender,
  sender: DatagramSender,
  is_ready: bool,
  socket: Option<(ChannelRegistration, Box<dyn UdpSocketChannel>)>,
}

impl UdpSender {
  pub(super) fn props(
    shared: &Arc<UdpShared>,
    registry: &ChannelRegistry,
    commander: &ActorRef,
    command: &OriginalCommand,
    simple_sender: &SimpleSender,
  ) -> Props {
    let (shared, registry, commander) = (Arc::clone(shared), registry.clone(), commander.clone());
    let (command, simple_sender) = (command.clone(), simple_sender.clone());
    Props::new(move || Self {
      sender: DatagramSender::new(Arc::clone(&shared)),
      shared: Arc::clone(&shared),
      registry: registry.clone(),
      commander: commander.clone(),
      command: command.clone(),
      simple_sender: simple_sender.clone(),
      is_ready: false,
      socket: None,
    })
  }
}

impl Actor for UdpSender {
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxRequirement::Semantics(MailboxSemantics::Unbounded))
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let request = UdpOpenRequest::SimpleSender { options: self.simple_sender.options().to_vec() };
    match self.registry.open_udp(&context.self_ref(), &*self.shared.transport, request) {
      | Ok(socket) => self.socket = Some(socket),
      | Err(cause) => {
        let this = context.self_ref();
        self.commander.send_message(self.command.failure_message(), this.clone());
        context.log_debug(&format!("Failed to create UDP simple sender: {cause}"));
        context.stop(&this);
      },
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match (&mut self.socket, message.downcast_ref::<IoEvent>()) {
      | (Some((registration, channel)), _) if self.is_ready => {
        self.sender.receive(context, registration, channel, message)
      },
      | (Some(_), Some(IoEvent::Bound { .. })) => {
        self.is_ready = true;
        context.tell(&self.commander, UdpEvent::SimpleSenderReady);
        Ok(())
      },
      // An option failed after the registration, as an `afterConnect` that throws.
      | (Some(_), Some(IoEvent::BindFailed { error, .. })) => Err(ActorError::from(error.clone())),
      | _ => {
        context.unhandled(message);
        Ok(())
      },
    }
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.socket.take().is_some() {
      context.log_debug("Closing DatagramChannel after being stopped");
    }
    Ok(())
  }
}
