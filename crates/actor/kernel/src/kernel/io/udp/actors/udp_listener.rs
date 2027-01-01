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

//! The actor of a socket that receives from everyone.

use alloc::boxed::Box;
use alloc::format;
use core::net::SocketAddr;

use fraktor_actor_port::io::errors::{IoError, IoPhase};
use fraktor_actor_port::io::requests::{CloseMode, Interest};
use fraktor_actor_port::io::udp::outcomes::UdpRecvOutcome;
use fraktor_actor_port::io::udp::{UdpOpenRequest, UdpSocketChannel};
use fraktor_actor_port::io::IoEvent;

use super::datagram_sender::DatagramSender;
use super::original_command::OriginalCommand;
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    dispatch_settings::{MailboxRequirement, MailboxSemantics},
    logging::LogLevel,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  bytes::byte_string::ByteString,
  io::{
    selection_handler::{ChannelReadable, ChannelRegistration, ChannelRegistry, HasFailureMessage},
    udp::protocol::{Bind, UdpCommand, UdpEvent},
    udp_shared::UdpShared,
  },
  message::Message,
  sync::Arc,
};

/// What a listener waits for.
enum Phase {
  /// The host has not answered the bind.
  Binding,
  Bound,
  /// The host closes the socket, and this requester is told then.
  Unregistering(ActorRef),
}

/// The actor of a socket that receives from everyone, and that sends too. Mirrors `UdpListener`.
pub(super) struct UdpListener {
  shared: Arc<UdpShared>,
  registry: ChannelRegistry,
  commander: ActorRef,
  command: OriginalCommand,
  bind: Bind,
  sender: DatagramSender,
  phase: Phase,
  socket: Option<(ChannelRegistration, Box<dyn UdpSocketChannel>)>,
}

impl UdpListener {
  pub(super) fn props(
    shared: &Arc<UdpShared>,
    registry: &ChannelRegistry,
    commander: &ActorRef,
    command: &OriginalCommand,
    bind: &Bind,
  ) -> Props {
    let (shared, registry, commander) = (Arc::clone(shared), registry.clone(), commander.clone());
    let (command, bind) = (command.clone(), bind.clone());
    Props::new(move || Self {
      sender: DatagramSender::new(Arc::clone(&shared)),
      shared: Arc::clone(&shared),
      registry: registry.clone(),
      commander: commander.clone(),
      command: command.clone(),
      bind: bind.clone(),
      phase: Phase::Binding,
      socket: None,
    })
  }

  fn bind_failed(&self, context: &mut ActorContext<'_>, cause: &IoError) {
    let this = context.self_ref();
    self.commander.send_message(self.command.failure_message(), this.clone());
    context.log(LogLevel::Error, || format!("Failed to bind UDP channel to endpoint [{}]: {cause}", self.bind.local()));
    context.stop(&this);
  }

  fn bound(&mut self, context: &mut ActorContext<'_>, local: SocketAddr) -> Result<(), ActorError> {
    context.log_debug(&format!("Successfully bound to [{local}]"));
    self.phase = Phase::Bound;
    context.tell(&self.commander, UdpEvent::Bound(local));
    self.want_to_read(true)
  }

  fn want_to_read(&mut self, wanted: bool) -> Result<(), ActorError> {
    let Some((registration, _)) = &mut self.socket else {
      return Ok(());
    };
    let changed =
      if wanted { registration.enable_interest(Interest::Read) } else { registration.disable_interest(Interest::Read) };
    changed.map_err(ActorError::from)
  }

  /// Mirrors `doReceive`. The host is asked for the next readiness whatever the batch ended with, also after a
  /// `SuspendReading`.
  fn receive_batch(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let read = self.read_batch(context);
    let enabled = self.want_to_read(true);
    read.and(enabled)
  }

  fn read_batch(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let Some((_, channel)) = &mut self.socket else {
      return Ok(());
    };
    let mut buffer = self.shared.buffers.acquire().map_err(ActorError::from)?;
    let mut budget = self.shared.limits().listener_budget();
    while let UdpRecvOutcome::Received { len, peer } = channel.try_recv(&mut buffer).map_err(ActorError::from)? {
      let received = UdpEvent::Received { data: ByteString::from_array(&buffer, 0, len), sender: peer };
      context.tell(self.bind.handler(), received);
      if !budget.read_again() {
        break;
      }
    }
    Ok(())
  }

  fn unbind(&mut self, context: &mut ActorContext<'_>) {
    context.log_debug(&format!("Unbinding endpoint [{}]", self.bind.local()));
    if let Some((registration, _)) = &self.socket {
      let this = context.self_ref();
      registration.cancel_and_close(CloseMode::Graceful, move || this.tell(UdpEvent::Unbound, this.no_sender()));
    }
    self.phase = Phase::Unregistering(context.sender());
  }

  fn receive_bound(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<ChannelReadable>() {
      return self.receive_batch(context);
    }
    match (message.downcast_ref::<UdpCommand>(), &mut self.socket) {
      | (Some(UdpCommand::SuspendReading), _) => self.want_to_read(false),
      | (Some(UdpCommand::ResumeReading), _) => self.want_to_read(true),
      | (Some(UdpCommand::Unbind), _) => {
        self.unbind(context);
        Ok(())
      },
      | (_, Some((registration, channel))) => self.sender.receive(context, registration, channel, message),
      | (_, None) => {
        context.unhandled(message);
        Ok(())
      },
    }
  }
}

impl Actor for UdpListener {
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxRequirement::Semantics(MailboxSemantics::Unbounded))
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.watch(self.bind.handler()).map_err(ActorError::from)?;
    let request = UdpOpenRequest::Bind { local: self.bind.local(), options: self.bind.options().to_vec() };
    match self.registry.open_udp(&context.self_ref(), &*self.shared.transport, request) {
      | Ok(socket) => self.socket = Some(socket),
      // Pekko makes the socket before the `try` that answers the commander.
      | Err(cause) if cause.phase() == IoPhase::Open => return Err(ActorError::from(cause)),
      | Err(cause) => self.bind_failed(context, &cause),
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match &self.phase {
      | Phase::Binding => match message.downcast_ref::<IoEvent>() {
        | Some(IoEvent::Bound { local, .. }) => return self.bound(context, *local),
        | Some(IoEvent::BindFailed { error, .. }) => self.bind_failed(context, error),
        | _ => context.unhandled(message),
      },
      | Phase::Bound => return self.receive_bound(context, message),
      | Phase::Unregistering(requester) => {
        if matches!(message.downcast_ref::<UdpEvent>(), Some(UdpEvent::Unbound)) {
          context.log_debug(&format!("Unbound endpoint [{}], stopping listener", self.bind.local()));
          context.tell(requester, UdpEvent::Unbound);
          let this = context.self_ref();
          context.stop(&this);
          // The channel is closed, so nothing is left to log about it.
          self.socket = None;
        } else {
          context.unhandled(message);
        }
      },
    }
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.socket.take().is_some() {
      context.log_debug("Closing DatagramChannel after being stopped");
    }
    Ok(())
  }
}
