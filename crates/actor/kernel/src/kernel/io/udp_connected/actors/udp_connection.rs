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

//! The actor of a socket with one peer.

use alloc::boxed::Box;
use alloc::format;
use alloc::string::ToString;
use core::fmt;
use core::net::SocketAddr;

use fraktor_actor_domain::io::udp::{SendAttempt, SendOffer, SendSlot};
use fraktor_actor_port::io::requests::{CloseMode, Interest};
use fraktor_actor_port::io::udp::outcomes::{UdpRecvOutcome, UdpSendOutcome};
use fraktor_actor_port::io::udp::{UdpOpenRequest, UdpSocketChannel};
use fraktor_actor_port::io::IoEvent;

use super::original_command::OriginalCommand;
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    dispatch_settings::{MailboxRequirement, MailboxSemantics},
    supervision::ActorError,
    Actor, ActorContext, Props, Status,
  },
  bytes::byte_string::ByteString,
  io::{
    dns::dns_protocol::Resolved,
    selection_handler::{ChannelReadable, ChannelRegistration, ChannelRegistry, ChannelWritable, HasFailureMessage},
    udp::protocol::UdpEndpoint,
    udp_connected::protocol::{Connect, Send, UdpConnectedCommand, UdpConnectedEvent},
    udp_shared::UdpShared,
  },
  message::Message,
  sync::Arc,
};

/// What a connection waits for.
enum Phase {
  /// DNS has not answered.
  Resolving,
  /// The host has not answered the connect.
  Connecting,
  Connected,
  /// The host closes the socket, and this requester is told then.
  Unregistering(ActorRef),
}

/// Internal notice sent by the registration callback once the host closes the socket.
struct CloseCompleted;

/// The datagram that a connection has not sent yet.
struct Pending {
  send: Send,
  command: OriginalCommand,
  commander: ActorRef,
}

/// The actor of a socket with one peer. Mirrors `UdpConnection`.
///
/// The [`SendSlot`] says whether `pending` is there.
pub(super) struct UdpConnection {
  shared: Arc<UdpShared>,
  registry: ChannelRegistry,
  commander: ActorRef,
  command: OriginalCommand,
  connect: Connect,
  phase: Phase,
  slot: SendSlot,
  pending: Option<Pending>,
  socket: Option<(ChannelRegistration, Box<dyn UdpSocketChannel>)>,
}

impl UdpConnection {
  pub(super) fn props(
    shared: &Arc<UdpShared>,
    registry: &ChannelRegistry,
    commander: &ActorRef,
    command: &OriginalCommand,
    connect: &Connect,
  ) -> Props {
    let (shared, registry, commander) = (Arc::clone(shared), registry.clone(), commander.clone());
    let (command, connect) = (command.clone(), connect.clone());
    Props::new(move || Self {
      shared: Arc::clone(&shared),
      registry: registry.clone(),
      commander: commander.clone(),
      command: command.clone(),
      connect: connect.clone(),
      phase: Phase::Connecting,
      slot: SendSlot::Free,
      pending: None,
      socket: None,
    })
  }

  /// Mirrors `doConnect` within `reportConnectFailure`.
  fn open(&mut self, context: &mut ActorContext<'_>, remote: SocketAddr) {
    let options = self.connect.options().to_vec();
    let request = UdpOpenRequest::Connect { remote, local: self.connect.local(), options };
    match self.registry.open_udp(&context.self_ref(), &*self.shared.transport, request) {
      | Ok(socket) => {
        self.socket = Some(socket);
        context.log_debug(&format!("Successfully connected to [{remote}]"));
      },
      | Err(cause) => self.connect_failed(context, &cause),
    }
  }

  /// Mirrors `reportConnectFailure`.
  fn connect_failed(&self, context: &mut ActorContext<'_>, cause: &dyn fmt::Display) {
    let remote = self.connect.remote();
    let local = self.connect.local().map_or_else(|| "undefined".to_string(), |local| local.to_string());
    context.log_debug(&format!(
      "Failure while connecting UDP channel to remote address [{remote}] local address [{local}]: {cause}"
    ));
    let this = context.self_ref();
    self.commander.send_message(self.command.failure_message(), this.clone());
    context.stop(&this);
  }

  /// Mirrors the end of a lookup. `doConnect` connects to the address with the name and not to the answer, so
  /// the connect fails.
  fn resolved(&self, context: &mut ActorContext<'_>) {
    self.connect_failed(context, &"the address of the peer is not resolved");
  }

  fn receive_resolving(&self, context: &mut ActorContext<'_>, message: Message) {
    if message.is::<Resolved>() {
      self.resolved(context);
      return;
    }
    match message.downcast_ref::<Status>().and_then(Status::cause) {
      | Some(cause) => self.connect_failed(context, &cause),
      | None => context.unhandled(message),
    }
  }

  fn connected(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.phase = Phase::Connected;
    context.tell(&self.commander, UdpConnectedEvent::Connected);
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

  fn receive_connected(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<ChannelReadable>() {
      let read = self.read_batch(context);
      let enabled = self.want_to_read(true);
      return read.and(enabled);
    }
    if message.is::<ChannelWritable>() {
      return self.write(context);
    }
    match message.downcast_ref::<UdpConnectedCommand>() {
      | Some(UdpConnectedCommand::SuspendReading) => self.want_to_read(false),
      | Some(UdpConnectedCommand::ResumeReading) => self.want_to_read(true),
      | Some(UdpConnectedCommand::Disconnect) => {
        self.disconnect(context);
        Ok(())
      },
      | Some(UdpConnectedCommand::Send(send)) => self.offer(context, send, &message),
      | _ => {
        context.unhandled(message);
        Ok(())
      },
    }
  }

  fn disconnect(&mut self, context: &mut ActorContext<'_>) {
    let remote = self.connect.remote();
    context.log_debug(&format!("Closing UDP connection to [{remote}]"));
    self.pending = None;
    self.slot.clear();
    let requester = context.sender();
    if let Some((registration, _)) = &self.socket {
      let this = context.self_ref();
      registration.cancel_and_close(CloseMode::Graceful, move || this.tell(CloseCompleted, this.no_sender()));
      self.phase = Phase::Unregistering(requester);
    } else {
      self.finish_disconnect(context, &requester);
    }
  }

  fn finish_disconnect(&mut self, context: &mut ActorContext<'_>, requester: &ActorRef) {
    let remote = self.connect.remote();
    context.tell(requester, UdpConnectedEvent::Disconnected);
    context.log_debug(&format!("Connection closed to [{remote}], stopping listener"));
    let this = context.self_ref();
    context.stop(&this);
    // The channel is closed, so nothing is left to log about it.
    self.socket = None;
  }

  /// Mirrors `doRead`. The number of the reads has no limit, and an empty datagram ends the batch like none.
  fn read_batch(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let Some((_, channel)) = &mut self.socket else {
      return Ok(());
    };
    let mut buffer = self.shared.buffers.acquire().map_err(ActorError::from)?;
    let mut budget = self.shared.limits().connection_budget();
    loop {
      match channel.try_recv(&mut buffer).map_err(ActorError::from)? {
        | UdpRecvOutcome::Received { len, .. } if len > 0 => {
          let received = UdpConnectedEvent::Received(ByteString::from_array(&buffer, 0, len));
          context.tell(self.connect.handler(), received);
          if !budget.read_again() {
            return Ok(());
          }
        },
        | UdpRecvOutcome::PeerUnreachable => {
          self.shared.trace(context, "Ignoring PortUnreachableException in doRead");
          return Ok(());
        },
        | UdpRecvOutcome::Received { .. } | UdpRecvOutcome::WouldBlock => return Ok(()),
      }
    }
  }

  fn offer(&mut self, context: &mut ActorContext<'_>, send: &Send, message: &Message) -> Result<(), ActorError> {
    let (commander, command) = (context.sender(), OriginalCommand(message.clone()));
    match self.slot.offer(send.payload().is_empty()) {
      | SendOffer::Refuse => {
        self.shared.trace(context, "Dropping write because queue is full");
        commander.send_message(command.failure_message(), context.self_ref());
      },
      | SendOffer::Acknowledge => acknowledge(context, &commander, send),
      | SendOffer::Take => {
        self.pending = Some(Pending { send: send.clone(), command, commander });
        if let Some((registration, _)) = &mut self.socket {
          registration.enable_interest(Interest::Write).map_err(ActorError::from)?;
        }
      },
    }
    Ok(())
  }

  /// Mirrors `doWrite`. A datagram that the host does not take has no second try.
  fn write(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let (Some(pending), Some((_, channel))) = (self.pending.take(), &mut self.socket) else {
      return Ok(());
    };
    let mut buffer = self.shared.buffers.acquire().map_err(ActorError::from)?;
    let carried = pending.send.payload().copy_to_buffer(&mut buffer);
    let outcome = channel.try_send(&buffer[..carried]).map_err(ActorError::from)?;
    drop(buffer);
    let written = if outcome == UdpSendOutcome::Sent { carried } else { 0 };
    self.shared.trace(context, &format!("Wrote [{written}] bytes to channel"));
    match self.slot.attempted(written > 0, false) {
      | Some(SendAttempt::Done) => acknowledge(context, &pending.commander, &pending.send),
      | Some(_) => pending.commander.send_message(pending.command.failure_message(), context.self_ref()),
      | None => {},
    }
    Ok(())
  }
}

fn acknowledge(context: &ActorContext<'_>, commander: &ActorRef, send: &Send) {
  if let Some(ack) = send.ack().wanted() {
    commander.send_message(ack.clone(), context.self_ref());
  }
}

impl Actor for UdpConnection {
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxRequirement::Semantics(MailboxSemantics::Unbounded))
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.watch(self.connect.handler()).map_err(ActorError::from)?;
    match self.connect.remote().clone() {
      | UdpEndpoint::Address(remote) => self.open(context, remote),
      | UdpEndpoint::Named { .. } if !self.shared.has_dns() => {
        self.connect_failed(context, &"the extension has no DNS")
      },
      | UdpEndpoint::Named { host, .. } => match self.shared.resolve(context, &host)? {
        | Some(_) => self.resolved(context),
        | None => self.phase = Phase::Resolving,
      },
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match &self.phase {
      | Phase::Resolving => {
        self.receive_resolving(context, message);
        Ok(())
      },
      | Phase::Connected => self.receive_connected(context, message),
      | Phase::Connecting => match message.downcast_ref::<IoEvent>() {
        | Some(IoEvent::Connected { .. }) => self.connected(context),
        // An option failed after the registration, as an `afterConnect` that throws.
        | Some(IoEvent::ConnectFailed { error, .. }) => Err(ActorError::from(error.clone())),
        | _ => {
          context.unhandled(message);
          Ok(())
        },
      },
      | Phase::Unregistering(requester) => {
        if message.is::<CloseCompleted>() {
          let requester = requester.clone();
          self.finish_disconnect(context, &requester);
        } else {
          context.unhandled(message);
        }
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
