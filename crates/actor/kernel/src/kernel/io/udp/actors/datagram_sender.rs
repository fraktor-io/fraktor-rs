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

//! How a socket without a peer sends.

use alloc::boxed::Box;
use alloc::format;
use alloc::string::{String, ToString};
use core::net::SocketAddr;

use fraktor_actor_domain::io::udp::{SendAttempt, SendOffer, SendSlot};
use fraktor_actor_port::io::requests::Interest;
use fraktor_actor_port::io::udp::outcomes::UdpSendOutcome;
use fraktor_actor_port::io::udp::UdpSocketChannel;

use super::original_command::OriginalCommand;
use crate::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, ActorContext},
  io::{
    selection_handler::{ChannelRegistration, ChannelWritable, HasFailureMessage},
    udp::protocol::{Send, UdpCommand, UdpEndpoint},
    udp_shared::UdpShared,
  },
  message::Message,
  sync::Arc,
};

/// The datagram that a socket has not sent yet.
struct Pending {
  send: Send,
  target: SocketAddr,
  command: OriginalCommand,
  commander: ActorRef,
}

/// How a listener and a simple sender send. Mirrors `WithUdpSend`.
///
/// The [`SendSlot`] says whether `pending` is there.
pub(super) struct DatagramSender {
  shared: Arc<UdpShared>,
  slot: SendSlot,
  pending: Option<Pending>,
}

impl DatagramSender {
  pub(super) const fn new(shared: Arc<UdpShared>) -> Self {
    Self { shared, slot: SendSlot::Free, pending: None }
  }

  /// Mirrors `sendHandlers`. A message that is none of its own is unhandled.
  pub(super) fn receive(
    &mut self,
    context: &mut ActorContext<'_>,
    registration: &mut ChannelRegistration,
    channel: &mut Box<dyn UdpSocketChannel>,
    message: Message,
  ) -> Result<(), ActorError> {
    if let Some(UdpCommand::Send(send)) = message.downcast_ref::<UdpCommand>() {
      return self.offer(context, registration, channel, send, &message);
    }
    if message.is::<ChannelWritable>() {
      return self.attempt(context, registration, channel);
    }
    context.unhandled(message);
    Ok(())
  }

  fn offer(
    &mut self,
    context: &mut ActorContext<'_>,
    registration: &mut ChannelRegistration,
    channel: &mut Box<dyn UdpSocketChannel>,
    send: &Send,
    message: &Message,
  ) -> Result<(), ActorError> {
    let (commander, command) = (context.sender(), OriginalCommand(message.clone()));
    match self.slot.offer(send.payload().is_empty()) {
      | SendOffer::Refuse => {
        self.shared.trace(context, "Dropping write because queue is full");
        commander.send_message(command.failure_message(), context.self_ref());
        Ok(())
      },
      | SendOffer::Acknowledge => {
        acknowledge(context, &commander, send);
        Ok(())
      },
      | SendOffer::Take => match send.target() {
        | UdpEndpoint::Address(target) => {
          self.pending = Some(Pending { send: send.clone(), target: *target, command, commander });
          self.attempt(context, registration, channel)
        },
        | UdpEndpoint::Named { host, port } => {
          let Some(answer) = self.shared.resolve(context, host)? else {
            let line = format!("Name resolution failed for remote address [{}]", send.target());
            self.give_up(context, &commander, &command, &line);
            return Ok(());
          };
          let sent = match answer.socket_address(*port) {
            | Some(target) => {
              let send = send.addressed(target);
              let command = OriginalCommand(Message::new(UdpCommand::Send(send.clone())));
              self.pending = Some(Pending { send, target, command, commander: commander.clone() });
              self.attempt(context, registration, channel).map_err(|error| error.to_string())
            },
            | None => Err(String::from(answer.name())),
          };
          if let Err(cause) = sent {
            let line = format!("Failure while sending UDP datagram to remote address [{}]: {cause}", send.target());
            self.give_up(context, &commander, &command, &line);
          }
          Ok(())
        },
      },
    }
  }

  fn give_up(&mut self, context: &mut ActorContext<'_>, commander: &ActorRef, command: &OriginalCommand, line: &str) {
    commander.send_message(command.failure_message(), context.self_ref());
    context.log_debug(line);
    self.slot.clear();
    self.pending = None;
  }

  /// Mirrors `doSend`.
  fn attempt(
    &mut self,
    context: &mut ActorContext<'_>,
    registration: &mut ChannelRegistration,
    channel: &mut Box<dyn UdpSocketChannel>,
  ) -> Result<(), ActorError> {
    let Some(pending) = &self.pending else {
      return Ok(());
    };
    let mut buffer = self.shared.buffers.acquire().map_err(ActorError::from)?;
    let carried = pending.send.payload().copy_to_buffer(&mut buffer);
    let outcome = channel.try_send_to(&buffer[..carried], pending.target).map_err(ActorError::from)?;
    drop(buffer);
    let written = if outcome == UdpSendOutcome::Sent { carried } else { 0 };
    self.shared.trace(context, &format!("Wrote [{written}] bytes to channel"));
    match self.slot.attempted(written > 0, true) {
      | Some(SendAttempt::TryLater) => {
        return registration.enable_interest(Interest::Write).map_err(ActorError::from);
      },
      | Some(SendAttempt::Done) => acknowledge(context, &pending.commander, &pending.send),
      | Some(SendAttempt::Fail) => {
        pending.commander.send_message(pending.command.failure_message(), context.self_ref());
      },
      | None => {},
    }
    self.pending = None;
    Ok(())
  }
}

fn acknowledge(context: &ActorContext<'_>, commander: &ActorRef, send: &Send) {
  if let Some(ack) = send.ack().wanted() {
    commander.send_message(ack.clone(), context.self_ref());
  }
}
