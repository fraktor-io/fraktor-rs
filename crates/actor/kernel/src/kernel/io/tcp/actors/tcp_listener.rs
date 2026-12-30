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

//! The actor of a listening socket.

use alloc::boxed::Box;
use alloc::format;
use core::net::SocketAddr;

use fraktor_actor_domain::io::tcp::{AcceptBatch, AcceptStep};
use fraktor_actor_port::io::errors::{IoError, IoPhase};
use fraktor_actor_port::io::ids::AcceptedId;
use fraktor_actor_port::io::requests::{AcceptMode, CloseMode, ListenRequest};
use fraktor_actor_port::io::{IoEvent, TcpListenerChannel};

use super::accepted_socket::AcceptedSocket;
use super::failed_register_incoming::FailedRegisterIncoming;
use super::original_command::OriginalCommand;
use super::register_incoming::RegisterIncoming;
use super::shared::Shared;
use super::tcp_incoming_connection::TcpIncomingConnection;
use super::unregistered::Unregistered;
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    dispatch_settings::{MailboxRequirement, MailboxSemantics},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  io::{
    selection_handler::{ChannelRegistration, ChannelRegistry, WorkerForCommand},
    tcp::protocol::{Bind, TcpCommand, TcpEvent},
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
  Unbinding(ActorRef),
}

/// The actor of a listening socket, which has a connection started for each socket that it accepts.
///
/// Mirrors `TcpListener`. The host accepts, so a turn is one request after the other here.
pub(super) struct TcpListener {
  shared: Arc<Shared>,
  selectors: ActorRef,
  registry: ChannelRegistry,
  commander: ActorRef,
  command: OriginalCommand,
  bind: Bind,
  batch: AcceptBatch,
  phase: Phase,
  socket: Option<(ChannelRegistration, Box<dyn TcpListenerChannel>)>,
}

impl TcpListener {
  pub(super) fn props(
    shared: &Arc<Shared>,
    selectors: &ActorRef,
    registry: &ChannelRegistry,
    commander: &ActorRef,
    command: OriginalCommand,
    bind: &Bind,
  ) -> Props {
    let (shared, selectors, registry) = (Arc::clone(shared), selectors.clone(), registry.clone());
    let (commander, bind) = (commander.clone(), bind.clone());
    Props::new(move || Self {
      batch: AcceptBatch::new(shared.settings.batch_accept_limit.get()),
      shared: Arc::clone(&shared),
      selectors: selectors.clone(),
      registry: registry.clone(),
      commander: commander.clone(),
      command: command.clone(),
      bind: bind.clone(),
      phase: Phase::Binding,
      socket: None,
    })
  }

  fn bind_failed(&self, context: &mut ActorContext<'_>, cause: IoError) {
    context.publish_error(&format!("Bind failed for TCP channel on endpoint [{}]: {cause}", self.bind.local()));
    context.tell(&self.commander, self.command.failed(Some(cause)));
    let this = context.self_ref();
    context.stop(&this);
  }

  fn bound(&mut self, context: &mut ActorContext<'_>, local: SocketAddr) -> Result<(), ActorError> {
    context.log_debug(&format!("Successfully bound to {local}"));
    self.phase = Phase::Bound;
    context.tell(&self.commander, TcpEvent::Bound(local));
    self.accept(AcceptMode::Wait)
  }

  fn accept(&self, mode: AcceptMode) -> Result<(), ActorError> {
    let Some((registration, channel)) = &self.socket else {
      return Ok(());
    };
    registration.request(IoPhase::Accept, |_, op| channel.accept(op, mode)).map_err(ActorError::from)
  }

  fn accepted(&mut self, context: &mut ActorContext<'_>, id: AcceptedId) -> Result<(), ActorError> {
    if let Some(stream) = self.registry.take_accepted(id) {
      context.log_debug("New connection accepted");
      let socket = AcceptedSocket::new(stream, &*self.shared.locks);
      let command = RegisterIncoming(socket.clone());
      let (shared, bind) = (Arc::clone(&self.shared), self.bind.clone());
      let worker = WorkerForCommand::new(command, context.self_ref(), move |registry: &ChannelRegistry| {
        TcpIncomingConnection::props(&shared, registry, &socket, &bind)
      });
      context.tell(&self.selectors, worker);
    }
    let mode = match self.batch.accepted() {
      | AcceptStep::Try => AcceptMode::Try,
      | AcceptStep::Wait => AcceptMode::Wait,
    };
    self.accept(mode)
  }

  fn end_turn(&mut self) -> Result<(), ActorError> {
    self.batch.end_turn();
    self.accept(AcceptMode::Wait)
  }

  fn unbind(&mut self, context: &mut ActorContext<'_>) {
    context.log_debug(&format!("Unbinding endpoint {}", self.bind.local()));
    self.phase = Phase::Unbinding(context.sender());
    if let Some((registration, _)) = &self.socket {
      let this = context.self_ref();
      registration.cancel_and_close(CloseMode::Graceful, move || this.tell(Unregistered, this.no_sender()));
    }
  }

  fn receive_bound(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(event) = message.downcast_ref::<IoEvent>() {
      match event {
        | IoEvent::Accepted { accepted, .. } => return self.accepted(context, *accepted),
        | IoEvent::AcceptWouldBlock { .. } => return self.end_turn(),
        | IoEvent::AcceptFailed { error, .. } => {
          context.publish_error(&format!("Accept error: could not accept new connection: {error}"));
          return self.end_turn();
        },
        | _ => {},
      }
    } else if let Some(FailedRegisterIncoming(socket)) = message.downcast_ref::<FailedRegisterIncoming>() {
      context.publish_warning(
        "Could not register incoming connection since selector capacity limit is reached, closing connection",
      );
      drop(socket.take());
      return Ok(());
    } else if matches!(message.downcast_ref::<TcpCommand>(), Some(TcpCommand::Unbind)) {
      self.unbind(context);
      return Ok(());
    }
    context.unhandled(message);
    Ok(())
  }
}

impl Actor for TcpListener {
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxRequirement::Semantics(MailboxSemantics::Unbounded))
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.watch(self.bind.handler()).map_err(ActorError::from)?;
    let request =
      ListenRequest { local: self.bind.local(), backlog: self.bind.backlog(), options: self.bind.options().clone() };
    match self.registry.bind(&context.self_ref(), request) {
      | Ok(socket) => self.socket = Some(socket),
      | Err(cause) => self.bind_failed(context, cause),
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match &self.phase {
      | Phase::Binding => match message.downcast_ref::<IoEvent>() {
        | Some(IoEvent::Bound { local, .. }) => return self.bound(context, *local),
        | Some(IoEvent::BindFailed { error, .. }) => self.bind_failed(context, error.clone()),
        | _ => context.unhandled(message),
      },
      | Phase::Bound => return self.receive_bound(context, message),
      | Phase::Unbinding(requester) if message.is::<Unregistered>() => {
        context.tell(requester, TcpEvent::Unbound);
        context.log_debug(&format!("Unbound endpoint {}, stopping listener", self.bind.local()));
        let this = context.self_ref();
        context.stop(&this);
      },
      | Phase::Unbinding(_) => context.unhandled(message),
    }
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    drop(self.socket.take());
    Ok(())
  }
}
