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

//! The actor of a connection that a listener accepted.

use fraktor_actor_domain::io::tcp::ConnectionPhase;
use fraktor_actor_port::io::errors::{IoError, IoErrorKind, IoPhase};
use fraktor_actor_port::io::IoEvent;

use super::accepted_socket::AcceptedSocket;
use super::shared::Shared;
use super::tcp_connection::TcpConnection;
use crate::kernel::{
  actor::{
    dispatch_settings::{MailboxRequirement, MailboxSemantics},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  io::{selection_handler::ChannelRegistry, tcp::protocol::Bind},
  message::Message,
  sync::Arc,
};

/// The actor of a connection that a listener accepted. Mirrors `TcpIncomingConnection`.
///
/// The handler of the listener takes the part of the commander. It hears nothing of a socket that could not
/// be registered, as in Pekko.
pub(super) struct TcpIncomingConnection {
  connection: TcpConnection,
  registry: ChannelRegistry,
  socket: AcceptedSocket,
  bind: Bind,
}

impl TcpIncomingConnection {
  pub(super) fn props(shared: &Arc<Shared>, registry: &ChannelRegistry, socket: &AcceptedSocket, bind: &Bind) -> Props {
    let (shared, registry) = (Arc::clone(shared), registry.clone());
    let (socket, bind) = (socket.clone(), bind.clone());
    Props::new(move || Self {
      connection: TcpConnection::new(Arc::clone(&shared), bind.handler().clone(), bind.pull_mode()),
      registry: registry.clone(),
      socket: socket.clone(),
      bind: bind.clone(),
    })
  }
}

impl Actor for TcpIncomingConnection {
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxRequirement::Semantics(MailboxSemantics::Unbounded))
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.connection.watch_commander(context)?;
    let Some(stream) = self.socket.take() else {
      return Err(ActorError::from(IoError::new(IoErrorKind::Closed, IoPhase::Register)));
    };
    let options = self.bind.options().clone();
    let socket = self.registry.adopt(&context.self_ref(), stream, options).map_err(ActorError::from)?;
    self.connection.attach(socket);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if self.connection.phase() != ConnectionPhase::Connecting {
      return self.connection.receive(context, message);
    }
    match message.downcast_ref::<IoEvent>() {
      | Some(IoEvent::Connected { remote, local, .. }) => self.connection.established(context, *remote, *local),
      | Some(IoEvent::ConnectFailed { error, .. }) => return Err(ActorError::from(error.clone())),
      | _ => context.unhandled(message),
    }
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.connection.stopped(context);
    Ok(())
  }
}
