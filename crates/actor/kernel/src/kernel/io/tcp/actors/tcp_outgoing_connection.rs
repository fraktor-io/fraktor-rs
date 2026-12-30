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

//! The actor of a connection to a peer.

use alloc::format;
use core::time::Duration;

use fraktor_actor_domain::io::tcp::{ConnectRetries, ConnectionPhase};
use fraktor_actor_port::io::errors::{IoError, IoErrorKind, IoPhase};
use fraktor_actor_port::io::requests::ConnectRequest;
use fraktor_actor_port::io::IoEvent;

use super::original_command::OriginalCommand;
use super::shared::Shared;
use super::tcp_connection::TcpConnection;
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    dispatch_settings::{MailboxRequirement, MailboxSemantics},
    receive_timeout::{ReceiveTimeout, ReceiveTimeoutSetting},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  io::{selection_handler::ChannelRegistry, tcp::protocol::Connect},
  message::Message,
  sync::Arc,
};

/// The time after which a connect that is not finished is looked at again.
const RETRY_DELAY: Duration = Duration::from_millis(1);

/// Tells the actor to look at its connect again. Mirrors `TcpOutgoingConnection.RetryFinishConnect`.
struct RetryFinishConnect;

/// The actor of a connection to a peer. Mirrors `TcpOutgoingConnection`.
pub(super) struct TcpOutgoingConnection {
  connection: TcpConnection,
  registry: ChannelRegistry,
  command: OriginalCommand,
  connect: Connect,
  retries: ConnectRetries,
}

impl TcpOutgoingConnection {
  pub(super) fn props(
    shared: &Arc<Shared>,
    registry: &ChannelRegistry,
    commander: &ActorRef,
    command: OriginalCommand,
    connect: &Connect,
  ) -> Props {
    let (shared, registry) = (Arc::clone(shared), registry.clone());
    let (commander, connect) = (commander.clone(), connect.clone());
    Props::new(move || Self {
      connection: TcpConnection::new(Arc::clone(&shared), commander.clone(), connect.pull_mode()),
      registry: registry.clone(),
      command: command.clone(),
      connect: connect.clone(),
      retries: ConnectRetries::new(shared.settings.finish_connect_retries.get()),
    })
  }

  fn connect_failed(&mut self, context: &mut ActorContext<'_>, cause: IoError) {
    let remote = self.connect.remote();
    context.log_debug(&format!("Could not establish connection to [{remote}] due to {cause}"));
    self.connection.refused(context, self.command.failed(Some(cause)));
  }

  fn connect_pending(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.retries.retry() {
      let message = Message::new(RetryFinishConnect);
      return context.timers().start_single_timer("RetryFinishConnect", message, RETRY_DELAY).map_err(ActorError::from);
    }
    let cause = IoError::new(IoErrorKind::Other, IoPhase::Connect);
    let text = "Could not establish connection because finishConnect never returned true";
    self.connect_failed(context, cause.with_description(text));
    Ok(())
  }

  fn receive_connecting(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<ReceiveTimeout>() {
      let text = format!("Connect timeout of {:?} expired", self.connect.timeout());
      self.connect_failed(context, IoError::new(IoErrorKind::TimedOut, IoPhase::Connect).with_description(text));
      return Ok(());
    }
    if message.is::<RetryFinishConnect>() {
      if let Err(cause) = self.connection.finish_connect() {
        self.connect_failed(context, cause);
      }
      return Ok(());
    }
    match message.downcast_ref::<IoEvent>() {
      | Some(IoEvent::Connected { remote, local, .. }) => self.connection.established(context, *remote, *local),
      | Some(IoEvent::ConnectFailed { error, .. }) => self.connect_failed(context, error.clone()),
      | Some(IoEvent::ConnectPending { .. }) => return self.connect_pending(context),
      | _ => context.unhandled(message),
    }
    Ok(())
  }
}

impl Actor for TcpOutgoingConnection {
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxRequirement::Semantics(MailboxSemantics::Unbounded))
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.connection.watch_commander(context)?;
    let connect = &self.connect;
    let request =
      ConnectRequest { remote: connect.remote(), local: connect.local(), options: connect.options().clone() };
    match self.registry.connect(&context.self_ref(), request) {
      | Ok(socket) => {
        self.connection.attach(socket);
        if let Some(timeout) = connect.timeout() {
          context.set_receive_timeout(ReceiveTimeoutSetting::Finite(timeout));
        }
      },
      | Err(cause) => self.connect_failed(context, cause),
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if self.connection.phase() == ConnectionPhase::Connecting {
      self.receive_connecting(context, message)
    } else {
      self.connection.receive(context, message)
    }
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.connection.stopped(context);
    Ok(())
  }
}
