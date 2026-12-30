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

//! Where the workers of a selection handler register their channels.

use alloc::boxed::Box;

use fraktor_actor_port::io::errors::{IoError, IoErrorKind, IoPhase};
use fraktor_actor_port::io::ids::{AcceptedId, ChannelKey, OperationId, SelectorId};
use fraktor_actor_port::io::options::SocketOptions;
use fraktor_actor_port::io::requests::{ConnectRequest, ListenRequest};
use fraktor_actor_port::io::udp::{UdpOpenRequest, UdpSocketChannel, UdpTransport};
use fraktor_actor_port::io::{AcceptedTcpStream, IoSelector, TcpListenerChannel, TcpStreamChannel};
use fraktor_actor_port::sync::LockFactory;

use super::registration_sink::RegistrationSink;
use super::registration_table::RegistrationTable;
use super::selection_handler_settings::OpenSelector;
use super::ChannelRegistration;
use crate::kernel::{actor::actor_ref::ActorRef, sync::Arc};

/// A selector and the channels that are registered at it.
pub(super) struct Registry {
  pub(super) selector: Box<dyn IoSelector>,
  pub(super) table: Arc<RegistrationTable>,
}

/// Where the workers of a [`SelectionHandler`](super::SelectionHandler) register their channels.
///
/// Mirrors `ChannelRegistry`. Pekko opens a channel first and registers it later, and the worker gets the
/// registration as a message. Here the selector of the host opens the channel as it registers it, so each
/// method returns both. The completions reach the channel's actor as
/// [`IoEvent`](fraktor_actor_port::io::IoEvent)s, and a readiness as
/// [`ChannelReadable`](super::ChannelReadable) or [`ChannelWritable`](super::ChannelWritable).
#[derive(Clone)]
pub struct ChannelRegistry {
  registry: Arc<Registry>,
}

impl ChannelRegistry {
  pub(super) fn open(id: SelectorId, open_selector: &OpenSelector, locks: &dyn LockFactory) -> Result<Self, IoError> {
    let table = Arc::new(RegistrationTable::new(id, locks));
    let selector = open_selector(id, Box::new(RegistrationSink::new(Arc::clone(&table))))?;
    Ok(Self { registry: Arc::new(Registry { selector, table }) })
  }

  /// Opens a listening socket for `channel_actor`.
  ///
  /// # Errors
  ///
  /// Returns why the host did not take the request, and [`Closed`](IoErrorKind::Closed) after the handler
  /// has stopped.
  pub fn bind(
    &self,
    channel_actor: &ActorRef,
    request: ListenRequest,
  ) -> Result<(ChannelRegistration, Box<dyn TcpListenerChannel>), IoError> {
    self.register(channel_actor, IoPhase::Bind, |selector, key, op| selector.bind(key, op, request))
  }

  /// Opens a connection to a peer for `channel_actor`.
  ///
  /// # Errors
  ///
  /// As [`bind`](Self::bind).
  pub fn connect(
    &self,
    channel_actor: &ActorRef,
    request: ConnectRequest,
  ) -> Result<(ChannelRegistration, Box<dyn TcpStreamChannel>), IoError> {
    self.register(channel_actor, IoPhase::Connect, |selector, key, op| selector.connect(key, op, request))
  }

  /// Registers an accepted socket for `channel_actor`.
  ///
  /// # Errors
  ///
  /// As [`bind`](Self::bind). The socket is closed then.
  pub fn adopt(
    &self,
    channel_actor: &ActorRef,
    stream: Box<dyn AcceptedTcpStream>,
    options: SocketOptions,
  ) -> Result<(ChannelRegistration, Box<dyn TcpStreamChannel>), IoError> {
    self.register(channel_actor, IoPhase::Register, |selector, key, op| selector.adopt(key, op, stream, options))
  }

  /// Opens a datagram socket of `transport`, whose selector this is, for `channel_actor`.
  ///
  /// Fails as [`bind`](Self::bind).
  pub(in super::super) fn open_udp(
    &self,
    channel_actor: &ActorRef,
    transport: &dyn UdpTransport,
    request: UdpOpenRequest,
  ) -> Result<(ChannelRegistration, Box<dyn UdpSocketChannel>), IoError> {
    self.register(channel_actor, IoPhase::Register, |_, key, op| transport.open(key, op, request))
  }

  /// Takes a socket that a listener of this registry accepted. Only the first call for `id` gets it.
  #[must_use]
  pub fn take_accepted(&self, id: AcceptedId) -> Option<Box<dyn AcceptedTcpStream>> {
    self.registry.selector.take_accepted(id)
  }

  /// How many channels the host has not closed yet.
  #[must_use]
  pub fn registrations(&self) -> usize {
    self.registry.table.registrations()
  }

  /// Closes every channel. Its worker hears nothing of it, but what it wants to be run then is run.
  pub(super) fn shutdown(&self) {
    self.registry.table.close();
    self.registry.selector.shutdown();
  }

  fn register<C>(
    &self,
    channel_actor: &ActorRef,
    phase: IoPhase,
    ask: impl FnOnce(&dyn IoSelector, ChannelKey, OperationId) -> Result<C, IoError>,
  ) -> Result<(ChannelRegistration, C), IoError> {
    let Some((key, op)) = self.registry.table.open(channel_actor.downgrade()) else {
      return Err(IoError::new(IoErrorKind::Closed, phase));
    };
    let registration = ChannelRegistration::new(key, Arc::clone(&self.registry));
    match ask(self.registry.selector.as_ref(), key, op) {
      | Ok(channel) => Ok((registration, channel)),
      | Err(error) => {
        // Nothing of the channel is left at the host, so the registration has nothing to close.
        drop(self.registry.table.vacate(key));
        Err(error)
      },
    }
  }
}
