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

//! A selector on a thread of its own.

use std::sync::Arc;

use fraktor_actor_port::io::errors::{IoError, IoErrorKind, IoPhase};
use fraktor_actor_port::io::ids::{AcceptedId, ChannelKey, OperationId, SelectorId};
use fraktor_actor_port::io::options::SocketOptions;
use fraktor_actor_port::io::requests::{CloseMode, ConnectRequest, Interest, ListenRequest};
use fraktor_actor_port::io::{
  AcceptedTcpStream, IoEvent, IoEventSink, IoSelector, TcpListenerChannel, TcpStreamChannel,
};
use fraktor_actor_port::thread::ThreadSpawner;

use super::command::Command;
use super::selector_loop::SelectorLoop;
use super::{Registration, SelectorCore, SocketCell};
use crate::io::sys::{io_error, SocketSet};
use crate::io::tcp::{self, StdAcceptedStream, StdListenerChannel, StdStreamChannel};
use crate::StdThreadSpawner;

#[cfg(all(test, target_vendor = "apple"))]
#[path = "std_io_selector_test.rs"]
mod tests;

/// A selector on a thread of its own, as the `pinned-dispatcher` of `pekko.io` gives it. A drop shuts it down.
pub struct StdIoSelector {
  core: Arc<SelectorCore>,
}

impl StdIoSelector {
  /// Starts the thread of the selector `id`.
  pub fn open(id: SelectorId, sink: Box<dyn IoEventSink>) -> Result<Self, IoError> {
    let (set, waker) = SocketSet::open().map_err(|error| io_error(&error, IoPhase::Open))?;
    let core = Arc::new(SelectorCore::new(waker));
    let events = SelectorLoop::new(Arc::clone(&core), sink, set);
    StdThreadSpawner
      .spawn(&format!("fraktor-io-selector-{}", id.number()), Box::new(move || events.run()))
      .map_err(|error| IoError::new(IoErrorKind::Other, IoPhase::Open).with_description(error.to_string()))?;
    Ok(Self { core })
  }

  /// What the selector shares with its thread.
  pub const fn core(&self) -> &Arc<SelectorCore> {
    &self.core
  }
}

impl IoSelector for StdIoSelector {
  fn bind(
    &self,
    key: ChannelKey,
    op: OperationId,
    request: ListenRequest,
  ) -> Result<Box<dyn TcpListenerChannel>, IoError> {
    let place = self.core.reserve(key, IoPhase::Bind)?;
    let (socket, local) = tcp::listen(&request)?;
    place.register(Registration::started(SocketCell::new(socket), IoEvent::Bound { key, op, local }))?;
    Ok(Box::new(StdListenerChannel::new(key, Arc::clone(&self.core))))
  }

  fn connect(
    &self,
    key: ChannelKey,
    op: OperationId,
    request: ConnectRequest,
  ) -> Result<Box<dyn TcpStreamChannel>, IoError> {
    let place = self.core.reserve(key, IoPhase::Connect)?;
    let socket = SocketCell::new(tcp::open_client(&request)?);
    place.register(Registration::connecting(socket.clone(), op, request.remote, request.options))?;
    Ok(Box::new(StdStreamChannel::new(socket)))
  }

  fn finish_connect(&self, key: ChannelKey, op: OperationId) -> Result<(), IoError> {
    self.core.request(key, IoPhase::Connect, Command::FinishConnect(key, op))
  }

  fn take_accepted(&self, id: AcceptedId) -> Option<Box<dyn AcceptedTcpStream>> {
    let stream = self.core.take_accepted(id)?;
    Some(Box::new(stream))
  }

  fn adopt(
    &self,
    key: ChannelKey,
    op: OperationId,
    stream: Box<dyn AcceptedTcpStream>,
    options: SocketOptions,
  ) -> Result<Box<dyn TcpStreamChannel>, IoError> {
    let Ok(stream) = stream.into_any().downcast::<StdAcceptedStream>() else {
      let error = IoError::new(IoErrorKind::Unsupported, IoPhase::Register);
      return Err(error.with_description("another transport accepted the socket"));
    };
    let place = self.core.reserve(key, IoPhase::Register)?;
    let StdAcceptedStream { socket, local, remote } = *stream;
    tcp::complete_connect(&socket, &options).map_err(|error| io_error(&error, IoPhase::Configure))?;
    let socket = SocketCell::new(socket);
    place.register(Registration::started(socket.clone(), IoEvent::Connected { key, op, remote, local }))?;
    Ok(Box::new(StdStreamChannel::new(socket)))
  }

  fn set_interest(&self, key: ChannelKey, interest: Interest, op: Option<OperationId>) -> Result<(), IoError> {
    self.core.request(key, IoPhase::Register, Command::SetInterest(key, interest, op))
  }

  fn cancel_and_close(&self, key: ChannelKey, mode: CloseMode) {
    self.core.close(key, mode);
  }

  fn shutdown(&self) {
    self.core.shut_down();
  }
}

impl Drop for StdIoSelector {
  fn drop(&mut self) {
    self.core.shut_down();
  }
}
