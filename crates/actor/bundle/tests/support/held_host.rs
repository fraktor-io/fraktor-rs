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

//! A TCP transport that a test holds.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};

use fraktor_actor_port::io::{
  errors::{IoError, IoErrorKind, IoPhase},
  ids::{AcceptedId, ChannelKey, OperationId, SelectorId},
  options::SocketOptions,
  requests::{CloseMode, ConnectRequest, Interest, ListenRequest},
  AcceptedTcpStream, IoEvent, IoEventSink, IoSelector, TcpListenerChannel, TcpStreamChannel, TcpTransport,
};

type Outcome<T = ()> = Result<T, IoError>;

/// What the host has of a channel.
#[derive(Default)]
pub struct HostChannel {
  pub read: Option<OperationId>,
  pub write: Option<OperationId>,
  pub is_closing: bool,
}

impl HostChannel {
  fn request(&mut self, interest: Interest) -> &mut Option<OperationId> {
    match interest {
      | Interest::Read => &mut self.read,
      | Interest::Write => &mut self.write,
    }
  }
}

#[derive(Default)]
pub struct HostState {
  /// Whether the next connection is opened.
  pub opens: bool,
  pub channels: BTreeMap<ChannelKey, HostChannel>,
  /// The sinks of the selectors that are open.
  pub sinks: BTreeMap<SelectorId, Arc<dyn IoEventSink>>,
}

/// A transport that finds a channel ready and closes one only when the test says so.
#[derive(Clone, Default)]
pub struct HeldHost(Arc<Mutex<HostState>>);

impl HeldHost {
  pub fn state(&self) -> MutexGuard<'_, HostState> {
    self.0.lock().expect("no test panics with the host")
  }

  /// How many clones of this host there are. The settings, the selectors and the test have some.
  pub fn holders(&self) -> usize {
    Arc::strong_count(&self.0)
  }

  /// Posts while the state is free, because the receiver may ask the host again.
  pub fn post(&self, event: IoEvent) {
    let sink = self.state().sinks.get(&event.key().selector()).cloned();
    if let Some(sink) = sink {
      sink.post(event);
    }
  }

  /// Takes the request for `interest`, as a host does that finds it ready.
  pub fn take_request(&self, key: ChannelKey, interest: Interest) -> Option<OperationId> {
    self.state().channels.get_mut(&key)?.request(interest).take()
  }

  /// Ends a channel.
  pub fn close(&self, key: ChannelKey) {
    self.state().channels.remove(&key);
    self.post(IoEvent::Closed { key });
  }
}

impl TcpTransport for HeldHost {
  fn open_selector(&self, id: SelectorId, sink: Box<dyn IoEventSink>) -> Outcome<Box<dyn IoSelector>> {
    let before = self.state().sinks.insert(id, Arc::from(sink));
    assert!(before.is_none(), "{id:?} is in use");
    Ok(Box::new(HeldSelector { id, host: self.clone() }))
  }
}

struct HeldSelector {
  id: SelectorId,
  host: HeldHost,
}

impl IoSelector for HeldSelector {
  fn bind(&self, _key: ChannelKey, _op: OperationId, _request: ListenRequest) -> Outcome<Box<dyn TcpListenerChannel>> {
    Err(IoError::new(IoErrorKind::Unsupported, IoPhase::Bind))
  }

  fn connect(&self, key: ChannelKey, _op: OperationId, _request: ConnectRequest) -> Outcome<Box<dyn TcpStreamChannel>> {
    let mut state = self.host.state();
    if !state.opens {
      return Err(IoError::new(IoErrorKind::ConnectionRefused, IoPhase::Connect));
    }
    let before = state.channels.insert(key, HostChannel::default());
    assert!(before.is_none(), "{key:?} is in use");
    Ok(Box::new(SilentStream))
  }

  fn finish_connect(&self, _key: ChannelKey, _op: OperationId) -> Outcome {
    Err(IoError::new(IoErrorKind::Unsupported, IoPhase::Connect))
  }

  fn take_accepted(&self, _id: AcceptedId) -> Option<Box<dyn AcceptedTcpStream>> {
    None
  }

  fn adopt(
    &self,
    _key: ChannelKey,
    _op: OperationId,
    _stream: Box<dyn AcceptedTcpStream>,
    _options: SocketOptions,
  ) -> Outcome<Box<dyn TcpStreamChannel>> {
    Err(IoError::new(IoErrorKind::Unsupported, IoPhase::Register))
  }

  fn set_interest(&self, key: ChannelKey, interest: Interest, op: Option<OperationId>) -> Outcome {
    match self.host.state().channels.get_mut(&key) {
      | Some(channel) if !channel.is_closing => {
        *channel.request(interest) = op;
        Ok(())
      },
      | _ => Err(IoError::new(IoErrorKind::Closed, IoPhase::Register)),
    }
  }

  fn cancel_and_close(&self, key: ChannelKey, _mode: CloseMode) {
    if let Some(channel) = self.host.state().channels.get_mut(&key) {
      *channel = HostChannel { is_closing: true, ..HostChannel::default() };
    }
  }

  fn shutdown(&self) {
    let keys: Vec<_> = self.host.state().channels.keys().copied().filter(|key| key.selector() == self.id).collect();
    for key in keys {
      self.host.close(key);
    }
    let sink = self.host.state().sinks.remove(&self.id);
    drop(sink);
  }
}

/// A connection that nothing is read from or written to.
struct SilentStream;

impl TcpStreamChannel for SilentStream {
  fn try_read(&mut self, _dst: &mut [u8]) -> Outcome<usize> {
    Err(IoError::new(IoErrorKind::WouldBlock, IoPhase::Read))
  }

  fn try_write(&mut self, _src: &[u8]) -> Outcome<usize> {
    Err(IoError::new(IoErrorKind::WouldBlock, IoPhase::Write))
  }

  fn shutdown_write(&mut self) -> Outcome {
    Ok(())
  }
}
