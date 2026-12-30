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

//! A TCP transport in memory.

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex, MutexGuard};

use fraktor_actor_port::io::{
  errors::{IoError, IoErrorKind, IoPhase},
  ids::{AcceptedId, ChannelKey, OperationId, SelectorId},
  options::{InetSocketOption, OptionPhase, SocketOption, SocketOptions},
  requests::{AcceptMode, CloseMode, ConnectRequest, Interest, ListenRequest},
  AcceptedTcpStream, IoEvent, IoEventSink, IoSelector, TcpListenerChannel, TcpStreamChannel, TcpTransport,
};

type Outcome<T = ()> = Result<T, IoError>;

/// One side of a connection. The other side has the number with the last bit flipped.
#[derive(Default)]
pub struct Endpoint {
  /// The bytes that the other side sent.
  pub incoming: VecDeque<u8>,
  /// The other side has closed the connection.
  pub is_ended: bool,
  pub is_reset: bool,
  /// How many bytes this side can still send. `None` stands for any number.
  pub room: Option<usize>,
  /// How many bytes the socket buffers of both sides keep until the other side reads them. `None` stands for
  /// any number.
  window: Option<usize>,
}

impl Endpoint {
  /// Gives this side, which sends, the buffer of a socket option.
  fn add_buffer(&mut self, size: Option<i32>) {
    if let Some(size) = size.and_then(|size| usize::try_from(size).ok()) {
      self.window = Some(self.window.unwrap_or(0) + size);
    }
  }
}

/// A socket that a selector was asked for. It stays in the list when it is closed.
pub struct NetSocket {
  pub key: ChannelKey,
  pub local: SocketAddr,
  /// The side of a connection that this is, or `None` for a listener.
  pub endpoint: Option<usize>,
  /// The bind, the connect or the adoption that has not ended.
  pub starting: Option<OperationId>,
  pub accept: Option<OperationId>,
  /// What each accept was asked to do, in their order.
  pub accepts: Vec<AcceptMode>,
  /// The connections that wait to be accepted, with the address of the peer.
  pub backlog: VecDeque<(usize, SocketAddr)>,
  pub read: Option<OperationId>,
  pub write: Option<OperationId>,
  pub closing: Option<CloseMode>,
  pub is_closed: bool,
}

#[derive(Default)]
pub struct NetState {
  /// Whether the network itself completes requests, finds sockets ready and closes them. Otherwise the test
  /// does so.
  pub is_running: bool,
  /// Whether an accept that waits gets a connection only when the test [polls](TcpNet::poll) the listener.
  pub is_polled: bool,
  /// The answer to the next bind or connect.
  pub refusal: Option<IoError>,
  /// The end of the next connect that the network completes.
  pub failure: Option<IoError>,
  pub endpoints: Vec<Endpoint>,
  /// The sockets in the order in which they were asked for.
  pub sockets: Vec<NetSocket>,
  /// The listeners outside the actor system, and their sides of the connections that came.
  pub outside: BTreeMap<SocketAddr, Vec<usize>>,
  /// The addresses that never answer.
  pub silent: BTreeSet<SocketAddr>,
  /// The accepted sockets that nobody has taken.
  pub accepted: BTreeMap<AcceptedId, AcceptedStream>,
  sinks: BTreeMap<SelectorId, Arc<dyn IoEventSink>>,
}

impl NetState {
  pub fn socket(&mut self, key: ChannelKey) -> Option<&mut NetSocket> {
    self.sockets.iter_mut().find(|socket| socket.key == key && !socket.is_closed)
  }

  /// Makes the two sides of a new connection, and returns the first one.
  pub fn wire(&mut self) -> usize {
    self.endpoints.extend([Endpoint::default(), Endpoint::default()]);
    self.endpoints.len() - 2
  }

  fn open(&mut self, key: ChannelKey, op: OperationId, local: SocketAddr, endpoint: Option<usize>) {
    assert!(self.socket(key).is_none(), "{key:?} is in use");
    self.sockets.push(NetSocket {
      key,
      local,
      endpoint,
      starting: Some(op),
      accept: None,
      accepts: Vec::new(),
      backlog: VecDeque::new(),
      read: None,
      write: None,
      closing: None,
      is_closed: false,
    });
  }

  fn refuse(&mut self, key: ChannelKey, op: OperationId, local: SocketAddr, endpoint: Option<usize>) -> Outcome {
    let Some(refusal) = self.refusal.take() else {
      return Ok(());
    };
    self.open(key, op, local, endpoint);
    if let Some(socket) = self.socket(key) {
      socket.is_closed = true;
    }
    Err(refusal)
  }

  /// How many bytes a side can send now. `None` stands for any number.
  fn space(&self, endpoint: usize) -> Option<usize> {
    let side = &self.endpoints[endpoint];
    let kept = self.endpoints[endpoint ^ 1].incoming.len();
    let buffers = side.window.map(|window| window.saturating_sub(kept));
    side.room.into_iter().chain(buffers).min()
  }

  /// Finds a socket ready that waits for something that is there.
  fn readiness(&mut self, endpoint: usize) -> Vec<IoEvent> {
    let side = &self.endpoints[endpoint];
    let is_readable = side.is_ended || side.is_reset || !side.incoming.is_empty();
    let is_writable = side.is_reset || self.space(endpoint) != Some(0);
    let is_running = self.is_running;
    let Some(socket) = self.sockets.iter_mut().find(|socket| socket.endpoint == Some(endpoint) && !socket.is_closed)
    else {
      return Vec::new();
    };
    let key = socket.key;
    let write = socket.write.take_if(|_| is_running && is_writable);
    let read = socket.read.take_if(|_| is_running && is_readable);
    let write = write.map(|op| IoEvent::Ready { key, op, interest: Interest::Write });
    write.into_iter().chain(read.map(|op| IoEvent::Ready { key, op, interest: Interest::Read })).collect()
  }

  /// Gives the first connection that waits to an accept that waits.
  fn accept_first(&mut self, net: &TcpNet, key: ChannelKey) -> Option<IoEvent> {
    let socket = self.socket(key)?;
    let (endpoint, remote) = *socket.backlog.front()?;
    let op = socket.accept.take()?;
    socket.backlog.pop_front();
    let (local, accepted) = (socket.local, AcceptedId::new(key, u64::try_from(endpoint).ok()?));
    self.accepted.insert(accepted, AcceptedStream { net: net.clone(), endpoint, local, remote });
    Some(IoEvent::Accepted { key, op, accepted })
  }

  /// Tells the other side of the end of `endpoint`.
  fn hang_up(&mut self, endpoint: usize, mode: CloseMode) -> Vec<IoEvent> {
    let peer = &mut self.endpoints[endpoint ^ 1];
    match mode {
      | CloseMode::Graceful => peer.is_ended = true,
      | CloseMode::Abort => peer.is_reset = true,
    }
    self.readiness(endpoint ^ 1)
  }
}

/// A network in memory, which runs by itself or step by step as the test says.
#[derive(Clone, Default)]
pub struct TcpNet(pub Arc<Mutex<NetState>>);

impl TcpNet {
  pub fn state(&self) -> MutexGuard<'_, NetState> {
    self.0.lock().expect("no test panics with the network")
  }

  /// Posts while the state is free, because the receiver may ask the network again.
  pub fn post(&self, events: impl IntoIterator<Item = IoEvent>) {
    for event in events {
      let sink = self.state().sinks.get(&event.key().selector()).cloned();
      if let Some(sink) = sink {
        sink.post(event);
      }
    }
  }

  /// A peer connects to a listener.
  pub fn arrive(&self, listener: ChannelKey, endpoint: usize, remote: SocketAddr) {
    let mut state = self.state();
    if let Some(socket) = state.socket(listener) {
      socket.backlog.push_back((endpoint, remote));
    }
    let is_polled = state.is_polled;
    drop(state);
    if !is_polled {
      self.poll(listener);
    }
  }

  /// Finds a listener ready to accept, if a connection waits for it.
  pub fn poll(&self, listener: ChannelKey) {
    let event = self.state().accept_first(self, listener);
    self.post(event);
  }

  /// Tells a side of a connection what it can do now.
  pub fn find_ready(&self, endpoint: usize) {
    let events = self.state().readiness(endpoint);
    self.post(events);
  }

  /// Ends a socket.
  pub fn close(&self, key: ChannelKey) {
    let mut state = self.state();
    let mut waiting = VecDeque::new();
    if let Some(socket) = state.socket(key) {
      socket.is_closed = true;
      waiting.append(&mut socket.backlog);
    }
    let ends: Vec<_> =
      waiting.into_iter().flat_map(|(endpoint, _)| state.hang_up(endpoint, CloseMode::Graceful)).collect();
    let keeps = state.accepted.keys().filter(|id| id.listener() == key).copied().collect::<Vec<_>>();
    let left: Vec<_> = keeps.iter().filter_map(|id| state.accepted.remove(id)).collect();
    drop(state);
    // An accepted socket closes when it is dropped, and needs the state for it.
    drop(left);
    self.post(ends);
    self.post([IoEvent::Closed { key }]);
  }
}

impl TcpTransport for TcpNet {
  fn open_selector(&self, id: SelectorId, sink: Box<dyn IoEventSink>) -> Outcome<Box<dyn IoSelector>> {
    let before = self.state().sinks.insert(id, Arc::from(sink));
    assert!(before.is_none(), "{id:?} is in use");
    Ok(Box::new(NetSelector { id, net: self.clone() }))
  }
}

struct NetSelector {
  id: SelectorId,
  net: TcpNet,
}

impl IoSelector for NetSelector {
  fn bind(&self, key: ChannelKey, op: OperationId, request: ListenRequest) -> Outcome<Box<dyn TcpListenerChannel>> {
    let mut state = self.net.state();
    let local = request.local;
    state.refuse(key, op, local, None)?;
    let is_taken = |socket: &NetSocket| socket.endpoint.is_none() && !socket.is_closed && socket.local == local;
    if state.sockets.iter().any(is_taken) {
      return Err(IoError::new(IoErrorKind::AddressInUse, IoPhase::Bind));
    }
    state.open(key, op, local, None);
    let is_running = state.is_running;
    if let Some(socket) = state.socket(key) {
      socket.starting.take_if(|_| is_running);
    }
    drop(state);
    self.net.post(is_running.then_some(IoEvent::Bound { key, op, local }));
    Ok(Box::new(NetListener { key, net: self.net.clone() }))
  }

  fn connect(&self, key: ChannelKey, op: OperationId, request: ConnectRequest) -> Outcome<Box<dyn TcpStreamChannel>> {
    let mut state = self.net.state();
    let endpoint = state.wire();
    state.endpoints[endpoint ^ 1].add_buffer(buffer_size(&request.options, OptionPhase::BeforeBind));
    state.endpoints[endpoint].add_buffer(buffer_size(&request.options, OptionPhase::AfterConnect));
    let port = 50_000 + u16::try_from(endpoint).expect("a test has few connections");
    let (local, remote) = (request.local.unwrap_or((Ipv4Addr::LOCALHOST, port).into()), request.remote);
    state.refuse(key, op, local, Some(endpoint))?;
    state.open(key, op, local, Some(endpoint));
    let is_running = state.is_running && !state.silent.contains(&remote);
    let failure = state.failure.take();
    let is_outside = state.outside.get_mut(&remote).map(|came| came.push(endpoint ^ 1)).is_some();
    let is_listening = |socket: &&NetSocket| {
      socket.endpoint.is_none() && socket.closing.is_none() && !socket.is_closed && socket.local == remote
    };
    let listener = state.sockets.iter().find(is_listening).map(|socket| socket.key);
    if let Some(socket) = state.socket(key) {
      socket.starting.take_if(|_| is_running);
    }
    drop(state);
    if is_running {
      match (failure, listener) {
        | (None, None) if is_outside => self.net.post([IoEvent::Connected { key, op, remote, local }]),
        | (None, Some(listener)) => {
          self.net.post([IoEvent::Connected { key, op, remote, local }]);
          self.net.arrive(listener, endpoint ^ 1, local);
        },
        | (failure, _) => {
          let refused = || IoError::new(IoErrorKind::ConnectionRefused, IoPhase::Connect);
          self.net.post([IoEvent::ConnectFailed { key, op, error: failure.unwrap_or_else(refused) }]);
        },
      }
    }
    Ok(Box::new(NetStream { endpoint, net: self.net.clone() }))
  }

  fn finish_connect(&self, key: ChannelKey, op: OperationId) -> Outcome {
    match self.net.state().socket(key) {
      | Some(socket) if socket.closing.is_none() => {
        socket.starting = Some(op);
        Ok(())
      },
      | _ => Err(IoError::new(IoErrorKind::Closed, IoPhase::Connect)),
    }
  }

  fn take_accepted(&self, id: AcceptedId) -> Option<Box<dyn AcceptedTcpStream>> {
    let stream = self.net.state().accepted.remove(&id)?;
    Some(Box::new(stream))
  }

  fn adopt(
    &self,
    key: ChannelKey,
    op: OperationId,
    stream: Box<dyn AcceptedTcpStream>,
    options: SocketOptions,
  ) -> Outcome<Box<dyn TcpStreamChannel>> {
    let stream = stream.into_any().downcast::<AcceptedStream>().expect("a socket of this network");
    let (endpoint, local, remote) = (stream.endpoint, stream.local, stream.remote);
    let mut state = self.net.state();
    state.open(key, op, local, Some(endpoint));
    state.endpoints[endpoint].add_buffer(buffer_size(&options, OptionPhase::AfterConnect));
    let is_running = state.is_running;
    if let Some(socket) = state.socket(key) {
      socket.starting.take_if(|_| is_running);
    }
    drop(state);
    drop(stream);
    self.net.post(is_running.then_some(IoEvent::Connected { key, op, remote, local }));
    Ok(Box::new(NetStream { endpoint, net: self.net.clone() }))
  }

  fn set_interest(&self, key: ChannelKey, interest: Interest, op: Option<OperationId>) -> Outcome {
    let mut state = self.net.state();
    let Some(socket) = state.socket(key).filter(|socket| socket.closing.is_none()) else {
      return Err(IoError::new(IoErrorKind::Closed, IoPhase::Register));
    };
    match interest {
      | Interest::Read => socket.read = op,
      | Interest::Write => socket.write = op,
    }
    let endpoint = socket.endpoint;
    drop(state);
    if let Some(endpoint) = endpoint {
      self.net.find_ready(endpoint);
    }
    Ok(())
  }

  fn cancel_and_close(&self, key: ChannelKey, mode: CloseMode) {
    let mut state = self.net.state();
    let Some(socket) = state.socket(key).filter(|socket| socket.closing.is_none()) else {
      return;
    };
    (socket.closing, socket.starting, socket.accept) = (Some(mode), None, None);
    (socket.read, socket.write) = (None, None);
    let endpoint = socket.endpoint;
    let events = endpoint.map(|endpoint| state.hang_up(endpoint, mode));
    let is_running = state.is_running;
    drop(state);
    self.net.post(events.into_iter().flatten());
    if is_running {
      self.net.close(key);
    }
  }

  fn shutdown(&self) {
    let state = self.net.state();
    let is_left = |socket: &&NetSocket| socket.key.selector() == self.id && !socket.is_closed;
    let keys: Vec<_> = state.sockets.iter().filter(is_left).map(|socket| socket.key).collect();
    drop(state);
    for key in keys {
      self.net.close(key);
    }
    let sink = self.net.state().sinks.remove(&self.id);
    drop(sink);
  }
}

/// The size that the options of a phase give to a buffer. A listener passes its own to its connections.
fn buffer_size(options: &SocketOptions, phase: OptionPhase) -> Option<i32> {
  let size = |option| match option {
    | SocketOption::Inet(InetSocketOption::ReceiveBufferSize(size) | InetSocketOption::SendBufferSize(size)) => {
      Some(size.bytes())
    },
    | _ => None,
  };
  options.in_phase(phase).filter_map(size).last()
}

struct NetListener {
  key: ChannelKey,
  net: TcpNet,
}

impl TcpListenerChannel for NetListener {
  fn accept(&self, op: OperationId, mode: AcceptMode) -> Outcome {
    let mut state = self.net.state();
    let Some(socket) = state.socket(self.key).filter(|socket| socket.closing.is_none()) else {
      return Err(IoError::new(IoErrorKind::Closed, IoPhase::Accept));
    };
    assert_eq!(socket.accept.replace(op), None, "a listener accepts one connection at a time");
    socket.accepts.push(mode);
    let is_empty = socket.backlog.is_empty();
    let event = if is_empty && mode == AcceptMode::Try {
      socket.accept = None;
      Some(IoEvent::AcceptWouldBlock { key: self.key, op })
    } else if state.is_polled && mode == AcceptMode::Wait {
      None
    } else {
      state.accept_first(&self.net, self.key)
    };
    drop(state);
    self.net.post(event);
    Ok(())
  }

  fn cancel_accept(&self, op: OperationId) {
    let cancelled = self.net.state().socket(self.key).and_then(|socket| socket.accept.take_if(|accept| *accept == op));
    self.net.post(cancelled.map(|op| IoEvent::AcceptCancelled { key: self.key, op }));
  }
}

/// An accepted socket. The network closes it when nobody adopts it.
pub struct AcceptedStream {
  net: TcpNet,
  endpoint: usize,
  local: SocketAddr,
  remote: SocketAddr,
}

impl AcceptedTcpStream for AcceptedStream {
  fn into_any(self: Box<Self>) -> Box<dyn Any + Send + Sync> {
    self
  }
}

impl Drop for AcceptedStream {
  fn drop(&mut self) {
    let mut state = self.net.state();
    let is_adopted = state.sockets.iter().any(|socket| socket.endpoint == Some(self.endpoint));
    let events = if is_adopted { Vec::new() } else { state.hang_up(self.endpoint, CloseMode::Graceful) };
    drop(state);
    self.net.post(events);
  }
}

struct NetStream {
  endpoint: usize,
  net: TcpNet,
}

impl TcpStreamChannel for NetStream {
  fn try_read(&mut self, dst: &mut [u8]) -> Outcome<usize> {
    let mut state = self.net.state();
    let side = &mut state.endpoints[self.endpoint];
    let read = dst.len().min(side.incoming.len());
    if side.is_reset {
      return Err(IoError::new(IoErrorKind::ConnectionReset, IoPhase::Read));
    }
    if read == 0 && !side.is_ended {
      return Err(IoError::new(IoErrorKind::WouldBlock, IoPhase::Read));
    }
    for (place, byte) in dst.iter_mut().zip(side.incoming.drain(..read)) {
      *place = byte;
    }
    let is_limited = state.endpoints[self.endpoint ^ 1].window.is_some();
    drop(state);
    if is_limited {
      self.net.find_ready(self.endpoint ^ 1);
    }
    Ok(read)
  }

  fn try_write(&mut self, src: &[u8]) -> Outcome<usize> {
    let mut state = self.net.state();
    let space = state.space(self.endpoint);
    let side = &mut state.endpoints[self.endpoint];
    if side.is_reset {
      return Err(IoError::new(IoErrorKind::BrokenPipe, IoPhase::Write));
    }
    let taken = space.map_or(src.len(), |space| space.min(src.len()));
    if taken == 0 {
      return Err(IoError::new(IoErrorKind::WouldBlock, IoPhase::Write));
    }
    side.room = side.room.map(|room| room - taken);
    state.endpoints[self.endpoint ^ 1].incoming.extend(&src[..taken]);
    drop(state);
    self.net.find_ready(self.endpoint ^ 1);
    Ok(taken)
  }

  fn shutdown_write(&mut self) -> Outcome {
    Err(IoError::new(IoErrorKind::Unsupported, IoPhase::Write))
  }
}
