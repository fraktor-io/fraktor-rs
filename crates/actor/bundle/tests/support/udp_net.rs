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

//! A UDP transport in memory.

use std::collections::{BTreeMap, VecDeque};
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex, MutexGuard};

use fraktor_actor_port::io::{
  errors::{IoError, IoErrorKind, IoPhase},
  ids::{AcceptedId, ChannelKey, OperationId, SelectorId},
  options::SocketOptions,
  requests::{CloseMode, ConnectRequest, Interest, ListenRequest},
  udp::outcomes::{UdpRecvOutcome, UdpSendOutcome},
  udp::{UdpOpenRequest, UdpSocketChannel, UdpTransport},
  AcceptedTcpStream, IoEvent, IoEventSink, IoSelector, TcpListenerChannel, TcpStreamChannel,
};

type Outcome<T = ()> = Result<T, IoError>;

/// The transport that a socket belongs to, and its key there. A key is unique in one transport only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SocketKey {
  pub transport: u8,
  pub channel: ChannelKey,
}

/// What a socket does with a datagram.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Taking {
  Takes,
  HasNoRoom,
  Breaks,
}

/// What a read of a socket finds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Arrival {
  Datagram(Vec<u8>, SocketAddr),
  /// The peer has no socket.
  NoPeer,
  Breaks,
}

/// A socket that a selector was asked for. It stays in the list when it is closed.
pub struct NetSocket {
  pub key: SocketKey,
  pub request: UdpOpenRequest,
  /// The port is 0 until the socket has one.
  pub local: SocketAddr,
  /// The open that has not ended.
  pub starting: Option<OperationId>,
  pub inbox: VecDeque<Arrival>,
  pub taking: Taking,
  /// The datagrams that the socket took, with their targets.
  pub sent: Vec<(Vec<u8>, SocketAddr)>,
  pub read: Option<OperationId>,
  pub write: Option<OperationId>,
  pub closing: Option<CloseMode>,
  pub is_closed: bool,
}

impl NetSocket {
  const fn peer(&self) -> Option<SocketAddr> {
    match self.request {
      | UdpOpenRequest::Connect { remote, .. } => Some(remote),
      | _ => None,
    }
  }

  /// Whether the socket gets a datagram of `from` to `target`.
  fn hears(&self, from: SocketAddr, target: SocketAddr) -> bool {
    let is_open = self.closing.is_none() && !self.is_closed;
    is_open && self.local == target && self.peer().is_none_or(|peer| peer == from)
  }

  fn started(&self, op: OperationId) -> IoEvent {
    let (key, local) = (self.key.channel, self.local);
    match self.peer() {
      | Some(remote) => IoEvent::Connected { key, op, remote, local },
      | None => IoEvent::Bound { key, op, local },
    }
  }
}

#[derive(Default)]
pub struct NetState {
  /// Whether the network itself opens sockets, finds them ready, carries datagrams and closes sockets.
  /// Otherwise the test does so.
  pub is_running: bool,
  /// The answer to the next open.
  pub refusal: Option<IoError>,
  /// The end of the next open that the network completes.
  pub failure: Option<IoError>,
  /// The sockets in the order in which they were asked for.
  pub sockets: Vec<NetSocket>,
  sinks: BTreeMap<(u8, SelectorId), Arc<dyn IoEventSink>>,
}

impl NetState {
  pub fn socket(&mut self, key: SocketKey) -> Option<&mut NetSocket> {
    self.sockets.iter_mut().find(|socket| socket.key == key && !socket.is_closed)
  }

  fn port(&self) -> u16 {
    50_000 + u16::try_from(self.sockets.len()).expect("a test has few sockets")
  }

  /// Finds a socket ready that waits for something that is there.
  fn readiness(&mut self, key: SocketKey) -> Vec<IoEvent> {
    let is_running = self.is_running;
    let Some(socket) = self.socket(key) else {
      return Vec::new();
    };
    let (is_readable, is_writable) = (!socket.inbox.is_empty(), socket.taking != Taking::HasNoRoom);
    let write = socket.write.take_if(|_| is_running && is_writable);
    let read = socket.read.take_if(|_| is_running && is_readable);
    let key = key.channel;
    let write = write.map(|op| IoEvent::Ready { key, op, interest: Interest::Write });
    write.into_iter().chain(read.map(|op| IoEvent::Ready { key, op, interest: Interest::Read })).collect()
  }

  /// Carries a datagram. A connected socket hears that nobody is there.
  fn carry(&mut self, from: SocketKey, datagram: &[u8], target: SocketAddr) -> Option<SocketKey> {
    let sender = self.socket(from)?;
    let (local, has_peer) = (sender.local, sender.peer().is_some());
    let receiver = self.sockets.iter_mut().find(|socket| socket.hears(local, target));
    let (receiver, arrival) = match receiver {
      | Some(receiver) => (receiver, Arrival::Datagram(datagram.to_vec(), local)),
      | None => (self.socket(from).filter(|_| has_peer)?, Arrival::NoPeer),
    };
    receiver.inbox.push_back(arrival);
    Some(receiver.key)
  }
}

/// A network in memory, which runs by itself or step by step as the test says.
///
/// Each value is a transport of the network, as each extension of a system has its own.
#[derive(Clone, Default)]
pub struct UdpNet {
  pub network: Arc<Mutex<NetState>>,
  pub transport: u8,
}

impl UdpNet {
  pub fn state(&self) -> MutexGuard<'_, NetState> {
    self.network.lock().expect("no test panics with the network")
  }

  /// Posts while the state is free, because the receiver may ask the network again.
  pub fn post(&self, transport: u8, events: impl IntoIterator<Item = IoEvent>) {
    for event in events {
      let sink = self.state().sinks.get(&(transport, event.key().selector())).cloned();
      if let Some(sink) = sink {
        sink.post(event);
      }
    }
  }

  /// Tells a socket what it can do now.
  pub fn find_ready(&self, key: SocketKey) {
    let events = self.state().readiness(key);
    self.post(key.transport, events);
  }

  /// Ends a socket.
  pub fn close(&self, key: SocketKey) {
    if let Some(socket) = self.state().socket(key) {
      socket.is_closed = true;
    }
    self.post(key.transport, [IoEvent::Closed { key: key.channel }]);
  }
}

impl UdpTransport for UdpNet {
  fn open_selector(&self, id: SelectorId, sink: Box<dyn IoEventSink>) -> Outcome<Box<dyn IoSelector>> {
    let before = self.state().sinks.insert((self.transport, id), Arc::from(sink));
    assert!(before.is_none(), "{id:?} is in use");
    Ok(Box::new(NetSelector { id, net: self.clone() }))
  }

  fn open(&self, key: ChannelKey, op: OperationId, request: UdpOpenRequest) -> Outcome<Box<dyn UdpSocketChannel>> {
    let mut state = self.state();
    let key = SocketKey { transport: self.transport, channel: key };
    assert!(state.socket(key).is_none(), "{key:?} is in use");
    let mut local = match request {
      | UdpOpenRequest::Bind { local, .. } | UdpOpenRequest::Connect { local: Some(local), .. } => local,
      | _ => (Ipv4Addr::LOCALHOST, 0).into(),
    };
    if local.port() == 0 && !matches!(request, UdpOpenRequest::SimpleSender { .. }) {
      local.set_port(state.port());
    }
    if let Some(refusal) = state.refusal.take() {
      return Err(refusal);
    }
    let is_taken = |socket: &NetSocket| !socket.is_closed && local.port() != 0 && socket.local == local;
    if state.sockets.iter().any(is_taken) {
      return Err(IoError::new(IoErrorKind::AddressInUse, IoPhase::Bind));
    }
    let is_running = state.is_running;
    let failure = state.failure.take();
    let socket = NetSocket {
      key,
      request,
      local,
      starting: (!is_running).then_some(op),
      inbox: VecDeque::new(),
      taking: Taking::Takes,
      sent: Vec::new(),
      read: None,
      write: None,
      closing: None,
      is_closed: false,
    };
    let channel = key.channel;
    let event = match failure {
      | Some(error) if socket.peer().is_some() => IoEvent::ConnectFailed { key: channel, op, error },
      | Some(error) => IoEvent::BindFailed { key: channel, op, error },
      | None => socket.started(op),
    };
    state.sockets.push(socket);
    drop(state);
    self.post(self.transport, is_running.then_some(event));
    Ok(Box::new(NetDatagrams { key, net: self.clone() }))
  }
}

struct NetSelector {
  id: SelectorId,
  net: UdpNet,
}

impl NetSelector {
  const fn key(&self, channel: ChannelKey) -> SocketKey {
    SocketKey { transport: self.net.transport, channel }
  }
}

const fn no_tcp(phase: IoPhase) -> IoError {
  IoError::new(IoErrorKind::Unsupported, phase)
}

impl IoSelector for NetSelector {
  fn bind(&self, _: ChannelKey, _: OperationId, _: ListenRequest) -> Outcome<Box<dyn TcpListenerChannel>> {
    Err(no_tcp(IoPhase::Bind))
  }

  fn connect(&self, _: ChannelKey, _: OperationId, _: ConnectRequest) -> Outcome<Box<dyn TcpStreamChannel>> {
    Err(no_tcp(IoPhase::Connect))
  }

  fn finish_connect(&self, _: ChannelKey, _: OperationId) -> Outcome {
    Err(no_tcp(IoPhase::Connect))
  }

  fn take_accepted(&self, _: AcceptedId) -> Option<Box<dyn AcceptedTcpStream>> {
    None
  }

  fn adopt(
    &self,
    _: ChannelKey,
    _: OperationId,
    _: Box<dyn AcceptedTcpStream>,
    _: SocketOptions,
  ) -> Outcome<Box<dyn TcpStreamChannel>> {
    Err(no_tcp(IoPhase::Register))
  }

  fn set_interest(&self, key: ChannelKey, interest: Interest, op: Option<OperationId>) -> Outcome {
    let key = self.key(key);
    let mut state = self.net.state();
    let Some(socket) = state.socket(key).filter(|socket| socket.closing.is_none()) else {
      return Err(IoError::new(IoErrorKind::Closed, IoPhase::Register));
    };
    match interest {
      | Interest::Read => socket.read = op,
      | Interest::Write => socket.write = op,
    }
    drop(state);
    self.net.find_ready(key);
    Ok(())
  }

  fn cancel_and_close(&self, key: ChannelKey, mode: CloseMode) {
    let key = self.key(key);
    let mut state = self.net.state();
    let Some(socket) = state.socket(key).filter(|socket| socket.closing.is_none()) else {
      return;
    };
    (socket.closing, socket.starting, socket.read, socket.write) = (Some(mode), None, None, None);
    let is_running = state.is_running;
    drop(state);
    if is_running {
      self.net.close(key);
    }
  }

  fn shutdown(&self) {
    let state = self.net.state();
    let is_own = |key: SocketKey| key.transport == self.net.transport && key.channel.selector() == self.id;
    let is_left = |socket: &&NetSocket| is_own(socket.key) && !socket.is_closed;
    let keys: Vec<_> = state.sockets.iter().filter(is_left).map(|socket| socket.key).collect();
    drop(state);
    for key in keys {
      self.net.close(key);
    }
    let sink = self.net.state().sinks.remove(&(self.net.transport, self.id));
    drop(sink);
  }
}

struct NetDatagrams {
  key: SocketKey,
  net: UdpNet,
}

impl NetDatagrams {
  fn send(&self, datagram: &[u8], target: Option<SocketAddr>) -> Outcome<UdpSendOutcome> {
    let mut state = self.net.state();
    let (port, is_running) = (state.port(), state.is_running);
    let socket = state.socket(self.key).ok_or(IoError::new(IoErrorKind::Closed, IoPhase::Write))?;
    let target = target.or(socket.peer()).ok_or(IoError::new(IoErrorKind::Other, IoPhase::Write))?;
    match socket.taking {
      | Taking::Takes => {},
      | Taking::HasNoRoom => return Ok(UdpSendOutcome::WouldBlock),
      | Taking::Breaks => return Err(IoError::new(IoErrorKind::Other, IoPhase::Write)),
    }
    if socket.local.port() == 0 {
      socket.local.set_port(port);
    }
    socket.sent.push((datagram.to_vec(), target));
    let receiver = if is_running { state.carry(self.key, datagram, target) } else { None };
    drop(state);
    if let Some(receiver) = receiver {
      self.net.find_ready(receiver);
    }
    Ok(UdpSendOutcome::Sent)
  }
}

impl UdpSocketChannel for NetDatagrams {
  fn try_send_to(&mut self, datagram: &[u8], target: SocketAddr) -> Outcome<UdpSendOutcome> {
    self.send(datagram, Some(target))
  }

  fn try_send(&mut self, datagram: &[u8]) -> Outcome<UdpSendOutcome> {
    self.send(datagram, None)
  }

  fn try_recv(&mut self, buffer: &mut [u8]) -> Outcome<UdpRecvOutcome> {
    let mut state = self.net.state();
    let socket = state.socket(self.key).ok_or(IoError::new(IoErrorKind::Closed, IoPhase::Read))?;
    match socket.inbox.pop_front() {
      | None => Ok(UdpRecvOutcome::WouldBlock),
      | Some(Arrival::NoPeer) => Ok(UdpRecvOutcome::PeerUnreachable),
      | Some(Arrival::Breaks) => Err(IoError::new(IoErrorKind::Other, IoPhase::Read)),
      | Some(Arrival::Datagram(datagram, peer)) => {
        let len = datagram.len().min(buffer.len());
        buffer[..len].copy_from_slice(&datagram[..len]);
        Ok(UdpRecvOutcome::Received { len, peer })
      },
    }
  }
}
