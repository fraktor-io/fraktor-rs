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

//! A selector of a transport, for a test that plays its actors.

use std::io::ErrorKind;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor_adaptor_std::io::tcp::StdTcpTransport;
use fraktor_actor_port::io::errors::IoErrorKind;
use fraktor_actor_port::io::ids::{ChannelKey, OperationId, SelectorId};
use fraktor_actor_port::io::options::SocketOptions;
use fraktor_actor_port::io::requests::{AcceptMode, CloseMode, ConnectRequest, Interest, ListenRequest};
use fraktor_actor_port::io::{IoEvent, IoEventSink, IoSelector, TcpListenerChannel, TcpStreamChannel, TcpTransport};

use super::EventLog;
use crate::test_support::dilated;

/// The selector of every bench.
pub const SELECTOR: SelectorId = SelectorId::new(7);

/// Any free port of the host.
pub const ANY: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

/// A selector of a transport, for a test that plays its actors.
pub struct Bench {
  pub selector: Arc<dyn IoSelector>,
  pub log: Arc<EventLog>,
  /// Dies when the thread of the selector has ended.
  pub sink: Weak<()>,
  numbers: AtomicU64,
}

impl Bench {
  /// A selector that `open` opens. Its sink calls `hook` after it has noted an event, on the thread of the
  /// selector.
  pub fn open(
    open: impl FnOnce(Box<dyn IoEventSink>) -> Box<dyn IoSelector>,
    hook: impl Fn(&dyn IoSelector, &IoEvent) + Send + Sync + 'static,
  ) -> Self {
    let log = Arc::default();
    let own = Arc::new(OnceLock::<Weak<dyn IoSelector>>::new());
    let known = Arc::clone(&own);
    let (posts, sink) = EventLog::sink(&log, move |event| {
      // A selector that is being dropped still tells of its last sockets.
      if let Some(selector) = known.get().and_then(Weak::upgrade) {
        hook(selector.as_ref(), event);
      }
    });
    let selector = Arc::from(open(posts));
    own.get_or_init(|| Arc::downgrade(&selector));
    Self { selector, log, sink, numbers: AtomicU64::new(0) }
  }

  /// A selector for TCP.
  pub fn tcp() -> Self {
    Self::calling_back(|_, _| {})
  }

  /// A selector for TCP whose sink calls `hook`.
  pub fn calling_back(hook: impl Fn(&dyn IoSelector, &IoEvent) + Send + Sync + 'static) -> Self {
    Self::open(|sink| StdTcpTransport::new().open_selector(SELECTOR, sink).expect("a selector opens"), hook)
  }

  fn number(&self) -> u64 {
    self.numbers.fetch_add(1, Ordering::Relaxed)
  }

  /// A key that no channel has.
  pub fn key(&self) -> ChannelKey {
    ChannelKey::new(SELECTOR, 0, self.number())
  }

  /// A name for a request.
  pub fn op(&self) -> OperationId {
    OperationId::new(self.number())
  }

  /// Listens on `local`.
  pub fn listen(&self, local: SocketAddr) -> (ChannelKey, Box<dyn TcpListenerChannel>, SocketAddr) {
    let (key, op) = (self.key(), self.op());
    let request = ListenRequest { local, backlog: 8, options: SocketOptions::default() };
    let listener = self.selector.bind(key, op, request).expect("a free address");
    match self.log.next() {
      | IoEvent::Bound { key: bound, op: ended, local } if (bound, ended) == (key, op) => (key, listener, local),
      | other => panic!("{other:?} is not the end of the bind"),
    }
  }

  /// Asks for a connection to `remote`.
  pub fn start(&self, remote: SocketAddr) -> (ChannelKey, OperationId, Box<dyn TcpStreamChannel>) {
    let (key, op) = (self.key(), self.op());
    let request = ConnectRequest { remote, local: None, options: SocketOptions::default() };
    (key, op, self.selector.connect(key, op, request).expect("the connect goes on"))
  }

  /// Connects to `remote`, which listens.
  pub fn connect(&self, remote: SocketAddr) -> (ChannelKey, Box<dyn TcpStreamChannel>) {
    let (key, op, stream) = self.start(remote);
    let event = self.log.next();
    assert!(
      matches!(event, IoEvent::Connected { key: k, op: o, remote: r, .. } if (k, o, r) == (key, op, remote)),
      "{event:?}"
    );
    (key, stream)
  }

  /// Accepts a connection that has come, and registers it.
  pub fn accept(&self, key: ChannelKey, listener: &dyn TcpListenerChannel) -> (ChannelKey, Box<dyn TcpStreamChannel>) {
    let op = self.op();
    listener.accept(op, AcceptMode::Wait).expect("the listener is open");
    let accepted = match self.log.next() {
      | IoEvent::Accepted { key: k, op: o, accepted } if (k, o) == (key, op) => accepted,
      | other => panic!("{other:?} is no connection"),
    };
    let stream = self.selector.take_accepted(accepted).expect("nobody took it");
    assert!(self.selector.take_accepted(accepted).is_none(), "only one call gets it");
    let (key, op) = (self.key(), self.op());
    let stream = self.selector.adopt(key, op, stream, SocketOptions::default()).expect("the connection is there");
    let event = self.log.next();
    assert!(matches!(event, IoEvent::Connected { key: k, op: o, .. } if (k, o) == (key, op)), "{event:?}");
    (key, stream)
  }

  /// Waits until `key` is ready for `interest`.
  pub fn ready(&self, key: ChannelKey, interest: Interest) {
    let op = self.op();
    self.selector.set_interest(key, interest, Some(op)).expect("the channel is open");
    assert_eq!(self.log.next(), IoEvent::Ready { key, op, interest });
  }

  /// Closes `key`.
  pub fn close(&self, key: ChannelKey, mode: CloseMode) {
    self.selector.cancel_and_close(key, mode);
    assert_eq!(self.log.next(), IoEvent::Closed { key });
  }

  /// Lets the selector go once through all its sockets, and expects that it finds nothing to tell.
  pub fn is_quiet(&self) {
    assert_eq!(self.settle(), []);
  }

  /// Lets the selector go once through all its sockets, and takes what it told. The two requests end in
  /// different rounds, and each round looks at every socket that is waited for.
  pub fn settle(&self) -> Vec<IoEvent> {
    let mut told = self.log.drain();
    let (key, op) = (self.key(), self.op());
    let request = ListenRequest { local: ANY, backlog: 1, options: SocketOptions::default() };
    drop(self.selector.bind(key, op, request).expect("the selector is open"));
    self.take_until(&mut told, |event| matches!(event, IoEvent::Bound { key: bound, .. } if *bound == key));
    self.selector.cancel_and_close(key, CloseMode::Graceful);
    self.take_until(&mut told, |event| *event == IoEvent::Closed { key });
    told
  }

  fn take_until(&self, told: &mut Vec<IoEvent>, is_last: impl Fn(&IoEvent) -> bool) {
    loop {
      let event = self.log.next();
      if is_last(&event) {
        return;
      }
      told.push(event);
    }
  }

  /// Waits until the thread of the selector has let go of everything.
  pub fn has_ended(&self) {
    let deadline = Instant::now() + dilated(Duration::from_secs(10));
    while self.sink.upgrade().is_some() {
      assert!(Instant::now() < deadline, "the selector has not ended");
      thread::yield_now();
    }
  }
}

/// Reads until bytes, the end or a failure come.
pub fn read(bench: &Bench, key: ChannelKey, stream: &mut dyn TcpStreamChannel) -> Result<Vec<u8>, ErrorKind> {
  let mut bytes = [0; 64];
  loop {
    match stream.try_read(&mut bytes) {
      | Ok(read) => return Ok(bytes[..read].to_vec()),
      | Err(error) if error.kind() == IoErrorKind::WouldBlock => bench.ready(key, Interest::Read),
      | Err(error) if error.kind() == IoErrorKind::ConnectionReset => return Err(ErrorKind::ConnectionReset),
      | Err(error) => panic!("{error}"),
    }
  }
}
