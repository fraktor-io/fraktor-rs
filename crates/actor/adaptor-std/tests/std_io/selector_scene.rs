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

//! The selector of the host in the place of the model `std_io_selector_boundary.qnt`, on real sockets of the
//! loopback. The selector is one of `StdUdpTransport`, which opens datagram sockets at it, and is the same as
//! one of `StdTcpTransport`.
//!
//! The test knows what it asked for and what the peer did, so it knows how many events are on their way, and
//! waits for them. Then the selector goes once through all its sockets, which shows an event too many.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io::{self, ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor_adaptor_std::io::udp::StdUdpTransport;
use fraktor_actor_port::io::errors::{IoError, IoErrorKind, IoPhase};
use fraktor_actor_port::io::ids::{AcceptedId, ChannelKey, OperationId};
use fraktor_actor_port::io::options::SocketOptions;
use fraktor_actor_port::io::requests::{AcceptMode, CloseMode, Interest};
use fraktor_actor_port::io::udp::{UdpOpenRequest, UdpTransport};
use fraktor_actor_port::io::{IoEvent, TcpListenerChannel, TcpStreamChannel};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config as DriverConfig, Driver, Result as ReplayResult, State, Step};
use serde::Deserialize;
use socket2::SockRef;

use super::{Bench, EventLog, Opened, ANY, SELECTOR};
use crate::support::{Compared, Fields, Trail};
use crate::test_support::dilated;

#[derive(Debug, Deserialize)]
#[serde(tag = "tag")]
enum Told {
  Bound,
  Accepted,
  AcceptWouldBlock,
  AcceptCancelled,
  ListenerClosed,
  Connected,
  ReadReady,
  WriteReady,
  ConnectionClosed,
  DatagramsBound,
  DatagramsClosed,
  ClientConnected,
  ClientConnectFailed,
  ClientClosed,
}

/// Why the selector refused a request.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Refusal {
  NotRefused,
  AddressInUse,
  SelectorEnded,
  SelectorInUse,
}

/// What the peer found at the end of its connection.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Farewell {
  NothingFound,
  FoundEnd,
  FoundReset,
  /// An end or a reset, as the operating system decides.
  Gone,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Selector {
  is_running: bool,
  farewell: Farewell,
  refusal: Refusal,
  is_left_open: bool,
  told: Vec<Told>,
}

#[derive(Debug, Deserialize)]
struct Modelled {
  state: Selector,
}

/// What the owner of the selector and the peer see.
#[derive(Clone, Debug, Deserialize)]
#[serde(from = "Modelled")]
pub struct Observed {
  is_running: bool,
  refusal: String,
  is_left_open: bool,
  farewell: String,
  told: Vec<String>,
}

impl From<Modelled> for Observed {
  fn from(Modelled { state }: Modelled) -> Self {
    Self {
      is_running: state.is_running,
      refusal: format!("{:?}", state.refusal),
      is_left_open: state.is_left_open,
      farewell: format!("{:?}", state.farewell),
      told: state.told.iter().map(|told| format!("{told:?}")).collect(),
    }
  }
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("running", self.is_running.to_string()),
      ("refusal", self.refusal.clone()),
      ("left open", self.is_left_open.to_string()),
      ("farewell", self.farewell.clone()),
      ("told", self.told.join(", ")),
    ]
  }
}

struct Listener {
  key: ChannelKey,
  channel: Box<dyn TcpListenerChannel>,
  address: SocketAddr,
  waiting: Option<OperationId>,
}

/// A connection that the test uses, and that the thread of the selector looks at.
type Stream = Arc<Mutex<Box<dyn TcpStreamChannel>>>;

/// Looks at the sockets of the selector when it begins to tell of its own end.
#[derive(Default)]
pub struct Watch {
  /// Each answers whether its socket is open.
  sockets: Mutex<Vec<Box<dyn Fn() -> bool + Send + Sync>>>,
  /// The address of the listener. Its channel refuses every request from the shutdown on, so it does not tell
  /// whether the socket is open.
  listener: Mutex<Option<SocketAddr>>,
  is_ending: AtomicBool,
  is_left_open: AtomicBool,
}

impl Watch {
  fn stream(&self, stream: Box<dyn TcpStreamChannel>) -> Stream {
    let stream = Arc::new(Mutex::new(stream));
    let seen = Arc::clone(&stream);
    self.add(move || is_open(&seen.lock().expect("no test panics with it").try_read(&mut [])));
    stream
  }

  fn add(&self, is_open: impl Fn() -> bool + Send + Sync + 'static) {
    self.sockets.lock().expect("no test panics with it").push(Box::new(is_open));
  }

  /// Notes where the selector listens now, or that it does not.
  pub fn listens(&self, address: Option<SocketAddr>) {
    *self.listener.lock().expect("no test panics with it") = address;
  }

  /// Looks at the sockets when the next one ends.
  pub fn expects_the_end(&self) {
    self.is_ending.store(true, Ordering::SeqCst);
  }

  /// Whether a socket was open when the selector began to tell of its end. Forgets it.
  pub fn take_left_open(&self) -> bool {
    self.is_left_open.swap(false, Ordering::SeqCst)
  }

  /// Runs on the thread of the selector for each event.
  pub fn hears(&self, event: &IoEvent) {
    if !matches!(event, IoEvent::Closed { .. } | IoEvent::AcceptCancelled { .. }) {
      return;
    }
    if self.is_ending.swap(false, Ordering::SeqCst) {
      let is_left_open = self.sockets.lock().expect("no test panics with it").iter().any(|is_open| is_open());
      let address = *self.listener.lock().expect("no test panics with it");
      let is_listening = address.is_some_and(is_listening);
      self.is_left_open.store(is_left_open || is_listening, Ordering::SeqCst);
    }
  }
}

/// Whether a socket listens on `address`. The host refuses a connect to an address that only connections have, also
/// while it keeps a closed one for its peer. A bind may find such an address in use. A listener whose queue is full
/// may not answer, so only a refusal tells that there is none.
fn is_listening(address: SocketAddr) -> bool {
  match TcpStream::connect_timeout(&address, limit()).map(Side) {
    // Without a listener the host may give this port to the socket, which connects to itself then.
    | Ok(side) => side.0.local_addr().ok() != Some(address),
    | Err(error) => error.kind() != ErrorKind::ConnectionRefused,
  }
}

fn is_open<T>(answer: &Result<T, IoError>) -> bool {
  !matches!(answer, Err(error) if error.kind() == IoErrorKind::Closed)
}

/// The side of a connection that the selector has registered.
struct Registered {
  key: ChannelKey,
  channel: Stream,
  is_reading: bool,
  is_aborted: bool,
}

/// The side of a connection that the test plays. Its drop is a reset, so that the host keeps nothing of it.
struct Side(TcpStream);

impl Drop for Side {
  fn drop(&mut self) {
    drop(SockRef::from(&self.0).set_linger(Some(Duration::ZERO)));
  }
}

/// Where the outgoing connections of all walks go.
pub struct Server {
  listener: TcpListener,
  address: SocketAddr,
}

impl Server {
  /// Listens on a free port.
  pub fn open(opened: &Opened) -> Self {
    let listener = TcpListener::bind(ANY).expect("a free port");
    opened.add_listener();
    listener.set_nonblocking(true).expect("an open socket");
    let address = listener.local_addr().expect("a bound socket");
    Self { listener, address }
  }

  /// The connection that is on its way.
  fn accept(&self) -> io::Result<Side> {
    let deadline = Instant::now() + limit();
    loop {
      match self.listener.accept() {
        | Ok((stream, _)) => {
          // Some hosts hand the mode of the listener on.
          stream.set_nonblocking(false)?;
          stream.set_read_timeout(Some(limit()))?;
          return Ok(Side(stream));
        },
        | Err(error) if error.kind() == ErrorKind::WouldBlock && Instant::now() < deadline => {
          thread::sleep(dilated(PAUSE));
        },
        | Err(error) => return Err(error),
      }
    }
  }

  /// Fails when somebody has connected whom the walk does not know. Such a connection would end in the queue
  /// of the listener.
  fn expect_nobody(&self) {
    let found = self.listener.accept().map(|(_, address)| address).map_err(|error| error.kind());
    assert_eq!(found, Err(ErrorKind::WouldBlock), "nobody else connects");
  }
}

/// How long a test waits for the host.
fn limit() -> Duration {
  dilated(Duration::from_secs(10))
}

/// The other side of the connection, which the test plays.
struct Peer {
  /// `None` after a reset.
  stream: Option<Side>,
  unread: usize,
  has_ended: bool,
}

/// A connection that the selector made.
struct Client {
  key: ChannelKey,
  server: Side,
}

/// How long the test rests between two looks.
const PAUSE: Duration = Duration::from_millis(1);

/// The selector of one walk.
struct Scene {
  transport: StdUdpTransport,
  bench: Bench,
  watch: Arc<Watch>,
  is_running: bool,
  listener: Option<Listener>,
  peer: Option<Peer>,
  accepted: Option<AcceptedId>,
  connection: Option<Registered>,
  datagrams: Option<ChannelKey>,
  server: Rc<Server>,
  client: Option<Client>,
  observed: Observed,
}

impl Scene {
  fn new(server: Rc<Server>, opened: &'static Opened) -> Self {
    let observed = Observed {
      is_running: true,
      refusal: format!("{:?}", Refusal::NotRefused),
      is_left_open: false,
      farewell: format!("{:?}", Farewell::NothingFound),
      told: Vec::new(),
    };
    let watch = Arc::<Watch>::default();
    let watching = Arc::clone(&watch);
    let transport = StdUdpTransport::new();
    let mut bench = Bench::open(
      |sink| transport.open_selector(SELECTOR, sink).expect("a selector opens"),
      move |_, event| {
        watching.hears(event);
      },
    );
    bench.opened = opened;
    Self {
      transport,
      bench,
      watch,
      is_running: true,
      listener: None,
      peer: None,
      accepted: None,
      connection: None,
      datagrams: None,
      server,
      client: None,
      observed,
    }
  }

  fn listener(&mut self) -> &mut Listener {
    self.listener.as_mut().expect("the model has a listener")
  }

  fn connection(&mut self) -> &mut Registered {
    self.connection.as_mut().expect("the model has a connection")
  }

  fn peer(&mut self) -> &mut Peer {
    self.peer.as_mut().expect("the model has a peer")
  }

  /// Binds `local`, and answers how many events are on their way.
  fn bind(&mut self, local: SocketAddr) -> usize {
    let (key, _, listener) = self.bench.bind(local);
    match listener {
      | Ok(channel) => {
        self.listener = Some(Listener { key, channel, address: local, waiting: None });
        1
      },
      | Err(error) => self.refused(&error),
    }
  }

  /// Opens a datagram socket, and answers how many events are on their way.
  fn open_datagrams(&mut self) -> usize {
    let (key, op) = (self.bench.key(), self.bench.op());
    let request = UdpOpenRequest::Bind { local: ANY, options: Vec::new() };
    let channel = match self.transport.open(key, op, request) {
      | Ok(channel) => channel,
      | Err(error) => return self.refused(&error),
    };
    let channel = Mutex::new(channel);
    self.watch.add(move || is_open(&channel.lock().expect("no test panics with it").try_recv(&mut [])));
    self.bench.opened.add_datagram_socket();
    self.datagrams = Some(key);
    1
  }

  /// Connects to the server of the test, and answers how many events are on their way.
  fn connect_client(&mut self) -> ReplayResult<usize> {
    let (key, _, channel) = self.bench.start(self.server.address);
    let channel = match channel {
      | Ok(channel) => channel,
      | Err(error) => return Ok(self.refused(&error)),
    };
    let server = self.server.accept()?;
    self.watch.stream(channel);
    self.client = Some(Client { key, server });
    Ok(1)
  }

  fn accept(&mut self, mode: AcceptMode) {
    let op = self.bench.op();
    let listener = self.listener();
    listener.waiting = Some(op);
    listener.channel.accept(op, mode).expect("the listener is open");
  }

  /// Asks for a readiness, and tells how many events are on their way.
  fn wait_for(&mut self, interest: Interest) -> usize {
    let (key, op) = (self.connection().key, self.bench.op());
    self.bench.selector.set_interest(key, interest, Some(op)).expect("the channel is open");
    match interest {
      | Interest::Write => 1,
      | Interest::Read => {
        self.connection().is_reading = true;
        self.readable()
      },
    }
  }

  /// How many events tell that the connection is readable.
  fn readable(&mut self) -> usize {
    let is_there = self.peer().unread > 0 || self.peer().has_ended;
    usize::from(is_there && self.connection().is_reading)
  }

  /// How many events tell that the connection was accepted.
  fn acceptable(&self) -> usize {
    let is_waiting = self.listener.as_ref().is_some_and(|listener| listener.waiting.is_some());
    usize::from(is_waiting && self.peer.is_some() && self.accepted.is_none() && self.connection.is_none())
  }

  fn close_connection(&mut self, mode: CloseMode) -> usize {
    let connection = self.connection();
    connection.is_aborted = mode == CloseMode::Abort;
    let key = connection.key;
    self.bench.selector.cancel_and_close(key, mode);
    1
  }

  /// How many events end the listener.
  fn ends_of_listener(&self) -> usize {
    self.listener.as_ref().map_or(0, |listener| 1 + usize::from(listener.waiting.is_some()))
  }

  /// Does what `action` says, and answers how many events are on their way.
  fn act(&mut self, action: &str) -> ReplayResult<usize> {
    Ok(match action {
      | "bind" => self.bind(ANY),
      | "bindTaken" => {
        let taken = self.listener().address;
        self.bind(taken)
      },
      | "bindAfterEnd" | "mutantOpenBeforeAsking" => {
        // The server of the test has the address.
        self.bind(self.server.address)
      },
      | "arrive" => {
        let stream = TcpStream::connect_timeout(&self.listener().address, limit())?;
        self.bench.opened.add_connection();
        stream.set_read_timeout(Some(limit()))?;
        self.peer = Some(Peer { stream: Some(Side(stream)), unread: 0, has_ended: false });
        self.acceptable()
      },
      | "accept" => {
        self.accept(AcceptMode::Wait);
        self.acceptable()
      },
      | "acceptNow" => {
        self.accept(AcceptMode::Try);
        1
      },
      | "cancelAccept" => {
        let listener = self.listener();
        listener.channel.cancel_accept(listener.waiting.expect("the model waits for a connection"));
        1
      },
      | "adopt" => {
        let id = self.accepted.take().expect("the model has an accepted connection");
        let stream = self.bench.selector.take_accepted(id).expect("nobody took it");
        let (key, op) = (self.bench.key(), self.bench.op());
        let channel = self.bench.selector.adopt(key, op, stream, SocketOptions::default())?;
        let channel = self.watch.stream(channel);
        self.connection = Some(Registered { key, channel, is_reading: false, is_aborted: false });
        1
      },
      | "waitForRead" => self.wait_for(Interest::Read),
      | "waitForWrite" => self.wait_for(Interest::Write),
      | "stopReading" => {
        self.stop_reading();
        0
      },
      | "takeBytes" => {
        self.take_bytes()?;
        0
      },
      | "peerSends" | "mutantKeepWaiting" => self.send()?,
      | "mutantReadAfterStop" => {
        self.stop_reading();
        // The thread takes the request back in its next round. A byte in this round may still be told of.
        self.bench.is_quiet();
        self.send()?
      },
      | "peerEnds" => {
        self.peer().stream.as_ref().expect("the peer is there").0.shutdown(Shutdown::Write)?;
        self.peer().has_ended = true;
        self.readable()
      },
      | "peerResets" => {
        drop(self.peer().stream.take().expect("the peer is there"));
        self.peer().has_ended = true;
        self.readable()
      },
      | "close" => self.close_connection(CloseMode::Graceful),
      | "abort" | "mutantAbortGently" => self.close_connection(CloseMode::Abort),
      | "closeListener" | "mutantCloseBeforeCancel" | "mutantKeepUntaken" => {
        let key = self.listener().key;
        self.bench.selector.cancel_and_close(key, CloseMode::Graceful);
        self.ends_of_listener()
      },
      | "shutDown" | "mutantLeaveConnection" | "mutantTellBetweenCloses" => {
        self.watch.expects_the_end();
        self.bench.selector.shutdown();
        self.is_running = false;
        self.ends_of_listener()
          + usize::from(self.connection.is_some())
          + usize::from(self.datagrams.is_some())
          + usize::from(self.client.is_some())
      },
      | "connectClient" | "connectClientAfterEnd" => self.connect_client()?,
      | "finishClientAgain" | "mutantConnectTwice" => {
        let (key, op) = (self.client.as_ref().expect("the model has a client").key, self.bench.op());
        self.bench.selector.finish_connect(key, op).expect("the channel is open");
        1
      },
      | "closeClient" => {
        let key = self.client.as_ref().expect("the model has a client").key;
        self.bench.selector.cancel_and_close(key, CloseMode::Graceful);
        1
      },
      | "openDatagrams" | "openDatagramsAfterEnd" | "mutantOpenAfterEnd" => self.open_datagrams(),
      | "openSelectorAgain" | "mutantReplaceSelector" => {
        let (sink, _) = EventLog::sink(&Arc::default(), |_| {});
        self.transport.open_selector(SELECTOR, sink).map_or_else(|error| self.refused(&error), |_| 0)
      },
      | "closeDatagrams" => {
        let key = self.datagrams.expect("the model has a datagram socket");
        self.bench.selector.cancel_and_close(key, CloseMode::Graceful);
        1
      },
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    })
  }

  /// Notes why a request was refused. No event is on its way.
  fn refused(&mut self, error: &IoError) -> usize {
    let refusal = match error.kind() {
      | IoErrorKind::AddressInUse => Refusal::AddressInUse,
      | IoErrorKind::Closed => Refusal::SelectorEnded,
      | IoErrorKind::Other if error.phase() == IoPhase::Open => Refusal::SelectorInUse,
      | _ => panic!("{error} is no refusal of the model"),
    };
    self.observed.refusal = format!("{refusal:?}");
    0
  }

  fn stop_reading(&mut self) {
    let connection = self.connection();
    connection.is_reading = false;
    let key = connection.key;
    self.bench.selector.set_interest(key, Interest::Read, None).expect("the channel is open");
  }

  fn send(&mut self) -> ReplayResult<usize> {
    self.peer().stream.as_mut().expect("the peer is there").0.write_all(b"x")?;
    self.peer().unread += 1;
    Ok(self.readable())
  }

  /// Reads the bytes that the peer sent. The last one may still be on its way.
  fn take_bytes(&mut self) -> Result<(), IoError> {
    let deadline = Instant::now() + limit();
    while self.peer().unread > 0 {
      let read = self.connection().channel.lock().expect("no test panics with it").try_read(&mut [0; 8]);
      match read {
        | Ok(read) if read > 0 => self.peer().unread -= read,
        | Err(error) if error.kind() == IoErrorKind::WouldBlock && Instant::now() < deadline => {
          thread::sleep(dilated(PAUSE));
        },
        | Err(error) => return Err(error),
        | Ok(_) => panic!("the peer sent more than this"),
      }
    }
    Ok(())
  }

  /// Does a step, and notes what the selector told and what the peer found.
  fn step(&mut self, action: &str) -> ReplayResult {
    self.observed.refusal = format!("{:?}", Refusal::NotRefused);
    self.observed.farewell = format!("{:?}", Farewell::NothingFound);
    let due = self.act(action)?;
    self.bench.log.wait_for(due);
    let events = if self.is_running {
      self.bench.settle()
    } else {
      let mut events = self.bench.last_events();
      events.sort_by_key(|event| self.rank(event.key()));
      events
    };
    self.observed.told = events.iter().map(|event| self.note(event)).collect();
    self.observed.is_running = self.is_running;
    self.observed.is_left_open = self.watch.take_left_open();
    Ok(())
  }

  /// Where the model tells of the end of a socket. The selector ends them in the order of their keys.
  fn rank(&self, key: ChannelKey) -> usize {
    let connection = self.connection.as_ref().map(|connection| connection.key);
    let client = self.client.as_ref().map(|client| client.key);
    // The listener comes first.
    [connection, self.datagrams, client].iter().position(|other| *other == Some(key)).map_or(0, |at| at + 1)
  }

  /// The name that the model has for `event`.
  fn note(&mut self, event: &IoEvent) -> String {
    let told = match event {
      | event if self.client.as_ref().is_some_and(|client| client.key == event.key()) => match event {
        | IoEvent::Connected { remote, .. } => {
          assert_eq!(*remote, self.server.address, "the address that was asked for");
          Told::ClientConnected
        },
        | IoEvent::ConnectFailed { .. } => Told::ClientConnectFailed,
        | IoEvent::Closed { .. } => {
          let end =
            self.client.take().map(|mut client| client.server.0.read(&mut [0; 8]).map_err(|error| error.kind()));
          assert_eq!(end, Some(Ok(0)), "the server finds the end");
          Told::ClientClosed
        },
        | other => return format!("{other:?}"),
      },
      | IoEvent::Bound { key, .. } if self.datagrams == Some(*key) => Told::DatagramsBound,
      | IoEvent::Closed { key } if self.datagrams == Some(*key) => {
        self.datagrams = None;
        Told::DatagramsClosed
      },
      | IoEvent::Bound { local, .. } => {
        self.listener().address = *local;
        self.watch.listens(Some(*local));
        Told::Bound
      },
      | IoEvent::Accepted { op, accepted, .. } => {
        self.ends_accept(*op);
        self.accepted = Some(*accepted);
        Told::Accepted
      },
      | IoEvent::AcceptWouldBlock { op, .. } => {
        self.ends_accept(*op);
        Told::AcceptWouldBlock
      },
      | IoEvent::AcceptCancelled { op, .. } => {
        self.ends_accept(*op);
        Told::AcceptCancelled
      },
      | IoEvent::Connected { .. } => Told::Connected,
      | IoEvent::Ready { interest: Interest::Read, .. } => {
        self.connection().is_reading = false;
        Told::ReadReady
      },
      | IoEvent::Ready { interest: Interest::Write, .. } => Told::WriteReady,
      | IoEvent::Closed { key } if self.listener.as_ref().is_some_and(|listener| listener.key == *key) => {
        self.listener = None;
        self.watch.listens(None);
        if self.connection.is_none() {
          let was_accepted = self.accepted.take().is_some();
          self.part(was_accepted);
        }
        Told::ListenerClosed
      },
      | IoEvent::Closed { key } => {
        let connection = self.connection.take().expect("each socket ends once");
        assert_eq!(connection.key, *key);
        // An abort resets whatever the peer has sent.
        let is_clean = connection.is_aborted || self.peer().unread == 0;
        self.part(is_clean);
        Told::ConnectionClosed
      },
      | other => return format!("{other:?}"),
    };
    format!("{told:?}")
  }

  fn ends_accept(&mut self, op: OperationId) {
    assert_eq!(self.listener().waiting.take(), Some(op), "the accept that waits ends");
  }

  /// Reads what the peer finds at the end. Without a `clean` end the operating system decides.
  fn part(&mut self, is_clean: bool) {
    let Some(mut stream) = self.peer.take().and_then(|peer| peer.stream) else {
      return;
    };
    let farewell = match stream.0.read(&mut [0; 8]).map_err(|error| error.kind()) {
      | Ok(0) if is_clean => Farewell::FoundEnd,
      | Err(ErrorKind::ConnectionReset) if is_clean => Farewell::FoundReset,
      | Ok(0) | Err(ErrorKind::ConnectionReset) => Farewell::Gone,
      | other => panic!("{other:?} is no end"),
    };
    self.observed.farewell = format!("{farewell:?}");
  }
}

/// Plays the walks of the model on a selector of the host.
pub struct RealSelector {
  scene: Option<Scene>,
  server: Rc<Server>,
  opened: &'static Opened,
  /// The broken step of the model, the only one that the selector may leave it at.
  mutant: Option<String>,
  trail: Rc<RefCell<Trail>>,
  taken: Rc<RefCell<BTreeSet<String>>>,
}

impl ReplayDriver for RealSelector {
  type State = Compared<Observed>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    if self.trail.borrow().has_left_at_another(self.mutant.as_deref()) {
      return Err(
        io::Error::other(format!("the selector left the model: {:#?}", self.trail.borrow().outcome().1)).into(),
      );
    }
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    self.taken.borrow_mut().insert(action.to_owned());
    if action == "init" {
      self.end_walk();
      self.scene = Some(Scene::new(Rc::clone(&self.server), self.opened));
      return Ok(());
    }
    self.scene.as_mut().expect("a walk begins with a scene").step(action)
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    let scene = self.scene.as_ref().expect("a walk begins with a scene");
    Ok(Compared::observed(scene.observed.clone(), &self.trail))
  }
}

impl RealSelector {
  /// The walks of one step. A walk that leaves the model anywhere but at `mutant` ends the replay.
  pub fn new(server: &Rc<Server>, opened: &'static Opened, mutant: Option<String>) -> Self {
    Self { scene: None, server: Rc::clone(server), opened, mutant, trail: Rc::default(), taken: Rc::default() }
  }

  /// Where the selector leaves the model, and which actions the walks take. Both go on while the walks are played.
  pub fn notes(&self) -> (Rc<RefCell<Trail>>, Rc<RefCell<BTreeSet<String>>>) {
    (Rc::clone(&self.trail), Rc::clone(&self.taken))
  }

  /// Ends the selector of a walk, whose thread leaves nothing.
  fn end_walk(&mut self) {
    if let Some(scene) = self.scene.take() {
      scene.bench.selector.shutdown();
      scene.bench.has_ended();
      self.server.expect_nobody();
    }
  }
}

impl Drop for RealSelector {
  fn drop(&mut self) {
    if !thread::panicking() {
      self.end_walk();
    }
  }
}

impl State<RealSelector> for Compared<Observed> {
  fn from_driver(driver: &RealSelector) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for RealSelector {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}
