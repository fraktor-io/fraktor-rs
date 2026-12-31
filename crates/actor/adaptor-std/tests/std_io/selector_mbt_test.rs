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

//! Replays `std_io_selector_boundary.qnt` on real sockets of the loopback. The selector is one of
//! `StdUdpTransport`, which opens datagram sockets at it, and is the same as one of `StdTcpTransport`.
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
use std::time::Duration;

use fraktor_actor_adaptor_std::io::udp::StdUdpTransport;
use fraktor_actor_port::io::errors::{IoError, IoErrorKind};
use fraktor_actor_port::io::ids::{AcceptedId, ChannelKey, OperationId};
use fraktor_actor_port::io::options::SocketOptions;
use fraktor_actor_port::io::requests::{AcceptMode, CloseMode, ConnectRequest, Interest, ListenRequest};
use fraktor_actor_port::io::udp::{UdpOpenRequest, UdpTransport};
use fraktor_actor_port::io::{IoEvent, TcpListenerChannel, TcpStreamChannel};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::Deserialize;
use socket2::SockRef;

use super::{Bench, ANY, SELECTOR};
use crate::support::{differences_after, Compared, Differences, Fields, Trail};
use crate::test_support::dilated;

const SPEC: &str = "specs/boundary/std_io_selector_boundary.qnt";
const MODEL: &str = "std_io_selector_boundary";
/// The number of walks, and the steps of each.
const WALKS: (usize, usize) = (40, 25);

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
struct Observed {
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
struct Watch {
  /// Each answers whether its socket is open.
  sockets: Mutex<Vec<Box<dyn Fn() -> bool + Send + Sync>>>,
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

  /// Runs on the thread of the selector for each event.
  fn hears(&self) {
    if self.is_ending.swap(false, Ordering::SeqCst) {
      let is_left_open = self.sockets.lock().expect("no test panics with it").iter().any(|is_open| is_open());
      self.is_left_open.store(is_left_open, Ordering::SeqCst);
    }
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

/// The other side of the connection, which the test plays.
struct Peer {
  /// `None` after a reset.
  stream: Option<TcpStream>,
  unread: usize,
  has_ended: bool,
}

/// A connection that the selector made.
struct Client {
  key: ChannelKey,
  /// The side of the server, which the test plays.
  server: TcpStream,
}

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
  /// Where the outgoing connections go.
  server: TcpListener,
  client: Option<Client>,
  observed: Observed,
}

impl Scene {
  fn new() -> Self {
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
    let bench = Bench::open(
      |sink| transport.open_selector(SELECTOR, sink).expect("a selector opens"),
      move |_, _| {
        watching.hears();
      },
    );
    let server = TcpListener::bind(ANY).expect("a free port");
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
    let (key, op) = (self.bench.key(), self.bench.op());
    let request = ListenRequest { local, backlog: 4, options: SocketOptions::default() };
    match self.bench.selector.bind(key, op, request) {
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
    self.datagrams = Some(key);
    1
  }

  /// Connects to the server of the test, and answers how many events are on their way.
  fn connect_client(&mut self) -> ReplayResult<usize> {
    let (key, op, remote) = (self.bench.key(), self.bench.op(), self.server.local_addr()?);
    let request = ConnectRequest { remote, local: None, options: SocketOptions::default() };
    let channel = match self.bench.selector.connect(key, op, request) {
      | Ok(channel) => channel,
      | Err(error) => return Ok(self.refused(&error)),
    };
    let (server, _) = self.server.accept()?;
    server.set_read_timeout(Some(dilated(Duration::from_secs(10))))?;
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
        self.bind(self.server.local_addr()?)
      },
      | "arrive" => {
        let stream = TcpStream::connect(self.listener().address)?;
        stream.set_read_timeout(Some(dilated(Duration::from_secs(10))))?;
        self.peer = Some(Peer { stream: Some(stream), unread: 0, has_ended: false });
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
        self.take_bytes();
        0
      },
      | "peerSends" | "mutantKeepWaiting" => self.send()?,
      | "mutantReadAfterStop" => {
        self.stop_reading();
        self.send()?
      },
      | "peerEnds" => {
        self.peer().stream.as_ref().expect("the peer is there").shutdown(Shutdown::Write)?;
        self.peer().has_ended = true;
        self.readable()
      },
      | "peerResets" => {
        let stream = self.peer().stream.take().expect("the peer is there");
        SockRef::from(&stream).set_linger(Some(Duration::ZERO))?;
        drop(stream);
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
        self.watch.is_ending.store(true, Ordering::SeqCst);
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
    self.peer().stream.as_mut().expect("the peer is there").write_all(b"x")?;
    self.peer().unread += 1;
    Ok(self.readable())
  }

  /// Reads the bytes that the peer sent. The last one may still be on its way.
  fn take_bytes(&mut self) {
    while self.peer().unread > 0 {
      let read = self.connection().channel.lock().expect("no test panics with it").try_read(&mut [0; 8]);
      self.peer().unread -= read.unwrap_or(0);
      thread::yield_now();
    }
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
      self.bench.has_ended();
      let mut events = self.bench.log.drain();
      events.sort_by_key(|event| self.rank(event.key()));
      events
    };
    self.observed.told = events.iter().map(|event| self.note(event)).collect();
    self.observed.is_running = self.is_running;
    self.observed.is_left_open = self.watch.is_left_open.swap(false, Ordering::SeqCst);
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
          assert_eq!(Some(*remote), self.server.local_addr().ok(), "the address that was asked for");
          Told::ClientConnected
        },
        | IoEvent::ConnectFailed { .. } => Told::ClientConnectFailed,
        | IoEvent::Closed { .. } => {
          let end = self.client.take().map(|mut client| client.server.read(&mut [0; 8]).map_err(|error| error.kind()));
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
    let farewell = match stream.read(&mut [0; 8]).map_err(|error| error.kind()) {
      | Ok(0) if is_clean => Farewell::FoundEnd,
      | Err(ErrorKind::ConnectionReset) if is_clean => Farewell::FoundReset,
      | Ok(0) | Err(ErrorKind::ConnectionReset) => Farewell::Gone,
      | other => panic!("{other:?} is no end"),
    };
    self.observed.farewell = format!("{farewell:?}");
  }
}

struct RealSelector {
  scene: Option<Scene>,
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
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    self.taken.borrow_mut().insert(action.to_owned());
    if action == "init" {
      self.end_walk();
      self.scene = Some(Scene::new());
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
  /// Ends the selector of a walk, whose thread leaves nothing.
  fn end_walk(&mut self) {
    if let Some(scene) = self.scene.take() {
      scene.bench.selector.shutdown();
      scene.bench.has_ended();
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

/// Replays the walks of `step`. Returns the actions taken, and where the selector leaves the model.
fn replay(step: &str, mode: ReplayMode) -> (BTreeSet<String>, Differences) {
  let trail = Rc::<RefCell<Trail>>::default();
  let taken = Rc::<RefCell<BTreeSet<String>>>::default();
  let driver = RealSelector { scene: None, trail: Rc::clone(&trail), taken: Rc::clone(&taken) };
  let (samples, steps) = WALKS;
  let config = Config {
    test_name: format!("{MODEL}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: "0x10".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let (steps_taken, differences) = trail.borrow().outcome();
  assert_eq!(steps_taken, samples * (steps + 1), "{step}: every step of every walk is replayed");
  (taken.take(), differences)
}

fn assert_matches_the_model(mode: ReplayMode) {
  let mut taken = BTreeSet::new();
  for step in ["step", "connectedStep"] {
    let (actions, differences) = replay(step, mode);
    assert!(differences.is_empty(), "the selector left the model in {step}: {differences:#?}");
    taken.extend(actions);
  }
  let actions = [
    "init",
    "bind",
    "bindTaken",
    "arrive",
    "accept",
    "acceptNow",
    "cancelAccept",
    "adopt",
    "waitForRead",
    "waitForWrite",
    "stopReading",
    "takeBytes",
    "peerSends",
    "peerEnds",
    "peerResets",
    "close",
    "abort",
    "closeListener",
    "shutDown",
    "bindAfterEnd",
    "openDatagrams",
    "closeDatagrams",
    "openDatagramsAfterEnd",
    "connectClient",
    "finishClientAgain",
    "closeClient",
    "connectClientAfterEnd",
  ];
  assert_eq!(taken, actions.map(str::to_owned).into(), "each action is taken");
}

/// The selector leaves each broken model at the broken step and nowhere else. The first value is the one of
/// the model.
fn assert_rejects_each_broken_model(mode: ReplayMode) {
  for (mutant, found) in [
    ("mutantKeepWaiting", &[("told", "ReadReady, ReadReady", "ReadReady")][..]),
    ("mutantReadAfterStop", &[("told", "ReadReady", "")]),
    ("mutantCloseBeforeCancel", &[("told", "ListenerClosed, AcceptCancelled", "AcceptCancelled, ListenerClosed")]),
    ("mutantKeepUntaken", &[("farewell", "NothingFound", "FoundEnd")]),
    ("mutantAbortGently", &[("farewell", "FoundEnd", "FoundReset")]),
    (
      "mutantLeaveConnection",
      &[("farewell", "NothingFound", "FoundEnd"), ("told", "ListenerClosed", "ListenerClosed, ConnectionClosed")],
    ),
    ("mutantTellBetweenCloses", &[("left open", "true", "false")]),
    ("mutantConnectTwice", &[("told", "ClientConnected", "ClientConnectFailed")]),
    ("mutantOpenAfterEnd", &[("refusal", "NotRefused", "SelectorEnded"), ("told", "DatagramsBound", "")]),
    ("mutantOpenBeforeAsking", &[("refusal", "AddressInUse", "SelectorEnded")]),
  ] {
    let step = mutant.replacen("mutant", "mutantStep", 1);
    let (_, differences) = replay(&step, mode);
    assert_eq!(differences, differences_after(mutant, found), "{step}: where the selector leaves the model");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_io_selector_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_io_selector_rejects_each_mutant() {
  assert_rejects_each_broken_model(mode_of_the_run());
}

#[test]
fn std_io_selector_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn std_io_selector_rejects_each_cached_mutant() {
  assert_rejects_each_broken_model(ReplayMode::Cache);
}
