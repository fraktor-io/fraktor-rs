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

//! Replays `tcp_connection_contract.qnt` on the TCP extension in an actor system that the test drives, and the
//! steps of a connect also in one that `StdRuntimeSetup` starts on threads of its own.
//!
//! Nobody drives the latter, whose `run_until_idle` and `run_one` panic. Its dispatchers and its scheduler alone
//! bring `RetryFinishConnect` to the connection. A step on it ends when the network or the users show what the
//! actors did.
//!
//! The network does nothing by itself. The replay says when it completes a request, how many bytes it takes
//! and when it has closed a socket.

mod support {
  mod replay_trail;
  mod tcp_net;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  pub(super) use tcp_net::{NetSocket, TcpNet};
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroU32;
use std::rc::Rc;
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::{ChannelBoundary, StdRuntimeSetup};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    receive_timeout::ReceiveTimeout,
    setup::{ActorSystemSetup, ClockSetup},
    supervision::ActorError,
    Actor, ActorContext, ActorIdentity, Identify, Props,
  },
  bytes::byte_string::ByteString,
  io::{
    manager_ref,
    tcp::protocol::{
      Bind, CloseCommand, Connect, ConnectionClosed, Register, TcpCommand, TcpEvent, Write, WriteAck, WriteCommand,
    },
    tcp::{TcpExtensionId, TcpSettings},
  },
  message::Message,
};
use fraktor_actor_port::io::{
  errors::{IoError, IoErrorKind, IoPhase},
  ids::{ChannelKey, OperationId},
  requests::{CloseMode, Interest},
  IoEvent,
};
use fraktor_actor_port::Clock;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, NetSocket, TcpNet, Trail};

const SPEC: &str = "../kernel/specs/interface/tcp_connection_contract.qnt";
const MODEL: &str = "tcp_connection_contract";
/// The number of walks, and the steps of each.
const WALKS: (usize, usize) = (40, 25);
/// As [`WALKS`], for the steps of a connect. Their traces stay below 1 MiB (#4084).
const CONNECT_WALKS: (usize, usize) = (20, 12);
/// The walks of [`CONNECT_WALKS`].
const CONNECT_STEPS: [&str; 3] = ["connectStep", "mutantStepRetryForever", "mutantConnectStepRetryForever"];
/// `BUFFER` and `RETRIES` of the model.
const BUFFER: u32 = 2;
const RETRIES: NonZeroU32 = NonZeroU32::MIN;
/// The connections of the model.
const CONNECTIONS: usize = 2;
/// Longer than a connection waits before it looks at its connect again.
const RETRY_IS_DUE: Duration = Duration::from_millis(50);

/// Whose threads run the system of a walk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Home {
  /// The thread of the test, which drives the system by hand and moves its clock.
  Test,
  /// The threads that the system starts for itself, by the clock of the host.
  System,
}

fn dilated(time: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(time)
}

/// How long a system on threads of its own may take for one step.
fn patience() -> Duration {
  dilated(Duration::from_secs(20))
}

/// Waits until `is_done`, while other threads do the work.
fn await_that(what: &str, mut is_done: impl FnMut() -> bool) {
  let limit = Instant::now() + patience();
  while !is_done() {
    assert!(Instant::now() < limit, "{what}: nothing of it happens without a caller");
    thread::sleep(dilated(Duration::from_millis(1)));
  }
}

#[derive(Default)]
struct HandClock(Mutex<Duration>);

impl HandClock {
  fn advance(&self, step: Duration) {
    *self.0.lock().expect("no test panics with the clock") += step;
  }
}

impl Clock for HandClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().expect("no test panics with the clock")
  }
}

/// What a writer hears of its write.
struct Ack(i32);

/// Answers that a user of TCP has noted all that it was told before.
struct Mark(mpsc::Sender<()>);

/// An event: its receiver, the number of its sender, and what it says.
type Notice = (String, i32, String);

/// The events of a step, with the name of the actor that sent each.
type Told = Arc<Mutex<Vec<(String, String, String)>>>;

/// Notes what a user of TCP hears.
struct Party {
  name: String,
  told: Told,
}

impl Actor for Party {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(Mark(noted)) = message.downcast_ref::<Mark>() {
      noted.send(()).expect("the test waits for the mark");
      return Ok(());
    }
    let from = context.sender().path().name().to_string();
    self.told.lock().expect("no test panics with the notes").push((self.name.clone(), from, text(&message)));
    Ok(())
  }
}

/// The name that the model has for an event.
fn text(message: &Message) -> String {
  if let Some(Ack(token)) = message.downcast_ref::<Ack>() {
    return format!("Acked({token})");
  }
  if let Some(end) = message.downcast_ref::<ConnectionClosed>() {
    return match end {
      | ConnectionClosed::Closed => "Closed",
      | ConnectionClosed::Aborted => "Aborted",
      | ConnectionClosed::PeerClosed => "PeerClosed",
      | ConnectionClosed::ErrorClosed(_) => "ErrorClosed",
    }
    .to_string();
  }
  let event = message.downcast_ref::<TcpEvent>().unwrap_or_else(|| panic!("{message:?} is no event"));
  match event {
    | TcpEvent::Received(bytes) => format!("Received({})", bytes.len()),
    | TcpEvent::Bound(_) => "Bound".to_string(),
    | TcpEvent::Unbound => "Unbound".to_string(),
    | TcpEvent::Connected { .. } => "Connected".to_string(),
    | TcpEvent::WritingResumed => "WritingResumed".to_string(),
    | TcpEvent::CommandFailed(failed) => match failed.command().downcast_ref::<TcpCommand>() {
      | Some(TcpCommand::Bind(_)) => "BindFailed",
      | Some(TcpCommand::Connect(_)) => "ConnectFailed",
      | Some(TcpCommand::Write(_)) => "WriteFailed",
      | Some(TcpCommand::ResumeWriting) => "ResumeFailed",
      | other => panic!("{other:?} does not fail"),
    }
    .to_string(),
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Role {
  Commander,
  Handler,
  Writer,
  Closer,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Command {
  Short,
  Silent,
  EmptyAcked,
  EmptySilent,
  Compound,
}

impl Command {
  /// The sizes and the acknowledgements of `elementsOf`.
  fn elements(self) -> &'static [(usize, Option<i32>)] {
    match self {
      | Self::Short => &[(2, Some(1))],
      | Self::Silent => &[(1, None)],
      | Self::EmptyAcked => &[(0, Some(1))],
      | Self::EmptySilent => &[(0, None)],
      | Self::Compound => &[(3, Some(1)), (0, Some(2)), (1, Some(3))],
    }
  }
}

impl From<Command> for TcpCommand {
  fn from(command: Command) -> Self {
    let write = |(size, ack): &(usize, Option<i32>)| {
      let ack = ack.map_or(WriteAck::NoAck(None), |token| WriteAck::Ack(Message::new(Ack(token))));
      Write::new(ByteString::from_array(&[7; 3], 0, *size)).with_ack(ack)
    };
    Self::Write(command.elements().iter().map(write).collect::<WriteCommand>())
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Taking {
  Takes(usize),
  Breaks,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum End {
  ByClose,
  ByAbort,
  ByPeer,
  ByError,
  Refused,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Phase {
  Unused,
  Connecting(i32),
  AwaitingRegister,
  Open,
  Draining(End),
  Closing(End),
  Leaving,
  Ended,
}

impl Phase {
  /// What the network sees of the phase.
  const fn at_host(self) -> &'static str {
    match self {
      | Self::Unused => "unused",
      | Self::Connecting(_) => "connecting",
      | Self::AwaitingRegister | Self::Open | Self::Draining(_) => "open",
      | Self::Closing(End::ByClose | End::ByPeer | End::ByError) => "closing",
      | Self::Closing(End::ByAbort | End::Refused) | Self::Leaving => "aborting",
      | Self::Ended => "closed",
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum ListenerPhase {
  NoListener,
  Binding,
  Listening,
  Unbinding,
  ListenerLeaving,
}

impl ListenerPhase {
  const fn at_host(self) -> &'static str {
    match self {
      | Self::NoListener => "closed",
      | Self::Binding => "binding",
      | Self::Listening => "accepting",
      | Self::Unbinding => "closing",
      | Self::ListenerLeaving => "aborting",
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Event {
  Bound,
  Unbound,
  BindFailed,
  Connected,
  ConnectFailed,
  Received(i32),
  Acked(i32),
  WriteFailed,
  WritingResumed,
  ResumeFailed,
  Closed,
  Aborted,
  PeerClosed,
  ErrorClosed,
}

impl Event {
  fn text(self) -> String {
    match self {
      | Self::Received(bytes) => format!("Received({bytes})"),
      | Self::Acked(token) => format!("Acked({token})"),
      | other => format!("{other:?}"),
    }
  }
}

#[derive(Debug, Deserialize)]
struct Telling {
  to: Role,
  from: i32,
  event: Event,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Connection {
  phase: Phase,
  pending: Vec<Element>,
  is_reading: bool,
  sent: usize,
}

/// The size of an element tells nothing that the network sees.
#[derive(Debug, Deserialize)]
struct Element {}

#[derive(Debug, Deserialize)]
struct Tcp {
  listener: ListenerPhase,
  connections: (Connection, Connection),
  dropped: usize,
  told: Vec<Telling>,
}

#[derive(Debug, Deserialize)]
struct Modelled {
  state: Tcp,
}

/// What the network sees of a connection.
#[derive(Debug)]
struct Wire {
  phase: &'static str,
  is_reading: bool,
  is_writing: bool,
  sent: usize,
}

impl Wire {
  const UNUSED: Self = Self { phase: "unused", is_reading: false, is_writing: false, sent: 0 };
}

impl From<Connection> for Wire {
  fn from(connection: Connection) -> Self {
    let is_writing = matches!(connection.phase, Phase::Open | Phase::Draining(_)) && !connection.pending.is_empty();
    let (phase, is_reading) = (connection.phase.at_host(), connection.is_reading);
    Self { phase, is_reading, is_writing, sent: connection.sent }
  }
}

/// What the users and the network see.
#[derive(Debug, Deserialize)]
#[serde(from = "Modelled")]
struct Observed {
  listener: String,
  connections: [Wire; CONNECTIONS],
  dropped: usize,
  /// Sorted by the receiver, because receivers do not hear in a common order.
  told: Vec<Notice>,
}

impl From<Modelled> for Observed {
  fn from(Modelled { state }: Modelled) -> Self {
    let name = |telling: &Telling| match telling.to {
      | Role::Handler => format!("Handler{}", telling.from),
      | role => format!("{role:?}"),
    };
    let told = state.told.iter().map(|telling| (name(telling), telling.from, telling.event.text()));
    let mut told: Vec<Notice> = told.collect();
    told.sort_by(|left, right| left.0.cmp(&right.0));
    let (first, second) = state.connections;
    Self {
      listener: state.listener.at_host().to_string(),
      connections: [first.into(), second.into()],
      dropped: state.dropped,
      told,
    }
  }
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    let each = |field: fn(&Wire) -> String| self.connections.iter().map(field).collect::<Vec<_>>().join(", ");
    let told = self.told.iter().map(|(to, from, event)| format!("{from} -> {to}: {event}"));
    vec![
      ("listener", self.listener.clone()),
      ("connections", each(|wire| wire.phase.to_string())),
      ("reading", each(|wire| wire.is_reading.to_string())),
      ("writing", each(|wire| wire.is_writing.to_string())),
      ("sent", each(|wire| wire.sent.to_string())),
      ("dropped", self.dropped.to_string()),
      ("told", told.collect::<Vec<_>>().join(", ")),
    ]
  }
}

fn peer() -> SocketAddr {
  (Ipv4Addr::LOCALHOST, 9).into()
}

fn broken(phase: IoPhase) -> IoError {
  IoError::new(IoErrorKind::ConnectionReset, phase)
}

/// The actor system of one walk.
struct Scene {
  home: Home,
  system: ActorSystem,
  clock: Arc<HandClock>,
  net: TcpNet,
  io: ActorRef,
  told: Told,
  commander: ActorRef,
  writer: ActorRef,
  closer: ActorRef,
  handlers: [ActorRef; CONNECTIONS],
}

impl Scene {
  fn new(home: Home, limit: NonZeroU32) -> Self {
    const NAME: &str = "TcpConnectionMbt";
    let clock = Arc::<HandClock>::default();
    let setup = ActorSystemSetup::empty();
    let mut system = match home {
      | Home::Test => {
        let setup = setup.with_setup(ClockSetup::new(Arc::<HandClock>::clone(&clock)));
        ActorSystem::with_setup(NAME, Arc::new(ChannelBoundary::new()), setup)
      },
      | Home::System => ActorSystem::create_with_setup(NAME, setup.with_setup(StdRuntimeSetup)).expect("a system"),
    };
    let settings = TcpSettings::new()
      .with_max_channels(Some(limit))
      .with_selector_association_retries(0)
      .with_finish_connect_retries(RETRIES)
      .with_register_timeout(None)
      .with_direct_buffer_size(BUFFER)
      .expect("a small buffer");
    let (net, told) = (TcpNet::default(), Told::default());
    let id = TcpExtensionId::new(settings, Box::new(net.clone()));
    let io = manager_ref(&id, &mut system).expect("the extension starts");
    let mut party = |name: &str| {
      let (name, told) = (name.to_string(), Told::clone(&told));
      system.actor_of(Props::new(move || Party { name: name.clone(), told: Told::clone(&told) }))
    };
    let (commander, writer, closer) = (party("Commander"), party("Writer"), party("Closer"));
    let handlers = [party("Handler1"), party("Handler2")];
    if home == Home::Test {
      system.run_until_idle();
    }
    Self { home, system, clock, net, io, told, commander, writer, closer, handlers }
  }

  /// Has the actors do what they were given: the test drives them, or waits until `is_done` shows that they did
  /// it on their own.
  fn settle(&mut self, what: &str, is_done: impl Fn(&Self) -> bool) {
    match self.home {
      | Home::Test => self.system.run_until_idle(),
      | Home::System => await_that(what, || is_done(self)),
    }
  }

  fn is_told(&self) -> bool {
    !self.told.lock().expect("no test panics with the notes").is_empty()
  }

  /// Whether the actor of the socket at `place` has told a user of it, looks at its connect again or closes it.
  fn is_answered(&self, place: usize) -> bool {
    let socket = &self.net.state().sockets[place];
    self.is_told() || socket.starting.is_some() || socket.closing.is_some()
  }

  /// Waits for the end of the worker of a closed socket and for what it has told, in a system that runs itself.
  ///
  /// A worker tells its users in `post_stop` at the latest, before its mailbox is detached
  /// (`FaultHandling.scala:254-261`). So they have all of it in their mailboxes when an `Identify` finds the
  /// worker no more.
  fn await_end_of(&mut self, place: usize) {
    if self.home == Home::Test {
      return;
    }
    let (answer, answers) = mpsc::channel();
    let asker = self.system.function_ref(&format!("asker-{place}"), move |_sender, message| {
      let identity = message.downcast_ref::<ActorIdentity>().expect("the answer to an Identify");
      answer.send(identity.actor_ref().is_some()).expect("the test waits for the answer");
    });
    let worker = self.system.actor_selection_from_string(&format!("/system/IO-TCP/selectors/$a/{place}"));
    await_that("the end of a worker", || {
      worker.tell(Identify::new(place), asker.clone());
      !answers.recv_timeout(patience()).expect("a selection answers an Identify")
    });
    let (noted, marks) = mpsc::channel();
    let parties = [&self.commander, &self.writer, &self.closer].into_iter().chain(&self.handlers);
    for party in parties {
      party.tell(Mark(noted.clone()), party.no_sender());
      marks.recv_timeout(patience()).expect("a user notes what it is told");
    }
  }

  /// The sockets have the numbers of the workers that asked for them.
  fn place(&self, number: usize) -> usize {
    let state = self.net.state();
    let mut streams = (0..).zip(&state.sockets).filter(|(_, socket)| socket.endpoint.is_some());
    streams.nth(number - 1).expect("the model has started the connection").0
  }

  fn endpoint(&self, number: usize) -> usize {
    let place = self.place(number);
    self.net.state().sockets[place].endpoint.expect("a connection")
  }

  fn listener(&self) -> usize {
    let is_listener = |socket: &NetSocket| socket.endpoint.is_none();
    self.net.state().sockets.iter().rposition(is_listener).expect("the model has a listener")
  }

  fn party(&self, role: Role, number: usize) -> ActorRef {
    match role {
      | Role::Commander => &self.commander,
      | Role::Handler => &self.handlers[number - 1],
      | Role::Writer => &self.writer,
      | Role::Closer => &self.closer,
    }
    .clone()
  }

  fn command(&mut self, command: TcpCommand, host_opens: bool, refusal: IoPhase) {
    let mut state = self.net.state();
    state.refusal = (!host_opens).then(|| broken(refusal));
    let next = state.sockets.len();
    drop(state);
    self.io.tell(command, self.commander.clone());
    self.settle("a command", |scene| {
      scene.is_told() || scene.net.state().sockets.get(next).is_some_and(|socket| !socket.is_closed)
    });
    let mut state = self.net.state();
    state.refusal = None;
    let is_refused = state.sockets.get(next).is_some_and(|socket| socket.is_closed);
    drop(state);
    if is_refused {
      self.await_end_of(next);
    }
  }

  /// Sends to the worker that asked for the socket at `place`.
  fn tell<M: Send + Sync + 'static>(&mut self, place: usize, message: M, sender: &ActorRef) {
    let worker = self.system.actor_selection_from_string(&format!("/system/IO-TCP/selectors/$a/{place}"));
    worker.tell(message, sender.clone());
    self.settle("a message to a connection", |scene| scene.is_answered(place));
  }

  /// Ends the request that a socket began with.
  fn complete(&mut self, place: usize, event: impl FnOnce(ChannelKey, OperationId) -> IoEvent) {
    let mut state = self.net.state();
    let socket = &mut state.sockets[place];
    let (key, op) = (socket.key, socket.starting.take().expect("the model waits for the host"));
    drop(state);
    self.net.post([event(key, op)]);
    self.settle("the end of a request", |scene| scene.is_answered(place));
  }

  fn ready(&mut self, number: usize, interest: Interest) {
    let place = self.place(number);
    let mut state = self.net.state();
    let socket = &mut state.sockets[place];
    let request = if interest == Interest::Read { &mut socket.read } else { &mut socket.write };
    let (key, op) = (socket.key, request.take().expect("the model waits for the socket"));
    drop(state);
    self.net.post([IoEvent::Ready { key, op, interest }]);
    self.system.run_until_idle();
  }

  fn arrive(&self, number: usize, bytes: usize) {
    let endpoint = self.endpoint(number);
    self.net.state().endpoints[endpoint].incoming.extend(vec![7; bytes]);
  }

  /// Has the network take bytes of `number` for as long as `during` runs.
  fn taking(&mut self, number: usize, taking: Taking, during: impl FnOnce(&mut Self)) {
    let endpoint = self.endpoint(number);
    let mut state = self.net.state();
    match taking {
      | Taking::Takes(room) => state.endpoints[endpoint].room = Some(room),
      | Taking::Breaks => state.endpoints[endpoint].is_reset = true,
    }
    drop(state);
    during(self);
    let mut state = self.net.state();
    state.endpoints[endpoint].is_reset = false;
    state.endpoints[endpoint].room = Some(0);
  }

  fn write(&mut self, number: usize, writer: Role, command: Command, taking: Taking) {
    let (place, writer) = (self.place(number), self.party(writer, number));
    self.taking(number, taking, |scene| scene.tell(place, TcpCommand::from(command), &writer));
  }

  fn close(&mut self, number: usize, command: CloseCommand, closer: Role) {
    let closer = self.party(closer, number);
    self.tell(self.place(number), command, &closer);
  }

  fn closed(&mut self, place: usize) {
    let key = self.net.state().sockets[place].key;
    self.net.close(key);
    self.settle("the end of a socket", |scene| scene.net.state().sockets[place].is_closed);
    self.await_end_of(place);
  }

  /// Ends the system. No circle keeps the settings, the selector and the sockets, which have the network.
  fn end(self) {
    let Self { home, mut system, clock, net, io, told, commander, writer, closer, handlers } = self;
    let end = system.terminate();
    match home {
      | Home::Test => system.run_until_idle(),
      | Home::System => drop(end.try_await_result(patience()).expect("the system ends without a caller")),
    }
    drop((end, system, clock, io, told, commander, writer, closer, handlers));
    if home == Home::System {
      // The threads of the system may still drop what they ran last.
      await_that("the release of the network", || Arc::strong_count(&net.0) == 1);
    }
    assert_eq!(Arc::strong_count(&net.0), 1, "only the test still has the network");
  }

  fn observed(&self) -> Observed {
    let state = self.net.state();
    let number = |place: usize| state.sockets[..=place].iter().filter(|socket| socket.endpoint.is_some()).count();
    let sender = |name: &str| match name.parse::<usize>() {
      | Ok(place) if state.sockets[place].endpoint.is_none() => 0,
      | Ok(place) => i32::try_from(number(place)).expect("a small number"),
      | Err(_) => -1,
    };
    let told = self.told.lock().expect("no test panics with the notes");
    let mut told: Vec<Notice> =
      told.iter().map(|(to, from, event)| (to.clone(), sender(from), event.clone())).collect();
    told.sort_by(|left, right| left.0.cmp(&right.0));

    let mut connections = [Wire::UNUSED; CONNECTIONS];
    let streams = state.sockets.iter().filter_map(|socket| Some((socket, socket.endpoint?)));
    for (wire, (socket, endpoint)) in connections.iter_mut().zip(streams) {
      *wire = Wire {
        phase: phase(socket, "connecting", "open"),
        is_reading: socket.read.is_some(),
        is_writing: socket.write.is_some(),
        sent: state.endpoints[endpoint ^ 1].incoming.len(),
      };
    }
    let listener = state.sockets.iter().rfind(|socket| socket.endpoint.is_none());
    let is_left = |endpoint: &usize| {
      state.endpoints[endpoint ^ 1].is_ended && state.sockets.iter().all(|socket| socket.endpoint != Some(*endpoint))
    };
    let listener = listener
      .map_or("closed", |socket| phase(socket, "binding", if socket.accept.is_some() { "accepting" } else { "idle" }));
    Observed {
      listener: listener.to_string(),
      connections,
      dropped: (0..state.endpoints.len()).step_by(2).filter(is_left).count(),
      told,
    }
  }
}

fn phase(socket: &NetSocket, starting: &'static str, open: &'static str) -> &'static str {
  match socket.closing {
    | _ if socket.is_closed => "closed",
    | Some(CloseMode::Graceful) => "closing",
    | Some(CloseMode::Abort) => "aborting",
    | None if socket.starting.is_some() => starting,
    | None => open,
  }
}

/// The actions of the model that the walks took.
type Taken = BTreeSet<String>;

struct RealTcp {
  home: Home,
  scene: Option<Scene>,
  trail: Rc<RefCell<Trail>>,
  taken: Rc<RefCell<Taken>>,
}

fn pick<T: for<'a> Deserialize<'a>>(step: &dyn StepView, name: &str) -> ReplayResult<T> {
  let picked = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(picked.clone())?)
}

impl ReplayDriver for RealTcp {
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
      self.scene = Some(Scene::new(self.home, pick(step, "limit")?));
      return Ok(());
    }
    let scene = self.scene.as_mut().expect("a walk begins with a scene");
    scene.told.lock().expect("no test panics with the notes").clear();
    match action {
      | "bind" => {
        let bind = Bind::new(scene.commander.clone(), peer());
        scene.command(TcpCommand::Bind(bind), pick(step, "hostOpens")?, IoPhase::Bind);
      },
      | "connect" | "mutantExceedCapacity" => {
        let opens = action != "connect" || pick(step, "hostOpens")?;
        scene.command(TcpCommand::Connect(Connect::new(peer())), opens, IoPhase::Configure);
      },
      | "bound" => scene.complete(scene.listener(), |key, op| IoEvent::Bound { key, op, local: peer() }),
      | "bindBreaks" => {
        let error = broken(IoPhase::Bind);
        scene.complete(scene.listener(), |key, op| IoEvent::BindFailed { key, op, error });
      },
      | "unbind" | "mutantUnboundEarly" => {
        let commander = scene.commander.clone();
        scene.tell(scene.listener(), TcpCommand::Unbind, &commander);
      },
      | "listenerClosed" => scene.closed(scene.listener()),
      | "accept" => {
        let (listener, mut state) = (scene.listener(), scene.net.state());
        let (key, endpoint) = (state.sockets[listener].key, state.wire());
        drop(state);
        scene.net.arrive(key, endpoint, peer());
        scene.system.run_until_idle();
      },
      | "rest" => scene.system.run_until_idle(),
      // Nothing is left that the network or a user could show.
      | "restAfterAnEnd" => {},
      | _ => step_of_connection(scene, action, step)?,
    }
    if self.home == Home::System && action == "connectPending" {
      let place = scene.place(pick(step, "number")?);
      let gives_up = scene.net.state().sockets[place].closing.is_some();
      self.taken.borrow_mut().insert(if gives_up { "gives up" } else { "looks again" }.to_owned());
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    let scene = self.scene.as_ref().expect("a walk begins with a scene");
    Ok(Compared::observed(scene.observed(), &self.trail))
  }
}

fn step_of_connection(scene: &mut Scene, action: &str, step: &dyn StepView) -> ReplayResult {
  let number = pick(step, "number")?;
  let place = scene.place(number);
  let nobody = scene.commander.no_sender();
  match action {
    | "connected" => scene.complete(place, |key, op| IoEvent::Connected { key, op, remote: peer(), local: peer() }),
    | "connectPending" | "mutantRetryForever" => {
      scene.complete(place, |key, op| IoEvent::ConnectPending { key, op });
      if scene.home == Home::Test {
        scene.clock.advance(RETRY_IS_DUE);
        scene.system.run_until_idle();
      }
    },
    | "connectBreaks" => {
      let error = broken(IoPhase::Connect);
      scene.complete(place, |key, op| IoEvent::ConnectFailed { key, op, error });
    },
    | "connectTimeout" | "registerTimeout" => scene.tell(place, ReceiveTimeout::new(Duration::ZERO), &nobody),
    | "register" => {
      scene.arrive(number, pick(step, "bytes")?);
      let register = Register::new(scene.party(Role::Handler, number));
      scene.tell(place, TcpCommand::Register(register), &nobody);
    },
    | "readable" => {
      scene.arrive(number, pick(step, "bytes")?);
      scene.ready(number, Interest::Read);
    },
    | "peerCloses" | "peerResets" => {
      let endpoint = scene.endpoint(number);
      let mut state = scene.net.state();
      let side = &mut state.endpoints[endpoint];
      (side.is_ended, side.is_reset) = (action == "peerCloses", action == "peerResets");
      drop(state);
      scene.ready(number, Interest::Read);
    },
    | "write" => scene.write(number, pick(step, "writer")?, pick(step, "command")?, pick(step, "taking")?),
    | "mutantHideRefusal" => scene.write(number, Role::Writer, Command::Short, Taking::Takes(0)),
    | "mutantForgetSuspension" => scene.write(number, Role::Writer, Command::Silent, Taking::Takes(1)),
    | "writable" => scene.taking(number, pick(step, "taking")?, |scene| scene.ready(number, Interest::Write)),
    | "mutantAckEarly" => scene.taking(number, Taking::Takes(1), |scene| scene.ready(number, Interest::Write)),
    | "resumeWriting" => {
      let party = scene.party(pick(step, "party")?, number);
      scene.tell(place, TcpCommand::ResumeWriting, &party);
    },
    | "close" => scene.close(number, CloseCommand::Close, pick(step, "closer")?),
    | "mutantCloseCutsWrite" => scene.close(number, CloseCommand::Close, Role::Handler),
    | "abort" => scene.close(number, CloseCommand::Abort, pick(step, "closer")?),
    | "handlerStops" => {
      let handler = scene.party(Role::Handler, number);
      scene.system.stop(&handler);
      scene.system.run_until_idle();
    },
    | "closed" | "mutantWriterUnheard" => scene.closed(place),
    | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
  }
  Ok(())
}

impl RealTcp {
  fn end_walk(&mut self) {
    if let Some(scene) = self.scene.take() {
      scene.end();
    }
  }
}

impl Drop for RealTcp {
  fn drop(&mut self) {
    if !thread::panicking() {
      self.end_walk();
    }
  }
}

impl State<RealTcp> for Compared<Observed> {
  fn from_driver(driver: &RealTcp) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for RealTcp {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of `step` on systems of `home`. Returns the actions taken, and where the extension leaves the
/// model.
fn replay(home: Home, step: &str, mode: ReplayMode) -> (Taken, Differences) {
  let trail = Rc::<RefCell<Trail>>::default();
  let taken = Rc::<RefCell<Taken>>::default();
  let driver = RealTcp { home, scene: None, trail: Rc::clone(&trail), taken: Rc::clone(&taken) };
  let (samples, steps) = if CONNECT_STEPS.contains(&step) { CONNECT_WALKS } else { WALKS };
  let config = Config {
    test_name: format!("{MODEL}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: "0x61".to_string(),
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
  let mut taken = Taken::new();
  for step in ["step", "transferStep", "closingStep", "capacityStep"] {
    let (actions, differences) = replay(Home::Test, step, mode);
    assert!(differences.is_empty(), "the extension left the model in {step}: {differences:#?}");
    taken.extend(actions);
  }
  let actions = [
    "init",
    "bind",
    "bound",
    "bindBreaks",
    "unbind",
    "listenerClosed",
    "accept",
    "connect",
    "connected",
    "connectPending",
    "connectBreaks",
    "connectTimeout",
    "register",
    "registerTimeout",
    "readable",
    "peerCloses",
    "peerResets",
    "write",
    "writable",
    "resumeWriting",
    "close",
    "abort",
    "handlerStops",
    "closed",
    "rest",
  ];
  assert_eq!(taken, actions.map(str::to_owned).into(), "each action is taken");
}

/// The ways in which a walk may leave a broken model. Each is every field that differs then, with its
/// value in the model and its value in the system.
type Ways<'a> = &'a [&'a [(&'static str, &'a str, &'a str)]];

/// The extension leaves each broken model at the broken step and nowhere else. The first value is the one of
/// the model.
fn assert_rejects_each_broken_model(mode: ReplayMode) {
  let broken: [(&str, Ways<'_>); 8] = [
    (
      "mutantAckEarly",
      &[
        &[("told", "1 -> Handler1: Acked(1)", "")],
        &[("told", "1 -> Writer: Acked(1)", "")],
        &[("told", "2 -> Handler2: Acked(1)", "")],
        &[("told", "2 -> Writer: Acked(1)", "")],
      ],
    ),
    ("mutantHideRefusal", &[&[("told", "", "1 -> Writer: WriteFailed")], &[("told", "", "2 -> Writer: WriteFailed")]]),
    (
      "mutantForgetSuspension",
      &[
        &[("sent", "0, 5", "0, 4"), ("told", "", "2 -> Writer: WriteFailed")],
        &[("sent", "3, 0", "2, 0"), ("told", "", "1 -> Writer: WriteFailed")],
      ],
    ),
    (
      "mutantCloseCutsWrite",
      &[
        &[
          ("connections", "closed, closing", "closed, open"),
          ("reading", "false, false", "false, true"),
          ("writing", "false, false", "false, true"),
        ],
        &[
          ("connections", "closing, closed", "open, closed"),
          ("reading", "false, false", "true, false"),
          ("writing", "false, false", "true, false"),
        ],
        &[
          ("connections", "closing, closing", "closing, open"),
          ("reading", "false, false", "false, true"),
          ("writing", "false, false", "false, true"),
        ],
        &[
          ("connections", "closing, connecting", "open, connecting"),
          ("reading", "false, false", "true, false"),
          ("writing", "false, false", "true, false"),
        ],
        &[
          ("connections", "closing, open", "open, open"),
          ("reading", "false, true", "true, true"),
          ("writing", "false, false", "true, false"),
        ],
        &[
          ("connections", "closing, unused", "open, unused"),
          ("reading", "false, false", "true, false"),
          ("writing", "false, false", "true, false"),
        ],
        &[
          ("connections", "open, closing", "open, open"),
          ("reading", "true, false", "true, true"),
          ("writing", "false, false", "false, true"),
        ],
      ],
    ),
    (
      "mutantExceedCapacity",
      &[
        &[("connections", "closing, connecting", "closing, unused"), ("told", "", "-1 -> Commander: ConnectFailed")],
        &[
          ("connections", "connecting, connecting", "connecting, unused"),
          ("told", "", "-1 -> Commander: ConnectFailed"),
        ],
        &[("connections", "connecting, unused", "unused, unused"), ("told", "", "-1 -> Commander: ConnectFailed")],
        &[("connections", "open, connecting", "open, unused"), ("told", "", "-1 -> Commander: ConnectFailed")],
      ],
    ),
    ("mutantUnboundEarly", &[&[("told", "0 -> Commander: Unbound", "")]]),
    (
      "mutantWriterUnheard",
      &[
        &[("told", "1 -> Handler1: ErrorClosed", "1 -> Handler1: ErrorClosed, 1 -> Writer: ErrorClosed")],
        &[("told", "2 -> Handler2: ErrorClosed", "2 -> Handler2: ErrorClosed, 2 -> Writer: ErrorClosed")],
      ],
    ),
    (
      "mutantRetryForever",
      &[
        &[("connections", "closed, connecting", "closed, aborting")],
        &[("connections", "connecting, closed", "aborting, closed")],
        &[("connections", "connecting, connecting", "connecting, aborting")],
        &[("connections", "connecting, unused", "aborting, unused")],
      ],
    ),
  ];
  for (mutant, found) in broken {
    let step = mutant.replacen("mutant", "mutantStep", 1);
    let (_, differences) = replay(Home::Test, &step, mode);
    let expected: Differences = found.iter().flat_map(|found| differences_after(mutant, found)).collect();
    assert_eq!(differences, expected, "{step}: where the extension leaves the model");
  }
}

/// The connection follows each step of a connect with nobody driving it: it looks again at one that is not
/// finished, and gives up after the last retry.
fn assert_connects_on_its_own(mode: ReplayMode) {
  let (taken, differences) = replay(Home::System, "connectStep", mode);
  assert!(differences.is_empty(), "the extension left the model on its own threads: {differences:#?}");
  let actions =
    ["init", "connect", "connected", "connectPending", "connectBreaks", "abort", "closed", "restAfterAnEnd"];
  let ends_of_a_look = ["looks again", "gives up"];
  let expected = actions.into_iter().chain(ends_of_a_look).map(str::to_owned).collect();
  assert_eq!(taken, expected, "each action is taken, and a pending connect goes on in both ways");
}

/// Where the connection leaves the model that never gives up, when nobody drives it. It does so at the broken
/// step and nowhere else.
fn assert_gives_up_on_its_own(mode: ReplayMode) {
  let (_, differences) = replay(Home::System, "mutantConnectStepRetryForever", mode);
  let found: Ways<'_> = &[
    &[("connections", "connecting, closed", "aborting, closed")],
    &[("connections", "connecting, connecting", "aborting, connecting")],
    &[("connections", "connecting, unused", "aborting, unused")],
  ];
  let expected: Differences = found.iter().flat_map(|found| differences_after("mutantRetryForever", found)).collect();
  assert_eq!(differences, expected, "where the extension leaves the model on its own threads");
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tcp_connection_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tcp_connection_rejects_each_mutant() {
  assert_rejects_each_broken_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tcp_connection_matches_quint_spec_on_threads_that_nobody_drives() {
  assert_connects_on_its_own(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tcp_connection_rejects_the_endless_retry_on_threads_that_nobody_drives() {
  assert_gives_up_on_its_own(mode_of_the_run());
}

#[test]
fn tcp_connection_matches_cached_walks_on_threads_that_nobody_drives() {
  assert_connects_on_its_own(ReplayMode::Cache);
}

#[test]
fn tcp_connection_rejects_the_cached_endless_retry_on_threads_that_nobody_drives() {
  assert_gives_up_on_its_own(ReplayMode::Cache);
}

#[test]
fn tcp_connection_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn tcp_connection_rejects_each_cached_mutant() {
  assert_rejects_each_broken_model(ReplayMode::Cache);
}
