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

//! Replays `tcp_pull_mode_contract.qnt` on the TCP extension in an actor system that the test drives.
//!
//! The network runs by itself. For an action with `While` in its name, the test sends the command first, has the
//! network notify the actor then, and lets the actor run last. For an action with `BetweenTurns` in its name, the
//! network notifies the listener first, and the command is behind that notice before the listener runs.
//!
//! A listener in push mode that puts a connection off has a next turn without anything from outside. So the test
//! counts the messages that it gave to the listener, runs these alone, and compares before that next turn.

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
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, setup::ActorSystemSetup, supervision::ActorError, Actor,
    ActorContext, Props,
  },
  io::{
    manager_ref,
    tcp::protocol::{Bind, ConnectionClosed, Register, TcpCommand, TcpEvent},
    tcp::{TcpExtensionId, TcpSettings},
  },
  message::Message,
};
use fraktor_actor_port::io::{
  errors::{IoError, IoErrorKind, IoPhase},
  ids::ChannelKey,
  IoEvent,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, NetSocket, TcpNet, Trail};

const SPEC: &str = "../kernel/specs/interface/tcp_pull_mode_contract.qnt";
const MODEL: &str = "tcp_pull_mode_contract";
/// The number of walks, and the steps of each.
const WALKS: (usize, usize) = (40, 25);
/// `BUFFER` of the model.
const BUFFER: u32 = 2;

/// An event with its receiver and its sender.
struct Notice {
  to: &'static str,
  from: ActorRef,
  event: String,
}

type Told = Arc<Mutex<Vec<Notice>>>;

/// Notes what a user of TCP hears.
struct Party {
  name: &'static str,
  told: Told,
}

impl Actor for Party {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let notice = Notice { to: self.name, from: context.sender(), event: text(&message) };
    self.told.lock().expect("no test panics with the notes").push(notice);
    Ok(())
  }
}

/// The name that the model has for an event.
fn text(message: &Message) -> String {
  if let Some(end) = message.downcast_ref::<ConnectionClosed>() {
    return format!("{end:?}");
  }
  match message.downcast_ref::<TcpEvent>() {
    | Some(TcpEvent::Bound(_)) => "Bound".to_string(),
    | Some(TcpEvent::Unbound) => "Unbound".to_string(),
    | Some(TcpEvent::Connected { .. }) => "Connected".to_string(),
    | Some(TcpEvent::Received(bytes)) => format!("Received({})", bytes.len()),
    | _ => panic!("{message:?} is not expected"),
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Phase {
  Absent,
  Unregistered,
  Registered,
  Ended,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Event {
  Connected,
  Received(i32),
  PeerClosed,
  Unbound,
}

impl Event {
  fn text(self) -> String {
    match self {
      | Self::Received(bytes) => format!("Handler: Received({bytes})"),
      | Self::PeerClosed => "Handler: PeerClosed".to_string(),
      | Self::Connected | Self::Unbound => format!("Commander: {self:?}"),
    }
  }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Listener {
  is_listening: bool,
  credit: usize,
  waiting: usize,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Reader {
  phase: Phase,
  is_reading: bool,
  inbox: usize,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Tcp {
  is_pull: bool,
  listener: Listener,
  started: usize,
  dropped: usize,
  reader: Reader,
  told: Vec<Event>,
}

#[derive(Debug, Deserialize)]
struct Modelled {
  state: Tcp,
}

/// What the users and the network see.
#[derive(Debug, Deserialize)]
#[serde(from = "Modelled")]
struct Observed {
  /// Whether an accept waits at the network.
  is_accepting: bool,
  waiting: usize,
  started: usize,
  dropped: usize,
  reader: String,
  is_reading: bool,
  inbox: usize,
  told: Vec<String>,
}

impl From<Modelled> for Observed {
  fn from(Modelled { state }: Modelled) -> Self {
    let Tcp { is_pull, listener, started, dropped, reader, told } = state;
    Self {
      // The accept that a push listener had is over while its connection waits for the next turn.
      is_accepting: listener.is_listening && if is_pull { listener.credit > 0 } else { listener.waiting == 0 },
      waiting: listener.waiting,
      started,
      dropped,
      reader: match reader.phase {
        | Phase::Absent => "absent",
        | Phase::Unregistered | Phase::Registered => "open",
        | Phase::Ended => "closed",
      }
      .to_string(),
      is_reading: reader.is_reading,
      inbox: reader.inbox,
      told: told.into_iter().map(Event::text).collect(),
    }
  }
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("accepting", self.is_accepting.to_string()),
      ("waiting", self.waiting.to_string()),
      ("started", self.started.to_string()),
      ("dropped", self.dropped.to_string()),
      ("reader", self.reader.clone()),
      ("reading", self.is_reading.to_string()),
      ("inbox", self.inbox.to_string()),
      ("told", self.told.join(", ")),
    ]
  }
}

fn address(port: u16) -> SocketAddr {
  (Ipv4Addr::LOCALHOST, port).into()
}

fn notes(told: &Told) -> MutexGuard<'_, Vec<Notice>> {
  told.lock().expect("no test panics with the notes")
}

/// The actor system of one walk.
struct Scene {
  system: ActorSystem,
  is_pull: bool,
  net: TcpNet,
  told: Told,
  listener: ActorRef,
  listening: ChannelKey,
  reader: Option<ActorRef>,
  handler: ActorRef,
  commander: ActorRef,
}

impl Scene {
  fn new(is_pull: bool, limit: u32) -> Self {
    let mut system =
      ActorSystem::with_setup("TcpPullModeMbt", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty());
    // The listener takes a place too.
    let settings = TcpSettings::new()
      .with_max_channels(NonZeroU32::new(limit + 1))
      .with_selector_association_retries(0)
      .with_register_timeout(None)
      .with_direct_buffer_size(BUFFER)
      .expect("a small buffer");
    let (net, told) = (TcpNet::default(), Told::default());
    net.state().is_running = true;
    let io = manager_ref(&TcpExtensionId::new(settings, Box::new(net.clone())), &mut system).expect("it starts");
    let mut party = |name| {
      let told = Told::clone(&told);
      system.actor_of(Props::new(move || Party { name, told: Told::clone(&told) }))
    };
    let (commander, handler) = (party("Commander"), party("Handler"));
    let bind = Bind::new(commander.clone(), address(1)).with_pull_mode(is_pull);
    io.tell(TcpCommand::Bind(bind), commander.clone());
    system.run_until_idle();
    let listener = notes(&told).first().expect("a bind has an answer").from.clone();
    let listening = net.state().sockets[0].key;
    Self { system, is_pull, net, told, listener, listening, reader: None, handler, commander }
  }

  /// Whether a push listener has left the connection of its last turn with the network.
  fn is_between_turns(&self) -> bool {
    !self.is_pull && !self.net.state().accepted.is_empty()
  }

  /// Handles the `messages` that wait, and what follows from them. Stops between two turns of a push listener.
  /// Takes note of the first connection.
  fn run(&mut self, messages: usize) {
    let handled = (0..messages).take_while(|_| self.system.run_one()).count();
    if self.is_between_turns() {
      assert_eq!(handled, messages, "the listener has had its turn");
      return;
    }
    self.system.run_until_idle();
    if self.reader.is_none() {
      let notices = notes(&self.told);
      self.reader = notices.iter().find(|notice| notice.event == "Connected").map(|notice| notice.from.clone());
    }
  }

  fn tell_listener(&self, command: TcpCommand) {
    self.listener.tell(command, self.commander.clone());
  }

  fn tell_reader(&self, command: TcpCommand) {
    let reader = self.reader.as_ref().expect("the model has a connection");
    reader.tell(command, self.handler.clone());
  }

  fn arrive(&self) {
    let endpoint = self.net.state().wire();
    self.net.arrive(self.listening, endpoint, address(2));
  }

  /// The peer of the reader sends bytes, or ends the connection.
  fn send(&self, bytes: Option<usize>) {
    let mut state = self.net.state();
    let endpoint = reader(&state.sockets).and_then(|socket| socket.endpoint).expect("the model has a connection");
    match bytes {
      | Some(bytes) => state.endpoints[endpoint].incoming.extend(vec![7; bytes]),
      | None => state.endpoints[endpoint].is_ended = true,
    }
    drop(state);
    self.net.find_ready(endpoint);
  }

  fn break_accept(&self) {
    let op = self.net.state().sockets[0].accept.take().expect("the model waits for a connection");
    let error = IoError::new(IoErrorKind::Other, IoPhase::Accept);
    self.net.post([IoEvent::AcceptFailed { key: self.listening, op, error }]);
  }

  /// Ends the system. No circle keeps the sockets, which have the network.
  fn end(self) {
    let Self { mut system, is_pull: _, net, told, listener, listening: _, reader, handler, commander } = self;
    drop(system.terminate());
    system.run_until_idle();
    drop((system, told, listener, reader, handler, commander));
    assert_eq!(Arc::strong_count(&net.0), 1, "only the test still has the network");
  }

  fn observed(&self) -> Observed {
    let state = self.net.state();
    let is_started = |endpoint| state.sockets.iter().any(|socket| socket.endpoint == Some(endpoint));
    let is_dropped = |endpoint: &usize| state.endpoints[endpoint ^ 1].is_ended && !is_started(*endpoint);
    let reader = reader(&state.sockets);
    let mut notices: Vec<_> = notes(&self.told).iter().map(|notice| (notice.to, notice.event.clone())).collect();
    notices.sort_by_key(|(to, _)| *to);
    Observed {
      is_accepting: state.sockets[0].accept.is_some(),
      waiting: state.sockets[0].backlog.len() + state.accepted.len(),
      started: state.sockets.len() - 1,
      dropped: (0..state.endpoints.len()).step_by(2).filter(is_dropped).count(),
      reader: reader.map_or("absent", |socket| if socket.is_closed { "closed" } else { "open" }).to_string(),
      is_reading: reader.is_some_and(|socket| socket.read.is_some()),
      inbox: reader.and_then(|socket| socket.endpoint).map_or(0, |endpoint| state.endpoints[endpoint].incoming.len()),
      told: notices.into_iter().map(|(to, event)| format!("{to}: {event}")).collect(),
    }
  }
}

/// The first connection that the listener accepted.
fn reader(sockets: &[NetSocket]) -> Option<&NetSocket> {
  sockets.iter().find(|socket| socket.endpoint.is_some())
}

/// The actions of the model that the walks took.
type Taken = BTreeSet<String>;

struct RealTcp {
  scene: Option<Scene>,
  trail: Rc<RefCell<Trail>>,
  taken: Rc<RefCell<Taken>>,
}

fn pick<T: for<'a> Deserialize<'a>>(step: &dyn StepView, name: &str) -> ReplayResult<T> {
  let picked = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(picked.clone())?)
}

/// Gives the actors the messages of `action`, and returns how many come before the next turn of the listener.
fn take_step(scene: &Scene, action: &str, step: &dyn StepView) -> ReplayResult<usize> {
  match action {
    | "arrive" | "mutantAcceptUnasked" | "mutantRefundDropped" | "mutantIgnoreZeroCreditDeferral" => scene.arrive(),
    // The listener has told itself of the next turn.
    | "nextTurn" => {},
    | "resumeAccepting" => scene.tell_listener(TcpCommand::ResumeAccepting(pick(step, "batchSize")?)),
    | "resumeAcceptingWhileArriving" => {
      scene.tell_listener(TcpCommand::ResumeAccepting(pick(step, "batchSize")?));
      scene.arrive();
      return Ok(2);
    },
    | "resumeAcceptingBetweenTurns" => {
      scene.arrive();
      scene.tell_listener(TcpCommand::ResumeAccepting(pick(step, "batchSize")?));
      return Ok(2);
    },
    | "mutantLoseArrival" => {
      scene.tell_listener(TcpCommand::ResumeAccepting(0));
      scene.arrive();
    },
    | "mutantAddCredit" => {
      scene.tell_listener(TcpCommand::ResumeAccepting(1));
      scene.arrive();
      scene.arrive();
    },
    | "acceptBreaks" => scene.break_accept(),
    | "unbind" => scene.tell_listener(TcpCommand::Unbind),
    | "unbindWhileArriving" => {
      scene.tell_listener(TcpCommand::Unbind);
      scene.arrive();
    },
    | "unbindBetweenTurns" | "mutantAcceptBeforeUnbind" => {
      scene.arrive();
      scene.tell_listener(TcpCommand::Unbind);
      return Ok(2);
    },
    | "register" => scene.tell_reader(TcpCommand::Register(Register::new(scene.handler.clone()))),
    | "resumeReading" | "mutantReadOn" => scene.tell_reader(TcpCommand::ResumeReading),
    | "suspendReading" => scene.tell_reader(TcpCommand::SuspendReading),
    | "peerSends" => scene.send(Some(pick(step, "bytes")?)),
    | "peerCloses" => scene.send(None),
    | "resumeReadingWhileReady" => {
      scene.tell_reader(TcpCommand::ResumeReading);
      scene.send(Some(pick(step, "bytes")?));
    },
    | "suspendReadingWhileReady" => {
      scene.tell_reader(TcpCommand::SuspendReading);
      scene.send(Some(pick(step, "bytes")?));
    },
    | "mutantReadSuspended" => {
      scene.tell_reader(TcpCommand::SuspendReading);
      scene.send(Some(1));
    },
    | "rest" => {},
    | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
  }
  Ok(1)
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
      let scene = Scene::new(pick(step, "isPull")?, pick(step, "limit")?);
      notes(&scene.told).clear();
      self.scene = Some(scene);
      return Ok(());
    }
    let scene = self.scene.as_mut().expect("a walk begins with a scene");
    notes(&scene.told).clear();
    let messages = take_step(scene, action, step)?;
    scene.run(messages);
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    let scene = self.scene.as_ref().expect("a walk begins with a scene");
    Ok(Compared::observed(scene.observed(), &self.trail))
  }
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

/// Replays the walks of `step`. Returns the actions taken, and where the extension leaves the model.
fn replay(step: &str, mode: ReplayMode) -> (Taken, Differences) {
  let trail = Rc::<RefCell<Trail>>::default();
  let taken = Rc::<RefCell<Taken>>::default();
  let driver = RealTcp { scene: None, trail: Rc::clone(&trail), taken: Rc::clone(&taken) };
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
      seed: "0x62".to_string(),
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
  for step in ["step", "lastingStep", "turnStep"] {
    let (actions, differences) = replay(step, mode);
    assert!(differences.is_empty(), "the extension left the model in {step}: {differences:#?}");
    taken.extend(actions);
  }
  let actions = [
    "init",
    "arrive",
    "resumeAccepting",
    "resumeAcceptingWhileArriving",
    "resumeAcceptingBetweenTurns",
    "nextTurn",
    "acceptBreaks",
    "unbind",
    "unbindWhileArriving",
    "unbindBetweenTurns",
    "register",
    "resumeReading",
    "suspendReading",
    "peerSends",
    "peerCloses",
    "resumeReadingWhileReady",
    "suspendReadingWhileReady",
    "rest",
  ];
  assert_eq!(taken, actions.map(str::to_owned).into(), "each action is taken");
}

/// The extension leaves each broken model at the broken step and nowhere else. The first value is the one of
/// the model.
fn assert_rejects_each_broken_model(mode: ReplayMode) {
  for (mutant, found) in [
    (
      "mutantAddCredit",
      &[
        ("started", "2", "1"),
        ("told", "Commander: Connected, Commander: Connected", "Commander: Connected"),
        ("waiting", "0", "1"),
      ][..],
    ),
    (
      "mutantAcceptUnasked",
      &[
        ("reader", "open", "absent"),
        ("started", "1", "0"),
        ("told", "Commander: Connected", ""),
        ("waiting", "0", "1"),
      ],
    ),
    ("mutantLoseArrival", &[("waiting", "0", "1")]),
    ("mutantRefundDropped", &[("accepting", "true", "false")]),
    (
      "mutantReadOn",
      &[("inbox", "0", "1"), ("told", "Handler: Received(2), Handler: Received(1)", "Handler: Received(2)")],
    ),
    ("mutantReadSuspended", &[("inbox", "0", "1"), ("reading", "true", "false"), ("told", "Handler: Received(1)", "")]),
    (
      "mutantIgnoreZeroCreditDeferral",
      &[
        ("accepting", "true", "false"),
        ("reader", "open", "absent"),
        ("started", "1", "0"),
        ("told", "Commander: Connected", ""),
        ("waiting", "0", "1"),
      ],
    ),
    (
      "mutantAcceptBeforeUnbind",
      &[
        ("dropped", "0", "1"),
        ("reader", "open", "absent"),
        ("started", "1", "0"),
        ("told", "Commander: Connected, Commander: Unbound", "Commander: Unbound"),
      ],
    ),
  ] {
    let step = mutant.replacen("mutant", "mutantStep", 1);
    let (_, differences) = replay(&step, mode);
    assert_eq!(differences, differences_after(mutant, found), "{step}: where the extension leaves the model");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tcp_pull_mode_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tcp_pull_mode_rejects_each_mutant() {
  assert_rejects_each_broken_model(mode_of_the_run());
}

#[test]
fn tcp_pull_mode_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn tcp_pull_mode_rejects_each_cached_mutant() {
  assert_rejects_each_broken_model(ReplayMode::Cache);
}
