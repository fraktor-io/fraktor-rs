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

//! Replays `io_selection_contract.qnt` on a real `SelectionHandler` in an actor system that the test
//! drives.
//!
//! The replay says when the host finds a channel ready and when it has closed one. The host notes what it
//! was asked for, which shows that a disabled interest and a cancelled channel reach it.

mod support {
  mod held_host;
  mod replay_trail;
  pub(super) use held_host::HeldHost;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::mem;
use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroU32;
use std::rc::Rc;
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem, supervision::ActorError, Actor, ActorContext, Props},
  dispatch::DEFAULT_DISPATCHER_ID,
  io::selection_handler::{
    ChannelReadable, ChannelRegistration, ChannelRegistry, ChannelWritable, HasFailureMessage, Retry, SelectionHandler,
    SelectionHandlerSettings, WorkerForCommand,
  },
  message::Message,
  sync::SpinLockFactory,
};
use fraktor_actor_port::io::{
  ids::{ChannelKey, OperationId},
  options::SocketOptions,
  requests::{CloseMode, ConnectRequest, Interest},
  IoEvent,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, HeldHost, Trail};

const SPEC: &str = "../kernel/specs/interface/io_selection_contract.qnt";
const MODEL: &str = "io_selection_contract";
/// The number of walks, and the steps of each.
const WALKS: (usize, usize) = (40, 20);
/// More requests than one channel makes in a walk.
const MAX_REQUESTS: u64 = 24;

/// A worker that the test can talk to.
struct Known {
  actor: ActorRef,
  key: ChannelKey,
}

/// What the actors of a walk note.
#[derive(Default)]
struct Notes {
  started: usize,
  alive: BTreeSet<usize>,
  known: BTreeMap<usize, Known>,
  registry: Option<ChannelRegistry>,
  waiting: VecDeque<Retry>,
  refusals: usize,
  told: Vec<(usize, Interest)>,
  ran: BTreeSet<usize>,
}

#[derive(Clone, Default)]
struct Board(Arc<Mutex<Notes>>);

impl Board {
  fn notes(&self) -> MutexGuard<'_, Notes> {
    self.0.lock().expect("no test panics with the board")
  }

  fn registrations(&self) -> usize {
    let registry = self.notes().registry.clone();
    registry.map_or(0, |registry| registry.registrations())
  }
}

/// What the test asks a worker for.
#[derive(Clone, Copy)]
enum Order {
  Enable(Interest),
  Disable(Interest),
  Cancel,
  Stop,
  Fail,
}

/// Opens one channel when it starts, and ends when the host refuses it.
struct Worker {
  number: usize,
  registry: ChannelRegistry,
  board: Board,
  registration: Option<ChannelRegistration>,
}

impl Worker {
  fn new(registry: ChannelRegistry, board: Board) -> Self {
    let mut notes = board.notes();
    notes.started += 1;
    let number = notes.started;
    drop(notes);
    Self { number, registry, board, registration: None }
  }

  fn registration(&mut self) -> &mut ChannelRegistration {
    self.registration.as_mut().expect("the model has the channel open")
  }

  fn obey(&mut self, context: &mut ActorContext<'_>, order: Order) -> Result<(), ActorError> {
    match order {
      | Order::Enable(interest) => self.registration().enable_interest(interest).map_err(ActorError::from),
      | Order::Disable(interest) => self.registration().disable_interest(interest).map_err(ActorError::from),
      | Order::Cancel => {
        let registration = self.registration.take().expect("the model has the channel open");
        let (number, board) = (self.number, self.board.clone());
        registration.cancel_and_close(CloseMode::Graceful, move || {
          // Asks the registry, which would wait for ever if this ran under its lock.
          let _left: usize = board.registrations();
          assert!(board.notes().ran.insert(number), "what comes after the close runs once");
        });
        Ok(())
      },
      | Order::Stop => {
        let this = context.self_ref();
        context.stop(&this);
        Ok(())
      },
      | Order::Fail => Err(ActorError::message("the worker fails")),
    }
  }
}

impl Actor for Worker {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let remote = SocketAddr::from((Ipv4Addr::LOCALHOST, 9));
    let request = ConnectRequest { remote, local: None, options: SocketOptions::default() };
    let this = context.self_ref();
    let Ok((registration, _stream)) = self.registry.connect(&this, request) else {
      context.stop(&this);
      return Ok(());
    };
    let mut notes = self.board.notes();
    notes.alive.insert(self.number);
    notes.known.insert(self.number, Known { actor: this, key: registration.key() });
    notes.registry = Some(self.registry.clone());
    drop(notes);
    self.registration = Some(registration);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(order) = message.downcast_ref::<Order>() {
      return self.obey(context, *order);
    }
    let interest = if message.is::<ChannelReadable>() {
      Interest::Read
    } else if message.is::<ChannelWritable>() {
      Interest::Write
    } else {
      context.unhandled(message);
      return Ok(());
    };
    self.board.notes().told.push((self.number, interest));
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.board.notes().alive.remove(&self.number);
    Ok(())
  }
}

#[derive(Debug)]
struct Open;

struct OpenFailed;

impl HasFailureMessage for Open {
  fn failure_message(&self) -> Message {
    Message::new(OpenFailed)
  }
}

/// What the test asks the parent of the handler for.
enum ParentOrder {
  Command,
  GiveBack,
  StopHandler,
}

/// Has the handler as its child, as the pool of a manager has. It keeps the commands that come back until
/// the replay gives them to the handler again, and it is the commander too.
struct Parent {
  settings: SelectionHandlerSettings,
  board: Board,
  handler: Option<ActorRef>,
}

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let props = SelectionHandler::props(self.settings.clone());
    self.handler = Some(context.actor_of(props, "handler").map_err(ActorError::from)?);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let handler = self.handler.clone().expect("the parent has started its handler");
    if let Some(retry) = message.downcast_ref::<Retry>() {
      self.board.notes().waiting.push_back(retry.clone());
    } else if message.is::<OpenFailed>() {
      self.board.notes().refusals += 1;
    } else if let Some(order) = message.downcast_ref::<ParentOrder>() {
      match order {
        | ParentOrder::Command => {
          let board = self.board.clone();
          let command = WorkerForCommand::new(Open, context.self_ref(), move |registry: &ChannelRegistry| {
            let (registry, board) = (registry.clone(), board.clone());
            Props::new(move || Worker::new(registry.clone(), board.clone()))
          });
          context.tell(&handler, command);
        },
        | ParentOrder::GiveBack => {
          let retry = self.board.notes().waiting.pop_front().expect("the model has a command that waits");
          context.tell(&handler, retry);
        },
        | ParentOrder::StopHandler => context.stop(&handler),
      }
    } else {
      context.unhandled(message);
    }
    Ok(())
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Limit {
  Unlimited,
  Limited(NonZeroU32),
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum ModelInterest {
  Read,
  Write,
}

impl From<ModelInterest> for Interest {
  fn from(interest: ModelInterest) -> Self {
    match interest {
      | ModelInterest::Read => Self::Read,
      | ModelInterest::Write => Self::Write,
    }
  }
}

#[derive(Debug, Deserialize)]
struct Wait {
  enabled: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Phase {
  Unused,
  Refused,
  Open,
  Closing,
  Closed,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum AndThen {
  NoThunk,
  Waiting,
  Ran,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Channel {
  alive: bool,
  phase: Phase,
  read: Wait,
  write: Wait,
  and_then: AndThen,
}

#[derive(Debug, Deserialize)]
struct Telling {
  worker: usize,
  interest: ModelInterest,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Handler {
  started: usize,
  channels: [Channel; 4],
  waiting: Vec<u32>,
  refusals: usize,
  places: usize,
  told: Vec<Telling>,
  is_stopped: bool,
}

#[derive(Debug, Deserialize)]
struct Modelled {
  state: Handler,
}

/// What the actors and the host see. The workers have the numbers of their start.
#[derive(Debug, Deserialize)]
#[serde(from = "Modelled")]
struct Observed {
  started: usize,
  workers: BTreeSet<usize>,
  open: BTreeSet<usize>,
  closing: BTreeSet<usize>,
  registrations: usize,
  /// The interests that are asked for, as the number of the worker and the interest.
  enabled: Vec<(usize, Interest)>,
  ran: BTreeSet<usize>,
  waiting: Vec<u32>,
  refusals: usize,
  places: usize,
  told: Vec<(usize, Interest)>,
  is_stopped: bool,
}

impl From<Modelled> for Observed {
  fn from(Modelled { state }: Modelled) -> Self {
    let channels = || (1..).zip(&state.channels);
    let in_phase = |phase| -> BTreeSet<usize> {
      channels().filter(|(_, channel)| channel.phase == phase).map(|(worker, _)| worker).collect()
    };
    let (open, closing) = (in_phase(Phase::Open), in_phase(Phase::Closing));
    let enabled = channels().flat_map(|(worker, channel)| {
      let read = channel.read.enabled.then_some((worker, Interest::Read));
      read.into_iter().chain(channel.write.enabled.then_some((worker, Interest::Write)))
    });
    let ran = channels().filter(|(_, channel)| channel.and_then == AndThen::Ran);
    Self {
      started: state.started,
      registrations: open.len() + closing.len(),
      enabled: enabled.collect(),
      ran: ran.map(|(worker, _)| worker).collect(),
      open,
      closing,
      workers: channels().filter_map(|(worker, channel)| channel.alive.then_some(worker)).collect(),
      waiting: state.waiting,
      refusals: state.refusals,
      places: state.places,
      told: state.told.iter().map(|telling| (telling.worker, telling.interest.into())).collect(),
      is_stopped: state.is_stopped,
    }
  }
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("started", self.started.to_string()),
      ("workers", format!("{:?}", self.workers)),
      ("open", format!("{:?}", self.open)),
      ("closing", format!("{:?}", self.closing)),
      ("registrations", self.registrations.to_string()),
      ("enabled", format!("{:?}", self.enabled)),
      ("ran", format!("{:?}", self.ran)),
      ("waiting", format!("{:?}", self.waiting)),
      ("refusals", self.refusals.to_string()),
      ("places", self.places.to_string()),
      ("told", format!("{:?}", self.told)),
      ("isStopped", self.is_stopped.to_string()),
    ]
  }
}

/// The actor system of one walk.
struct Scene {
  system: ActorSystem,
  parent: ActorRef,
  board: Board,
  host: HeldHost,
}

impl Scene {
  fn new(limit: Limit, retries: u32) -> Self {
    let (board, host) = (Board::default(), HeldHost::default());
    let limit = match limit {
      | Limit::Unlimited => None,
      | Limit::Limited(limit) => Some(limit),
    };
    let settings = SelectionHandlerSettings::new(Box::new(host.clone()), Arc::new(SpinLockFactory))
      .with_max_channels_per_selector(limit)
      .with_selector_association_retries(retries)
      .with_worker_dispatcher(DEFAULT_DISPATCHER_ID);
    let mut system = ActorSystem::new("IoSelectionMbt", Arc::new(ChannelBoundary::new()));
    let notes = board.clone();
    let props = Props::new(move || Parent { settings: settings.clone(), board: notes.clone(), handler: None });
    let parent = system.actor_of(props);
    system.run_until_idle();
    Self { system, parent, board, host }
  }

  fn ask_parent(&mut self, order: ParentOrder) {
    self.parent.tell(order, self.parent.no_sender());
    self.system.run_until_idle();
  }

  fn order(&mut self, worker: usize, order: Order) {
    let actor = self.board.notes().known[&worker].actor.clone();
    actor.tell(order, actor.no_sender());
    self.system.run_until_idle();
  }

  fn key(&self, worker: usize) -> ChannelKey {
    self.board.notes().known[&worker].key
  }

  fn post_ready(&mut self, key: ChannelKey, interest: Interest, op: OperationId) {
    self.host.post(IoEvent::Ready { key, op, interest });
  }

  /// The host finds `interests` ready, and says so `times` for each that is asked for.
  fn ready(&mut self, worker: usize, interests: &[Interest], times: usize) {
    let key = self.key(worker);
    for &interest in interests {
      if let Some(op) = self.host.take_request(key, interest) {
        for _ in 0..times {
          self.post_ready(key, interest, op);
        }
      }
    }
    self.system.run_until_idle();
  }

  /// The host finds `interest` ready, and says so only after the worker has disabled it.
  fn late_ready(&mut self, worker: usize, interest: Interest) {
    let key = self.key(worker);
    let op = self.host.take_request(key, interest).expect("the model has the interest enabled");
    self.order(worker, Order::Disable(interest));
    self.post_ready(key, interest, op);
    self.system.run_until_idle();
  }

  /// The host speaks of every request that a channel that is not open can have made.
  fn stale_ready(&mut self, worker: usize) {
    let key = self.key(worker);
    for op in (1..=MAX_REQUESTS).map(OperationId::new) {
      self.post_ready(key, Interest::Write, op);
      self.post_ready(key, Interest::Read, op);
    }
    self.system.run_until_idle();
  }

  fn closed(&mut self, worker: usize) {
    self.host.close(self.key(worker));
    self.system.run_until_idle();
  }

  /// Ends the system. No circle keeps the settings and the selector of the handler, which have the host.
  fn end(mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
    let Self { system, parent, board, host } = self;
    // The notes have the workers, whose recipes have the notes.
    let notes = mem::take(&mut *board.notes());
    drop((system, parent, notes));
    assert_eq!(host.holders(), 1, "only the test still has the host");
  }

  fn observed(&self) -> Observed {
    let registrations = self.board.registrations();
    let (notes, host) = (self.board.notes(), self.host.state());
    let at_host = |is_closing: bool| {
      let channels = notes
        .known
        .iter()
        .filter(|(_, known)| host.channels.get(&known.key).is_some_and(|channel| channel.is_closing == is_closing));
      channels.map(|(worker, _)| *worker).collect()
    };
    let enabled = notes.known.iter().filter_map(|(worker, known)| Some((worker, host.channels.get(&known.key)?)));
    let enabled = enabled.flat_map(|(worker, channel)| {
      let read = channel.read.map(|_| (*worker, Interest::Read));
      read.into_iter().chain(channel.write.map(|_| (*worker, Interest::Write)))
    });
    Observed {
      started: notes.started,
      workers: notes.alive.clone(),
      open: at_host(false),
      closing: at_host(true),
      registrations,
      enabled: enabled.collect(),
      ran: notes.ran.clone(),
      waiting: notes.waiting.iter().map(Retry::retries_left).collect(),
      refusals: notes.refusals,
      places: notes.known.values().map(|known| known.key.slot() + 1).max().unwrap_or(0),
      told: notes.told.clone(),
      is_stopped: host.sinks.is_empty(),
    }
  }
}

/// The actions of the model that the walks took.
type Taken = BTreeSet<String>;

struct RealHandler {
  scene: Option<Scene>,
  trail: Rc<RefCell<Trail>>,
  taken: Rc<RefCell<Taken>>,
}

fn pick<T: for<'a> Deserialize<'a>>(step: &dyn StepView, name: &str) -> ReplayResult<T> {
  let picked = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(picked.clone())?)
}

impl ReplayDriver for RealHandler {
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
      self.scene = Some(Scene::new(pick(step, "limit")?, pick(step, "retries")?));
      return Ok(());
    }
    let scene = self.scene.as_mut().expect("a walk begins with a scene");
    scene.board.notes().told.clear();
    match action {
      | "command" | "retry" => {
        scene.host.state().opens = pick(step, "hostOpens")?;
        scene.ask_parent(if action == "retry" { ParentOrder::GiveBack } else { ParentOrder::Command });
      },
      | "stopHandler" | "mutantStopLeavesChannel" => scene.ask_parent(ParentOrder::StopHandler),
      | "rest" => scene.system.run_until_idle(),
      | _ => self.step_of_worker(action, step)?,
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    let scene = self.scene.as_ref().expect("a walk begins with a scene");
    Ok(Compared::observed(scene.observed(), &self.trail))
  }
}

impl RealHandler {
  fn end_walk(&mut self) {
    if let Some(scene) = self.scene.take() {
      scene.end();
    }
  }

  fn step_of_worker(&mut self, action: &str, step: &dyn StepView) -> ReplayResult {
    let scene = self.scene.as_mut().expect("a walk begins with a scene");
    let worker = pick(step, "worker")?;
    match action {
      | "enable" => scene.order(worker, Order::Enable(pick::<ModelInterest>(step, "interest")?.into())),
      | "disable" => scene.order(worker, Order::Disable(pick::<ModelInterest>(step, "interest")?.into())),
      | "refuseEnable" | "refuseDisable" | "mutantWaitForClosed" => {
        let interest = pick::<ModelInterest>(step, "interest")?.into();
        let key = scene.key(worker);
        // Losing the socket makes set_interest fail without posting Closed.
        assert!(scene.host.state().channels.remove(&key).is_some(), "{action} needs an open channel");
        let order = if action == "refuseDisable" { Order::Disable(interest) } else { Order::Enable(interest) };
        scene.order(worker, order);
      },
      | "ready" => scene.ready(worker, &[Interest::Write, Interest::Read], 1),
      | "mutantIgnoreDisable" => scene.ready(worker, &[Interest::Read], 1),
      | "mutantTellTwice" => scene.ready(worker, &[Interest::Read], 2),
      | "lateReady" => scene.late_ready(worker, pick::<ModelInterest>(step, "interest")?.into()),
      | "staleReady" => scene.stale_ready(worker),
      | "cancel" => scene.order(worker, Order::Cancel),
      | "closed" => scene.closed(worker),
      | "stopWorker" | "mutantKeepPlace" => scene.order(worker, Order::Stop),
      | "failWorker" => scene.order(worker, Order::Fail),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }
}

impl Drop for RealHandler {
  fn drop(&mut self) {
    if !thread::panicking() {
      self.end_walk();
    }
  }
}

impl State<RealHandler> for Compared<Observed> {
  fn from_driver(driver: &RealHandler) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for RealHandler {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of `step`. Returns the actions taken, and where the handler leaves the model.
fn replay(step: &str, mode: ReplayMode) -> (Taken, Differences) {
  let trail = Rc::<RefCell<Trail>>::default();
  let taken = Rc::<RefCell<Taken>>::default();
  let driver = RealHandler { scene: None, trail: Rc::clone(&trail), taken: Rc::clone(&taken) };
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
      seed: "0x1756".to_string(),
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
  for step in ["step", "busyStep"] {
    let (actions, differences) = replay(step, mode);
    assert!(differences.is_empty(), "the handler left the model in {step}: {differences:#?}");
    taken.extend(actions);
  }
  let actions = [
    "init",
    "command",
    "retry",
    "enable",
    "disable",
    "refuseEnable",
    "refuseDisable",
    "ready",
    "lateReady",
    "staleReady",
    "cancel",
    "closed",
    "stopWorker",
    "failWorker",
    "stopHandler",
    "rest",
  ];
  assert_eq!(taken, actions.map(str::to_owned).into(), "each action is taken");
}

/// The ways in which a walk may leave a broken model. Each is every field that differs then, with its
/// value in the model and its value in the system.
type Ways<'a> = &'a [&'a [(&'static str, &'a str, &'a str)]];

/// The handler leaves each broken model at the broken step and nowhere else. The first value is the one
/// of the model.
fn assert_rejects_each_broken_model(mode: ReplayMode) {
  let broken: [(&str, &str, Ways<'_>); 5] = [
    (
      "mutantStepIgnoreDisable",
      "mutantIgnoreDisable",
      &[&[("told", "[(1, Read)]", "[]")], &[("told", "[(3, Read)]", "[]")], &[("told", "[(4, Read)]", "[]")]],
    ),
    (
      "mutantStepTellTwice",
      "mutantTellTwice",
      &[
        &[("told", "[(1, Read), (1, Read)]", "[(1, Read)]")],
        &[("told", "[(2, Read), (2, Read)]", "[(2, Read)]")],
        &[("told", "[(3, Read), (3, Read)]", "[(3, Read)]")],
        &[("told", "[(4, Read), (4, Read)]", "[(4, Read)]")],
      ],
    ),
    (
      "mutantStepKeepPlace",
      "mutantKeepPlace",
      &[
        &[("workers", "{1, 2}", "{2}")],
        &[("workers", "{1}", "{}")],
        &[("workers", "{2}", "{}")],
        &[("workers", "{3}", "{}")],
        &[("workers", "{4}", "{}")],
      ],
    ),
    (
      "mutantStepWaitForClosed",
      "mutantWaitForClosed",
      &[
        &[("closing", "{1}", "{}"), ("registrations", "1", "0")],
        &[("closing", "{1}", "{}"), ("registrations", "2", "1")],
        &[("closing", "{2}", "{}"), ("registrations", "1", "0")],
        &[("closing", "{3}", "{}"), ("registrations", "1", "0")],
        &[("closing", "{4}", "{}"), ("registrations", "1", "0")],
      ],
    ),
    (
      "mutantStepStopLeavesChannel",
      "mutantStopLeavesChannel",
      &[
        &[("closing", "{1}", "{}"), ("ran", "{}", "{1}"), ("registrations", "1", "0")],
        &[("closing", "{1}", "{}"), ("registrations", "1", "0")],
        &[("closing", "{2}", "{}"), ("open", "{1}", "{}"), ("ran", "{}", "{2}"), ("registrations", "2", "0")],
        &[("closing", "{2}", "{}"), ("ran", "{}", "{2}"), ("registrations", "1", "0")],
        &[("closing", "{2}", "{}"), ("registrations", "1", "0")],
        &[("enabled", "[(3, Write)]", "[]"), ("open", "{3}", "{}"), ("registrations", "1", "0")],
        &[("enabled", "[(4, Read)]", "[]"), ("open", "{4}", "{}"), ("registrations", "1", "0")],
        &[("open", "{1}", "{}"), ("registrations", "1", "0")],
        &[("open", "{2}", "{}"), ("registrations", "1", "0")],
        &[("open", "{3}", "{}"), ("registrations", "1", "0")],
        &[("open", "{4}", "{}"), ("registrations", "1", "0")],
      ],
    ),
  ];
  for (step, mutant, found) in broken {
    let (_, differences) = replay(step, mode);
    let expected: Differences = found.iter().flat_map(|found| differences_after(mutant, found)).collect();
    assert_eq!(differences, expected, "{step}: where the handler leaves the model");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn io_selection_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn io_selection_rejects_each_mutant() {
  assert_rejects_each_broken_model(mode_of_the_run());
}

#[test]
fn io_selection_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn io_selection_rejects_each_cached_mutant() {
  assert_rejects_each_broken_model(ReplayMode::Cache);
}
