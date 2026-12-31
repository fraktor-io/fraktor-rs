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

//! Replays `std_io_selector_wake_impl.qnt` on the real thread of a selector, on Unix sockets only, and its broken
//! models.
//!
//! The receiver holds the thread at every command that it tells of, so a step may come while the thread is busy.
//! A command is a `FinishConnect` for a socket that does not connect, because the thread tells of it once and
//! touches nothing else. The waker is the one that `SocketSet::open` gives. For a step in which the host refuses
//! a wake, a socket that cannot send takes the place of its descriptor.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::Shutdown;
use std::os::fd::{AsRawFd, BorrowedFd, RawFd};
use std::rc::Rc;
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::Duration;

use fraktor_actor_port::io::errors::IoPhase;
use fraktor_actor_port::io::ids::{ChannelKey, OperationId, SelectorId};
use fraktor_actor_port::io::{IoEvent, IoEventSink};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as ReplayResult, State, Step};
use serde::{Deserialize, Deserializer};
use socket2::Socket;

use super::super::SelectorCore;
use crate::io::selector::selector_loop::SelectorLoop;
use crate::io::selector::{Command, Registration, SocketCell};
use crate::io::sys::SocketSet;
use crate::io::unix_pair_test::pair;
use crate::tests::dilated;

const SPEC: &str = "specs/impl/std_io_selector_wake_impl.qnt";
const MODEL: &str = "std_io_selector_wake_impl";
/// The number of walks, and the steps of each.
const WALKS: (usize, usize) = (40, 25);
const KEY: ChannelKey = ChannelKey::new(SelectorId::new(1), 0, 0);

/// How long the thread may take. A wait of the selector ends after 10 seconds without a wake, so this stays below
/// that at the largest time factor, which is 3.
fn limit() -> Duration {
  dilated(Duration::from_secs(3))
}

/// What the thread does once it rests.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Thread {
  Asleep,
  Telling,
  Ended,
}

#[derive(Debug, Deserialize)]
struct Seen {
  sockets: usize,
  closed: usize,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Selector {
  thread: Thread,
  queued: usize,
  is_woken: bool,
  is_closing: bool,
  accepted: usize,
  told: usize,
  seen: Seen,
}

#[derive(Debug, Deserialize)]
struct Modelled {
  state: Selector,
}

impl Selector {
  /// What the queue, the thread and the socket show, each with its name.
  fn fields(&self) -> [(&'static str, String); 8] {
    let Self { thread, queued, is_woken, is_closing, accepted, told, seen } = self;
    [
      ("thread", format!("{thread:?}")),
      ("queued", queued.to_string()),
      ("woken", is_woken.to_string()),
      ("closing", is_closing.to_string()),
      ("accepted", accepted.to_string()),
      ("told", told.to_string()),
      ("sockets", seen.sockets.to_string()),
      ("closed", seen.closed.to_string()),
    ]
  }
}

/// The first difference of each walk by the action that it came after: the field, its value in the model and its
/// value in the system.
type Differences = BTreeMap<String, BTreeSet<(&'static str, String, String)>>;

/// What the walks have shown.
#[derive(Debug, Default)]
struct Notes {
  steps: usize,
  taken: BTreeSet<String>,
  differences: Differences,
  walk: Vec<String>,
  /// Whether the walk has left the model. What comes after that says nothing.
  has_left: bool,
}

impl Notes {
  /// Notes the next step. Returns whether it has to be played.
  fn begin(&mut self, action: &str) -> bool {
    if action == "init" {
      self.has_left = false;
      self.walk.clear();
    }
    self.steps += 1;
    self.walk.push(action.to_owned());
    if !self.has_left {
      self.taken.insert(action.to_owned());
    }
    !self.has_left
  }

  fn compare(&mut self, model: &Selector, system: &Selector) {
    if self.has_left {
      return;
    }
    let action = self.walk.last().expect("a state comes after a step");
    for ((field, expected), (_, found)) in model.fields().into_iter().zip(system.fields()) {
      if expected != found {
        eprintln!("after {:?}: `{field}` is {expected} in the model and {found} in the system", self.walk);
        self.differences.entry(action.clone()).or_default().insert((field, expected, found));
        self.has_left = true;
      }
    }
  }
}

/// The state of the model, or that of the selector with the notes on how the two compare.
#[derive(Debug)]
enum Side {
  Model(Selector),
  System(Selector, Rc<RefCell<Notes>>),
}

impl<'de> Deserialize<'de> for Side {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    Modelled::deserialize(deserializer).map(|Modelled { state }| Self::Model(state))
  }
}

impl PartialEq for Side {
  /// Notes a difference, and lets the replay go on with the next walk.
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::Model(model), Self::System(system, notes)) | (Self::System(system, notes), Self::Model(model)) => {
        notes.borrow_mut().compare(model, system);
      },
      | _ => panic!("a state of the model is compared with one of the system"),
    }
    true
  }
}

/// Holds the thread of the selector at each event until the test lets it go on. The end of a socket is not held.
struct Gate {
  told: Sender<IoEvent>,
  go_on: Mutex<Receiver<()>>,
}

impl IoEventSink for Gate {
  fn post(&self, event: IoEvent) {
    let is_held = !matches!(event, IoEvent::Closed { .. });
    self.told.send(event).expect("the test listens until the thread ends");
    if is_held {
      // A test that has ended holds nothing.
      self.go_on.lock().unwrap_or_else(PoisonError::into_inner).recv().unwrap_or_default();
    }
  }
}

/// The descriptor of the waker that the selector owns.
#[derive(Clone, Copy)]
struct Waker(RawFd);

impl Waker {
  /// Makes `call` while the host refuses every wake.
  ///
  /// A selector that lets go of its waker meanwhile closes the socket in its place. The waker itself then closes
  /// too, as it would have without the other one.
  fn refused(self, call: impl FnOnce()) {
    let (mute, peer) = pair();
    mute.shutdown(Shutdown::Write).expect("an open socket");
    // SAFETY: the selector owns the descriptor, and only a call of the test closes it.
    let waker = unsafe { BorrowedFd::borrow_raw(self.0) }.try_clone_to_owned();
    let waker = waker.expect("the host has a descriptor left").into();
    self.replace_with(&mute);
    drop(mute);
    call();
    if peer.send(&[0]).is_ok() {
      self.replace_with(&waker);
    }
  }

  /// Lets the descriptor stand for `socket`.
  fn replace_with(self, socket: &Socket) {
    // SAFETY: both descriptors are open. The selector goes on to own its number, and no other thread uses it.
    let number = unsafe { libc::dup2(socket.as_raw_fd(), self.0) };
    assert_eq!(number, self.0, "the host replaces a descriptor");
    // SAFETY: the descriptor is open. No process that another test starts may keep the waker.
    assert_eq!(unsafe { libc::fcntl(number, libc::F_SETFD, libc::FD_CLOEXEC) }, 0);
  }
}

/// A selector with one socket, whose thread runs `SelectorLoop::run`.
struct Scene {
  core: Arc<SelectorCore>,
  waker: Waker,
  socket: SocketCell,
  told: Receiver<IoEvent>,
  go_on: Sender<()>,
  /// The commands that the selector has taken and those that its thread has told of.
  accepted: usize,
  heard: usize,
  closed: usize,
  thread: Thread,
}

impl Scene {
  fn new() -> Self {
    let (set, waker) = SocketSet::open().expect("an empty group");
    let number = waker.as_raw_fd();
    let core = Arc::new(SelectorCore::new(waker));
    let (sender, told) = channel();
    let (go_on, released) = channel();
    let gate = Gate { told: sender, go_on: Mutex::new(released) };
    let events = SelectorLoop::new(Arc::clone(&core), Box::new(gate), set);
    let socket = SocketCell::new(pair().0);
    let started = IoEvent::AcceptWouldBlock { key: KEY, op: OperationId::new(0) };
    let place = core.reserve(KEY, IoPhase::Bind).expect("a new key");
    place.register(Registration::started(socket.clone(), started.clone())).expect("it is open");
    thread::spawn(move || events.run());

    let thread = Thread::Telling;
    let mut scene = Self { core, waker: Waker(number), socket, told, go_on, accepted: 0, heard: 0, closed: 0, thread };
    assert_eq!(scene.told.recv_timeout(limit()), Ok(started), "the thread has the socket");
    // The thread took the socket before it waited, so the wake for it is still there. The wait after this command
    // takes both wakes.
    scene.request();
    for expected in [Thread::Telling, Thread::Asleep] {
      scene.go_on();
      scene.settle();
      assert_eq!(format!("{:?}", scene.thread), format!("{expected:?}"));
    }
    (scene.accepted, scene.heard) = (0, 0);
    scene
  }

  fn request(&mut self) {
    let command = Command::FinishConnect(KEY, OperationId::new(self.accepted as u64));
    if self.core.request(KEY, IoPhase::Connect, command).is_ok() {
      self.accepted += 1;
    }
  }

  fn go_on(&mut self) {
    self.thread = Thread::Asleep;
    self.go_on.send(()).expect("the thread is held");
  }

  fn step(&mut self, action: &str) {
    if !matches!(self.thread, Thread::Telling) {
      assert!(self.told.try_recv().is_err(), "the thread told of something in its sleep, before {action}");
    }
    match action {
      | "wakeSleeper" | "retryWake" | "wakeBusy" | "refuse" | "mutantNoRetry" | "mutantNoRearm" => self.request(),
      // A second wake would fail, so the thread would no longer count as woken.
      | "coalesce" | "loseWake" | "mutantForgetFailure" | "mutantWakeAgain" => self.while_refused(Self::request),
      | "goOn" | "mutantSleepOnWake" | "mutantEndTooSoon" => self.go_on(),
      | "shutDown" | "mutantSleepOnShutDown" => self.core.shut_down(),
      | "shutDownAndLoseWake" | "mutantKeepWaker" => self.while_refused(|scene| scene.core.shut_down()),
      | other => panic!("unexpected action {other}"),
    }
    self.settle();
  }

  fn while_refused(&mut self, act: impl FnOnce(&mut Self)) {
    let waker = self.waker;
    waker.refused(|| act(self));
  }

  /// The commands in the queue, whether the thread counts as woken, and whether the selector ends.
  fn inbox(&self) -> (usize, bool, bool) {
    let inbox = self.core.inbox();
    (inbox.commands.len(), inbox.is_woken, inbox.is_closing)
  }

  /// Waits until the thread is held, has ended or has nothing to do. A thread that has something to do and does not
  /// come within the limit sleeps.
  fn settle(&mut self) {
    while matches!(self.thread, Thread::Asleep) {
      let (queued, is_woken, is_closing) = self.inbox();
      if self.heard + queued == self.accepted && !is_woken && !is_closing {
        return;
      }
      match self.told.recv_timeout(limit()) {
        | Ok(IoEvent::ConnectFailed { op, .. }) => {
          assert_eq!(op, OperationId::new(self.heard as u64), "the commands run in their order");
          self.heard += 1;
          self.thread = Thread::Telling;
        },
        | Ok(IoEvent::Closed { .. }) => self.closed += 1,
        | Ok(other) => panic!("nobody asked for {other:?}"),
        | Err(RecvTimeoutError::Timeout) => return,
        | Err(RecvTimeoutError::Disconnected) => self.thread = Thread::Ended,
      }
    }
  }

  fn observe(&self) -> Selector {
    let (queued, is_woken, is_closing) = self.inbox();
    let seen = Seen { sockets: usize::from(self.socket.lock().is_some()), closed: self.closed };
    let (thread, accepted, told) = (self.thread, self.accepted, self.heard);
    Selector { thread, queued, is_woken, is_closing, accepted, told, seen }
  }

  /// Ends the selector, which runs every command before.
  fn end(mut self) {
    self.core.shut_down();
    while !matches!(self.thread, Thread::Ended) {
      if matches!(self.thread, Thread::Telling) {
        self.go_on();
      }
      self.settle();
      assert!(!matches!(self.thread, Thread::Asleep), "the thread ends");
    }
    assert_eq!((self.heard, self.closed), (self.accepted, 1), "every command has run, and the socket is closed");
  }
}

/// Plays the walks of the model on the thread of a selector.
struct RealThread {
  scene: Option<Scene>,
  /// The broken step of the model, the only one that the selector may leave it at.
  mutant: Option<String>,
  notes: Rc<RefCell<Notes>>,
}

impl RealThread {
  /// The walks of one step. A walk that leaves the model anywhere but at `mutant` ends the replay.
  fn new(mutant: Option<String>) -> Self {
    Self { scene: None, mutant, notes: Rc::default() }
  }

  /// What the walks show. That grows while they are played.
  fn notes(&self) -> Rc<RefCell<Notes>> {
    Rc::clone(&self.notes)
  }

  fn end_walk(&mut self) {
    if let Some(scene) = self.scene.take() {
      scene.end();
    }
  }
}

impl Drop for RealThread {
  fn drop(&mut self) {
    if !thread::panicking() {
      self.end_walk();
    }
  }
}

impl ReplayDriver for RealThread {
  type State = Side;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    let mut notes = self.notes.borrow_mut();
    if notes.differences.keys().any(|left_at| Some(left_at) != self.mutant.as_ref()) {
      return Err(io::Error::other(format!("the selector left the model: {:#?}", notes.differences)).into());
    }
    if !notes.begin(action) {
      return Ok(());
    }
    drop(notes);
    if action == "init" {
      self.end_walk();
      self.scene = Some(Scene::new());
    } else {
      self.scene.as_mut().expect("a walk begins with a scene").step(action);
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    let scene = self.scene.as_ref().expect("a walk begins with a scene");
    Ok(Side::System(scene.observe(), Rc::clone(&self.notes)))
  }
}

impl State<RealThread> for Side {
  fn from_driver(driver: &RealThread) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for RealThread {
  type State = Side;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// The fields in which the thread differs from a broken model: each with its value in the model and in the system.
type Found = &'static [(&'static str, &'static str, &'static str)];

/// Replays the walks of `step`.
fn replay(step: &str, mode: ReplayMode) -> Notes {
  let mutant = step.strip_prefix("mutantStep").map(|name| format!("mutant{name}"));
  let driver = RealThread::new(mutant);
  let notes = driver.notes();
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
  let notes = notes.take();
  assert_eq!(notes.steps, samples * (steps + 1), "{step}: every step of every walk is replayed");
  notes
}

fn assert_matches_the_model(mode: ReplayMode) {
  let mut taken = BTreeSet::new();
  for step in ["step", "workingStep"] {
    let notes = replay(step, mode);
    assert!(notes.differences.is_empty(), "the selector left the model in {step}: {:#?}", notes.differences);
    taken.extend(notes.taken);
  }
  let actions = [
    "init",
    "wakeSleeper",
    "retryWake",
    "wakeBusy",
    "coalesce",
    "loseWake",
    "goOn",
    "shutDown",
    "shutDownAndLoseWake",
    "refuse",
  ];
  assert_eq!(taken, actions.map(str::to_owned).into(), "each action is taken");
}

/// The selector leaves each broken model at the broken step and nowhere else.
fn assert_rejects_each_broken_model(mode: ReplayMode) {
  const SLEEPS_ON: Found = &[("thread", "Asleep", "Ended"), ("sockets", "1", "0"), ("closed", "0", "1")];
  let broken: [(&str, Found); 8] = [
    ("mutantForgetFailure", &[("woken", "true", "false")]),
    ("mutantNoRetry", &[("thread", "Asleep", "Telling"), ("queued", "2", "0"), ("told", "0", "1")]),
    ("mutantNoRearm", &[("woken", "true", "false")]),
    ("mutantWakeAgain", &[("woken", "false", "true")]),
    ("mutantSleepOnWake", &[("thread", "Asleep", "Telling"), ("queued", "1", "0"), ("told", "1", "2")]),
    ("mutantSleepOnShutDown", SLEEPS_ON),
    ("mutantKeepWaker", SLEEPS_ON),
    (
      "mutantEndTooSoon",
      &[("thread", "Ended", "Telling"), ("told", "1", "2"), ("sockets", "0", "1"), ("closed", "1", "0")],
    ),
  ];
  for (mutant, found) in broken {
    let step = mutant.replacen("mutant", "mutantStep", 1);
    let differences = replay(&step, mode).differences;
    let found = found.iter().map(|(field, model, system)| (*field, (*model).to_owned(), (*system).to_owned()));
    let expected = Differences::from([(mutant.to_owned(), found.collect())]);
    assert_eq!(differences, expected, "{step}: where the selector leaves the model");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_io_selector_wake_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_io_selector_wake_rejects_each_mutant() {
  assert_rejects_each_broken_model(mode_of_the_run());
}

#[test]
fn std_io_selector_wake_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn std_io_selector_wake_rejects_each_cached_mutant() {
  assert_rejects_each_broken_model(ReplayMode::Cache);
}
