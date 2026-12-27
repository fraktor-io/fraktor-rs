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

//! Replays the traces of `death_watch_threads_replay` (`specs/death_watch_delivery.qnt`)
//! on two actor systems whose actors run on threads (#2410).
//!
//! Each actor of the model has a dispatcher of its own with one thread, which
//! the test holds. What the outside asks for waits in the mailboxes, and
//! `startRun` lets one thread go. The dispatcher itself has to have scheduled the
//! mailbox by then: the test runs none by hand, so a message that wakes nobody
//! shows here. `outside_watch_mbt_test.rs` of the kernel compares the tables and
//! the queues; this replay compares what the actors see.

mod support {
  mod held_dispatcher;

  pub(super) use held_dispatcher::HeldDispatcher;
}

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  env, fmt, fs, io,
  num::NonZeroUsize,
  process,
  rc::Rc,
  sync::{mpsc, Arc},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, setup::ActorSystemSetup, supervision::ActorError, Actor,
    ActorContext, Props, Terminated,
  },
  dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  message::Message,
};
use fraktor_testkit::test_kit_extension::TestKitSettings;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;
use support::HeldDispatcher;

/// The actors that live when a trace starts. Each names its dispatcher.
const LIVE_AT_START: [&str; 4] = ["p", "c", "w", "o"];
/// The parents of the actors of the model, one in each actor system. An actor
/// below them is stopped directly, not by a guardian (`ActorSystem.scala:970-979`).
const ROOTS: [&str; 2] = ["root", "other root"];

const CLOSED: i64 = 2;

fn children_of(name: &str) -> &'static [&'static str] {
  match name {
    | "root" => &["p", "w", "x"],
    | "p" => &["c"],
    | "other root" => &["o"],
    | _ => &[],
  }
}

/// The variables of the model that the replay reads.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  phase: BTreeMap<String, i64>,
  delivered: Vec<(String, String, bool, i64)>,
  delivered_confirmed: Vec<bool>,
}

/// What the actors have seen.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Seen {
  ended: BTreeSet<String>,
  /// Watcher, ended actor, and `existenceConfirmed` of each `Terminated`.
  delivered: Vec<(String, String, bool)>,
}

/// What a test reads after the replay of its traces.
#[derive(Default)]
struct Log {
  /// Whether the actors have left the model in the present trace. The rest of it
  /// says nothing more then.
  diverged: bool,
  /// What the model and the actors had seen where a trace first shows a
  /// difference, for each such trace.
  differences: Vec<(Seen, Seen)>,
  /// The number of notices of an actor that had lived, by `existenceConfirmed`.
  notices: BTreeMap<bool, usize>,
}

#[derive(Deserialize)]
#[serde(from = "ModelState")]
struct Observed {
  /// Read before each request from outside, which comes when every run is over.
  /// The request itself shows to nobody. `None` at any other step.
  seen: Option<Seen>,
  /// Set in what comes from the actors.
  log: Option<Rc<RefCell<Log>>>,
}

impl fmt::Debug for Observed {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.seen.fmt(formatter)
  }
}

impl PartialEq for Observed {
  /// Notes a difference and agrees, so that the replay reaches every trace.
  /// `quint-connect` reads the traces in the order of the file system, so the one
  /// that differs first is another on another machine.
  fn eq(&self, other: &Self) -> bool {
    let (model, actors) = if self.log.is_some() { (other, self) } else { (self, other) };
    if let (Some(expected), Some(seen), Some(log)) = (&model.seen, &actors.seen, &actors.log) {
      if expected != seen {
        let mut log = log.borrow_mut();
        log.diverged = true;
        log.differences.push((expected.clone(), seen.clone()));
      }
    }
    true
  }
}

/// Names how the notices of the model differ from those of the actors, whatever
/// their order.
fn difference(model: &Seen, actors: &Seen) -> &'static str {
  let ends = |seen: &Seen| {
    let mut ends: Vec<_> = seen.delivered.iter().map(|(watcher, ended, _)| (watcher.clone(), ended.clone())).collect();
    ends.sort();
    ends
  };
  let confirmed = |seen: &Seen| seen.delivered.iter().filter(|(_, _, confirmed)| *confirmed).count();
  if model.ended != actors.ended {
    "another actor ended"
  } else if model.delivered.len() < actors.delivered.len() {
    "the model loses a notice"
  } else if ends(model) == ends(actors) && confirmed(model) > confirmed(actors) {
    "the model confirms the existence"
  } else {
    "another difference"
  }
}

impl From<ModelState> for Observed {
  fn from(model: ModelState) -> Self {
    let ended = LIVE_AT_START.into_iter().filter(|name| model.phase[*name] == CLOSED);
    let delivered = model.delivered.into_iter().zip(model.delivered_confirmed);
    Self {
      seen: Some(Seen {
        ended: ended.map(str::to_string).collect(),
        delivered: delivered.map(|((watcher, ended, _, _), confirmed)| (watcher, ended, confirmed)).collect(),
      }),
      log: None,
    }
  }
}

/// What an actor tells the test.
enum Report {
  Started(&'static str, ActorRef),
  Heard(&'static str, Terminated),
  Ended(&'static str),
}

struct Watcher {
  name: &'static str,
  reports: mpsc::Sender<Report>,
}

impl Watcher {
  fn props(name: &'static str, reports: &mpsc::Sender<Report>) -> Props {
    let reports = reports.clone();
    let props = Props::new(move || Watcher { name, reports: reports.clone() });
    if LIVE_AT_START.contains(&name) {
      props.with_dispatcher(name)
    } else {
      props
    }
  }

  fn report(&self, report: Report) {
    self.reports.send(report).expect("the test reads the reports");
  }
}

impl Actor for Watcher {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    for child in children_of(self.name) {
      let child_ref = context.actor_of_anonymous(Self::props(child, &self.reports));
      if *child == "x" {
        context.watch(&child_ref)?;
      }
    }
    self.report(Report::Started(self.name, context.self_ref()));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.report(Report::Heard(self.name, terminated.clone()));
    }
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.report(Report::Ended(self.name));
    Ok(())
  }
}

struct World {
  /// The system of "p", "c", "w", and "x", and the one of "o".
  systems: [ActorSystem; 2],
  actors: BTreeMap<&'static str, ActorRef>,
  held: BTreeMap<&'static str, HeldDispatcher>,
  reports: mpsc::Receiver<Report>,
  seen: Seen,
  wait: Duration,
}

impl World {
  fn new() -> Self {
    let (report_to, reports) = mpsc::channel();
    let systems = ["OutsideWatch", "OtherSystem"].map(Self::start_system);
    let wait = TestKitSettings::from_system(&systems[0]).dilated(Duration::from_secs(10));
    let mut world =
      Self { systems, actors: BTreeMap::new(), held: BTreeMap::new(), reports, seen: Seen::default(), wait };
    for (system, root) in world.systems.iter_mut().zip(ROOTS) {
      system.actor_of(Watcher::props(root, &report_to));
    }
    for _ in ROOTS.into_iter().chain(LIVE_AT_START).chain(["x"]) {
      let Report::Started(name, actor) = world.next_report() else { panic!("an actor starts before it ends") };
      world.actors.insert(name, actor);
    }
    let x = world.actors["x"].clone();
    world.systems[0].stop(&x);
    // The mailbox of "x" is closed when its parent hears of the end, which is
    // later than its `post_stop`.
    let Report::Ended("x") = world.next_report() else { panic!("only x ends before the trace starts") };
    let Report::Heard("root", _) = world.next_report() else { panic!("the parent of x hears of its end") };
    for name in LIVE_AT_START {
      let held = HeldDispatcher::queue(world.system_of(name), name);
      held.wait(world.wait);
      world.held.insert(name, held);
    }
    world
  }

  fn start_system(name: &str) -> ActorSystem {
    let threads = |count| Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(count).unwrap()));
    // One run takes all that a mailbox holds.
    let whole = Throughput::new(1000);
    let dispatchers = LIVE_AT_START.into_iter().fold(
      Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads(2), whole),
      |dispatchers, name| dispatchers.with_executor(name, threads(1), whole),
    );
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(dispatchers);
    ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
  }

  fn next_report(&self) -> Report {
    self.reports.recv_timeout(self.wait).expect("the actors start in time")
  }

  fn system_of(&mut self, name: &str) -> &mut ActorSystem {
    &mut self.systems[usize::from(name == "o")]
  }

  /// The actor `name`. "d" is the dead letters of the system of `watcher`.
  fn target(&mut self, watcher: &str, name: &str) -> ActorRef {
    match self.actors.get(name) {
      | Some(actor) => actor.clone(),
      | None => self.system_of(watcher).dead_letters(),
    }
  }

  /// Lets the thread of `name` go until the runs that are due on it are over.
  fn run(&mut self, name: &str) {
    let (name, held) = self.held.remove_entry(name).expect("the test holds the thread of a live actor");
    let next = HeldDispatcher::queue(self.system_of(name), name);
    drop(held);
    next.wait(self.wait);
    self.held.insert(name, next);
  }

  /// What the actors have seen. No run goes on, so every report is in.
  fn seen(&mut self) -> Seen {
    while let Ok(report) = self.reports.try_recv() {
      match report {
        | Report::Heard(watcher, terminated) => {
          let path = terminated.target().path();
          let ended = self.actors.iter().find(|(_, actor)| actor.path() == path).expect("a notice names a known actor");
          let notice = (watcher.to_string(), ended.0.to_string(), terminated.existence_confirmed());
          self.seen.delivered.push(notice);
        },
        | Report::Ended(name) => {
          self.seen.ended.insert(name.to_string());
        },
        | Report::Started(name, _) => panic!("{name} started again"),
      }
    }
    self.seen.clone()
  }
}

impl Drop for World {
  fn drop(&mut self) {
    self.held.clear();
    let ends = self.systems.each_ref().map(ActorSystem::terminate);
    for end in ends {
      drop(end.try_await_result(self.wait));
    }
  }
}

struct ThreadsDriver {
  world: Option<World>,
  seen: Option<Seen>,
  log: Rc<RefCell<Log>>,
}

impl ThreadsDriver {
  /// Ends the actors of the last trace and starts new ones.
  fn start_trace(&mut self) {
    let mut log = self.log.borrow_mut();
    log.diverged = false;
    if let Some(mut ended) = self.world.take() {
      for (_, target, confirmed) in ended.seen().delivered {
        if target != "x" {
          *log.notices.entry(confirmed).or_default() += 1;
        }
      }
    }
    self.world = Some(World::new());
  }
}

impl ReplayDriver for ThreadsDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    self.seen = None;
    let name = |pick: &str| -> QuintResult<String> {
      let picked = step.nondet_pick(pick).ok_or_else(|| failure(step.action_taken(), pick))?;
      Ok(String::deserialize(picked.clone())?)
    };
    if step.action_taken() == "init" {
      self.start_trace();
      return Ok(());
    }
    if self.log.borrow().diverged {
      return Ok(());
    }
    let world = self.world.as_mut().expect("a trace starts with init");
    match step.action_taken() {
      | "askWatch" | "askUnwatch" => {
        let (s, t) = (name("s")?, name("t")?);
        self.seen = Some(world.seen());
        let (watcher, target) = (world.actors[s.as_str()].clone(), world.target(&s, &t));
        let system = world.system_of(&s).downgrade();
        if step.action_taken() == "askWatch" {
          system.watch(&watcher, &target);
        } else {
          system.unwatch(&watcher, &target);
        }
      },
      | "askStop" => {
        let t = name("t")?;
        self.seen = Some(world.seen());
        let target = world.actors[t.as_str()].clone();
        world.system_of(&t).stop(&target);
      },
      | "startRun" => world.run(&name("a")?),
      // A thread took these with the run or the request before them.
      | "continueRun" | "answerClosedRequest" | "suppressClosedNotice" => {},
      | other => return Err(failure(other, "a step of the replay").into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ThreadsDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<ThreadsDriver> for Observed {
  fn from_driver(driver: &ThreadsDriver) -> QuintResult<Self> {
    Ok(Self { seen: driver.seen.clone(), log: Some(Rc::clone(&driver.log)) })
  }
}

fn failure(step: &str, missing: &str) -> io::Error {
  io::Error::other(format!("{step} has no {missing}"))
}

const SPEC: &str = "../kernel/specs/impl/death_watch_delivery_impl.qnt";
/// The model that `SPEC` imports. The mutants break it.
const MODEL: &str = "../kernel/specs/impl/death_watch_impl.qnt";

fn replay(test_name: &str, spec: &str) -> Log {
  let log = Rc::<RefCell<Log>>::default();
  let driver = ThreadsDriver { world: None, seen: None, log: Rc::clone(&log) };
  let gen_config = RunConfig {
    spec: spec.to_string(),
    main: Some("death_watch_threads_replay".to_string()),
    init: None,
    step: None,
    max_samples: Some(60),
    max_steps: Some(60),
    seed: "0x2410".to_string(),
  };
  let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(
      env!("CARGO_MANIFEST_DIR"),
      &(Config { test_name: test_name.to_string(), gen_config }),
      driver,
    )
  } else {
    run_test(driver, Config { test_name: test_name.to_string(), gen_config })
  };
  if let Err(error) = replay_result {
    panic!("{test_name} stopped the replay: {error:#}");
  }
  log.take()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn threads_take_a_watch_from_outside_as_the_model_does() {
  let log = replay("threads_take_a_watch_from_outside_as_the_model_does", SPEC);
  if let Some((model, actors)) = log.differences.first() {
    panic!("{} of the traces differ. The first:\nmodel: {model:?}\nactors: {actors:?}", log.differences.len());
  }
  assert!(
    [true, false].iter().all(|confirmed| log.notices.contains_key(confirmed)),
    "the traces reach both notices of an actor that had lived: {:?}",
    log.notices
  );
}

// Negative controls: each mutant breaks one rule of the model. Over all traces the
// actors leave it in the listed ways and in no other.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn threads_reject_each_mutant_of_a_watch_from_outside() {
  let source = fs::read_to_string(MODEL).expect("read the model");
  let mutants = [
    // Before #2410 the outside wrote both tables at once. Such a watch overtakes
    // the stop of its target, or the older Unwatch that then removes it.
    (
      "watch-writes-both-tables",
      "action askWatch(s: str, t: str): bool = sendTo(s, KindAskedWatch, t)",
      "action askWatch(s: str, t: str): bool = askWatchWritesTablesFault(s, t)",
      ["the model confirms the existence", "the model loses a notice"].as_slice(),
    ),
    // The dead letters confirm that the actor existed.
    (
      "dead-letters-confirm-existence",
      "action routeClosed(t: str): bool = routeClosedWith(t, false, true, true)",
      "action routeClosed(t: str): bool = routeClosedWith(t, false, false, true)",
      ["the model confirms the existence"].as_slice(),
    ),
  ];
  for (name, from, to, expected) in mutants {
    assert_eq!(source.matches(from).count(), 1, "the {name} mutation names one place in the model");
    // The check of the trace evidence (#1982) takes a changed copy for the registered
    // spec only when it lies outside the repository and has the same file name.
    let dir = env::temp_dir().join(format!("fraktor-outside-watch-{}-{name}", process::id()));
    fs::create_dir_all(&dir).expect("make a directory for the mutant");
    fs::write(dir.join("death_watch_impl.qnt"), source.replacen(from, to, 1)).expect("write the mutant");
    let spec = dir.join("death_watch_delivery_impl.qnt");
    fs::copy(SPEC, &spec).expect("copy the spec next to the mutant");
    let log = replay(name, spec.to_str().expect("a UTF-8 path"));
    fs::remove_dir_all(&dir).expect("remove the directory of the mutant");
    let found: BTreeSet<_> = log.differences.iter().map(|(model, actors)| difference(model, actors)).collect();
    assert_eq!(found, expected.iter().copied().collect(), "how the actors differ from {name}");
  }
}
