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

//! Replays the walks of `../kernel/specs/interface/custom_guardian_contract.qnt` on systems created with
//! `ActorSystem::with_guardian` (#734, #2686).
//!
//! One host is driven by hand. Nothing else happens there while a message is
//! handled, so its guardian is never busy. The other host has two threads and is
//! never driven by hand, so the system ends only if somebody starts each piece of
//! the work. Its busy guardian waits in `receive` for what the walk does next.
//!
//! After an input the replay waits until somebody has seen that it has been carried
//! out, and then it compares. A listener in another system watches `/system` and `/`.
//! An end that begins while the guardian is busy shows when `/system` has stopped and
//! `/` has begun to. If it does not reach `/system`, it shows together with the end of
//! the work.
//!
//! The negative controls replay the broken steps of the model. Each expected
//! difference names the input that it follows and what the system shows then.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  num::NonZeroUsize,
  panic::{catch_unwind, AssertUnwindSafe},
  rc::Rc,
  result,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc, Condvar, Mutex,
  },
  thread::sleep,
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{
      configuration::{DebugSettings, LoggingSettings},
      termination::TerminationFuture,
      ActorSystem,
    },
    error::ActorCreationError,
    logging::{Debug as DebugEvent, LogEvent, LogLevel},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Kill, PoisonPill, Props, Terminated,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  event::EventClass,
  message::Message,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

const SPEC: &str = "../kernel/specs/interface/custom_guardian_contract.qnt";
const SEED: &str = "0x734";

const USER_WAYS: [&str; 4] = ["stopGuardian", "poisonGuardian", "failGuardian", "terminate"];
const SYSTEM_WAYS: [&str; 3] = ["stopSystem", "poisonSystem", "killSystem"];
const ROOT_WAYS: [&str; 3] = ["stopRoot", "poisonRoot", "killRoot"];

/// How long the threads get to show what an input leads to.
fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(5))
}

/// What the actors note about themselves.
#[derive(Default)]
struct Facts {
  started: usize,
  busy: bool,
  told: usize,
  children: Vec<&'static str>,
  denied: usize,
  system_stopped: bool,
  /// Whether `/` takes no message any more.
  root_stopping: bool,
  root_stopped: bool,
  stops: Vec<&'static str>,
}

#[derive(Default)]
struct Notes {
  facts: Mutex<Facts>,
  changed: Condvar,
}

impl Notes {
  fn note(&self, change: impl FnOnce(&mut Facts)) {
    change(&mut self.facts.lock().expect("facts"));
    self.changed.notify_all();
  }

  fn wait_for(&self, seen: impl Fn(&Facts) -> bool, limit: Duration) -> bool {
    let facts = self.facts.lock().expect("facts");
    let waited = self.changed.wait_timeout_while(facts, limit, |facts| !seen(facts)).expect("facts");
    !waited.1.timed_out()
  }
}

/// A child of the guardian or the actor of `/system`.
struct Leaf {
  name: &'static str,
  notes: Arc<Notes>,
}

impl Leaf {
  fn props(name: &'static str, notes: &Arc<Notes>) -> Props {
    let notes = Arc::clone(notes);
    Props::new(move || Self { name, notes: Arc::clone(&notes) })
  }
}

impl Actor for Leaf {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    self.notes.note(|facts| facts.started += 1);
    Ok(())
  }

  fn post_stop(&mut self) -> result::Result<(), ActorError> {
    self.notes.note(|facts| facts.stops.push(self.name));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    Ok(())
  }
}

enum Order {
  Note,
  Stop,
  Fail,
  Work(Mutex<Receiver<Job>>),
}

/// What a busy guardian does next.
enum Job {
  Create(&'static str),
  Finish { fails: bool },
}

struct Guardian {
  child: bool,
  notes: Arc<Notes>,
}

impl Guardian {
  fn work(&self, context: &mut ActorContext<'_>, jobs: &Receiver<Job>) -> result::Result<(), ActorError> {
    self.notes.note(|facts| facts.busy = true);
    let fails = loop {
      match jobs.recv() {
        | Ok(Job::Create(name)) => self.create(context, name),
        | Ok(Job::Finish { fails }) => break fails,
        // The walk is over.
        | Err(_) => break false,
      }
    };
    self.notes.note(|facts| facts.busy = false);
    if fails {
      return Err(ActorError::message("the busy guardian fails"));
    }
    Ok(())
  }

  fn create(&self, context: &mut ActorContext<'_>, name: &'static str) {
    let props = Leaf::props(name, &self.notes);
    let created = if name == "unnamed" {
      catch_unwind(AssertUnwindSafe(|| context.actor_of_anonymous(props))).is_ok()
    } else {
      context.actor_of(props, name).is_ok()
    };
    self.notes.note(|facts| if created { facts.children.push(name) } else { facts.denied += 1 });
  }
}

impl Actor for Guardian {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    if self.child {
      self.create(context, "child");
    }
    self.notes.note(|facts| facts.started += 1);
    Ok(())
  }

  fn post_stop(&mut self) -> result::Result<(), ActorError> {
    self.notes.note(|facts| facts.stops.push("guardian"));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    match message.downcast_ref::<Order>() {
      | Some(Order::Note) => self.notes.note(|facts| facts.told += 1),
      | Some(Order::Stop) => context.stop(&context.self_ref()),
      | Some(Order::Fail) => return Err(ActorError::message("the guardian fails")),
      | Some(Order::Work(jobs)) => return self.work(context, &jobs.lock().expect("jobs")),
      | None => {},
    }
    Ok(())
  }
}

#[derive(Clone, Copy, Debug)]
enum Host {
  ByHand,
  Threads,
}

impl Host {
  fn setup(self) -> ActorSystemSetup {
    let silent = LoggingSettings::defaults().with_log_level(LogLevel::Off).with_stdout_log_level(LogLevel::Off);
    let setup = ActorSystemSetup::empty().with_setup(silent);
    match self {
      | Self::ByHand => setup,
      | Self::Threads => {
        let threads = ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads"));
        let dispatchers =
          Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(threads), Throughput::new(5));
        // `/` says that it stops only with this setting.
        let lifecycle = DebugSettings::defaults().with_lifecycle(true);
        setup.with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers).with_setup(lifecycle)
      },
    }
  }
}

/// What the replay compares, as `State` in the model.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  guardian: String,
  children: BTreeMap<String, String>,
  service: String,
  system_stopped: bool,
  root_stopped: bool,
  ended: bool,
  stops: Vec<String>,
  refused: usize,
  accepted: usize,
  told: usize,
  denied: usize,
}

impl Observed {
  /// Every field as `name=value`.
  fn fields(&self) -> [String; 11] {
    let children: Vec<_> = self.children.iter().map(|(name, life)| format!("{name}:{life}")).collect();
    [
      format!("guardian={}", self.guardian),
      format!("children={}", children.join(",")),
      format!("service={}", self.service),
      format!("systemStopped={}", self.system_stopped),
      format!("rootStopped={}", self.root_stopped),
      format!("ended={}", self.ended),
      format!("stops={}", self.stops.join(",")),
      format!("refused={}", self.refused),
      format!("accepted={}", self.accepted),
      format!("told={}", self.told),
      format!("denied={}", self.denied),
    ]
  }

  /// What `system` shows in the fields in which it differs from this state of the model.
  fn shown_otherwise_by(&self, system: &Self) -> String {
    let pairs = self.fields().into_iter().zip(system.fields());
    let shown: Vec<_> = pairs.filter(|(model, system)| model != system).map(|(_, system)| system).collect();
    shown.join(" ")
  }
}

/// What the listener holds back, to put two steps in the order that a test needs.
#[derive(Clone, Copy, Debug)]
enum Held {
  Nothing,
  /// The notice that `/system` has stopped, until some time after that of `/`.
  SystemNotice,
  /// `/` at its first watcher, until some time after `/system` has stopped.
  Root,
}

/// The system of one walk.
struct Scene {
  host: Host,
  system: ActorSystem,
  /// Has the listener, which goes on when `system` has ended.
  _outside: ActorSystem,
  end: TerminationFuture,
  notes: Arc<Notes>,
  service: bool,
  /// The work of a busy guardian.
  jobs: Option<Sender<Job>>,
  /// Whether somebody has asked for the end.
  asked: bool,
  root_failed: bool,
  /// Whether the place of the actor of `/system` among the post stops is open.
  order_is_open: bool,
  refused: usize,
  accepted: usize,
  trail: Trail,
}

impl Scene {
  fn start(host: Host, child: bool, service: bool, held: Held, trail: Trail) -> Self {
    let notes = Arc::new(Notes::default());
    let guardian = {
      let notes = Arc::clone(&notes);
      Props::new(move || Guardian { child, notes: Arc::clone(&notes) })
    };
    let mut system =
      ActorSystem::with_guardian("customGuardian", Arc::new(ChannelBoundary::new()), host.setup(), guardian);
    if service {
      system.system_actor_of(Leaf::props("service", &notes), "service").expect("a free name");
    }
    let end = system.when_terminated();
    let outside = Self::listen(&mut system, &notes, held);
    let mut scene = Self {
      host,
      system,
      _outside: outside,
      end,
      notes,
      service,
      jobs: None,
      asked: false,
      root_failed: false,
      order_is_open: false,
      refused: 0,
      accepted: 0,
      trail,
    };
    scene.settle(|facts| facts.started == 1 + usize::from(child) + usize::from(service));
    scene
  }

  /// Watches `/system` and `/` from another system, which it returns. The listener also
  /// hears what `/` publishes about its life.
  fn listen(system: &mut ActorSystem, notes: &Arc<Notes>, held: Held) -> ActorSystem {
    let mut outside = ActorSystem::new("outside", Arc::new(ChannelBoundary::new()));
    let (notes, guardian) = (Arc::clone(notes), system.system_guardian());
    let root = system.resolve_actor_ref(&guardian.path().parent());
    let listener = outside.function_ref("listener", {
      let (guardian, root_path) = (guardian.clone(), root.path().to_string());
      let hold_until = move |notes: &Notes, seen: fn(&Facts) -> bool| {
        assert!(notes.wait_for(seen, limit()), "nothing else waits for what is held");
        sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(20)));
      };
      move |_: Option<&ActorRef>, message: Message| {
        if let Some(terminated) = message.downcast_ref::<Terminated>() {
          if terminated.target() != &guardian {
            notes.note(|facts| facts.root_stopped = true);
            return;
          }
          if matches!(held, Held::SystemNotice) {
            hold_until(&notes, |facts| facts.root_stopped);
          }
          notes.note(|facts| facts.system_stopped = true);
        } else if let Some(event) = message.downcast_ref::<DebugEvent>().filter(|event| event.log_source() == root_path)
        {
          let text = event.message().map(ToString::to_string).unwrap_or_default();
          if text == "stopping" {
            notes.note(|facts| facts.root_stopping = true);
          } else if matches!(held, Held::Root) && text.starts_with("now watched by") {
            hold_until(&notes, |facts| facts.system_stopped);
          }
        }
      }
    });
    system.event_stream().subscribe(Some(listener.clone()), EventClass::of::<DebugEvent>());
    system.watch(&listener, &guardian);
    system.watch(&listener, &root);
    outside
  }

  /// Lets the system work until the actors have noted what `seen` looks for.
  fn settle(&mut self, seen: impl Fn(&Facts) -> bool) {
    let limit = self.work();
    if !self.notes.wait_for(seen, limit) {
      self.trail.note_unanswered();
    }
  }

  /// Waits until everybody has stopped, and for the end. That never comes after a
  /// failure of `/`. The notice of `/` can overtake that of `/system`, so it waits for
  /// both.
  fn settle_end(&mut self) {
    self.settle(|facts| facts.system_stopped && facts.root_stopped);
    if !self.root_failed && self.end.try_await_result(self.limit()).is_err() && !self.end.is_completed() {
      self.trail.note_unanswered();
    }
  }

  /// Drives the system if that is done by hand, and returns how long to wait for it.
  fn work(&mut self) -> Duration {
    if matches!(self.host, Host::ByHand) {
      self.system.run_until_idle();
    }
    self.limit()
  }

  /// A system that is driven by hand has nothing left to do that is worth a wait.
  fn limit(&self) -> Duration {
    match self.host {
      | Host::ByHand => Duration::ZERO,
      | Host::Threads => limit(),
    }
  }

  fn create_outside(&mut self) {
    match self.system.try_actor_of(Props::empty(), None) {
      | Err(ActorCreationError::UnsupportedOperation(_)) => self.refused += 1,
      | Err(other) => panic!("an outside creation is refused as unsupported: {other:?}"),
      | Ok(_) => self.accepted += 1,
    }
  }

  fn tell_guardian(&mut self) {
    let told = self.notes.facts.lock().expect("facts").told;
    self.system.guardian().tell(Order::Note, self.system.dead_letters());
    self.settle(|facts| facts.told > told);
  }

  fn start_work(&mut self) {
    let (jobs, orders) = channel();
    self.system.guardian().tell(Order::Work(Mutex::new(orders)), self.system.dead_letters());
    self.jobs = Some(jobs);
    self.settle(|facts| facts.busy);
  }

  fn create_child(&mut self, name: &str) {
    let name = ["named", "unnamed"].into_iter().find(|known| *known == name).expect("a child of the model");
    let answers = |facts: &Facts| facts.children.len() + facts.denied;
    let before = answers(&self.notes.facts.lock().expect("facts"));
    self.jobs.as_ref().expect("a busy guardian").send(Job::Create(name)).expect("a guardian that takes jobs");
    self.settle(|facts| answers(facts) > before);
  }

  fn finish_work(&mut self, fails: bool) {
    let jobs = self.jobs.take().expect("a busy guardian");
    jobs.send(Job::Finish { fails }).expect("a guardian that takes jobs");
    if fails || self.asked {
      self.settle_end();
    } else {
      self.settle(|facts| !facts.busy);
    }
  }

  fn end(&mut self, way: &str) {
    let nobody = self.system.dead_letters();
    let guardian = self.system.guardian();
    let system = self.system.system_guardian();
    let root = self.system.resolve_actor_ref(&nobody.path().parent());
    let was_root_stopped = self.root_stopped();
    // `/` has begun to stop when an end that reached `/system` has settled, and then a
    // `Kill` does nothing any more.
    self.root_failed |= way == "killRoot" && !self.notes.facts.lock().expect("facts").system_stopped;
    match way {
      | "terminate" => drop(self.system.terminate()),
      | "stopGuardian" => guardian.tell(Order::Stop, nobody),
      | "poisonGuardian" => guardian.tell(PoisonPill, nobody),
      | "failGuardian" => guardian.tell(Order::Fail, nobody),
      | "stopSystem" => self.system.stop(&system),
      | "poisonSystem" => system.tell(PoisonPill, nobody),
      | "killSystem" => system.tell(Kill, nobody),
      | "stopRoot" => self.system.stop(&root),
      | "poisonRoot" => root.tell(PoisonPill, nobody),
      | "killRoot" => root.tell(Kill, nobody),
      | other => panic!("the model has another way to end: {other}"),
    }
    self.asked = true;
    if was_root_stopped {
      // Everybody has stopped after a failure of `/`, and nobody takes this any more.
      self.work();
    } else if self.jobs.is_none() {
      self.order_is_open = ROOT_WAYS.contains(&way);
      self.settle_end();
    } else if !USER_WAYS.contains(&way) {
      self.settle(|facts| facts.system_stopped && facts.root_stopping);
    }
  }

  fn root_stopped(&self) -> bool {
    self.notes.facts.lock().expect("facts").root_stopped
  }

  fn observe(&self) -> Observed {
    let ended = self.system.is_terminated();
    assert_eq!(self.end.is_completed(), ended, "the system and its end say the same");
    let facts = self.notes.facts.lock().expect("facts");
    let life = |name: &str| if facts.stops.contains(&name) { "stopped" } else { "running" }.to_owned();
    let mut stops: Vec<String> = Vec::new();
    for stop in facts.stops.iter().filter(|stop| !(self.order_is_open && **stop == "service")) {
      let entry = if facts.children.contains(stop) { "children" } else { stop };
      if stops.last().is_none_or(|last| last != entry) {
        stops.push(entry.to_owned());
      }
    }
    Observed {
      guardian: if facts.busy { "busy".to_owned() } else { life("guardian") },
      children: facts.children.iter().map(|child| ((*child).to_owned(), life(child))).collect(),
      service: if self.service { life("service") } else { "none".to_owned() },
      system_stopped: facts.system_stopped,
      root_stopped: facts.root_stopped,
      ended,
      stops,
      refused: self.refused,
      accepted: self.accepted,
      told: facts.told,
      denied: facts.denied,
    }
  }
}

impl Drop for Scene {
  /// Ends the system of a walk that has not done so.
  fn drop(&mut self) {
    self.jobs = None;
    if !self.root_stopped() {
      self.system.terminate();
      if !self.trail.gives_up(self.host) {
        self.settle_end();
      }
    }
  }
}

/// Where the walks and the system differ. `quint-connect` reads the walks in the
/// order of the file system and stops at the first error, so a difference is
/// noted here and the replay goes on with the next walk.
#[derive(Clone, Debug, Default)]
struct Trail(Rc<RefCell<Steps>>);

/// An input, and what the system shows otherwise than the model after it.
type Difference = (String, String);

#[derive(Debug, Default)]
struct Steps {
  /// Each input, with the start of its walk, or that the guardian is busy or `/` has
  /// failed.
  inputs: BTreeSet<String>,
  current: String,
  /// Whether the rest of the walk says nothing more.
  is_over: bool,
  /// The inputs whose effect the system has not shown, or after which a walk was over
  /// and the system did not end.
  unanswered: BTreeSet<String>,
  /// The first difference of each walk, with an example.
  differences: BTreeMap<Difference, String>,
}

impl Trail {
  fn compare(&self, model: &Observed, system: &Observed) {
    let mut steps = self.0.borrow_mut();
    let shown = model.shown_otherwise_by(system);
    if !shown.is_empty() {
      let difference = (steps.current.clone(), shown);
      steps.differences.entry(difference).or_insert_with(|| format!("model {model:?}, system {system:?}"));
      steps.is_over = true;
    }
  }

  fn note_unanswered(&self) {
    let mut steps = self.0.borrow_mut();
    let input = steps.current.clone();
    steps.unanswered.insert(input);
  }

  /// A walk on threads that waits in vain costs seconds, so no other walk follows it.
  fn gives_up(&self, host: Host) -> bool {
    matches!(host, Host::Threads) && !self.0.borrow().unanswered.is_empty()
  }

  /// Asserts that the system and the model differ in this way, and that the system has
  /// shown the effect of every input.
  fn assert_differences(&self, expected: &BTreeSet<Difference>) {
    let steps = self.0.borrow();
    let differences: BTreeSet<_> = steps.differences.keys().cloned().collect();
    assert_eq!(&differences, expected, "examples: {:#?}", steps.differences.values());
    assert!(steps.unanswered.is_empty(), "the system does not show what these lead to: {:?}", steps.unanswered);
  }
}

/// A state of the model, or what the replay sees with the trail to note it in.
#[derive(Debug)]
struct Compared {
  observed: Option<Observed>,
  trail: Option<Trail>,
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    Observed::deserialize(deserializer).map(|observed| Self { observed: Some(observed), trail: None })
  }
}

impl PartialEq for Compared {
  fn eq(&self, other: &Self) -> bool {
    let (model, system) = if self.trail.is_some() { (other, self) } else { (self, other) };
    if let (Some(model), Some(seen), Some(trail)) = (&model.observed, &system.observed, &system.trail) {
      trail.compare(model, seen);
    }
    true
  }
}

struct Replay {
  host: Host,
  scene: Option<Scene>,
  start: String,
  trail: Trail,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("{} has no `{name}`", step.action_taken()));
  T::deserialize(value.clone()).expect("a value of the model")
}

impl Replay {
  fn start(&mut self, child: bool, service: bool) {
    self.start = format!("child {child}, service {service}");
    self.scene = Some(Scene::start(self.host, child, service, Held::Nothing, self.trail.clone()));
  }

  /// Notes the input and returns whether the walk is still to be followed.
  fn follows(&self, input: &str) -> bool {
    let gives_up = self.trail.gives_up(self.host);
    let mut steps = self.trail.0.borrow_mut();
    steps.is_over = gives_up || (steps.is_over && input != "Start");
    if steps.is_over {
      return false;
    }
    let place = match self.scene.as_ref().filter(|_| input != "Start") {
      | Some(scene) if scene.jobs.is_some() => "busy",
      | Some(scene) if scene.root_failed => "failed",
      | _ => &self.start,
    };
    steps.inputs.insert(format!("{place}: {input}"));
    steps.current = input.to_owned();
    true
  }
}

impl ReplayDriver for Replay {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["now"], nondet: &["input"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let input = match step.action_taken() {
      | "End" => format!("End {}", pick::<String>(step, "way")),
      | "CreateChild" => format!("CreateChild {}", pick::<String>(step, "name")),
      | other => other.to_owned(),
    };
    if step.action_taken() == "Start" {
      // The system of the walk before ends, still with its own last input.
      self.scene = None;
    }
    if !self.follows(&input) {
      return Ok(());
    }
    if step.action_taken() == "Start" {
      self.start(pick(step, "child"), pick(step, "service"));
    }
    let scene = self.scene.as_mut().expect("a walk begins with its start");
    match step.action_taken() {
      | "Start" | "Idle" => {},
      | "CreateOutside" => scene.create_outside(),
      | "TellGuardian" => scene.tell_guardian(),
      | "StartWork" => scene.start_work(),
      | "CreateChild" => scene.create_child(&pick::<String>(step, "name")),
      | "FinishWork" => scene.finish_work(pick(step, "fails")),
      | "End" => scene.end(&pick::<String>(step, "way")),
      | other => panic!("the model has another input: {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replay {
  type State = Compared;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Compared {
  fn from_driver(replay: &Replay) -> Result<Self> {
    let is_over = replay.trail.0.borrow().is_over;
    let observed = replay.scene.as_ref().filter(|_| !is_over).map(Scene::observe);
    Ok(Self { observed, trail: Some(replay.trail.clone()) })
  }
}

/// Follows `samples` walks of at most `max_steps` steps.
fn follow_walks(host: Host, init: &str, step: &str, samples: usize, max_steps: usize) -> Trail {
  let trail = Trail::default();
  let replay = Replay { host, scene: None, start: String::new(), trail: trail.clone() };
  let gen_config = RunConfig {
    spec: SPEC.to_owned(),
    main: None,
    init: Some(init.to_owned()),
    step: Some(step.to_owned()),
    max_samples: Some(samples),
    max_steps: Some(max_steps),
    seed: SEED.to_owned(),
  };
  let config = Config { test_name: format!("custom_guardian {step} ({host:?})"), gen_config };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, replay)
    } else {
      run_test(replay, config)
    }
  }
  .unwrap_or_else(|error| panic!("{step} was not replayed to its end: {error:#}"));
  trail
}

/// Follows the named runs of the model.
fn follow_runs(host: Host, runs: &str) -> Trail {
  let trail = Trail::default();
  let replay = Replay { host, scene: None, start: String::new(), trail: trail.clone() };
  let gen_config = TestConfig {
    spec: SPEC.to_owned(),
    main: None,
    test: runs.to_owned(),
    max_samples: Some(1),
    seed: SEED.to_owned(),
  };
  let config = Config { test_name: format!("custom_guardian {runs} ({host:?})"), gen_config };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, replay)
    } else {
      run_test(replay, config)
    }
  }
  .unwrap_or_else(|error| panic!("{runs} was not replayed to its end: {error:#}"));
  trail
}

/// `inputs` and every way to end.
fn with_every_end(inputs: &[&str]) -> Vec<String> {
  let ways = USER_WAYS.into_iter().chain(SYSTEM_WAYS).chain(ROOT_WAYS);
  inputs.iter().map(|input| (*input).to_owned()).chain(ways.map(|way| format!("End {way}"))).collect()
}

/// Everything that can happen to a system before its end, from every start, and after a
/// failure of `/`.
fn every_input() -> BTreeSet<String> {
  let inputs = with_every_end(&["CreateOutside", "TellGuardian"]);
  let starts = [(true, true), (true, false), (false, true), (false, false)];
  let from = |(child, service)| inputs.iter().map(move |input| format!("child {child}, service {service}: {input}"));
  let failed = with_every_end(&["CreateOutside"]).into_iter().map(|input| format!("failed: {input}"));
  starts.into_iter().flat_map(from).chain(failed).collect()
}

/// Everything that can happen to it while its guardian is busy.
fn every_input_of_a_busy_guardian() -> BTreeSet<String> {
  let inputs = with_every_end(&["CreateOutside", "CreateChild named", "CreateChild unnamed", "FinishWork"]);
  inputs.into_iter().map(|input| format!("busy: {input}")).collect()
}

fn assert_walks_agree(trail: &Trail, expected: &BTreeSet<String>) {
  trail.assert_differences(&BTreeSet::new());
  let steps = trail.0.borrow();
  let missing: Vec<_> = expected.difference(&steps.inputs).collect();
  assert!(missing.is_empty(), "no walk has these inputs: {missing:?}");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn walks_agree_when_driven_by_hand() {
  assert_walks_agree(&follow_walks(Host::ByHand, "init", "stepAtRest", 400, 8), &every_input());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn walks_agree_on_threads_that_nobody_drives() {
  let mut expected = every_input();
  expected.append(&mut every_input_of_a_busy_guardian());
  assert_walks_agree(&follow_walks(Host::Threads, "init", "step", 800, 12), &expected);
}

/// `/system` tells `/` of its stop before it tells its watchers
/// (`dungeon/FaultHandling.scala:263-266`), so `/` can stop, and the listener hear of
/// it, before the listener hears of `/system` (#3008).
#[test]
fn an_end_is_observed_only_after_both_notices() {
  for way in ["failGuardian", "killRoot"] {
    let trail = Trail::default();
    let mut scene = Scene::start(Host::Threads, true, true, Held::SystemNotice, trail.clone());
    scene.end(way);
    let observed = scene.observe();
    assert!(observed.root_stopped, "{way}: `/` has stopped");
    assert!(observed.system_stopped, "{way}: the notice of `/system` is still under way");
    assert_eq!(observed.ended, way != "killRoot", "{way}: the end completes unless `/` has failed");
    trail.assert_differences(&BTreeSet::new());
  }
}

/// `/` stops by a message to itself, which it sends when it learns that `/system` has
/// stopped (`dungeon/DeathWatch.scala:108-112`, `ActorRefProvider.scala:327`). A `Kill`
/// that is sent before may overtake it, and then `/` fails (#3008).
#[test]
fn a_kill_follows_only_when_the_root_has_begun_to_stop() {
  let trail = Trail::default();
  let mut scene = Scene::start(Host::Threads, false, false, Held::Root, trail.clone());
  scene.start_work();
  scene.end("poisonSystem");
  scene.end("killRoot");
  scene.finish_work(false);
  let observed = scene.observe();
  assert!(observed.root_stopped, "`/` stops with the guardian");
  assert!(observed.ended, "the `Kill` came before `/` had begun to stop");
  trail.assert_differences(&BTreeSet::new());
}

/// What the system shows after the input of each broken step.
fn differences_of_the_broken_steps() -> BTreeSet<Difference> {
  let ends = |ways: &[&str], shown: &str| -> Vec<Difference> {
    ways.iter().map(|way| (format!("End {way}"), shown.to_owned())).collect()
  };
  let root_stops = ["stopRoot", "poisonRoot"];
  [
    vec![("CreateOutside".to_owned(), "refused=1 accepted=0".to_owned())],
    // The model has the system go on without its guardian.
    ends(&USER_WAYS, "service=stopped systemStopped=true rootStopped=true ended=true stops=children,guardian,service"),
    // It has the post stops in the wrong order.
    ends(&USER_WAYS, "stops=children,guardian,service"),
    ends(&SYSTEM_WAYS, "stops=service,children,guardian"),
    // Its end never completes although nobody has killed `/`, or it completes although
    // somebody has (#2688).
    ends(&USER_WAYS, "ended=true"),
    ends(&SYSTEM_WAYS, "ended=true"),
    ends(&root_stops, "ended=true"),
    ends(&["killRoot"], "ended=false"),
    // It has the guardian run on, and the system never end (#2686).
    ends(&SYSTEM_WAYS, "guardian=stopped rootStopped=true ended=true stops=service,children,guardian"),
    ends(&root_stops, "guardian=stopped rootStopped=true ended=true stops=children,guardian"),
    ends(&["killRoot"], "guardian=stopped rootStopped=true stops=children,guardian"),
  ]
  .concat()
  .into_iter()
  .collect()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn each_broken_step_differs_at_its_input_when_driven_by_hand() {
  let trail = follow_walks(Host::ByHand, "initComplete", "brokenStep", 500, 1);
  trail.assert_differences(&differences_of_the_broken_steps());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn each_broken_step_differs_at_its_input_on_threads() {
  let trail = follow_walks(Host::Threads, "initComplete", "brokenStep", 500, 1);
  trail.assert_differences(&differences_of_the_broken_steps());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn each_broken_run_of_a_busy_guardian_differs_at_its_input() {
  let expected = [
    // The model stops the child under the busy guardian (#2686).
    ("End stopSystem", "children=child:running stops=service"),
    // It gives the busy guardian no child without a name (#2686).
    ("CreateChild unnamed", "children=child:running,unnamed:running denied=0"),
    // It has `/` take a `Kill` after its stop, so nothing completes (#2686).
    ("FinishWork", "ended=true"),
  ];
  let expected = expected.map(|(input, shown)| (input.to_owned(), shown.to_owned()));
  follow_runs(Host::Threads, "bugBusy.*Test").assert_differences(&expected.into());
}
