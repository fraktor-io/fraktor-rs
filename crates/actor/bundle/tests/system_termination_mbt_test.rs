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

//! Replays the walks of `../kernel/specs/interface/system_termination_contract.qnt` on real systems (#2688).
//!
//! One host is driven by hand. The other has a thread and is never driven by hand, so
//! the system ends only if somebody starts each piece of the work. It has one thread
//! and not more, so that `/system` handles what a hook tells it in its order (#2446).
//!
//! After an input the replay waits until somebody has seen what it leads to, and then
//! it compares. `/system` tells nobody that it has taken a registration or an answer.
//! So a hook asks it for its identity right after that.
//!
//! The negative controls replay the broken runs of the model. Each expected difference
//! names the input that it follows and what the system shows then.

use std::{
  any::Any,
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  future::Future,
  num::NonZeroUsize,
  pin::Pin,
  rc::Rc,
  result,
  sync::{Arc, Condvar, Mutex},
  task::{Context, Wake, Waker},
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::LoggingSettings, termination::TerminationFuture, ActorSystem, WeakActorSystem},
    logging::LogLevel,
    setup::ActorSystemSetup,
    supervision::ActorError,
    system_guardian::{RegisterTerminationHook, TerminationHook, TerminationHookDone},
    Actor, ActorContext, ActorIdentity, Identify, Kill, PoisonPill, Props, Terminated, UnhandledMessage,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  event::EventClass,
  message::Message,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, Config as TestRunner, RunConfig, TestConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

const SPEC: &str = "../kernel/specs/interface/system_termination_contract.qnt";
const SEED: &str = "0x739";

const HOOKS: [&str; 2] = ["hookA", "hookB"];
const CALLBACKS: [&str; 3] = ["first", "second", "third"];
const WAYS: [&str; 5] = ["terminate", "killUser", "killSystem", "poisonRoot", "killRoot"];

/// How long the threads get to show what an input leads to.
fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(5))
}

/// What the actors, the callbacks and the listeners outside note.
#[derive(Default)]
struct Facts {
  started: usize,
  log: Vec<&'static str>,
  stopped: BTreeSet<&'static str>,
  told: BTreeMap<&'static str, usize>,
  /// How often `/system` has shown a hook that it has handled everything so far.
  shown: usize,
  unhandled: usize,
  refused: usize,
  dropped: usize,
  /// The walk is over, and the system is dropped with the callbacks that have not run.
  is_over: bool,
}

impl Facts {
  fn has_logged(&self, entry: &str) -> bool {
    self.log.contains(&entry)
  }

  /// How many messages the leaf has handled to their end.
  fn handled(&self) -> usize {
    self.log.iter().filter(|entry| **entry == "returned").count()
  }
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

  fn log(&self, entry: &'static str) {
    self.note(|facts| facts.log.push(entry));
  }

  fn read<T>(&self, read: impl FnOnce(&Facts) -> T) -> T {
    read(&self.facts.lock().expect("facts"))
  }

  fn wait_for(&self, seen: impl Fn(&Facts) -> bool, limit: Duration) -> bool {
    let facts = self.facts.lock().expect("facts");
    let waited = self.changed.wait_timeout_while(facts, limit, |facts| !seen(facts)).expect("facts");
    !waited.1.timed_out()
  }
}

/// Logs that `whenTerminated` has completed.
struct Completion(Arc<Notes>);

impl Wake for Completion {
  fn wake(self: Arc<Self>) {
    self.0.log("whenTerminated");
  }
}

/// Registers the callbacks. The actors do it with the weak handle, as anybody may.
#[derive(Clone)]
struct Registry {
  system: WeakActorSystem,
  notes: Arc<Notes>,
  names: Arc<Mutex<Vec<&'static str>>>,
}

impl Registry {
  /// Registers a callback, which registers another one when it runs if it `registers`.
  fn register(&self, registers: bool) {
    let name = self.names.lock().expect("names").pop().unwrap_or("too many");
    let capture = Capture { registry: self.clone(), has_run: false };
    let accepted = self.system.register_on_termination(move || capture.run(name, registers));
    if accepted.is_err() {
      self.names.lock().expect("names").push(name);
      self.notes.note(|facts| facts.refused += 1);
    }
  }
}

/// What a callback holds. If it is dropped before the callback has run, it calls the
/// system back, which must return and refuse the call.
struct Capture {
  registry: Registry,
  has_run: bool,
}

impl Capture {
  fn run(mut self, name: &'static str, registers: bool) {
    self.has_run = true;
    self.registry.notes.log(name);
    if registers {
      self.registry.register(false);
    }
  }
}

impl Drop for Capture {
  fn drop(&mut self) {
    let is_refused = !self.has_run && !self.registry.notes.read(|facts| facts.is_over);
    if is_refused && self.registry.system.register_on_termination(|| {}).is_err() {
      self.registry.notes.note(|facts| facts.dropped += 1);
    }
  }
}

/// What the leaf does while it handles a message.
struct Work {
  registers: bool,
  terminates: bool,
}

/// The parent, its leaf and the daemon. Only the leaf handles messages.
struct Node {
  name: &'static str,
  child: Option<&'static str>,
  registry: Registry,
}

impl Node {
  fn props(name: &'static str, child: Option<&'static str>, registry: &Registry) -> Props {
    let registry = registry.clone();
    Props::new(move || Self { name, child, registry: registry.clone() })
  }
}

impl Actor for Node {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    if let Some(child) = self.child {
      context.actor_of(Self::props(child, None, &self.registry), child).expect("a free name");
    }
    self.registry.notes.note(|facts| facts.started += 1);
    Ok(())
  }

  fn post_stop(&mut self) -> result::Result<(), ActorError> {
    self.registry.notes.log(self.name);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(work) = message.downcast_ref::<Work>() {
      self.registry.notes.log("receive");
      if work.registers {
        self.registry.register(false);
      }
      if work.terminates {
        self.registry.system.terminate();
      }
      self.registry.notes.log("returned");
    }
    Ok(())
  }
}

/// What a hook is told to do.
enum Order {
  Register,
  Answer,
}

struct Hook {
  name: &'static str,
  system: ActorRef,
  notes: Arc<Notes>,
}

impl Actor for Hook {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    self.notes.note(|facts| facts.started += 1);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.is::<TerminationHook>() {
      self.notes.note(|facts| {
        *facts.told.entry(self.name).or_default() += 1;
        if !facts.has_logged("hooks") {
          facts.log.push("hooks");
        }
      });
    } else if message.downcast_ref::<ActorIdentity>().is_some() {
      self.notes.note(|facts| facts.shown += 1);
    } else if let Some(order) = message.downcast_ref::<Order>() {
      match order {
        | Order::Register => context.tell(&self.system, RegisterTerminationHook),
        | Order::Answer => context.tell(&self.system, TerminationHookDone),
      }
      context.tell(&self.system, Identify::new("handled"));
    }
    Ok(())
  }
}

#[derive(Clone, Copy, Debug)]
enum Host {
  ByHand,
  Thread,
}

impl Host {
  fn setup(self) -> ActorSystemSetup {
    let silent = LoggingSettings::defaults().with_log_level(LogLevel::Off).with_stdout_log_level(LogLevel::Off);
    let setup = ActorSystemSetup::empty().with_setup(silent);
    match self {
      | Self::ByHand => setup,
      | Self::Thread => {
        let thread = ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).expect("one thread"));
        let internal = ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).expect("one thread"));
        let dispatchers = Dispatchers::with_defaults()
          .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(thread), Throughput::new(5))
          .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(internal), Throughput::new(5));
        setup.with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers)
      },
    }
  }
}

/// What the replay compares, as `State` in the model.
#[derive(Clone, Debug, Deserialize)]
struct Observed {
  log: Vec<String>,
  stopped: BTreeSet<String>,
  told: BTreeMap<String, usize>,
  unhandled: usize,
  refused: usize,
  dropped: usize,
  outcome: String,
}

impl Observed {
  /// Every field as `name=value`.
  fn fields(&self) -> [String; 7] {
    let stopped: Vec<_> = self.stopped.iter().map(String::as_str).collect();
    let told: Vec<_> = self.told.iter().map(|(hook, times)| format!("{hook}:{times}")).collect();
    [
      format!("log={}", self.log.join(",")),
      format!("stopped={}", stopped.join(",")),
      format!("told={}", told.join(",")),
      format!("unhandled={}", self.unhandled),
      format!("refused={}", self.refused),
      format!("dropped={}", self.dropped),
      format!("outcome={}", self.outcome),
    ]
  }

  /// What `system` shows in the fields in which it differs from this state of the model.
  fn shown_otherwise_by(&self, system: &Self) -> String {
    let pairs = self.fields().into_iter().zip(system.fields());
    let shown: Vec<_> = pairs.filter(|(model, system)| model != system).map(|(_, system)| system).collect();
    shown.join(" ")
  }
}

/// The system of one walk.
struct Scene {
  host: Host,
  system: ActorSystem,
  /// Has the listeners, which go on when `system` has ended.
  _outside: ActorSystem,
  end: TerminationFuture,
  notes: Arc<Notes>,
  registry: Registry,
  actors: BTreeMap<&'static str, ActorRef>,
  /// The hooks that `/system` has yet to hear from.
  hooks: BTreeSet<String>,
  root_failed: bool,
  /// Whether the place of the daemon among the post stops is open.
  order_is_open: bool,
  trail: Trail,
}

impl Scene {
  fn start(host: Host, trail: Trail) -> Self {
    let notes = Arc::new(Notes::default());
    let mut system = ActorSystem::with_setup("systemTermination", Arc::new(ChannelBoundary::new()), host.setup());
    let names = Arc::new(Mutex::new(CALLBACKS.into_iter().rev().collect()));
    let registry = Registry { system: system.downgrade(), notes: Arc::clone(&notes), names };
    let parent = system.actor_of_named(Node::props("parent", Some("leaf"), &registry), "parent").expect("a free name");
    let daemon = system.system_actor_of(Node::props("daemon", None, &registry), "daemon").expect("a free name");
    let guardian = system.system_guardian();
    let mut actors = BTreeMap::from([
      ("user", system.guardian()),
      ("system", guardian.clone()),
      ("root", system.resolve_actor_ref(&guardian.path().parent())),
      ("parent", parent.clone()),
      ("daemon", daemon),
    ]);
    for name in HOOKS {
      let (system_guardian, notes) = (guardian.clone(), Arc::clone(&notes));
      let props = Props::new(move || Hook { name, system: system_guardian.clone(), notes: Arc::clone(&notes) });
      actors.insert(name, system.system_actor_of(props, name).expect("a free name"));
    }
    let end = system.when_terminated();
    let outside = ActorSystem::new("outside", Arc::new(ChannelBoundary::new()));
    let mut scene = Self {
      host,
      system,
      _outside: outside,
      end,
      notes,
      registry,
      actors,
      hooks: BTreeSet::new(),
      root_failed: false,
      order_is_open: false,
      trail,
    };
    scene.settle(|facts| facts.started == 5);
    let leaf = scene.system.resolve_actor_ref(&parent.path().with_child("leaf"));
    scene.actors.insert("leaf", leaf);
    scene.listen();
    scene
  }

  /// Watches everybody and looks for the messages that `/system` leaves unhandled, from
  /// outside. Then it looks for the end.
  fn listen(&mut self) {
    let names: Vec<_> = self.actors.iter().map(|(name, actor)| (*name, actor.clone())).collect();
    let (notes, guardian) = (Arc::clone(&self.notes), self.actors["system"].clone());
    let listener = self._outside.function_ref("listener", move |_: Option<&ActorRef>, message: Message| {
      if let Some(terminated) = message.downcast_ref::<Terminated>() {
        let name = names.iter().find(|(_, actor)| actor == terminated.target()).map_or("nobody", |(name, _)| name);
        notes.note(|facts| {
          facts.stopped.insert(name);
        });
      } else if message.downcast_ref::<UnhandledMessage>().is_some_and(|event| event.recipient() == &guardian) {
        notes.note(|facts| facts.unhandled += 1);
      }
    });
    for actor in self.actors.values() {
      self.system.watch(&listener, actor);
    }
    self.system.event_stream().subscribe(Some(listener), EventClass::of::<UnhandledMessage>());
    let waker = Waker::from(Arc::new(Completion(Arc::clone(&self.notes))));
    let mut end = self.system.when_terminated();
    assert!(Pin::new(&mut end).poll(&mut Context::from_waker(&waker)).is_pending(), "the system has just started");
  }

  /// Lets the system work until somebody has noted what `seen` looks for.
  fn settle(&mut self, seen: impl Fn(&Facts) -> bool) {
    let limit = self.work();
    if !self.notes.wait_for(seen, limit) {
      self.trail.note_unanswered();
    }
  }

  /// Drives the system if that is done by hand, and returns how long to wait for it.
  fn work(&mut self) -> Duration {
    match self.host {
      | Host::ByHand => {
        self.system.run_until_idle();
        Duration::ZERO
      },
      | Host::Thread => limit(),
    }
  }

  fn has_stopped(&self, name: &str) -> bool {
    self.notes.read(|facts| facts.stopped.contains(name))
  }

  /// Whether `/system` waits for its hooks.
  fn waits(&self) -> bool {
    self.has_stopped("user") && !self.has_stopped("system")
  }

  fn tell<M: Any + Send + Sync>(&self, name: &str, message: M) {
    self.actors[name].tell(message, self.system.dead_letters());
  }

  /// Waits for the end. Everybody stops after a failure of `/`, and nothing completes.
  fn settle_end(&mut self) {
    let actors: Vec<&'static str> = self.actors.keys().copied().collect();
    if self.root_failed {
      self.settle(|facts| actors.iter().all(|name| facts.stopped.contains(name)));
    } else {
      self.settle(|facts| facts.has_logged("whenTerminated") && actors.iter().all(|name| facts.stopped.contains(name)));
    }
  }

  /// A hook tells `/system` something, and asks it to show that it has handled that. A
  /// `/system` that stops shows nothing any more.
  fn order(&mut self, hook: &str, order: Order) {
    let answers = matches!(order, Order::Answer);
    let is_the_last = answers && self.waits() && self.hooks.remove(hook) && self.hooks.is_empty();
    if !answers && !self.waits() {
      self.hooks.insert(hook.to_owned());
    }
    let shown = self.notes.read(|facts| facts.shown);
    self.tell(hook, order);
    if is_the_last {
      self.settle_end();
    } else {
      self.settle(|facts| facts.shown > shown);
    }
  }

  fn stop_hook(&mut self, hook: &str) {
    let is_the_last = self.hooks.remove(hook) && self.hooks.is_empty() && self.waits();
    self.tell(hook, PoisonPill);
    if is_the_last {
      self.settle_end();
    } else {
      self.settle(|facts| facts.stopped.contains(hook));
    }
  }

  fn stop_actor(&mut self, name: &str) {
    let unhandled = self.notes.read(|facts| facts.unhandled);
    let is_left_alone = name == "daemon" && self.waits();
    let actor = self.actors[name].clone();
    self.system.stop(&actor);
    self.settle(|facts| if is_left_alone { facts.unhandled > unhandled } else { facts.stopped.contains(name) });
  }

  fn tell_leaf(&mut self, registers: bool, terminates: bool) {
    let handled = self.notes.read(Facts::handled);
    let (user_was_stopped, daemon_was_stopped) = (self.has_stopped("user"), self.has_stopped("daemon"));
    self.tell("leaf", Work { registers, terminates });
    if terminates {
      self.settle_way("terminate", user_was_stopped, daemon_was_stopped);
    } else {
      self.settle(|facts| facts.handled() > handled);
    }
  }

  fn end(&mut self, way: &str) {
    let (user_was_stopped, daemon_was_stopped) = (self.has_stopped("user"), self.has_stopped("daemon"));
    if way == "terminate" {
      self.terminate();
    } else {
      let guardian = match way {
        | "killUser" => "user",
        | "killSystem" => "system",
        | "poisonRoot" | "killRoot" => "root",
        | other => panic!("the model has another way to end: {other}"),
      };
      if way == "poisonRoot" {
        self.tell(guardian, PoisonPill);
      } else {
        self.tell(guardian, Kill);
      }
    }
    self.settle_way(way, user_was_stopped, daemon_was_stopped);
  }

  /// `terminate` starts the end and returns. A system that is driven by hand has done
  /// nothing of it until somebody drives it.
  fn terminate(&mut self) {
    let before = self.notes.read(|facts| facts.log.clone());
    self.system.terminate();
    if matches!(self.host, Host::ByHand) {
      assert_eq!(self.notes.read(|facts| facts.log.clone()), before, "`terminate` ends nothing by itself");
    }
  }

  /// Waits for what an end in this way leads to.
  fn settle_way(&mut self, way: &str, user_was_stopped: bool, daemon_was_stopped: bool) {
    let of_user = matches!(way, "terminate" | "killUser");
    if self.root_failed || (of_user && user_was_stopped) {
      // A guardian that has stopped takes nothing any more.
      self.work();
    } else if of_user && !self.hooks.is_empty() {
      let hooks = self.hooks.clone();
      self.settle(|facts| facts.stopped.contains("user") && hooks.iter().all(|hook| facts.told.contains_key(&**hook)));
    } else {
      self.root_failed = way == "killRoot";
      self.order_is_open = matches!(way, "poisonRoot" | "killRoot") && !user_was_stopped && !daemon_was_stopped;
      self.settle_end();
    }
  }

  fn observe(&self) -> Observed {
    let has_ended = self.end.is_completed();
    assert_eq!(self.system.is_terminated(), has_ended, "the system and its end say the same");
    self.notes.read(|facts| Observed {
      log: facts
        .log
        .iter()
        .filter(|entry| !(self.order_is_open && **entry == "daemon"))
        .map(|entry| (*entry).to_owned())
        .collect(),
      stopped: facts.stopped.iter().map(|name| (*name).to_owned()).collect(),
      told: HOOKS.map(|hook| (hook.to_owned(), facts.told.get(hook).copied().unwrap_or(0))).into(),
      unhandled: facts.unhandled,
      refused: facts.refused,
      dropped: facts.dropped,
      outcome: String::from(if has_ended { "ok" } else { "" }),
    })
  }
}

impl Drop for Scene {
  fn drop(&mut self) {
    self.notes.note(|facts| facts.is_over = true);
    if matches!(self.host, Host::Thread) && !self.end.is_completed() && !self.root_failed {
      for hook in HOOKS {
        self.tell(hook, PoisonPill);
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
  /// Each input, with the phase of the system that it came in.
  inputs: BTreeSet<String>,
  current: String,
  /// Whether the rest of the walk says nothing more.
  is_over: bool,
  /// The inputs whose effect nobody has seen.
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

  /// A walk on a thread that waits in vain costs seconds, so no other walk follows it.
  fn gives_up(&self, host: Host) -> bool {
    matches!(host, Host::Thread) && !self.0.borrow().unanswered.is_empty()
  }

  /// Asserts that the system and the model differ in this way, and that somebody has
  /// seen the effect of every input.
  fn assert_differences(&self, expected: &BTreeSet<Difference>) {
    let steps = self.0.borrow();
    let differences: BTreeSet<_> = steps.differences.keys().cloned().collect();
    assert_eq!(&differences, expected, "examples: {:#?}", steps.differences.values());
    assert!(steps.unanswered.is_empty(), "nobody sees what these lead to: {:?}", steps.unanswered);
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
  trail: Trail,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("{} has no `{name}`", step.action_taken()));
  T::deserialize(value.clone()).expect("a value of the model")
}

/// The input as text, with what the model has picked for it.
fn describe(step: &dyn StepView) -> String {
  let input = step.action_taken();
  match input {
    | "RegisterCallback" if pick(step, "registers") => format!("{input} that registers another"),
    | "RegisterHook" | "AnswerHook" | "StopHook" => format!("{input} {}", pick::<String>(step, "hook")),
    | "StopActor" => format!("{input} {}", pick::<String>(step, "actor")),
    | "End" => format!("{input} {}", pick::<String>(step, "way")),
    | "TellLeaf" => match (pick(step, "registers"), pick(step, "terminates")) {
      | (false, false) => input.to_owned(),
      | (true, false) => format!("{input} to register"),
      | (false, true) => format!("{input} to terminate"),
      | (true, true) => format!("{input} to register and terminate"),
    },
    | _ => input.to_owned(),
  }
}

impl Replay {
  /// Notes the input and returns whether the walk is still to be followed.
  fn follows(&self, input: &str) -> bool {
    let phase = match &self.scene {
      | None => "new",
      | Some(scene) if scene.root_failed => "failed",
      | Some(scene) if scene.end.is_completed() => "ended",
      | Some(scene) if scene.waits() => "waiting",
      | Some(_) => "running",
    };
    let gives_up = self.trail.gives_up(self.host);
    let mut steps = self.trail.0.borrow_mut();
    steps.is_over = gives_up || (steps.is_over && input != "Start");
    if steps.is_over {
      return false;
    }
    steps.inputs.insert(format!("{phase}: {input}"));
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
    if step.action_taken() == "Start" {
      // The system of the walk before is dropped, still with its own last input.
      self.scene = None;
    }
    if !self.follows(&describe(step)) {
      return Ok(());
    }
    if step.action_taken() == "Start" {
      self.scene = Some(Scene::start(self.host, self.trail.clone()));
    }
    let scene = self.scene.as_mut().expect("a walk begins with its start");
    match step.action_taken() {
      | "Start" | "Idle" => {},
      | "RegisterCallback" => scene.registry.register(pick(step, "registers")),
      | "RegisterHook" => scene.order(&pick::<String>(step, "hook"), Order::Register),
      | "AnswerHook" => scene.order(&pick::<String>(step, "hook"), Order::Answer),
      | "StopHook" => scene.stop_hook(&pick::<String>(step, "hook")),
      | "StopActor" => scene.stop_actor(&pick::<String>(step, "actor")),
      | "TellLeaf" => scene.tell_leaf(pick(step, "registers"), pick(step, "terminates")),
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
fn follow_walks(host: Host, samples: usize, max_steps: usize) -> Trail {
  let trail = Trail::default();
  let replay = Replay { host, scene: None, trail: trail.clone() };
  let config = Config {
    test_name: format!("system_termination ({host:?})"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("system_termination".to_owned()),
      init: None,
      step: None,
      max_samples: Some(samples),
      max_steps: Some(max_steps),
      seed: SEED.to_owned(),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, replay)
    } else {
      run_test(replay, config)
    }
  }
  .unwrap_or_else(|error| panic!("the walks were not replayed to their end: {error:#}"));
  trail
}

/// Follows the named runs of the model.
fn follow_runs(host: Host, runs: &str) -> Trail {
  let trail = Trail::default();
  let replay = Replay { host, scene: None, trail: trail.clone() };
  let config = TestRunner {
    test_name: format!("system_termination {runs} ({host:?})"),
    gen_config: TestConfig {
      spec: SPEC.to_string(),
      main: Some("system_termination".to_owned()),
      test: runs.to_owned(),
      max_samples: Some(1),
      seed: SEED.to_owned(),
    },
  };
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

/// Everything that can happen, with the phase of the system that it happens in.
fn every_input() -> BTreeSet<String> {
  let register = ["RegisterCallback", "RegisterCallback that registers another"].map(str::to_owned);
  let of_hooks = ["RegisterHook", "AnswerHook", "StopHook"]
    .into_iter()
    .flat_map(|input| HOOKS.map(|hook| format!("{input} {hook}")));
  let ends = WAYS.map(|way| format!("End {way}"));
  let while_the_leaf_runs = [
    "StopActor leaf",
    "StopActor parent",
    "TellLeaf",
    "TellLeaf to register",
    "TellLeaf to terminate",
    "TellLeaf to register and terminate",
  ]
  .map(str::to_owned);
  let while_system_runs: Vec<_> =
    register.iter().cloned().chain(of_hooks).chain(["StopActor daemon".to_owned()]).chain(ends.clone()).collect();
  let running = while_system_runs.iter().cloned().chain(while_the_leaf_runs).map(|input| format!("running: {input}"));
  let waiting = while_system_runs.iter().map(|input| format!("waiting: {input}"));
  let ended = register.iter().cloned().chain(["Idle".to_owned()]).map(|input| format!("ended: {input}"));
  let failed = register.iter().cloned().chain(ends).map(|input| format!("failed: {input}"));
  running.chain(waiting).chain(ended).chain(failed).collect()
}

fn assert_walks_agree(trail: &Trail) {
  trail.assert_differences(&BTreeSet::new());
  let steps = trail.0.borrow();
  let missing: Vec<_> = every_input().difference(&steps.inputs).cloned().collect();
  assert!(missing.is_empty(), "no walk has these inputs: {missing:?}");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn walks_agree_when_driven_by_hand() {
  assert_walks_agree(&follow_walks(Host::ByHand, 2000, 14));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn walks_agree_on_a_thread_that_nobody_drives() {
  assert_walks_agree(&follow_walks(Host::Thread, 2000, 14));
}

/// What the system shows after the last input of each broken run.
fn differences_of_the_broken_runs() -> BTreeSet<Difference> {
  let everybody = "stopped=daemon,hookA,hookB,leaf,parent,root,system,user";
  let without_system = "stopped=leaf,parent,user";
  let differences = [
    // The model skips every `postStop`.
    ("End terminate", "log=leaf,parent,daemon,whenTerminated".to_owned()),
    // Its `/system` stops without a word to its hooks.
    (
      "End terminate",
      format!("log=leaf,parent,hooks {without_system} told=hookA:1,hookB:1 refused=0 dropped=0 outcome="),
    ),
    // It tells a hook twice.
    ("End terminate", "told=hookA:1,hookB:0".to_owned()),
    // It waits for a hook that has stopped, before or after the end began.
    ("End terminate", format!("log=leaf,parent,daemon,whenTerminated {everybody} told=hookA:0,hookB:0 outcome=ok")),
    ("StopHook hookA", format!("log=leaf,parent,hooks,daemon,whenTerminated {everybody} outcome=ok")),
    // It stops an actor while it waits for a hook.
    ("StopActor daemon", format!("log=leaf,parent,hooks {without_system} unhandled=1")),
    // Its `/user` stops before a `/system` that has failed.
    ("End killSystem", "log=daemon,leaf,parent,whenTerminated".to_owned()),
    // It tells its hooks although `/system` has failed.
    ("End killSystem", "told=hookA:0,hookB:0".to_owned()),
    // Its callbacks run in the order of their registration, twice, or after `whenTerminated`.
    ("End terminate", "log=leaf,parent,daemon,second,first,whenTerminated".to_owned()),
    ("End killUser", "log=leaf,parent,daemon,first,whenTerminated".to_owned()),
    ("End terminate", "log=leaf,parent,daemon,first,whenTerminated".to_owned()),
    // It ends while the leaf still handles its message.
    ("TellLeaf to terminate", "log=receive,returned,leaf,parent,daemon,whenTerminated".to_owned()),
    // It accepts a callback from a callback.
    ("End terminate", "refused=1 dropped=1".to_owned()),
    // It keeps a callback that it refuses.
    ("RegisterCallback", "dropped=1".to_owned()),
    // It completes although `/` has failed, and refuses the callbacks from then on.
    ("End killRoot", "log=leaf,parent outcome=".to_owned()),
    ("RegisterCallback", "refused=0 dropped=0".to_owned()),
    // It takes a `PoisonPill` for `/` for a failure.
    ("End poisonRoot", "log=leaf,parent,whenTerminated outcome=ok".to_owned()),
  ];
  differences.map(|(input, shown)| (input.to_owned(), shown)).into()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn each_broken_run_differs_at_its_last_input_when_driven_by_hand() {
  follow_runs(Host::ByHand, "bug.*Test").assert_differences(&differences_of_the_broken_runs());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn each_broken_run_differs_at_its_last_input_on_a_thread() {
  follow_runs(Host::Thread, "bug.*Test").assert_differences(&differences_of_the_broken_runs());
}
