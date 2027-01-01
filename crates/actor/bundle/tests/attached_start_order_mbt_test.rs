// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `../kernel/specs/interface/attached_start_order_contract.qnt` on a pool of a real actor
//! system (#3969).
//!
//! The default dispatcher runs each task on the thread that hands it over. The thread of the guardian
//! stops behind each task until the next step, so the start stands still in every state of the model.
//!
//! A system message is the `Watch` of a new watcher. The head of the pool reports that it has handled it.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::any::type_name;
use std::cell::RefCell;
use std::collections::{BTreeSet, HashSet};
use std::io;
use std::mem;
use std::path::Path;
use std::rc::Rc;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle, ThreadId};
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::{
  DebugSettings, LoggingSettings, UnstartedPushTimeout,
};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::{DeadLetter, DeadLetterLogLimit, DeadLetterSettings};
use fraktor_actor_kernel::kernel::actor::logging::{Debug as DebugEvent, LogEvent, LogLevel, Warning};
use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, BootstrapSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, SystemMessage, INTERNAL_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::{PoolKind, RouterConfig};
use fraktor_actor_port::ExecutionFailure;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as ReplayResult, State, Step};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};

/// Longer than any step takes.
const LIMIT: Duration = Duration::from_secs(10);
/// The name of the pool, and how the names of its watchers begin.
const POOL: &str = "pool";
const WATCHER: &str = "watcher";
/// How long a sender has to return before it counts as one that waits.
const WAITS_BEHIND: Duration = Duration::from_millis(20);

#[derive(Default)]
struct Progress {
  /// The thread that creates the actor. Tasks of other threads than this one and `senders` belong to other actors.
  guardian: Option<ThreadId>,
  senders: HashSet<ThreadId>,
  /// Whether the next task is for the `Watch` that the head of a pool sends its first actor
  /// (`RoutedActorCell.scala:69-73`). The model has only the system messages that are sent to the pool.
  watch_is_next: bool,
  may_create: bool,
  handled: usize,
  by_guardian: usize,
  by_sender: usize,
  /// How many watchers the head of the pool has reported.
  system: usize,
  dead: usize,
  /// How many warnings about a dropped message have come, each no later than its dead letter.
  warned: usize,
  /// How often the guardian has stopped behind a task. The first task creates the actor.
  stops: usize,
  /// How often the guardian may go on.
  steps: usize,
  /// The guardian has turned to its next message.
  start_is_over: bool,
}

#[derive(Default)]
struct Shared {
  progress: Mutex<Progress>,
  changed: Condvar,
}

impl Shared {
  fn change(&self, change: impl FnOnce(&mut Progress)) {
    change(&mut self.progress.lock().unwrap());
    self.changed.notify_all();
  }

  fn wait_until(&self, reached: impl Fn(&Progress) -> bool) {
    drop(self.changed.wait_while(self.progress.lock().unwrap(), |progress| !reached(progress)).unwrap());
  }

  /// Waits as long as a step may take, and returns whether `reached` holds.
  fn wait_for(&self, reached: impl Fn(&Progress) -> bool) -> bool {
    let limit = TestTimeFactor::from_env().dilated(LIMIT);
    let waited = self.changed.wait_timeout_while(self.progress.lock().unwrap(), limit, |progress| !reached(progress));
    !waited.unwrap().1.timed_out()
  }
}

struct StopsTheGuardian(Arc<Shared>);

impl TaskExecutor for StopsTheGuardian {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    task();
    let own = thread::current().id();
    let is_guardian = {
      let mut progress = self.0.progress.lock().unwrap();
      let is_guardian = progress.guardian == Some(own);
      if is_guardian && progress.stops == 1 && mem::take(&mut progress.watch_is_next) {
        return Ok(());
      }
      progress.by_guardian += usize::from(is_guardian && progress.stops > 0);
      progress.stops += usize::from(is_guardian);
      progress.by_sender += usize::from(progress.senders.contains(&own));
      is_guardian
    };
    self.0.changed.notify_all();
    if !is_guardian {
      return Ok(());
    }
    self.0.wait_until(|progress| progress.steps >= progress.stops);
    Ok(())
  }
}

#[derive(Clone, Copy)]
enum Msg {
  Plain,
  Echo,
  System,
}

/// The actor of the pool.
struct Counter(Arc<Shared>);

impl Actor for Counter {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if matches!(message.downcast_ref::<Msg>(), Some(Msg::Echo)) {
      let pool = context.parent();
      pool.tell(Msg::Plain, pool.no_sender());
    }
    self.0.change(|progress| progress.handled += 1);
    Ok(())
  }
}

/// Its constructor runs when the guardian has started the actor before it.
struct NextChild;

impl Actor for NextChild {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct Scene {
  system: ActorSystem,
  shared: Arc<Shared>,
  actor: ActorRef,
  /// Whether the limit of a sender runs out while the guardian hands on.
  is_short: bool,
  /// How many system messages have been sent.
  system_sent: usize,
  waiting: Option<(Msg, JoinHandle<()>)>,
}

impl Scene {
  fn start(is_short: bool) -> Self {
    let shared = Arc::new(Shared::default());
    let context = Arc::new(StopsTheGuardian(Arc::clone(&shared)));
    let limit = if is_short { Duration::from_millis(1) } else { UnstartedPushTimeout::defaults().duration() };
    let setup = ActorSystemSetup::empty()
      .with_setup(UnstartedPushTimeout::new(TestTimeFactor::from_env().dilated(limit)))
      // The listener that logs dead letters would be a task on the thread of the sender.
      .with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None))
      // So would the logger that gets a warning.
      .with_setup(LoggingSettings::defaults().with_log_level(LogLevel::Error))
      .with_setup(DebugSettings::defaults().with_lifecycle(true))
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(BootstrapSetup::new().with_default_execution_context(context));
    let mut system = ActorSystem::with_setup("AttachedStartOrderMbt", Arc::new(ChannelBoundary::new()), setup);
    Self::listen(&mut system, &shared);
    shared.change(|progress| progress.watch_is_next = true);
    let created = Arc::clone(&shared);
    let counter = Props::new(move || {
      created.change(|progress| progress.guardian = Some(thread::current().id()));
      created.wait_until(|progress| progress.may_create);
      Counter(Arc::clone(&created))
    });
    // The head has a dispatcher of its own, whose tasks do not count.
    let pool = RouterConfig::new(PoolKind::RoundRobin, 1).with_router_dispatcher(INTERNAL_DISPATCHER_ID);
    let actor = system.actor_of_named(counter.with_router(pool), POOL).expect("a free name");
    let over = Arc::clone(&shared);
    let next = Props::new(move || {
      over.change(|progress| progress.start_is_over = true);
      NextChild
    });
    system.actor_of(next.with_dispatcher(INTERNAL_DISPATCHER_ID));
    // What a pool gets before its start has begun is still routed by the thread of its head.
    shared.wait_until(|progress| progress.guardian.is_some());
    Self { system, shared, actor, is_short, system_sent: 0, waiting: None }
  }

  /// Counts the watchers that the pool reports, the dead letters, and the warnings ahead of these.
  fn listen(system: &mut ActorSystem, shared: &Arc<Shared>) {
    let shared = Arc::clone(shared);
    let dropped = format!("dropping message of typeclass {} due to lock timeout", type_name::<Msg>());
    let listener = system.function_ref("listener", move |_sender, message| {
      let is_watched = message.downcast_ref::<DebugEvent>().is_some_and(|event| {
        let of_the_pool = event.log_source().ends_with(&format!("/{POOL}"));
        of_the_pool && event.message().is_some_and(|text| text.contains("now watched by") && text.contains(WATCHER))
      });
      let is_dead = message.downcast_ref::<DeadLetter>().is_some_and(|letter| letter.message().is::<Msg>());
      let is_warning = message.downcast_ref::<Warning>().is_some_and(|event| {
        event.log_source().ends_with(&format!("/{POOL}")) && event.message() == Some(dropped.as_str())
      });
      if is_watched || is_dead || is_warning {
        shared.change(|progress| {
          progress.system += usize::from(is_watched);
          progress.dead += usize::from(is_dead);
          progress.warned += usize::from(is_warning && progress.warned >= progress.dead);
        });
      }
    });
    system.event_stream().subscribe(Some(listener.clone()), EventClass::of::<DebugEvent>());
    system.event_stream().subscribe(Some(listener.clone()), EventClass::of::<DeadLetter>());
    system.event_stream().subscribe(Some(listener), EventClass::of::<Warning>());
  }

  fn send(&mut self, msg: Msg) {
    let (shared, actor) = (Arc::clone(&self.shared), self.actor.clone());
    let watcher = matches!(msg, Msg::System).then(|| {
      self.system_sent += 1;
      self.system.function_ref(&format!("{WATCHER}-{}", self.system_sent), |_, _| {})
    });
    let sender = thread::spawn(move || {
      shared.change(|progress| {
        progress.senders.insert(thread::current().id());
      });
      match watcher {
        | Some(watcher) => {
          let watch = SystemMessage::Watch { watchee: actor.clone(), watcher };
          assert!(matches!(actor.send_system_message(watch), Ok(true)), "the pool takes the system message");
        },
        | None => actor.tell(msg, actor.no_sender()),
      }
    });
    let is_handing_on = {
      let progress = self.shared.progress.lock().unwrap();
      progress.by_guardian > 0 && !progress.start_is_over
    };
    let gives_up = self.is_short && !matches!(msg, Msg::System);
    let limit = if is_handing_on && !gives_up { WAITS_BEHIND } else { LIMIT };
    self.waiting = Self::returned(sender, limit).map(|sender| (msg, sender));
    self.wait_for_the_head();
  }

  /// Waits until the head has handled each system message that its senders have brought it since
  /// the guardian began to hand on. Its dispatcher has threads of its own.
  fn wait_for_the_head(&self) {
    let waiting = usize::from(matches!(self.waiting, Some((Msg::System, _))));
    self.shared.wait_for(|progress| {
      let has_the_head = progress.by_guardian > 0 || progress.start_is_over;
      !has_the_head || progress.system + waiting >= self.system_sent
    });
  }

  /// Waits for `sender` to return, and hands it back when it has not within `limit`.
  fn returned(sender: JoinHandle<()>, limit: Duration) -> Option<JoinHandle<()>> {
    let deadline = Instant::now() + TestTimeFactor::from_env().dilated(limit);
    while !sender.is_finished() {
      if Instant::now() >= deadline {
        return Some(sender);
      }
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_micros(200)));
    }
    sender.join().expect("the sender returns");
    None
  }

  fn end_first_run(&self) -> bool {
    self.shared.change(|progress| progress.may_create = true);
    self.shared.wait_for(|progress| progress.stops == 1)
  }

  fn guardian_goes_on(&mut self) -> bool {
    let stops = self.shared.progress.lock().unwrap().stops;
    self.shared.change(|progress| progress.steps = stops);
    let is_at_rest = self.shared.wait_for(|progress| progress.stops > stops || progress.start_is_over);
    if self.shared.progress.lock().unwrap().start_is_over {
      let waited = self.waiting.take();
      self.waiting = waited.and_then(|(msg, sender)| Some((msg, Self::returned(sender, LIMIT)?)));
    }
    self.wait_for_the_head();
    is_at_rest
  }

  fn seen(&self) -> Seen {
    let progress = self.shared.progress.lock().unwrap();
    Seen {
      handled: progress.handled,
      by_guardian: progress.by_guardian,
      by_sender: progress.by_sender,
      waits: self.waiting.is_some(),
      system: progress.system,
      dead: progress.dead,
      warned: progress.warned,
    }
  }
}

impl Drop for Scene {
  fn drop(&mut self) {
    self.shared.change(|progress| (progress.may_create, progress.steps) = (true, usize::MAX));
    if let Some((_, sender)) = self.waiting.take() {
      drop(sender.join());
    }
    self.system.terminate_and_run();
  }
}

/// What a user can see, as the model's `Seen` names it.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  handled: usize,
  by_guardian: usize,
  by_sender: usize,
  waits: bool,
  system: usize,
  dead: usize,
  warned: usize,
}

impl Fields for Seen {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("handled", self.handled.to_string()),
      ("byGuardian", self.by_guardian.to_string()),
      ("bySender", self.by_sender.to_string()),
      ("waits", self.waits.to_string()),
      ("system", self.system.to_string()),
      ("dead", self.dead.to_string()),
      ("warned", self.warned.to_string()),
    ]
  }
}

#[derive(Default)]
struct StartDriver {
  scene: Option<Scene>,
  trail: Rc<RefCell<Trail>>,
  actions: Rc<RefCell<BTreeSet<String>>>,
}

impl ReplayDriver for StartDriver {
  type State = Compared<Seen>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  /// A mutant changes what the walk expects. The system takes the step of the rule that it breaks.
  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    self.actions.borrow_mut().insert(action.to_string());
    if action == "init" {
      let pick = step.nondet_pick("isShort").ok_or_else(|| io::Error::other("a walk picks `isShort`"))?;
      self.scene = Some(Scene::start(bool::deserialize(pick.clone())?));
      return Ok(());
    }
    let scene = self.scene.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    let is_at_rest = match action {
      | "sendPlain" | "mutantSenderDoesNotWait" | "mutantLateSenderDispatches" | "mutantGivesUpInSilence" => {
        scene.send(Msg::Plain);
        true
      },
      | "sendEcho" => {
        scene.send(Msg::Echo);
        true
      },
      | "sendSystem" | "mutantSystemMessageDoesNotWait" => {
        scene.send(Msg::System);
        true
      },
      | "endFirstRun" | "mutantFirstRunTakesKept" => scene.end_first_run(),
      | "guardianGoesOn" | "mutantOneTaskForAll" => scene.guardian_goes_on(),
      | "rest" => true,
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    };
    if !is_at_rest {
      return Err(io::Error::other(format!("`{action}` does not come to an end")).into());
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    let scene = self.scene.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    Ok(Compared::observed(scene.seen(), &self.trail))
  }
}

impl Driver for StartDriver {
  type State = Compared<Seen>;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state", "seen"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

impl State<StartDriver> for Compared<Seen> {
  fn from_driver(driver: &StartDriver) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

/// Plays walks of `step`. Returns the actions they took and where they left the model.
fn replay(step: &str, mode: ReplayMode) -> (BTreeSet<String>, Differences) {
  let driver = StartDriver::default();
  let (trail, actions) = (Rc::clone(&driver.trail), Rc::clone(&driver.actions));
  let config = Config {
    test_name: format!("attached_start_order {step}"),
    gen_config: RunConfig {
      spec: "../kernel/specs/interface/attached_start_order_contract.qnt".to_string(),
      main: None,
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(60),
      max_steps: Some(11),
      seed: "0x3969".to_string(),
    },
  };
  let played = match mode {
    | ReplayMode::Cache => {
      let entry = format!("attached_start_order_contract/{step}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, driver)
    },
    | ReplayMode::Live => run_test(driver, config),
  };
  played.unwrap_or_else(|error| panic!("`{step}` stopped the replay: {error:#}"));
  let (_, differences) = trail.borrow().outcome();
  (actions.take(), differences)
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

fn assert_matches_the_model(mode: ReplayMode) {
  let (actions, differences) = replay("step", mode);
  assert_eq!(differences, Differences::new(), "the system leaves the model");
  let every_action = ["init", "sendPlain", "sendEcho", "sendSystem", "endFirstRun", "guardianGoesOn", "rest"];
  assert_eq!(actions, every_action.map(String::from).into());
}

fn assert_rejects_each_mutant(mode: ReplayMode) {
  let (_, differences) = replay("mutantFirstRunTakesKeptStep", mode);
  assert_eq!(differences, differences_after("mutantFirstRunTakesKept", &[("handled", "1", "0")]));

  let (_, differences) = replay("mutantSenderDoesNotWaitStep", mode);
  assert_eq!(differences, differences_after("mutantSenderDoesNotWait", &[("waits", "false", "true")]));

  let (_, differences) = replay("mutantLateSenderDispatchesStep", mode);
  let sent_late = [("bySender", "1", "0"), ("dead", "0", "1"), ("handled", "2", "1"), ("warned", "0", "1")];
  assert_eq!(differences, differences_after("mutantLateSenderDispatches", &sent_late));

  let (_, differences) = replay("mutantGivesUpInSilenceStep", mode);
  assert_eq!(differences, differences_after("mutantGivesUpInSilence", &[("warned", "0", "1")]));

  let (_, differences) = replay("mutantSystemMessageDoesNotWaitStep", mode);
  let handled_early = [("system", "1", "0"), ("waits", "false", "true")];
  assert_eq!(differences, differences_after("mutantSystemMessageDoesNotWait", &handled_early));

  let (_, differences) = replay("mutantOneTaskForAllStep", mode);
  assert_eq!(differences, differences_after("mutantOneTaskForAll", &[("handled", "2", "1")]));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_late_sender_hands_its_message_over_mbt() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_start_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn a_pool_matches_the_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn a_pool_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
