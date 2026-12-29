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

//! Replays `../kernel/specs/interface/dead_letters_during_shutdown_contract.qnt` on a real actor
//! system, whose coordinated shutdown has a task that waits for the test.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::any::TypeId;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::future::poll_fn;
use std::io;
use std::path::Path;
use std::rc::Rc;
use std::result;
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::{
  settings::{CoordinatedShutdownConfig, CoordinatedShutdownSettings},
  CoordinatedShutdown, Reason, ShutdownReasonOverride, UnknownReason,
};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::{DeadLetter, DeadLetterLogLimit, DeadLetterSettings};
use fraktor_actor_kernel::kernel::actor::logging::{Info, LogEvent};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result, State, Step};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};

const FIRST_PHASE: &str = "before-service-unbind";
/// Longer than any test, so that no phase times out.
const PHASE_TIMEOUT: Duration = Duration::from_secs(3600);

/// The dead letter that a step publishes.
struct FromTheTest;
/// The dead letter that a user actor publishes as it stops.
struct FromTheLastActor;

/// A reason whose `terminate-actor-system` the settings turn off.
#[derive(Debug)]
struct KeepsTheSystem;

impl Reason for KeepsTheSystem {}

/// The model's `Letter`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Letter {
  NotPublished,
  Logged,
  Unlogged,
}

/// The settings that a walk picks, as the model's `Settings` names them.
#[derive(Clone, Copy, Debug)]
struct Settings {
  log_during_shutdown: bool,
  terminate_actor_system: bool,
  run_by_terminate: bool,
}

/// What a user can see, as the model's `Seen` names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  letter: Letter,
  last_letter: Letter,
  ended: bool,
}

impl Fields for Seen {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("letter", format!("{:?}", self.letter)),
      ("lastLetter", format!("{:?}", self.last_letter)),
      ("ended", self.ended.to_string()),
    ]
  }
}

/// The task of the shutdown.
#[derive(Default)]
struct Task {
  may_end: bool,
  waker: Option<Waker>,
}

/// Keeps the text of every Info event. It is a system actor, so that it outlives the user actors.
struct InfoRecorder {
  lines: Arc<Mutex<Vec<String>>>,
}

impl Actor for InfoRecorder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<Info>().and_then(Info::message) {
      self.lines.lock().unwrap().push(text.to_string());
    }
    Ok(())
  }
}

/// A user actor that publishes a dead letter as it stops.
struct LastActor {
  dead_letters: ActorRef,
  stopped: Arc<Mutex<bool>>,
}

impl Actor for LastActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    let stream = context.event_stream().expect("a stopping actor still has its event stream");
    stream.publish(DeadLetter::new(FromTheLastActor, self.dead_letters.clone(), self.dead_letters.clone()));
    *self.stopped.lock().unwrap() = true;
    Ok(())
  }
}

struct Scene {
  system: ActorSystem,
  task: Arc<Mutex<Task>>,
  lines: Arc<Mutex<Vec<String>>>,
  last_actor_stopped: Arc<Mutex<bool>>,
  letter: Letter,
}

impl Scene {
  fn start(settings: Settings) -> Self {
    let mut shutdown = CoordinatedShutdownConfig {
      terminate_actor_system: settings.terminate_actor_system,
      run_by_actor_system_terminate: settings.run_by_terminate,
      ..CoordinatedShutdownConfig::default()
    };
    shutdown.phases.get_mut(FIRST_PHASE).expect("a phase of the reference").timeout = Some(PHASE_TIMEOUT);
    let keeps_the_system = ShutdownReasonOverride { terminate_actor_system: Some(false), ..Default::default() };
    shutdown.reason_overrides.insert(TypeId::of::<KeepsTheSystem>(), keeps_the_system);
    let shutdown = CoordinatedShutdownSettings::try_from(shutdown).expect("the settings do not contradict each other");
    let dead_letters = DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None)
      .with_log_during_shutdown(settings.log_during_shutdown);
    let setup = ActorSystemSetup::empty().with_setup(shutdown).with_setup(dead_letters);
    let mut system = ActorSystem::with_setup("DeadLettersDuringShutdownMbt", Arc::new(ChannelBoundary::new()), setup);

    let lines = Arc::new(Mutex::new(Vec::new()));
    let kept = Arc::clone(&lines);
    let recorder = system
      .downgrade()
      .system_actor_of(Props::new(move || InfoRecorder { lines: Arc::clone(&kept) }), "infoRecorder")
      .expect("the name is free");
    assert!(system.event_stream().subscribe(Some(recorder), EventClass::of::<Info>()));

    let last_actor_stopped = Arc::new(Mutex::new(false));
    let (dead_letters, stopped) = (system.dead_letters(), Arc::clone(&last_actor_stopped));
    system
      .actor_of(Props::new(move || LastActor { dead_letters: dead_letters.clone(), stopped: Arc::clone(&stopped) }));

    let task = Arc::new(Mutex::new(Task::default()));
    let held = Arc::clone(&task);
    let wait = move || {
      poll_fn(move |context| {
        let mut task = held.lock().unwrap();
        if task.may_end {
          return Poll::Ready(Ok(()));
        }
        task.waker = Some(context.waker().clone());
        Poll::Pending
      })
    };
    CoordinatedShutdown::get(&system).add_task(FIRST_PHASE, "hold", wait).expect("the phase is known");
    system.run_until_idle();
    Self { system, task, lines, last_actor_stopped, letter: Letter::NotPublished }
  }

  /// Takes a step of the model. A mutant changes what the walk expects, and the system gets the call
  /// of the rule that it breaks.
  fn take(&mut self, action: &str) -> Result {
    self.letter = Letter::NotPublished;
    let publishes = matches!(action, "publish" | "mutantLogsWhileTerminating" | "mutantSilentInEveryShutdown");
    if publishes {
      self.lines.lock().unwrap().clear();
    }
    match action {
      | _ if publishes => {
        let dead_letters = self.system.dead_letters();
        self.system.event_stream().publish(DeadLetter::new(FromTheTest, dead_letters.clone(), dead_letters));
      },
      | "runShutdown" => drop(CoordinatedShutdown::get(&self.system).run(UnknownReason)),
      | "runShutdownThatKeepsTheSystem" => drop(CoordinatedShutdown::get(&self.system).run(KeepsTheSystem)),
      | "terminate" | "mutantStopsTheLoggingListener" | "mutantKeepsTheListener" => drop(self.system.terminate()),
      | "releaseTask" => self.release_task(),
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    self.system.run_until_idle();
    if publishes {
      self.letter = self.letter_of("FromTheTest");
    }
    Ok(())
  }

  fn seen(&self) -> Seen {
    let last_letter =
      if *self.last_actor_stopped.lock().unwrap() { self.letter_of("FromTheLastActor") } else { Letter::NotPublished };
    Seen { letter: self.letter, last_letter, ended: self.system.when_terminated().is_completed() }
  }

  /// Returns whether the listener has written a line that names the class `message`.
  fn letter_of(&self, message: &str) -> Letter {
    let lines = self.lines.lock().unwrap();
    let logged = lines.iter().any(|line| line.contains(message) && line.contains("dead letters encountered"));
    if logged {
      Letter::Logged
    } else {
      Letter::Unlogged
    }
  }

  fn release_task(&self) {
    let waker = {
      let mut task = self.task.lock().unwrap();
      task.may_end = true;
      task.waker.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }
}

impl Drop for Scene {
  fn drop(&mut self) {
    self.release_task();
    self.system.downgrade().abort();
    self.system.run_until_idle();
  }
}

#[derive(Default)]
struct ShutdownDriver {
  scene: Option<Scene>,
  trail: Rc<RefCell<Trail>>,
  actions: Rc<RefCell<BTreeSet<String>>>,
}

fn picked(step: &dyn StepView, name: &str) -> Result<bool> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("a walk picks `{name}`")))?;
  Ok(bool::deserialize(value.clone())?)
}

impl ReplayDriver for ShutdownDriver {
  type State = Compared<Seen>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    self.actions.borrow_mut().insert(action.to_string());
    if action == "init" {
      self.scene = Some(Scene::start(Settings {
        log_during_shutdown: picked(step, "logDuringShutdown")?,
        terminate_actor_system: picked(step, "terminateActorSystem")?,
        run_by_terminate: picked(step, "runByTerminate")?,
      }));
      return Ok(());
    }
    self.scene.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))?.take(action)
  }

  fn observe_state(&self) -> Result<Self::State> {
    let scene = self.scene.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    Ok(Compared::observed(scene.seen(), &self.trail))
  }
}

impl Driver for ShutdownDriver {
  type State = Compared<Seen>;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state", "seen"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<ShutdownDriver> for Compared<Seen> {
  fn from_driver(driver: &ShutdownDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Plays walks of `step`. Returns the actions they took and where they left the model.
fn replay(step: &str) -> (BTreeSet<String>, Differences) {
  let driver = ShutdownDriver::default();
  let (trail, actions) = (Rc::clone(&driver.trail), Rc::clone(&driver.actions));
  let config = Config {
    test_name: format!("dead_letters_during_shutdown {step}"),
    gen_config: RunConfig {
      spec: "../kernel/specs/interface/dead_letters_during_shutdown_contract.qnt".to_string(),
      main: None,
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(60),
      max_steps: Some(8),
      seed: "0x1801".to_string(),
    },
  };
  let played = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry = format!("dead_letters_during_shutdown_contract/{step}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, driver)
    },
    | ReplayMode::Live => run_test(driver, config),
  };
  played.unwrap_or_else(|error| panic!("`{step}` stopped the replay: {error:#}"));
  let (_, differences) = trail.borrow().outcome();
  (actions.take(), differences)
}

/// The end of a system asks the setting, not the reason of a shutdown (`ActorSystem.scala:1143-1148`).
/// `DeadLetterListenerShutdownSpec` looks at a paused shutdown only.
#[test]
fn the_end_of_a_system_logs_its_last_dead_letter_only_when_told_to() {
  for (log_during_shutdown, last_letter) in [(false, Letter::Unlogged), (true, Letter::Logged)] {
    for run_by_terminate in [false, true] {
      let settings = Settings { log_during_shutdown, terminate_actor_system: true, run_by_terminate };
      let mut scene = Scene::start(settings);
      scene.take("publish").unwrap();
      assert_eq!(scene.seen(), Seen { letter: Letter::Logged, last_letter: Letter::NotPublished, ended: false });
      scene.take("terminate").unwrap();
      if run_by_terminate {
        assert!(!scene.seen().ended, "the task holds the shutdown");
        scene.take("releaseTask").unwrap();
      }
      assert_eq!(scene.seen(), Seen { letter: Letter::NotPublished, last_letter, ended: true }, "{settings:?}");
    }
  }
}

/// A coordinated shutdown runs once (`CoordinatedShutdown.scala:715-716`), so a system that goes over it
/// to end stays alive after a run that kept it.
#[test]
fn a_run_that_kept_the_system_leaves_its_later_termination_without_effect() {
  let settings = Settings { log_during_shutdown: false, terminate_actor_system: true, run_by_terminate: true };
  let mut scene = Scene::start(settings);
  for action in ["runShutdownThatKeepsTheSystem", "releaseTask", "terminate"] {
    scene.take(action).unwrap();
    assert_eq!(scene.seen(), Seen { letter: Letter::NotPublished, last_letter: Letter::NotPublished, ended: false });
  }
  scene.take("publish").unwrap();
  assert_eq!(scene.seen(), Seen { letter: Letter::Logged, last_letter: Letter::NotPublished, ended: false });
}

/// `terminate` ends the system at once when it does not go over the coordinated shutdown, also while a
/// task holds one (`ActorSystem.scala:1131-1133`).
#[test]
fn a_direct_termination_does_not_wait_for_a_held_shutdown() {
  let settings = Settings { log_during_shutdown: true, terminate_actor_system: true, run_by_terminate: false };
  let mut scene = Scene::start(settings);
  scene.take("runShutdown").unwrap();
  scene.take("terminate").unwrap();
  assert_eq!(scene.seen(), Seen { letter: Letter::NotPublished, last_letter: Letter::Logged, ended: true });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn dead_letters_during_shutdown_mbt() {
  let (actions, differences) = replay("step");
  assert_eq!(differences, Differences::new(), "the system leaves the model");
  let every_action = ["init", "publish", "runShutdown", "runShutdownThatKeepsTheSystem", "terminate", "releaseTask"];
  assert_eq!(actions, every_action.map(String::from).into());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn dead_letters_during_shutdown_rejects_each_mutant() {
  let mutants = [
    ("mutantLogsWhileTerminating", ("letter", "Logged", "Unlogged")),
    ("mutantSilentInEveryShutdown", ("letter", "Unlogged", "Logged")),
    ("mutantStopsTheLoggingListener", ("lastLetter", "Unlogged", "Logged")),
    ("mutantKeepsTheListener", ("lastLetter", "Logged", "Unlogged")),
  ];
  for (mutant, found) in mutants {
    let (_, differences) = replay(&format!("{mutant}Step"));
    assert_eq!(differences, differences_after(mutant, &[found]), "`{mutant}`");
  }
}
