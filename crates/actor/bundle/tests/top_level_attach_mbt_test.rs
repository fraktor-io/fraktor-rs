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

//! Replays walks of `../kernel/specs/interface/top_level_attach_contract.qnt` on an actor system with
//! `quint-connect`.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::deploy::{Deployer, DeploymentSection};
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics};
use fraktor_actor_kernel::kernel::actor::logging::{Error, LogEvent};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::dispatch::message_queue::{MessageQueue, MessageQueueFactory, UnboundedQueue};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_port::sync::LockFactory;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver as ItfReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::panic;

const SPEC: &str = "../kernel/specs/interface/top_level_attach_contract.qnt";
const SEED: &str = "0x3039";
const ERROR_MAILBOX: &str = "error-mailbox";
const COUNTED_MAILBOX: &str = "counted-mailbox";
const ROUTEE_ERROR_MAILBOX: &str = "routee-error-mailbox";
const ACTOR_NAME: &str = "top";

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observation {
  returned: bool,
  started: i64,
  init_failures: i64,
  terminated: bool,
  delivered: Vec<i64>,
  dead_letters: Vec<i64>,
  system_down: bool,
  queue_built: i64,
}

impl Observation {
  /// The names in the spec of the fields that differ from `other`.
  fn differing_fields(&self, other: &Self) -> Vec<&'static str> {
    let same = [
      ("returned", self.returned == other.returned),
      ("started", self.started == other.started),
      ("initFailures", self.init_failures == other.init_failures),
      ("terminated", self.terminated == other.terminated),
      ("delivered", self.delivered == other.delivered),
      ("deadLetters", self.dead_letters == other.dead_letters),
      ("systemDown", self.system_down == other.system_down),
      ("queueBuilt", self.queue_built == other.queue_built),
    ];
    same.into_iter().filter(|(_, same)| !same).map(|(name, _)| name).collect()
  }
}

/// The queue factory of `SupervisorSpec.Mailbox`, whose `create` throws.
/// Counts the queues it is asked for and throws for each.
struct ThrowingQueue(Arc<AtomicUsize>);

impl MessageQueueFactory for ThrowingQueue {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    _: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    self.0.fetch_add(1, Ordering::SeqCst);
    panic::panic_any("deliberate test failure")
  }
}

/// Counts the queues it builds.
struct CountedQueue(Arc<AtomicUsize>);

impl MessageQueueFactory for CountedQueue {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Arc::new(UnboundedQueue::new(locks))
  }
}

/// Builds the first queue, the pool head's, and throws for every later one,
/// a routee's.
struct ThrowsAfterTheHead(AtomicUsize);

impl MessageQueueFactory for ThrowsAfterTheHead {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    if self.0.fetch_add(1, Ordering::SeqCst) > 0 {
      panic::panic_any("deliberate test failure")
    }
    Arc::new(UnboundedQueue::new(locks))
  }
}

#[derive(Default)]
struct Seen {
  started: i64,
  init_failures: i64,
  delivered: Vec<i64>,
  dead_letters: Vec<i64>,
}

struct Recorder(Arc<Mutex<Seen>>);

impl Actor for Recorder {
  fn pre_start(&mut self, _: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.0.lock().unwrap().started += 1;
    Ok(())
  }

  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let sent = *message.downcast_ref::<i64>().expect("the replay sends numbers");
    self.0.lock().unwrap().delivered.push(sent);
    Ok(())
  }
}

struct Replay {
  system: ActorSystem,
  seen: Arc<Mutex<Seen>>,
  attached: Option<Result<ActorRef, String>>,
  sent: i64,
  built: Arc<AtomicUsize>,
}

impl Replay {
  /// `refuse_routees` deploys the routees of `/user/top` to a dispatcher
  /// that does not exist.
  fn new(refuse_routees: bool) -> Self {
    let mut settings = DispatchSettings::new();
    let built = Arc::new(AtomicUsize::new(0));
    settings.set_mailbox_kind(
      ERROR_MAILBOX,
      MailboxKind::Custom(Arc::new(ThrowingQueue(Arc::clone(&built))), MailboxSemantics::Unbounded),
    );
    settings.set_mailbox_kind(
      COUNTED_MAILBOX,
      MailboxKind::Custom(Arc::new(CountedQueue(Arc::clone(&built))), MailboxSemantics::Unbounded),
    );
    settings.set_mailbox_kind(
      ROUTEE_ERROR_MAILBOX,
      MailboxKind::Custom(Arc::new(ThrowsAfterTheHead(AtomicUsize::new(0))), MailboxSemantics::Unbounded),
    );
    let refused = DeploymentSection { dispatcher: "absent".to_string().into(), ..DeploymentSection::empty() };
    let sections = refuse_routees.then(|| ("/top/*".to_string(), refused));
    let deployer = Deployer::from_sections(sections).expect("the deployment is valid");
    let mut system = ActorSystem::with_setup_and_failure_catcher(
      "TopLevelAttach",
      Arc::new(ChannelBoundary::new()),
      ActorSystemSetup::empty().with_setup(settings).with_setup(deployer),
      Arc::new(UnwindCatcher),
    );
    let seen = Arc::new(Mutex::new(Seen::default()));
    let errors = system.function_ref("initFailures", {
      let seen = Arc::clone(&seen);
      move |_: Option<&ActorRef>, message: Message| {
        if let Some(event) = message.downcast_ref::<Error>() {
          if event.log_source().ends_with(&format!("/{ACTOR_NAME}"))
            && event.cause_name() == Some("ActorInitializationException")
          {
            seen.lock().unwrap().init_failures += 1;
          }
        }
      }
    });
    let letters = system.function_ref("deadLetters", {
      let seen = Arc::clone(&seen);
      move |_: Option<&ActorRef>, message: Message| {
        if let Some(letter) = message.downcast_ref::<DeadLetter>() {
          if letter.recipient().path().name() == ACTOR_NAME {
            if let Some(sent) = letter.message().downcast_ref::<i64>() {
              seen.lock().unwrap().dead_letters.push(*sent);
            }
          }
        }
      }
    });
    assert!(system.event_stream().subscribe(Some(errors), EventClass::of::<Error>()));
    assert!(system.event_stream().subscribe(Some(letters), EventClass::of::<DeadLetter>()));
    system.run_until_idle();
    Self { system, seen, attached: None, sent: 0, built }
  }

  fn attach_below(&mut self, below: Below, props: Props) {
    let attached = match below {
      | Below::User => self.system.try_actor_of(props, Some(ACTOR_NAME)),
      | Below::System => self.system.system_actor_of(props, ACTOR_NAME),
    };
    self.attached = Some(attached.map_err(|error| error.to_string()));
  }

  fn attach(&mut self, below: Below, fails: bool) {
    let recorder = Arc::clone(&self.seen);
    let props = Props::new(move || Recorder(Arc::clone(&recorder)));
    let props = props.with_mailbox(if fails { ERROR_MAILBOX } else { COUNTED_MAILBOX });
    self.attach_below(below, props);
  }

  /// A refused routee below /user is refused by the deployment for its
  /// path; below /system, whose children the deployment does not reach, by
  /// a queue that throws for the routee.
  fn attach_pool(&mut self, below: Below, refused: bool) {
    let recorder = Arc::clone(&self.seen);
    let props = Props::new(move || Recorder(Arc::clone(&recorder)));
    let props = if refused && below == Below::System { props.with_mailbox(ROUTEE_ERROR_MAILBOX) } else { props };
    let pool = RouterConfig::new(PoolKind::RoundRobin, 1);
    self.attach_below(below, props.with_router(pool));
  }

  fn tell(&mut self) {
    self.sent += 1;
    let actor = self.handle().expect("tell follows an attached actor").clone();
    actor.tell(self.sent, self.system.dead_letters());
  }

  fn handle(&self) -> Option<&ActorRef> {
    self.attached.as_ref().and_then(|attached| attached.as_ref().ok())
  }

  fn observe(&self) -> Observation {
    let seen = self.seen.lock().unwrap();
    Observation {
      returned: self.handle().is_some(),
      started: seen.started,
      init_failures: seen.init_failures,
      terminated: self.handle().is_some_and(|actor| self.system.is_actor_terminated(actor)),
      delivered: seen.delivered.clone(),
      dead_letters: seen.dead_letters.clone(),
      system_down: self.system.is_terminated(),
      queue_built: i64::try_from(self.built.load(Ordering::SeqCst)).expect("few queues are built"),
    }
  }
}

/// The guardian the replay attaches the actor below.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Below {
  User,
  System,
}

/// A step after which the system differs from the model.
#[derive(Debug, PartialEq, Eq)]
struct Difference {
  action: String,
  fields: Vec<&'static str>,
}

#[derive(Debug, Default)]
struct Trail {
  /// The actions of each walk, without `init`.
  walks: Vec<Vec<String>>,
  differences: Vec<Difference>,
}

#[derive(Clone, Debug, Default, Deserialize)]
struct ComparedState {
  obs: Observation,
  #[serde(skip)]
  trail: Option<Rc<RefCell<Trail>>>,
}

impl PartialEq for ComparedState {
  /// Records a difference in the trail of the replay, whose test judges it.
  fn eq(&self, other: &Self) -> bool {
    let fields = self.obs.differing_fields(&other.obs);
    let Some(trail) = self.trail.as_ref().or(other.trail.as_ref()) else {
      return fields.is_empty();
    };
    if !fields.is_empty() {
      let mut trail = trail.borrow_mut();
      let action = trail.walks.last().and_then(|walk| walk.last()).cloned().unwrap_or_else(|| "init".to_string());
      trail.differences.push(Difference { action, fields });
    }
    true
  }
}

#[derive(Default)]
struct ReplayDriver {
  /// The system, which the attach of a walk makes.
  replay: Option<Replay>,
  trail: Rc<RefCell<Trail>>,
}

impl ReplayDriver {
  fn attach(&mut self, below: Below, fails: bool) {
    self.replay.insert(Replay::new(false)).attach(below, fails);
  }

  fn attach_pool(&mut self, below: Below, refused: bool) {
    self.replay.insert(Replay::new(refused)).attach_pool(below, refused);
  }

  fn attached(&mut self) -> &mut Replay {
    self.replay.as_mut().expect("a walk attaches first")
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "attachActor" | "mutantBuildsAtAttach" => self.attach(Below::User, false),
      | "attachFailingActor" | "mutantRefusesQueue" => self.attach(Below::User, true),
      | "attachPool" => self.attach_pool(Below::User, false),
      | "attachRefusedPool" | "mutantRefusesPool" => self.attach_pool(Below::User, true),
      | "attachSystemActor" => self.attach(Below::System, false),
      | "attachFailingSystemActor" | "mutantRefusesSystemQueue" => self.attach(Below::System, true),
      | "attachSystemPool" => self.attach_pool(Below::System, false),
      | "attachRefusedSystemPool" => self.attach_pool(Below::System, true),
      | "tell" => self.attached().tell(),
      // A walk may end the system before it attaches an actor.
      | "beginShutdown" => drop(self.replay.get_or_insert_with(|| Replay::new(true)).system.terminate()),
      | "drive" | "mutantReleasesHeld" | "completeShutdown" => self.attached().system.run_until_idle(),
      | action => panic!("unrecognized top_level_attach action {action}"),
    }
  }
}

impl ItfReplayDriver for ReplayDriver {
  type State = ComparedState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if action == "init" {
      self.replay = None;
      self.trail.borrow_mut().walks.push(Vec::new());
    } else {
      self.trail.borrow_mut().walks.last_mut().expect("init before a step").push(action.to_owned());
      self.apply(action);
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ReplayDriver {
  type State = ComparedState;

  fn config() -> DriverConfig {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ItfReplayDriver::step(self, step)
  }
}

impl State<ReplayDriver> for ComparedState {
  fn from_driver(driver: &ReplayDriver) -> QuintResult<Self> {
    let obs = driver.replay.as_ref().map(Replay::observe).unwrap_or_default();
    Ok(Self { obs, trail: Some(Rc::clone(&driver.trail)) })
  }
}

/// Replays `samples` walks of up to `steps` steps of the action `step`.
fn replay(step: &str, samples: usize, steps: usize) -> Trail {
  let driver = ReplayDriver::default();
  let trail = Rc::clone(&driver.trail);
  let config = Config {
    test_name: format!("top_level_attach {step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some(String::from("top_level_attach")),
      init: Some(String::from("init")),
      step: Some(String::from(step)),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: String::from(SEED),
    },
  };
  let replayed = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  };
  replayed.unwrap_or_else(|error| panic!("{step} replay failed: {error:#}"));
  Rc::into_inner(trail).expect("replay finished").into_inner()
}

/// Asserts that the first step of `mutant` differs from the system in `fields`.
fn assert_first_step_differs(mutant: &str, fields: &[&'static str]) {
  let trail = replay(mutant, 1, 1);
  assert_eq!(trail.differences, [Difference { action: mutant.to_string(), fields: fields.to_vec() }]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn top_level_attach_replays_its_runs() {
  let turn = ["drive"].as_slice();
  let end = ["beginShutdown", "completeShutdown"].as_slice();
  for (walk, attach, last) in [
    ("walkActor", "attachActor", turn),
    ("walkFailingActor", "attachFailingActor", turn),
    ("walkPool", "attachPool", turn),
    ("walkRefusedPool", "attachRefusedPool", turn),
    ("walkSystemActor", "attachSystemActor", turn),
    ("walkFailingSystemActor", "attachFailingSystemActor", turn),
    ("walkSystemPool", "attachSystemPool", turn),
    ("walkRefusedSystemPool", "attachRefusedSystemPool", turn),
    ("walkTerminatedRefusedPool", "attachRefusedPool", end),
    ("walkTerminatedRefusedSystemPool", "attachRefusedSystemPool", end),
  ] {
    let trail = replay(walk, 8, 5);
    assert_eq!(trail.differences, [], "{walk}");
    let before_the_turn = [&[attach, "tell"], last].concat();
    assert!(
      trail
        .walks
        .iter()
        .any(|steps| steps.starts_with(&before_the_turn.iter().map(ToString::to_string).collect::<Vec<_>>())),
      "{walk}: a walk sends a message before the guardian's turn: {:?}",
      trail.walks
    );
  }
}

// Negative control: a system that refuses an actor whose queue throws, as the
// port did before the creation became asynchronous.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn top_level_attach_rejects_a_refused_queue_failure() {
  assert_first_step_differs("mutantRefusesQueue", &["returned", "queueBuilt"]);
}

// Negative control: a system that refuses a top-level pool whose routee is
// refused, as the port did before the routees were created in the user
// guardian's turn.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn top_level_attach_rejects_a_refused_pool() {
  assert_first_step_differs("mutantRefusesPool", &["returned"]);
}

// Negative control: a system that refuses a system actor whose queue throws,
// as the port did before `system_actor_of` attached its child in the system
// guardian's turn.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn top_level_attach_rejects_a_refused_system_queue_failure() {
  assert_first_step_differs("mutantRefusesSystemQueue", &["returned", "queueBuilt"]);
}

// Negative control: a system that builds the queue of an attached actor when
// the handle returns, as the port did before the guardian built it in its own
// turn.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn top_level_attach_rejects_a_queue_built_at_attach() {
  assert_first_step_differs("mutantBuildsAtAttach", &["queueBuilt"]);
}

// Negative control: a system that sends what a refused pool holds to dead
// letters, as the port did before the pool stayed unstarted (#3039).
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn top_level_attach_rejects_a_released_pool() {
  for walk in ["walkReleasedPool", "walkReleasedSystemPool"] {
    let trail = replay(walk, 8, 5);
    assert!(!trail.differences.is_empty(), "{walk}: a walk releases a message: {:?}", trail.walks);
    for difference in &trail.differences {
      assert_eq!(difference.action, "mutantReleasesHeld", "{walk}");
      assert_eq!(difference.fields, ["deadLetters"], "{walk}");
    }
  }
}
