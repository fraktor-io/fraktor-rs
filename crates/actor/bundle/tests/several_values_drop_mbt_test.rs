// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Replays the walks of `several_values_drop_boundary.qnt`: owners in the kernel that let go of several
//! values of the user in one go (#4224).
//!
//! Every value is a real one that panics in its drop, in the real queue, router or send. A process that two
//! panics end ends this replay with it.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::{
  any::TypeId,
  cell::RefCell,
  io,
  panic::{self, AssertUnwindSafe},
  rc::Rc,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    logging::{Error, LogEvent},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::message_queue::{MessagePriority, MessageQueue, PriorityQueue},
  drop_one_by_one::DropOneByOne,
  event::EventClass,
  message::{Envelope, Message, MessageEnvelope, MessageTransport},
  routing::{
    management::Routees, scatter_gather::ScatterGatherFirstCompletedRoutingLogic, selection::SelectedRoutee,
    tail_chopping::TailChoppingRoutingLogic, CustomRoutee, RoundRobinRoutingLogic, Routee, Router, RoutingLogic,
  },
  serialization::SerializationSettings,
  sync::SpinLockFactory,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;
use support::{differences_after, Compared, Differences, Fields, Trail};

const MODEL: &str = "several_values_drop_boundary";
const SPEC: &str = "../kernel/specs/boundary/several_values_drop_boundary.qnt";

#[derive(Debug, Clone, Deserialize)]
struct Observed {
  state: Owners,
}

#[derive(Debug, Clone, Deserialize)]
struct Owners {
  seen: Seen,
  owners: usize,
  logged: usize,
}

#[derive(Debug, Clone, Deserialize)]
struct Seen {
  process: Process,
  given: usize,
  gone: usize,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Process {
  Runs,
  Ended,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    let Owners { seen, owners, logged } = &self.state;
    vec![
      ("process", format!("{:?}", seen.process)),
      ("given", seen.given.to_string()),
      ("gone", seen.gone.to_string()),
      ("owners", owners.to_string()),
      ("logged", logged.to_string()),
    ]
  }
}

/// What happened to the values of one walk.
#[derive(Default)]
struct Scene {
  given: AtomicUsize,
  gone: AtomicUsize,
  logged: AtomicUsize,
}

fn count(counter: &AtomicUsize) {
  counter.fetch_add(1, Ordering::SeqCst);
}

fn read(counter: &AtomicUsize) -> usize {
  counter.load(Ordering::SeqCst)
}

/// A value of the user whose drop panics.
struct Brittle(Arc<Scene>);

impl Brittle {
  fn new(scene: &Arc<Scene>) -> Self {
    count(&scene.given);
    Self(Arc::clone(scene))
  }
}

impl Drop for Brittle {
  fn drop(&mut self) {
    count(&self.0.gone);
    panic::resume_unwind(Box::new("the drop of a value panics (expected)"));
  }
}

impl CustomRoutee for Brittle {
  fn send(&self, _message: Message, _sender: ActorRef) {}
}

impl MessageEnvelope for Brittle {
  type Message = String;

  fn message_type_id(&self) -> TypeId {
    TypeId::of::<String>()
  }

  fn transport(&self) -> Option<&dyn MessageTransport> {
    panic::resume_unwind(Box::new("the envelope has no transport (expected)"))
  }
}

struct Worker;

impl Actor for Worker {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct OwnerDriver {
  trail: Rc<RefCell<Trail>>,
  scene: Arc<Scene>,
  system: ActorSystem,
  worker: ActorRef,
  owners: usize,
}

impl OwnerDriver {
  fn new(trail: Rc<RefCell<Trail>>) -> Self {
    let settings = SerializationSettings::default().with_serialize_messages(true).with_no_verification_prefixes(&[]);
    let setup = ActorSystemSetup::empty().with_setup(settings);
    let mut system = ActorSystem::with_setup("SeveralValuesDrop", Arc::new(ChannelBoundary::new()), setup);
    let worker = system.actor_of(Props::new(|| Worker));
    system.run_until_idle();
    let scene = Arc::new(Scene::default());
    let listener = system.downgrade().function_ref("errors", {
      let scene = Arc::clone(&scene);
      move |_, message| {
        let error = message.downcast_ref::<Error>().and_then(LogEvent::message);
        if error == Some("swallowing exception during message send") {
          count(&scene.logged);
        }
      }
    });
    assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<Error>()));
    Self { trail, scene, system, worker, owners: 0 }
  }

  fn routees(&self) -> Vec<Routee> {
    (0..2).map(|_| Routee::Custom(Arc::new(Brittle::new(&self.scene)))).collect()
  }

  /// Drops `owner`, the last one of its values. No panic of a value may reach the caller.
  fn let_go(owner: impl Sized) {
    panic::catch_unwind(AssertUnwindSafe(|| drop(owner))).expect("no panic of a drop reaches the caller");
  }

  fn queue_goes(&self) {
    let queue = PriorityQueue::new(|_: &Message| MessagePriority::new(0), true, &SpinLockFactory);
    for _ in 0..2 {
      let nobody = self.system.dead_letters();
      let envelope = Envelope::new(nobody.clone(), Message::new(Brittle::new(&self.scene)), nobody);
      assert!(queue.enqueue(envelope).is_ok(), "the queue has no limit");
    }
    Self::let_go(queue);
  }

  /// Lets `logic` copy the routees, and lets go of the copy last.
  fn selection_goes(&self, logic: &dyn RoutingLogic) {
    let routees = DropOneByOne(self.routees());
    let selected = logic.select(&Message::new(()), &routees).into_routee();
    drop(routees);
    Self::let_go(selected);
  }

  fn several_go(&self) {
    let routees = DropOneByOne(self.routees());
    let several = SelectedRoutee::Several(&routees).into_routee();
    drop(routees);
    Self::let_go(several);
  }

  fn check_fails(&mut self) {
    let message = Message::from_envelope(Brittle::new(&self.scene));
    let send = || self.worker.tell(message, self.worker.no_sender());
    panic::catch_unwind(AssertUnwindSafe(send)).expect("the sender goes on");
    self.system.run_until_idle();
  }
}

impl ReplayDriver for OwnerDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" => {
        *self = Self::new(Rc::clone(&self.trail));
        return Ok(());
      },
      | "queueGoes" | "mutantQueueEndsTheProcess" => self.queue_goes(),
      | "routerGoes" | "mutantRouterLeaks" => {
        Self::let_go(Router::new(Arc::new(RoundRobinRoutingLogic::new()), self.routees()));
      },
      | "severalGo" => self.several_go(),
      | "replyGoes" => Self::let_go(Routees::new(self.routees())),
      | "tailChoppingGoes" => self.selection_goes(&TailChoppingRoutingLogic::new(Duration::MAX, Duration::MAX)),
      | "scatterGatherGoes" => self.selection_goes(&ScatterGatherFirstCompletedRoutingLogic::new(Duration::MAX)),
      | "checkFails" | "mutantCheckEndsTheProcess" => self.check_fails(),
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    self.owners += 1;
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let Scene { given, gone, logged } = &*self.scene;
    // Two panics at once would end this process, and the replay with it.
    let seen = Seen { process: Process::Runs, given: read(given), gone: read(gone) };
    let state = Owners { seen, owners: self.owners, logged: read(logged) };
    Ok(Compared::observed(Observed { state }, &self.trail))
  }
}

impl State<OwnerDriver> for Compared<Observed> {
  fn from_driver(driver: &OwnerDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for OwnerDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

fn replay(step: &str, mode: ReplayMode) -> (usize, Differences) {
  let trail = Rc::default();
  let driver = OwnerDriver::new(Rc::clone(&trail));
  let config = Config {
    test_name: step.to_string(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: Some("init".to_string()),
      step: Some(step.to_string()),
      max_samples: Some(30),
      max_steps: Some(6),
      seed: "0x4224".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let outcome = trail.borrow().outcome();
  outcome
}

fn follows_model(mode: ReplayMode) {
  let (steps, differences) = replay("step", mode);
  assert!(steps > 150, "the walks went through {steps} steps");
  assert_eq!(differences, Differences::new(), "every owner lets go of its values one by one");
}

fn rejects_mutants(mode: ReplayMode) {
  let ended = [("process", "Ended", "Runs")];
  let (_, queue) = replay("mutantStepQueueEndsTheProcess", mode);
  assert_eq!(queue, differences_after("mutantQueueEndsTheProcess", &ended));
  let (_, check) = replay("mutantStepCheckEndsTheProcess", mode);
  assert_eq!(check, differences_after("mutantCheckEndsTheProcess", &ended));
  let (_, leaks) = replay("mutantStepRouterLeaks", mode);
  assert!(!leaks.is_empty(), "the walks take mutantRouterLeaks");
  for (action, fields) in leaks.iter().map(|(action, fields)| (action.as_str(), fields)) {
    assert_eq!(action, "mutantRouterLeaks");
    assert!(fields.iter().all(|(field, ..)| *field == "gone"), "only `gone` differs: {fields:?}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn several_values_drop_matches_quint_spec() {
  follows_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn several_values_drop_rejects_mutants() {
  rejects_mutants(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
fn several_values_drop_matches_cached_walks() {
  follows_model(ReplayMode::Cache);
}

#[test]
fn several_values_drop_rejects_cached_mutants() {
  rejects_mutants(ReplayMode::Cache);
}
