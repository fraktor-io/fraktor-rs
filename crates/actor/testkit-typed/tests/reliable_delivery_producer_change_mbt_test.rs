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

//! Replays `typed_delivery_producer_change.qnt` against one live consumer
//! controller and two live producer controllers that take turns.

use std::{
  cell::RefCell,
  fmt, fs, io,
  path::Path,
  rc::Rc,
  sync::mpsc::{channel, Receiver, Sender},
  time::{Duration, Instant},
};

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  delivery::{Confirmed, ConsumerController, Delivery, ProducerController, RequestNext},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

use super::reliable_delivery_retry_test::ManualClock;

const SPEC: &str = "../typed/specs/impl/typed_delivery_producer_change_impl.qnt";

/// What the actors around the controllers see after one step. The producer of the
/// last delivery is the current one.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Observation {
  /// Sequence and confirmation of the unanswered request of the current producer.
  current: Option<(u64, u64)>,
  /// The same for the other producer.
  other: Option<(u64, u64)>,
  /// Sequence of the delivery in flight.
  delivery: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct ModelProducer {
  sent: u64,
  requested: bool,
  acknowledged: u64,
}

#[derive(Debug, Deserialize)]
struct ModelConsumer {
  received: u64,
  held: bool,
}

#[derive(Debug, Deserialize)]
struct Model {
  current: ModelProducer,
  other: ModelProducer,
  consumer: ModelConsumer,
  met: bool,
}

#[derive(Debug, Deserialize)]
#[serde(from = "Model")]
struct Snapshot {
  model: Observation,
  runtime: Option<Rc<RefCell<Session>>>,
}

impl From<Model> for Snapshot {
  fn from(model: Model) -> Self {
    let request = |producer: &ModelProducer| producer.requested.then_some((producer.sent + 1, producer.acknowledged));
    let model = Observation {
      current: request(&model.current),
      other: request(&model.other).filter(|_| model.met),
      delivery: model.consumer.held.then_some(model.consumer.received),
    };
    Self { model, runtime: None }
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  action: String,
  model: Observation,
  actual: Observation,
}

impl PartialEq for Snapshot {
  fn eq(&self, other: &Self) -> bool {
    let (model, runtime) =
      if self.runtime.is_some() { (&other.model, &self.runtime) } else { (&self.model, &other.runtime) };
    runtime.as_ref().is_some_and(|session| session.borrow_mut().matches(model))
  }
}

enum Event {
  Request(usize, RequestNext<u64>),
  Delivery(Delivery<u64>),
}

fn forward<M: Send + 'static>(events: Sender<Event>, wrap: impl Fn(M) -> Event + Send + Sync + 'static) -> Behavior<M> {
  Behaviors::receive_message(move |message| {
    events.send(wrap(message)).expect("the replay reads every event");
    Behaviors::same()
  })
}

struct Session {
  kit: ActorTestKit,
  consumer: ActorRef<ConsumerController<u64>>,
  producers: [ActorRef<ProducerController<u64>>; 2],
  events: Receiver<Event>,
  /// Lets the actors run while the replay waits; it receives nothing.
  idle: TestProbe<()>,
  /// Index of the producer of the last delivery.
  current: usize,
  requests: [Option<RequestNext<u64>>; 2],
  delivery: Option<Delivery<u64>>,
  action: String,
  divergence: Mismatch,
}

type Mismatch = Rc<RefCell<Option<Divergence>>>;

impl fmt::Debug for Session {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Session")
      .field("action", &self.action)
      .field("observed", &self.observation())
      .finish_non_exhaustive()
  }
}

impl Session {
  fn start(divergence: Mismatch) -> Self {
    // The model runs no timer. On a real clock the consumer repeats its Request after 2 s idle.
    let (kit, _) = ManualClock::kit("DeliveryProducerChangeReplay");
    let (sender, events) = channel();
    let consumer = kit.spawn(ConsumerController::with_window(4));
    let deliveries = kit.spawn(forward(sender.clone(), Event::Delivery));
    consumer.tell(ConsumerController::start(deliveries));
    let producers = [0, 1].map(|index| {
      let producer = kit.spawn(ProducerController::create(format!("p-{}", index + 1)));
      let requests = kit.spawn(forward(sender.clone(), move |request| Event::Request(index, request)));
      producer.tell(ProducerController::start(requests));
      producer
    });
    consumer.tell(ConsumerController::register_to_producer_controller(producers[0].clone()));
    let idle = kit.create_test_probe();
    let mut session = Self {
      kit,
      consumer,
      producers,
      events,
      idle,
      current: 0,
      requests: [None, None],
      delivery: None,
      action: "init".into(),
      divergence,
    };
    let requested = Observation { current: Some((1, 0)), ..Observation::default() };
    assert!(session.reaches(&requested), "the first producer is asked for a message");
    session.send(0);
    session
  }

  fn apply(&mut self, action: &str) -> Result {
    action.clone_into(&mut self.action);
    let other = 1 - self.current;
    match action {
      | "send" => self.send(self.current),
      | "sendOther" => self.send(other),
      | "confirm" => self.delivery.take().expect("confirm requires a delivery").confirm_to.tell(Confirmed),
      | "connect" => {
        self.consumer.tell(ConsumerController::register_to_producer_controller(self.producers[other].clone()));
      },
      | "attach" => self.producers[other].tell(ProducerController::register_consumer(self.consumer.clone())),
      | action => return Err(io::Error::other(format!("unknown delivery action {action}")).into()),
    }
    Ok(())
  }

  fn send(&mut self, index: usize) {
    let request = self.requests[index].take().expect("send requires demand");
    request.send_next_to.tell(payload(index, request.current_seq_nr));
  }

  fn matches(&mut self, model: &Observation) -> bool {
    self.reaches(model);
    self.idle.expect_no_message();
    self.drain();
    let actual = self.observation();
    if actual != *model {
      let divergence = Divergence { action: self.action.clone(), model: model.clone(), actual: actual.clone() };
      self.divergence.borrow_mut().get_or_insert(divergence);
    }
    actual == *model
  }

  /// Runs the actors until they reach the expected state or time is up.
  fn reaches(&mut self, expected: &Observation) -> bool {
    let settings = self.kit.test_kit_settings();
    let deadline = Instant::now() + settings.dilated(Duration::from_secs(3));
    self.drain();
    while self.observation() != *expected && Instant::now() < deadline {
      self.idle.expect_no_message_within(settings.dilated(Duration::from_millis(5)));
      self.drain();
    }
    self.observation() == *expected
  }

  fn drain(&mut self) {
    while let Ok(event) = self.events.try_recv() {
      self.observe(event);
    }
  }

  fn observe(&mut self, event: Event) {
    match event {
      | Event::Request(index, request) => {
        assert!(self.requests[index].is_none(), "RequestNext before the previous one is answered");
        self.requests[index] = Some(request);
      },
      | Event::Delivery(delivery) => {
        assert!(self.delivery.is_none(), "a delivery before the previous one is confirmed");
        self.current = usize::from(delivery.producer_id == "p-2");
        assert_eq!(delivery.message, payload(self.current, delivery.seq_nr), "payload of the delivered sequence");
        self.delivery = Some(delivery);
      },
    }
  }

  fn observation(&self) -> Observation {
    let request = |index: usize| {
      let request = self.requests[index].as_ref()?;
      Some((request.current_seq_nr, request.confirmed_seq_nr))
    };
    Observation {
      current: request(self.current),
      other: request(1 - self.current),
      delivery: self.delivery.as_ref().map(|delivery| delivery.seq_nr),
    }
  }
}

fn payload(index: usize, seq_nr: u64) -> u64 {
  (index as u64 + 1) * 1000 + seq_nr
}

impl Drop for Session {
  fn drop(&mut self) {
    self.kit.shutdown_test_kit();
  }
}

#[derive(Default)]
struct Replay {
  session: Option<Rc<RefCell<Session>>>,
  divergence: Mismatch,
}

impl ReplayDriver for Replay {
  type State = Snapshot;

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "init" {
      self.session = Some(Rc::new(RefCell::new(Session::start(Rc::clone(&self.divergence)))));
      return Ok(());
    }
    self.session.as_ref().expect("init is the first action").borrow_mut().apply(step.action_taken())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replay {
  type State = Snapshot;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Snapshot {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(Self { model: Observation::default(), runtime: driver.session.clone() })
  }
}

fn run_mbt(test_name: &str, spec: &str, seed: &str, steps: usize, driver: Replay) -> Result {
  let gen_config = RunConfig {
    spec: spec.to_owned(),
    main: None,
    init: None,
    step: None,
    max_samples: Some(1),
    max_steps: Some(steps),
    seed: seed.to_owned(),
  };
  let config = Config { test_name: test_name.to_owned(), gen_config };
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    return ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver);
  }
  run_test(driver, config)
}

fn assert_rejects_mutants(
  mutant_name: &str,
  spec: &str,
  from: &str,
  to: &str,
  seed: &str,
  steps: usize,
  driver: Replay,
) -> Result {
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    let entry_id = format!("typed_delivery_producer_change_impl/mutant/{mutant_name}");
    return ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver);
  }
  let source = fs::read_to_string(spec).expect("read the producer change model");
  assert_eq!(source.matches(from).count(), 1, "the mutation names one place in {spec}");
  let dir = tempfile::tempdir().expect("isolate the producer change mutant");
  let path = dir.path().join("typed_delivery_producer_change.qnt");
  // The trace of a broken model runs on, so that the replay is what rejects it.
  let mutant = source.replace(from, to).replace("    assert(invariant),\n", "");
  fs::write(&path, mutant).expect("write the producer change mutant");
  run_mbt("typed_delivery_producer_change_mutant", path.to_str().expect("UTF-8 mutant path"), seed, steps, driver)
}

fn assert_mutant_diverges(mutant_name: &str, from: &str, to: &str, seed: &str, steps: usize, expected: Divergence) {
  let driver = Replay::default();
  let divergence = Rc::clone(&driver.divergence);
  let error = assert_rejects_mutants(mutant_name, SPEC, from, to, seed, steps, driver)
    .expect_err("the replay rejects the mutant");
  let detail = format!("{error:#}");
  assert!(
    detail.contains("State invariant failed") || detail.contains("state invariant failed"),
    "{} state divergence: {detail}",
    expected.action
  );
  assert_eq!(divergence.take(), Some(expected), "the replay names the diverging step");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn producer_change_matches_quint() {
  for seed in ["0x2", "0x7"] {
    run_mbt("typed_delivery_producer_change", SPEC, seed, 20, Replay::default())
      .expect("producer changes follow the trace");
  }
}

// ConsumerControllerImpl.scala L564-592: the producer that sent the delivery in flight
// receives its confirmation, also after the consumer registered to another one.
#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_confirmation_lost_while_registering() {
  assert_mutant_diverges(
    "confirmation_lost_while_registering",
    "if (n == consumer.first or extend)",
    "if (not(consumer.registering) and (n == consumer.first or extend))",
    "0xd",
    3,
    Divergence {
      action: "send".into(),
      model: Observation { current: Some((3, 0)), other: Some((1, 0)), delivery: None },
      actual: Observation { current: Some((3, 1)), other: Some((1, 0)), delivery: None },
    },
  );
}

// ConsumerControllerImpl.scala L296-307: while registering, the stashed messages of
// the previous producer are discarded.
#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_stash_kept_while_registering() {
  assert_mutant_diverges(
    "stash_kept_while_registering",
    "if (consumer.upto > n and not(consumer.registering))",
    "if (consumer.upto > n)",
    "0x23",
    3,
    Divergence {
      action: "confirm".into(),
      model: Observation { current: Some((3, 0)), other: Some((1, 0)), delivery: Some(2) },
      actual: Observation { current: Some((3, 0)), other: Some((1, 0)), delivery: None },
    },
  );
}

// ProducerControllerImpl.scala L696-711: a producer that is connected again resends
// its unconfirmed messages.
#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_reconnection_without_resend() {
  assert_mutant_diverges(
    "reconnection_without_resend",
    "val unconfirmed = other.sent > other.confirmed",
    "val unconfirmed = false",
    "0x1b",
    6,
    Divergence {
      action: "attach".into(),
      model: Observation { current: Some((2, 0)), other: Some((3, 0)), delivery: None },
      actual: Observation { current: Some((3, 0)), other: Some((2, 0)), delivery: Some(2) },
    },
  );
}

// ConsumerControllerImpl.scala L609-613: the stash is drained in arrival order, so a
// producer attached later waits for the messages stashed before its first one.
#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_switch_before_the_stash_is_drained() {
  assert_mutant_diverges(
    "switch_before_the_stash_is_drained",
    "if (consumer.upto > n and not(consumer.registering))",
    "if (consumer.upto > n and not(consumer.registering) and not(consumer.waiting))",
    "0x7",
    4,
    Divergence {
      action: "confirm".into(),
      model: Observation { current: Some((2, 0)), other: Some((3, 0)), delivery: Some(1) },
      actual: Observation { current: Some((3, 0)), other: None, delivery: Some(2) },
    },
  );
}
