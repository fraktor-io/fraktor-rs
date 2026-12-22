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
  fs, io,
  rc::Rc,
  sync::mpsc::{channel, Receiver, Sender},
  time::{Duration, Instant},
};

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  delivery::{Confirmed, ConsumerController, Delivery, ProducerController, RequestNext},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

const SPEC: &str = "../typed/specs/typed_delivery_producer_change.qnt";

/// What the actors around the controllers see after one step.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Observation {
  /// Sequence and confirmation of the unanswered request of each producer.
  requests: [Option<(u64, u64)>; 2],
  /// Producer and sequence of the delivery in flight.
  delivery: Option<(u64, u64)>,
}

#[derive(Debug, Deserialize)]
struct ModelProducer {
  sent: u64,
  requested: bool,
  acknowledged: u64,
}

#[derive(Debug, Deserialize)]
struct ModelConsumer {
  producer: u64,
  received: u64,
  held: bool,
}

#[derive(Debug, Deserialize)]
struct Model {
  producer1: ModelProducer,
  producer2: ModelProducer,
  consumer: ModelConsumer,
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
    let consumer = &model.consumer;
    let model = Observation {
      requests: [request(&model.producer1), request(&model.producer2)],
      delivery: consumer.held.then_some((consumer.producer, consumer.received)),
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
    let (model, session) = match (&self.runtime, &other.runtime) {
      | (Some(session), None) => (&other.model, session),
      | (None, Some(session)) => (&self.model, session),
      | _ => unreachable!("one side is the model and the other the runtime"),
    };
    session.borrow_mut().matches(model)
  }
}

#[derive(Debug)]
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
  requests: [Option<RequestNext<u64>>; 2],
  delivery: Option<Delivery<u64>>,
  action: String,
  divergence: Mismatch,
}

type Mismatch = Rc<RefCell<Option<Divergence>>>;

impl std::fmt::Debug for Session {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.debug_struct("Session")
      .field("action", &self.action)
      .field("observed", &self.observation())
      .finish_non_exhaustive()
  }
}

impl Session {
  fn start(divergence: Mismatch) -> Self {
    let kit = ActorTestKit::new("DeliveryProducerChangeReplay");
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
    Self { kit, consumer, producers, events, requests: [None, None], delivery: None, action: "init".into(), divergence }
  }

  fn apply(&mut self, action: &str) -> Result {
    action.clone_into(&mut self.action);
    match action {
      | "send1" => self.send(0),
      | "send2" => self.send(1),
      | "confirm" => self.delivery.take().expect("confirm requires a delivery").confirm_to.tell(Confirmed),
      | "connect1" => self.connect(0),
      | "connect2" => self.connect(1),
      | "attach1" => self.attach(0),
      | "attach2" => self.attach(1),
      | action => return Err(io::Error::other(format!("unknown delivery action {action}")).into()),
    }
    Ok(())
  }

  fn send(&mut self, index: usize) {
    let request = self.requests[index].take().expect("send requires demand");
    request.send_next_to.tell(payload(index, request.current_seq_nr));
  }

  fn connect(&self, index: usize) {
    self.consumer.tell(ConsumerController::register_to_producer_controller(self.producers[index].clone()));
  }

  fn attach(&self, index: usize) {
    self.producers[index].tell(ProducerController::register_consumer(self.consumer.clone()));
  }

  /// Waits until the actors reach the model's state and stay there.
  fn matches(&mut self, model: &Observation) -> bool {
    let settings = self.kit.test_kit_settings();
    let deadline = Instant::now() + settings.dilated(Duration::from_secs(3));
    while self.observation() != *model {
      let Ok(event) = self.events.recv_timeout(deadline.saturating_duration_since(Instant::now())) else {
        break;
      };
      self.observe(event);
    }
    while let Ok(event) = self.events.recv_timeout(settings.expect_no_message_default_timeout()) {
      self.observe(event);
    }
    let actual = self.observation();
    if actual != *model {
      let divergence = Divergence { action: self.action.clone(), model: model.clone(), actual: actual.clone() };
      self.divergence.borrow_mut().get_or_insert(divergence);
    }
    actual == *model
  }

  fn observe(&mut self, event: Event) {
    match event {
      | Event::Request(index, request) => {
        assert!(self.requests[index].is_none(), "RequestNext before the previous one is answered");
        self.requests[index] = Some(request);
      },
      | Event::Delivery(delivery) => {
        assert!(self.delivery.is_none(), "a delivery before the previous one is confirmed");
        self.delivery = Some(delivery);
      },
    }
  }

  fn observation(&self) -> Observation {
    let request = |request: &RequestNext<u64>| (request.current_seq_nr, request.confirmed_seq_nr);
    Observation {
      requests: [self.requests[0].as_ref().map(request), self.requests[1].as_ref().map(request)],
      delivery: self.delivery.as_ref().map(|delivery| {
        let index = usize::from(delivery.producer_id == "p-2");
        assert_eq!(delivery.message, payload(index, delivery.seq_nr), "payload of the delivered sequence");
        (index as u64 + 1, delivery.seq_nr)
      }),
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

impl Driver for Replay {
  type State = Snapshot;

  fn step(&mut self, step: &Step) -> Result {
    if step.action_taken == "init" {
      self.session = Some(Rc::new(RefCell::new(Session::start(Rc::clone(&self.divergence)))));
      return Ok(());
    }
    self.session.as_ref().expect("init is the first action").borrow_mut().apply(&step.action_taken)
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
  run_test(driver, Config { test_name: test_name.to_owned(), gen_config })
}

fn assert_mutant_diverges(from: &str, to: &str, seed: &str, steps: usize, expected: Divergence) {
  let source = fs::read_to_string(SPEC).expect("read the producer change model");
  assert_eq!(source.matches(from).count(), 1, "the mutation names one place in {SPEC}");
  let dir = tempfile::tempdir().expect("isolate the producer change mutant");
  let path = dir.path().join("typed_delivery_producer_change.qnt");
  fs::write(&path, source.replace(from, to)).expect("write the producer change mutant");
  let driver = Replay::default();
  let divergence = Rc::clone(&driver.divergence);
  let path = path.to_str().expect("UTF-8 mutant path");
  let error = run_mbt("typed_delivery_producer_change_mutant", path, seed, steps, driver)
    .expect_err("the replay rejects the mutant");
  assert_eq!(error.to_string(), "State invariant failed", "{} state divergence", expected.action);
  assert_eq!(divergence.take(), Some(expected), "the replay names the diverging step");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn producer_change_matches_quint() {
  for seed in ["0x1", "0x4"] {
    run_mbt("typed_delivery_producer_change", SPEC, seed, 20, Replay::default())
      .expect("producer changes follow the trace");
  }
}

// ConsumerControllerImpl.scala L564-592: the delivery in flight is confirmed to the
// producer that sent it, never to the one the consumer registers to.
#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_confirmation_to_the_other_producer() {
  assert_mutant_diverges(
    "request(counted, c.producer, n, window)",
    "request(counted, 3 - c.producer, n, window)",
    "0xb",
    4,
    Divergence {
      action: "confirm".into(),
      model: Observation { requests: [Some((2, 1)), Some((2, 0))], delivery: Some((1, 1)) },
      actual: Observation { requests: [Some((2, 0)), Some((2, 0))], delivery: Some((1, 1)) },
    },
  );
}

// ConsumerControllerImpl.scala L296-307: while registering, the stashed messages of
// the previous producer are discarded.
#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_stash_kept_while_registering() {
  assert_mutant_diverges(
    "if (c.registering == 0 and c.upto > n)",
    "if (c.upto > n)",
    "0xb",
    8,
    Divergence {
      action: "confirm".into(),
      model: Observation { requests: [Some((3, 0)), Some((2, 0))], delivery: Some((1, 2)) },
      actual: Observation { requests: [Some((3, 0)), Some((2, 0))], delivery: None },
    },
  );
}

// ProducerControllerImpl.scala L696-711: a producer that is connected again resends
// its unconfirmed messages.
#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_reconnection_without_resend() {
  assert_mutant_diverges(
    "if (p.sent > p.confirmed) arrive(registered, i, first, true) else registered",
    "registered",
    "0x5",
    10,
    Divergence {
      action: "connect1".into(),
      model: Observation { requests: [Some((4, 1)), Some((2, 0))], delivery: None },
      actual: Observation { requests: [Some((4, 1)), Some((2, 0))], delivery: Some((1, 3)) },
    },
  );
}

// ConsumerControllerImpl.scala L609-613: the stash is drained in arrival order, so a
// producer attached later waits for the messages stashed before its first one.
#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_switch_before_the_stash_is_drained() {
  assert_mutant_diverges(
    "if (c.registering == 0 and c.upto > n)",
    "if (c.registering == 0 and c.next == 0 and c.upto > n)",
    "0xc",
    6,
    Divergence {
      action: "confirm".into(),
      model: Observation { requests: [Some((3, 0)), Some((2, 0))], delivery: Some((2, 1)) },
      actual: Observation { requests: [Some((3, 0)), None], delivery: Some((1, 2)) },
    },
  );
}
