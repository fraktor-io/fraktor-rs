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

//! Replays `typed_delivery_ask.qnt` against live controllers: asked messages are
//! acknowledged and replied to, also after one consumer replacement, and a
//! message without demand fails the producer controller.

use std::{cell::RefCell, collections::BTreeSet, fs, io, mem, path::Path, rc::Rc};

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  delivery::{Confirmed, ConsumerController, Delivery, MessageWithConfirmation, ProducerController, RequestNext},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

use super::reliable_delivery_retry_test::ManualClock;

const SPEC: &str = "../typed/specs/impl/typed_delivery_ask_impl.qnt";
const WINDOW: u32 = 5;
const HALF: u64 = 2;

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Observation {
  requested: u64,
  acknowledged: u64,
  delivered: u64,
  replied: BTreeSet<u64>,
  failed: bool,
}

#[derive(Debug, Deserialize)]
#[serde(from = "Observation")]
struct Snapshot {
  state: Observation,
  runtime: Option<(String, Mismatch)>,
}

type Mismatch = Rc<RefCell<Option<Divergence>>>;

impl From<Observation> for Snapshot {
  fn from(state: Observation) -> Self {
    Self { state, runtime: None }
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  action: String,
  model_replied: Vec<u64>,
  actual_replied: Vec<u64>,
  same_delivery: bool,
  same_demand: bool,
  same_failure: bool,
}

impl PartialEq for Snapshot {
  fn eq(&self, other: &Self) -> bool {
    if self.state == other.state {
      return true;
    }
    let (model, actual) = if self.runtime.is_some() { (other, self) } else { (self, other) };
    if let Some((action, mismatch)) = &actual.runtime {
      mismatch.borrow_mut().get_or_insert(Divergence {
        action: action.clone(),
        model_replied: model.state.replied.iter().copied().collect(),
        actual_replied: actual.state.replied.iter().copied().collect(),
        same_delivery: model.state.delivered == actual.state.delivered,
        same_demand: model.state.requested == actual.state.requested
          && model.state.acknowledged == actual.state.acknowledged,
        same_failure: model.state.failed == actual.state.failed,
      });
    }
    false
  }
}

struct Session {
  kit: ActorTestKit,
  producer: ActorRef<ProducerController<u64>>,
  requests: TestProbe<RequestNext<u64>>,
  deliveries: TestProbe<Delivery<u64>>,
  replies: TestProbe<u64>,
  retired: Vec<TestProbe<Delivery<u64>>>,
  request: Option<RequestNext<u64>>,
  send_to: ActorRef<u64>,
  delivery: Option<Delivery<u64>>,
  sent: u64,
  acknowledged: u64,
  advertised: u64,
  first: u64,
  limit: u64,
  window: u64,
  asked: BTreeSet<u64>,
  replied: BTreeSet<u64>,
  failed: bool,
}

impl Session {
  fn register() -> Self {
    // The model runs no timer. On a real clock the consumer repeats its Request after 2 s idle.
    let (kit, _) = ManualClock::kit("DeliveryAskReplay");
    let requests = kit.create_test_probe::<RequestNext<u64>>();
    let deliveries = kit.create_test_probe::<Delivery<u64>>();
    let replies = kit.create_test_probe::<u64>();
    let producer = kit.spawn(ProducerController::create("mbt"));
    let consumer = kit.spawn(ConsumerController::with_window(WINDOW));
    consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));
    consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
    producer.tell(ProducerController::start(requests.actor_ref().clone()));
    let request = requests.receive_message();
    let send_to = request.send_next_to.clone();
    Self {
      kit,
      producer,
      requests,
      deliveries,
      replies,
      retired: Vec::new(),
      request: Some(request),
      send_to,
      delivery: None,
      sent: 0,
      acknowledged: 0,
      advertised: 0,
      first: 1,
      limit: 1,
      window: 0,
      asked: BTreeSet::new(),
      replied: BTreeSet::new(),
      failed: false,
    }
  }

  /// Applies the limit of a Request and tells whether the producer is asked again.
  fn raise(&mut self, through: u64) -> bool {
    let renewed = self.request.is_none() && through > self.limit && through > self.sent + 1;
    self.limit = self.limit.max(through);
    renewed
  }

  fn observe_renewal(&mut self, expected: bool) {
    if expected {
      let request = self.requests.receive_message();
      self.acknowledged = request.confirmed_seq_nr;
      self.request = Some(request);
    } else {
      self.requests.expect_no_message();
    }
  }

  fn observe_replies(&mut self) {
    let due = self.asked.iter().filter(|seq_nr| **seq_nr <= self.advertised && !self.replied.contains(seq_nr)).count();
    for _ in 0..due {
      self.replied.insert(self.replies.receive_message());
    }
    self.replies.expect_no_message();
  }

  fn send(&mut self, ack: bool) {
    let request = self.request.take().expect("send requires demand");
    self.sent += 1;
    let mut expected = self.sent < self.limit;
    if self.sent == 1 {
      self.window = u64::from(WINDOW);
      expected |= self.raise(self.window);
    }
    if ack {
      self.asked.insert(self.sent);
      let reply_to = self.replies.actor_ref().clone();
      request.ask_next_to.tell(MessageWithConfirmation { message: self.sent, reply_to });
    } else {
      request.send_next_to.tell(self.sent);
    }
    if self.delivery.is_none() {
      self.delivery = Some(self.deliveries.receive_message());
    } else {
      self.deliveries.expect_no_message();
    }
    self.observe_renewal(expected);
    self.observe_replies();
  }

  fn confirm(&mut self) {
    let delivery = self.delivery.take().expect("confirm requires delivery");
    delivery.confirm_to.tell(Confirmed);
    let n = delivery.seq_nr;
    let extend = self.window.checked_sub(n) == Some(HALF);
    if !self.failed && (n == self.first || extend || self.asked.contains(&n)) {
      self.advertised = self.advertised.max(n);
    }
    let mut expected = false;
    if extend {
      self.window += HALF;
      expected = !self.failed && self.raise(self.window);
    }
    if n < self.sent {
      self.delivery = Some(self.deliveries.receive_message());
    } else {
      self.deliveries.expect_no_message();
    }
    self.observe_renewal(expected);
    self.observe_replies();
  }

  fn overrun(&mut self) {
    self.send_to.tell(self.sent + 1);
    self.replies.expect_terminated(&self.producer);
    self.failed = true;
    self.deliveries.expect_no_message();
  }

  fn restart(&mut self) {
    self.delivery = None;
    self.first = self.advertised + 1;
    self.window = self.advertised + u64::from(WINDOW);
    let expected = self.raise(self.window);
    let deliveries = self.kit.create_test_probe::<Delivery<u64>>();
    let consumer = self.kit.spawn(ConsumerController::with_window(WINDOW));
    consumer.tell(ConsumerController::register_to_producer_controller(self.producer.clone()));
    consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
    let old_deliveries = mem::replace(&mut self.deliveries, deliveries);
    self.retired.push(old_deliveries);
    self.delivery = Some(self.deliveries.receive_message());
    self.observe_renewal(expected);
  }
}

impl Drop for Session {
  fn drop(&mut self) {
    self.kit.shutdown_test_kit();
  }
}

#[derive(Default)]
struct Replay {
  session: Option<Session>,
  action: String,
  mismatch: Mismatch,
}

impl ReplayDriver for Replay {
  type State = Snapshot;

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.action.clear();
    self.action.push_str(step.action_taken());
    match step.action_taken() {
      | "init" => self.session = Some(Session::register()),
      | "send" => self.session.as_mut().expect("init before send").send(false),
      | "ask" => self.session.as_mut().expect("init before ask").send(true),
      | "confirm" => self.session.as_mut().expect("init before confirm").confirm(),
      | "restart" => self.session.as_mut().expect("init before restart").restart(),
      | "overrun" => self.session.as_mut().expect("init before overrun").overrun(),
      | action => return Err(io::Error::other(format!("unknown delivery action {action}")).into()),
    }
    Ok(())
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
    let session = driver.session.as_ref().expect("initialized delivery controllers");
    let delivered = session.delivery.as_ref().map_or(0, |delivery| {
      assert_eq!(delivery.message, delivery.seq_nr, "payload of delivered sequence");
      delivery.seq_nr
    });
    let state = Observation {
      requested: session.request.as_ref().map_or(0, |request| request.current_seq_nr),
      acknowledged: session.acknowledged,
      delivered,
      replied: session.replied.clone(),
      failed: session.failed,
    };
    Ok(Self { state, runtime: Some((driver.action.clone(), Rc::clone(&driver.mismatch))) })
  }
}

fn run_mbt(test_name: &str, spec: &str, step: &str, seed: &str, steps: usize, driver: Replay) -> Result {
  let gen_config = RunConfig {
    spec: spec.to_owned(),
    main: None,
    init: None,
    step: Some(step.to_owned()),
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

#[expect(
  clippy::too_many_arguments,
  reason = "test helper forwards Quint replay parameters plus deterministic cache mutant name"
)]
fn assert_rejects_mutants(
  mutant_name: &str,
  spec: &str,
  step: &str,
  from: &str,
  to: &str,
  seed: &str,
  steps: usize,
  driver: Replay,
) -> Result {
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    let entry_id = format!("typed_delivery_ask_impl/mutant/{mutant_name}");
    return ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver);
  }
  let source = fs::read_to_string(spec).expect("read ask model");
  assert_eq!(source.matches(from).count(), 1, "the mutation names one place in {spec}");
  let dir = tempfile::tempdir().expect("isolate the ask mutant");
  let path = dir.path().join("typed_delivery_ask.qnt");
  fs::write(&path, source.replace(from, to)).expect("write ask mutant");
  run_mbt("typed_delivery_ask_mutant", path.to_str().expect("UTF-8 mutant path"), step, seed, steps, driver)
}

fn assert_mutant_diverges(
  mutant_name: &str,
  from: &str,
  to: &str,
  step: &str,
  seed: &str,
  steps: usize,
  expected: Divergence,
) {
  let driver = Replay::default();
  let mismatch = Rc::clone(&driver.mismatch);
  let error = assert_rejects_mutants(mutant_name, SPEC, step, from, to, seed, steps, driver)
    .expect_err("the replay rejects the mutant");
  let detail = format!("{error:#}");
  assert!(
    detail.contains("State invariant failed") || detail.contains("state invariant failed"),
    "{} state divergence: {detail}",
    expected.action
  );
  assert_eq!(mismatch.take(), Some(expected), "the replay names the diverging step");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn ask_matches_quint() {
  for (step, seed) in [("demandStep", "0x2d"), ("step", "0x59")] {
    run_mbt("typed_delivery_ask", SPEC, step, seed, 16, Replay::default()).expect("asked messages follow the trace");
  }
}

// ConsumerControllerImpl.scala L585-590: a confirmation that sends no Request
// sends Ack for an asked message, and the producer replies to it.
#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_unacknowledged_ask() {
  assert_mutant_diverges(
    "unacknowledged_ask",
    "val adv = if (not(failed) and (n == first or extend or acked))",
    "val adv = if (not(failed) and (n == first or extend))",
    "demandStep",
    "0x3",
    16,
    Divergence {
      action: "confirm".into(),
      model_replied: vec![1],
      actual_replied: vec![1, 2],
      same_delivery: true,
      same_demand: true,
      same_failure: true,
    },
  );
}

// ProducerControllerImpl.scala L535-541: the producer replies only after the
// consumer's confirmation reaches it, never when the message is sent.
#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_reply_before_confirmation() {
  assert_mutant_diverges(
    "reply_before_confirmation",
    "first' = first, asked' = if (ack) asked.union(Set(seq)) else asked, replied' = replied,",
    "first' = first, asked' = if (ack) asked.union(Set(seq)) else asked, replied' = if (ack) replied.union(Set(seq)) else replied,",
    "demandStep",
    "0x2",
    16,
    Divergence {
      action: "ask".into(),
      model_replied: vec![1],
      actual_replied: vec![],
      same_delivery: true,
      same_demand: true,
      same_failure: true,
    },
  );
}

// ProducerControllerImpl.scala L247 resends each unconfirmed message with its
// ack flag, so the replacement still acknowledges an asked message.
#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_resend_without_ack_flag() {
  assert_mutant_diverges(
    "resend_without_ack_flag",
    "      asked' = asked, replied' = replied, restarted' = true, failed' = failed,",
    "      asked' = asked.filter(s => s <= advertised), replied' = replied, restarted' = true, failed' = failed,",
    "demandStep",
    "0x28",
    16,
    Divergence {
      action: "confirm".into(),
      model_replied: vec![],
      actual_replied: vec![1],
      same_delivery: true,
      same_demand: true,
      same_failure: true,
    },
  );
}

// ConsumerControllerImpl.scala L575-576: half of the window is rounded down. A consumer that
// requests three more of a window of five asks the producer for a message that is not due.
#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_half_window_rounded_up() {
  assert_mutant_diverges(
    "half_window_rounded_up",
    "val w = if (extend) window + HALF else window",
    "val w = if (extend) window + WINDOW - HALF else window",
    "demandStep",
    "0x39",
    16,
    Divergence {
      action: "ask".into(),
      model_replied: vec![1, 3],
      actual_replied: vec![1, 3],
      same_delivery: true,
      same_demand: false,
      same_failure: true,
    },
  );
}

// ProducerControllerImpl.scala L449-455: a message without demand fails the
// producer controller, so its sender learns that the message is lost.
#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_message_dropped_without_demand() {
  assert_mutant_diverges(
    "message_dropped_without_demand",
    "failed' = true,",
    "failed' = failed,",
    "step",
    "0x59",
    16,
    Divergence {
      action: "overrun".into(),
      model_replied: vec![1, 2, 3],
      actual_replied: vec![1, 2, 3],
      same_delivery: true,
      same_demand: true,
      same_failure: false,
    },
  );
}
