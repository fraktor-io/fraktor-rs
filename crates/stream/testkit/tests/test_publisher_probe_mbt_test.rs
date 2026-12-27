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

//! Replays `test_publisher_probe_contract.qnt` on [`TestPublisher`] (#677).
//!
//! Each probe has a subscriber that signals through the subscription it got. A call that finds no
//! event takes the whole default timeout, so the walks of a replay are read first and then run at the
//! same time, each on a thread and with probes of its own.

extern crate fraktor_actor;

use std::{
  any::Any,
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  panic::{catch_unwind, AssertUnwindSafe},
  rc::Rc,
  result,
  sync::Arc,
  thread,
};

use fraktor_stream_kernel::kernel::boundary::{Publisher, Subscription};
use fraktor_stream_testkit::testkit::{PublisherEvent, TestPublisher, TestSubscriber};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

const SPEC: &str = "specs/interface/test_publisher_probe_contract.qnt";
const SAMPLES: usize = 100;
const STEPS: usize = 8;
const SEED: &str = "0x677";

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum PubEvent {
  Subscribe,
  RequestMore(i64),
  CancelSubscription,
}

impl PubEvent {
  /// The event of the probe, as its assertions print it.
  fn shown(self) -> String {
    let event = match self {
      | Self::Subscribe => PublisherEvent::Subscribe,
      | Self::RequestMore(n) => PublisherEvent::RequestMore(n),
      | Self::CancelSubscription => PublisherEvent::CancelSubscription,
    };
    format!("{event:?}")
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum EventCase {
  #[serde(rename = "SubscribeCase")]
  Subscribe,
  #[serde(rename = "RequestMoreCase")]
  RequestMore,
  #[serde(rename = "CancelSubscriptionCase")]
  CancelSubscription,
}

impl EventCase {
  /// A partial function that is defined for the events of this case and returns the event.
  const fn apply(self, event: &PublisherEvent) -> Option<PublisherEvent> {
    match (self, event) {
      | (Self::Subscribe, PublisherEvent::Subscribe)
      | (Self::RequestMore, PublisherEvent::RequestMore(_))
      | (Self::CancelSubscription, PublisherEvent::CancelSubscription) => Some(*event),
      | _ => None,
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Verdict {
  NotAsked,
  Accepted(PubEvent),
  Rejected(PubEvent),
  TimedOut,
}

impl Verdict {
  fn shown(self) -> String {
    match self {
      | Self::NotAsked => String::from("NotAsked"),
      | Self::Accepted(event) => format!("Accepted({})", event.shown()),
      | Self::Rejected(event) => format!("Rejected({})", event.shown()),
      | Self::TimedOut => String::from("TimedOut"),
    }
  }
}

/// What the test of a probe sees. The spec also has the events that the test has not taken yet.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Expected {
  verdict: Verdict,
  pending_request: i64,
}

/// One step of a walk, with the state that the spec has after it.
#[derive(Clone, Debug)]
struct Taken {
  action: String,
  amount: Option<i64>,
  wanted: Option<EventCase>,
  expected: Option<Expected>,
}

/// A probe, its subscriber, and what the last call gave to the test.
struct ProbeTest {
  probe: Arc<TestPublisher<i32>>,
  subscription: Arc<dyn Subscription>,
  verdict: String,
}

impl ProbeTest {
  fn new() -> Self {
    let probe = TestPublisher::<i32>::probe();
    let subscriber = TestSubscriber::<i32>::manual_probe();
    probe.subscribe(subscriber.clone()).expect("subscribe");
    let subscription = subscriber.expect_subscription();
    Self { probe, subscription, verdict: String::from("NotAsked") }
  }

  /// Performs the step. A broken action makes the call whose rule it breaks.
  fn perform(&mut self, taken: &Taken) {
    match taken.action.as_str() {
      | "init" | "openNextProbe" => *self = Self::new(),
      | "request" => self.subscription.request(taken.amount.expect("`request` picks an amount")).expect("request"),
      | "cancel" => self.subscription.cancel().expect("cancel"),
      | "expectEventPF" => self.expect_event_pf(taken.wanted.expect("`expectEventPF` picks a case")),
      | "mutantAcceptUnmatched" => self.expect_event_pf(EventCase::Subscribe),
      | "expectRequest" | "mutantForgetDemand" => {
        self.call(|probe| PublisherEvent::RequestMore(probe.expect_request()));
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn expect_event_pf(&mut self, wanted: EventCase) {
    self.call(|probe| probe.expect_event_pf(|event| wanted.apply(event)));
  }

  fn call(&mut self, call: impl FnOnce(&TestPublisher<i32>) -> PublisherEvent) {
    self.verdict = match catch_unwind(AssertUnwindSafe(|| call(&self.probe))) {
      | Ok(event) => format!("Accepted({event:?})"),
      | Err(payload) => failed_verdict(&panic_message(payload.as_ref())),
    };
  }

  /// Names each value that differs, with the one of the spec and the one of the probe.
  fn differences(&self, expected: Expected) -> Vec<String> {
    let fields = [
      ("verdict", expected.verdict.shown(), self.verdict.clone()),
      ("pendingRequest", expected.pending_request.to_string(), self.probe.pending_request().to_string()),
    ];
    let differs = fields.into_iter().filter(|(_, expected, actual)| expected != actual);
    differs.map(|(field, expected, actual)| format!("{field}: expected {expected}, got {actual}")).collect()
  }
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
  let text = payload.downcast_ref::<String>().cloned();
  text.or_else(|| payload.downcast_ref::<&str>().map(ToString::to_string)).expect("an assertion has a message")
}

/// The verdict that the message of a failed assertion stands for.
fn failed_verdict(message: &str) -> String {
  if message.starts_with("timeout (") {
    return String::from("TimedOut");
  }
  let (_, event) = message.rsplit_once(", got ").unwrap_or_else(|| panic!("unexpected probe assertion: {message}"));
  format!("Rejected({event})")
}

/// Where a walk first departs from the spec: the step, its action, and the values that differ.
type Divergence = (usize, String, Vec<String>);

fn first_divergence(walk: &[Taken]) -> Option<Divergence> {
  let mut test = ProbeTest::new();
  walk.iter().enumerate().find_map(|(step, taken)| {
    test.perform(taken);
    let differences = test.differences(taken.expected.expect("the spec has a state after each step"));
    (!differences.is_empty()).then(|| (step, taken.action.clone(), differences))
  })
}

type Walks = Rc<RefCell<Vec<Vec<Taken>>>>;

/// Records the steps of each walk.
struct Recorder {
  walks: Walks,
}

/// The state after a step. The side of the recorder has the walks and no state.
#[derive(Debug)]
struct Recorded {
  expected: Option<Expected>,
  walks: Option<Walks>,
}

impl<'de> Deserialize<'de> for Recorded {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    #[derive(Deserialize)]
    struct Variables {
      state: Expected,
    }
    Variables::deserialize(deserializer).map(|variables| Self { expected: Some(variables.state), walks: None })
  }
}

impl PartialEq for Recorded {
  /// Records the state of the spec for the last step. The probes are compared with it afterwards.
  fn eq(&self, other: &Self) -> bool {
    let (spec, recorder) = if self.walks.is_none() { (self, other) } else { (other, self) };
    let mut walks = recorder.walks.as_ref().expect("one side is the recorder").borrow_mut();
    let taken = walks.last_mut().and_then(|walk| walk.last_mut()).expect("a step comes before its state");
    taken.expected = spec.expected;
    true
  }
}

impl ReplayDriver for Recorder {
  type State = Recorded;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let taken = Taken {
      action: step.action_taken().to_owned(),
      amount: step.nondet_pick("amount").map(|amount| i64::deserialize(amount.clone())).transpose()?,
      wanted: step.nondet_pick("wanted").map(|wanted| EventCase::deserialize(wanted.clone())).transpose()?,
      expected: None,
    };
    let mut walks = self.walks.borrow_mut();
    if taken.action == "init" {
      walks.push(Vec::new());
    }
    walks.last_mut().expect("a walk starts with `init`").push(taken);
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Recorder {
  type State = Recorded;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Recorder> for Recorded {
  fn from_driver(recorder: &Recorder) -> Result<Self> {
    Ok(Self { expected: None, walks: Some(recorder.walks.clone()) })
  }
}

/// The walks that take the steps of the action `step` of the spec.
fn walks(step: &str) -> Vec<Vec<Taken>> {
  let walks = Walks::default();
  let recorder = Recorder { walks: walks.clone() };
  let config = Config {
    test_name: format!("test_publisher_probe_contract {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: None,
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let outcome = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, recorder)
  } else {
    run_test(recorder, config)
  };
  outcome.unwrap_or_else(|error| panic!("the walks of `{step}` cannot be read: {error:#}"));
  walks.take()
}

/// Runs the walks on real probes. Returns the first divergence of each walk that has one, as the
/// action with the values that differ, and the steps where it occurred.
fn replay(walks: &[Vec<Taken>]) -> BTreeMap<(String, Vec<String>), BTreeSet<usize>> {
  let mut divergences: BTreeMap<_, BTreeSet<usize>> = BTreeMap::new();
  thread::scope(|scope| {
    let running: Vec<_> = walks.iter().map(|walk| scope.spawn(|| first_divergence(walk))).collect();
    for walk in running {
      if let Some((step, action, differences)) = walk.join().expect("the walk runs to its end") {
        divergences.entry((action, differences)).or_default().insert(step);
      }
    }
  });
  divergences
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn test_publisher_probe_matches_quint_spec() {
  let walks = walks("step");
  let divergences = replay(&walks);
  assert!(divergences.is_empty(), "the probe diverges at {divergences:?}");
  let actions: BTreeSet<&str> = walks.iter().flatten().map(|taken| taken.action.as_str()).collect();
  let expected = ["init", "request", "cancel", "expectEventPF", "expectRequest", "openNextProbe"];
  assert_eq!(actions, expected.into(), "the walks take every action");
  let verdicts: BTreeSet<String> =
    walks.iter().flatten().filter_map(|taken| Some(taken.expected?.verdict.shown())).collect();
  for verdict in ["Rejected(Subscribe)", "Rejected(RequestMore(1))", "Rejected(CancelSubscription)", "TimedOut"] {
    assert!(verdicts.contains(verdict), "the walks reach the verdict `{verdict}`, not only {verdicts:?}");
  }
}

/// Each broken rule must part from the probe at its own action, and only in the value that it breaks.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn test_publisher_probe_rejects_each_mutant() {
  let mutants = [
    // A partial function for `Subscribe` meets `RequestMore`, after the subscription and the request.
    (
      "mutantAcceptUnmatched",
      [
        "verdict: expected Accepted(RequestMore(1)), got Rejected(RequestMore(1))",
        "verdict: expected Accepted(RequestMore(10)), got Rejected(RequestMore(10))",
      ],
      3,
    ),
    // `expectRequest` takes the subscription itself, so the request alone comes before it.
    ("mutantForgetDemand", ["pendingRequest: expected 0, got 1", "pendingRequest: expected 0, got 10"], 2),
  ];
  let walks = mutants.map(|(mutant, ..)| walks(&format!("{mutant}Step")));
  let replays = thread::scope(|scope| {
    walks.each_ref().map(|walks| scope.spawn(|| replay(walks))).map(|replay| replay.join().expect("the replay ends"))
  });
  for ((mutant, differences, first_step), divergences) in mutants.into_iter().zip(replays) {
    let places: Vec<_> = divergences.keys().cloned().collect();
    let expected = differences.map(|difference| (mutant.to_owned(), vec![difference.to_owned()]));
    assert_eq!(places, expected, "`{mutant}` must diverge at its own action in this value alone");
    let first = divergences.values().flatten().min();
    assert_eq!(first, Some(&first_step), "`{mutant}` must first diverge at step {first_step}");
  }
}
