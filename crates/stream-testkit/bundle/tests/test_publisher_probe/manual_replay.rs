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

//! Replays `test_publisher_boundary.qnt` on a manual [`TestPublisher`] and a manual
//! [`TestSubscriber`] that are connected directly (#1267).
//!
//! The walks are read first and then run on probes of their own. When the test of a pair ends, each
//! probe must still have exactly the signals that the spec has left in it.

use std::{
  any::Any,
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  panic::{catch_unwind, AssertUnwindSafe},
  rc::Rc,
  result,
  sync::Arc,
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  boundary::{Publisher, Subscription},
  error::StreamError,
};
use fraktor_stream_testkit::testkit::{PublisherEvent, SubscriberEvent, TestPublisher, TestSubscriber};
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::Result;
use serde::{Deserialize, Deserializer};

use crate::test_publisher_probe::mbt_support_test::{run_mbt, QuintRun};

const SPEC: &str = "specs/boundary/test_publisher_boundary.qnt";

/// The wait of `expect_event_within`. The probe dilates it.
const WAIT: Duration = Duration::from_millis(10);

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Signal {
  Subscribe,
  RequestMore(i64),
  CancelSubscription,
  OnSubscribe,
  OnNext(i32),
  OnComplete,
  OnError,
}

impl Signal {
  fn shown(self) -> String {
    match self {
      | Self::RequestMore(n) => format!("RequestMore({n})"),
      | Self::OnNext(element) => format!("OnNext({element})"),
      | other => format!("{other:?}"),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Verdict {
  NotAsked,
  Accepted(Signal),
  Rejected(Signal),
  TimedOut,
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct Arrived {
  signal: Signal,
}

#[derive(Clone, Debug, Deserialize)]
struct Probe {
  waiting: Vec<Arrived>,
}

impl Probe {
  fn shown(&self) -> String {
    listed(self.waiting.iter().map(|arrived| arrived.signal.shown()))
  }
}

fn listed(signals: impl Iterator<Item = String>) -> String {
  format!("[{}]", signals.collect::<Vec<_>>().join(", "))
}

/// What the spec has after a step.
#[derive(Clone, Debug, Deserialize)]
struct Expected {
  publisher: Probe,
  subscriber: Probe,
  verdict: Verdict,
}

/// One step of a walk, with the state that the spec has after it.
#[derive(Clone, Debug)]
struct Taken {
  action: String,
  amount: Option<i64>,
  element: Option<i32>,
  expected: Option<Expected>,
}

impl Taken {
  const fn expected(&self) -> &Expected {
    self.expected.as_ref().expect("the spec has a state after each step")
  }
}

/// Both probes, the subscription that the test took, and what the last call gave to it.
struct PairTest {
  publisher: Arc<TestPublisher<i32>>,
  subscriber: Arc<TestSubscriber<i32>>,
  subscription: Option<Arc<dyn Subscription>>,
  error: StreamError,
  verdict: String,
}

impl PairTest {
  fn new() -> Self {
    let publisher = TestPublisher::<i32>::manual_probe();
    let subscriber = TestSubscriber::<i32>::manual_probe();
    publisher.subscribe(subscriber.clone()).expect("subscribe");
    Self {
      publisher,
      subscriber,
      subscription: None,
      error: StreamError::from_message("boom"),
      verdict: Verdict::NotAsked.shown(),
    }
  }

  /// Performs the step. A broken action makes the call whose rule it breaks.
  fn perform(&mut self, taken: &Taken) {
    self.verdict = match taken.action.as_str() {
      | "init" | "openNextPair" => Verdict::NotAsked.shown(),
      | "publisherExpectSubscription" | "mutantAcceptRequest" => verdict_of(|| {
        self.publisher.expect_subscription();
        Signal::Subscribe.shown()
      }),
      | "publisherExpectEvent" | "mutantOvertake" => {
        verdict_of(|| publisher_signal(self.publisher.expect_event()).shown())
      },
      | "subscriberExpectSubscription" => {
        let subscriber = self.subscriber.clone();
        verdict_of(|| self.keep(SubscriberEvent::OnSubscribe(subscriber.expect_subscription())))
      },
      | "subscriberExpectEvent" => {
        let subscriber = self.subscriber.clone();
        verdict_of(|| self.keep(subscriber.expect_event()))
      },
      | "subscriberExpectEventWithin" | "mutantLoseCompletion" => {
        let subscriber = self.subscriber.clone();
        verdict_of(|| self.keep(subscriber.expect_event_within(WAIT)))
      },
      | signal => {
        self.signal(signal, taken);
        Verdict::NotAsked.shown()
      },
    };
  }

  /// Sends a signal from one probe to the other.
  fn signal(&self, action: &str, taken: &Taken) {
    let subscription = || self.subscription.as_ref().expect("the spec signals only with a subscription");
    match action {
      | "request" => subscription().request(taken.amount.expect("`request` picks an amount")).expect("request"),
      | "cancel" => subscription().cancel().expect("cancel"),
      | "sendNext" => self.publisher.send_next(taken.element.expect("`sendNext` picks an element")),
      | "sendComplete" | "mutantReorderCompletion" => self.publisher.send_complete(),
      | "sendError" => self.publisher.send_error(self.error.clone()),
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  /// Keeps the subscription of an event, and names the event as the spec does.
  fn keep(&mut self, event: SubscriberEvent<i32>) -> String {
    let shown = self.shown(&event);
    if let SubscriberEvent::OnSubscribe(subscription) = event {
      self.subscription = Some(subscription);
    }
    shown
  }

  /// An error counts as the one of the spec only if it is the instance that the publisher sent.
  fn shown(&self, event: &SubscriberEvent<i32>) -> String {
    let signal = match event {
      | SubscriberEvent::OnSubscribe(_) => Signal::OnSubscribe,
      | SubscriberEvent::OnNext(element) => Signal::OnNext(*element),
      | SubscriberEvent::OnComplete => Signal::OnComplete,
      | SubscriberEvent::OnError(error) if error.same_instance(&self.error) => Signal::OnError,
      | SubscriberEvent::OnError(error) => return format!("OnError with another cause: {error}"),
    };
    signal.shown()
  }

  /// Compares the signals that the probes still have with those of the spec. This takes them.
  fn difference_at_rest(&self, spec: &Expected) -> Option<String> {
    let publisher = self.publisher.receive_within(Duration::ZERO);
    let subscriber = self.subscriber.receive_within(Duration::ZERO);
    let probes = [
      ("publisher", spec.publisher.shown(), listed(publisher.into_iter().map(|event| publisher_signal(event).shown()))),
      ("subscriber", spec.subscriber.shown(), listed(subscriber.iter().map(|event| self.shown(event)))),
    ];
    let differs = probes.into_iter().filter(|(_, expected, left)| expected != left);
    let differences: Vec<_> =
      differs.map(|(probe, expected, left)| format!("{probe} waiting: expected {expected}, got {left}")).collect();
    (!differences.is_empty()).then(|| differences.join("; "))
  }
}

const fn publisher_signal(event: PublisherEvent) -> Signal {
  match event {
    | PublisherEvent::Subscribe => Signal::Subscribe,
    | PublisherEvent::RequestMore(n) => Signal::RequestMore(n),
    | PublisherEvent::CancelSubscription => Signal::CancelSubscription,
  }
}

impl Verdict {
  /// The verdict as the test sees it. The subscriber probe does not name the signal that it rejects.
  fn shown(self) -> String {
    match self {
      | Self::Rejected(Signal::OnSubscribe | Signal::OnNext(_) | Signal::OnComplete | Signal::OnError) => {
        String::from("Rejected by the subscriber probe")
      },
      | Self::Accepted(signal) => format!("Accepted({})", signal.shown()),
      | Self::Rejected(signal) => format!("Rejected({})", signal.shown()),
      | Self::NotAsked => String::from("NotAsked"),
      | Self::TimedOut => String::from("TimedOut"),
    }
  }
}

fn verdict_of(call: impl FnOnce() -> String) -> String {
  match catch_unwind(AssertUnwindSafe(call)) {
    | Ok(signal) => format!("Accepted({signal})"),
    | Err(payload) => failed_verdict(&panic_message(payload.as_ref())),
  }
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
  let text = payload.downcast_ref::<String>().cloned();
  text.or_else(|| payload.downcast_ref::<&str>().map(ToString::to_string)).expect("an assertion has a message")
}

/// The verdict that the message of a failed assertion stands for.
fn failed_verdict(message: &str) -> String {
  if message.starts_with("timeout (") {
    return Verdict::TimedOut.shown();
  }
  if message == "expected OnSubscribe event" {
    return String::from("Rejected by the subscriber probe");
  }
  let event = message.strip_prefix("expected Subscribe, got ");
  format!("Rejected({})", event.unwrap_or_else(|| panic!("unexpected probe assertion: {message}")))
}

/// Where a walk first departs from the spec: the step, its action, and the value that differs.
type Divergence = (usize, String, String);

fn first_divergence(walk: &[Taken]) -> Option<Divergence> {
  let mut test = PairTest::new();
  for (step, taken) in walk.iter().enumerate() {
    if taken.action == "openNextPair" {
      if let Some(difference) = test.difference_at_rest(walk[step - 1].expected()) {
        return Some((step, String::from("rest"), difference));
      }
      test = PairTest::new();
    }
    test.perform(taken);
    let expected = taken.expected().verdict.shown();
    if expected != test.verdict {
      let difference = format!("verdict: expected {expected}, got {}", test.verdict);
      return Some((step, taken.action.clone(), difference));
    }
    // No call has seen the broken order yet, so the probes show the signals that wait in them.
    if taken.action == "mutantReorderCompletion" {
      let difference = test.difference_at_rest(taken.expected());
      return difference.map(|difference| (step, taken.action.clone(), difference));
    }
  }
  let rest = test.difference_at_rest(walk.last().expect("a walk has steps").expected());
  rest.map(|difference| (walk.len(), String::from("rest"), difference))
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
    taken.expected.clone_from(&spec.expected);
    true
  }
}

impl ReplayDriver for Recorder {
  type State = Recorded;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let taken = Taken {
      action: step.action_taken().to_owned(),
      amount: step.nondet_pick("amount").map(|amount| i64::deserialize(amount.clone())).transpose()?,
      element: step.nondet_pick("element").map(|element| i32::deserialize(element.clone())).transpose()?,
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
    Ok(Recorded { expected: None, walks: Some(self.walks.clone()) })
  }
}

/// The walks that take the steps of the action `step` of the spec. `entry` is their ITF cache entry.
fn walks(step: &str, entry: &str) -> Vec<Vec<Taken>> {
  let walks = Walks::default();
  let recorder = || Recorder { walks: walks.clone() };
  let outcome = run_mbt(SPEC, &QuintRun { entry, step, seed: "0x1267", max_samples: 60, max_steps: 12 }, recorder);
  outcome.unwrap_or_else(|error| panic!("the walks of `{step}` cannot be read: {error:#}"));
  walks.take()
}

/// Runs the walks on real probes. Returns the first divergence of each walk that has one, as the
/// action with the value that differs, and the steps where it occurred.
fn replay(walks: &[Vec<Taken>]) -> BTreeMap<(String, String), BTreeSet<usize>> {
  let mut divergences: BTreeMap<_, BTreeSet<usize>> = BTreeMap::new();
  for (step, action, difference) in walks.iter().filter_map(|walk| first_divergence(walk)) {
    divergences.entry((action, difference)).or_default().insert(step);
  }
  divergences
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn manual_probes_match_quint_spec() {
  let walks = walks("step", "test_publisher_boundary/init");
  let divergences = replay(&walks);
  assert!(divergences.is_empty(), "the probes diverge at {divergences:?}");
  let actions: BTreeSet<&str> = walks.iter().flatten().map(|taken| taken.action.as_str()).collect();
  let expected = [
    "init",
    "publisherExpectSubscription",
    "publisherExpectEvent",
    "subscriberExpectSubscription",
    "subscriberExpectEvent",
    "subscriberExpectEventWithin",
    "request",
    "cancel",
    "sendNext",
    "sendComplete",
    "sendError",
    "openNextPair",
  ];
  assert_eq!(actions, expected.into(), "the walks take every action");
  let verdicts: BTreeSet<String> = walks.iter().flatten().map(|taken| taken.expected().verdict.shown()).collect();
  let expected = [
    "NotAsked",
    "Accepted(Subscribe)",
    "Accepted(RequestMore(1))",
    "Accepted(RequestMore(10))",
    "Accepted(CancelSubscription)",
    "Accepted(OnSubscribe)",
    "Accepted(OnNext(1))",
    "Accepted(OnNext(2))",
    "Accepted(OnComplete)",
    "Accepted(OnError)",
    "Rejected(RequestMore(1))",
    "Rejected(RequestMore(10))",
    "Rejected(CancelSubscription)",
    "Rejected by the subscriber probe",
    "TimedOut",
  ];
  assert_eq!(verdicts, expected.map(String::from).into(), "the walks reach every verdict");
}

/// Each broken rule must part from the probes at its own action, and only in the value that it breaks.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn manual_probes_reject_each_mutant() {
  let mutants: [(&str, &[&str], usize); 4] = [
    (
      "mutantOvertake",
      &[
        "verdict: expected Accepted(CancelSubscription), got Accepted(RequestMore(1))",
        "verdict: expected Accepted(CancelSubscription), got Accepted(RequestMore(10))",
        "verdict: expected Accepted(CancelSubscription), got Accepted(Subscribe)",
      ],
      3,
    ),
    ("mutantLoseCompletion", &["verdict: expected TimedOut, got Accepted(OnComplete)"], 4),
    (
      "mutantReorderCompletion",
      &[
        "subscriber waiting: expected [OnComplete, OnNext(1)], got [OnNext(1), OnComplete]",
        "subscriber waiting: expected [OnComplete, OnNext(2)], got [OnNext(2), OnComplete]",
      ],
      4,
    ),
    (
      "mutantAcceptRequest",
      &[
        "verdict: expected Accepted(RequestMore(1)), got Rejected(RequestMore(1))",
        "verdict: expected Accepted(RequestMore(10)), got Rejected(RequestMore(10))",
      ],
      4,
    ),
  ];
  for (mutant, differences, first_step) in mutants {
    let step = format!("{mutant}Step");
    let divergences = replay(&walks(&step, &format!("test_publisher_boundary/{step}")));
    let places: Vec<_> = divergences.keys().cloned().collect();
    let expected: Vec<_> = differences.iter().map(|&difference| (mutant.to_owned(), difference.to_owned())).collect();
    assert_eq!(places, expected, "`{mutant}` must diverge at its own action in this value alone");
    let first = divergences.values().flatten().min();
    assert_eq!(first, Some(&first_step), "`{mutant}` must first diverge at step {first_step}");
  }
}
