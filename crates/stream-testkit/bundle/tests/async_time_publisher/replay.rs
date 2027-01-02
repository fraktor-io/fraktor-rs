// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Replays the walks of `async_time_publisher_contract.qnt` on real [`AsyncTimeProbe`]s (#4206).
//!
//! A walk runs on a probe from each constructor that its setup stands for. What a probe still has for its
//! test is seen only by taking it, so each step is looked at on a probe of its own that has taken the steps
//! before it. The clock of a probe moves only in its calls, so no wait takes real time.

use std::{
  any::Any,
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  ops::RangeInclusive,
  panic::{catch_unwind, AssertUnwindSafe},
  path::Path,
  rc::Rc,
  result,
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  async_time::timers::InitialDelayStage, dsl::Flow, error::StreamError, traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::async_time::{AsyncTimeChain, AsyncTimeProbe, AsyncTimeSignal};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::Result;
use serde::{Deserialize, Deserializer};

use crate::mbt_support_test::{run_mbt, QuintRun};

const SPEC: &str = "specs/interface/async_time_publisher_contract.qnt";
/// `BUFFER`, `LISTED` and `DELAY` of the contract.
const BUFFER: usize = 2;
const LISTED: RangeInclusive<i32> = 1..=2;
const DELAY: Duration = Duration::from_secs(2);

type Probe = AsyncTimeProbe<i32, i32>;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Setup {
  Alone,
  Delayed,
  BehindList,
}

impl Setup {
  /// The constructors that the setup stands for.
  fn constructors(self) -> Vec<fn() -> Probe> {
    fn plain(chain: AsyncTimeChain) -> AsyncTimeChain {
      chain
    }
    fn delayed(chain: AsyncTimeChain) -> AsyncTimeChain {
      chain.via(|id, i, o, registry| InitialDelayStage::new(DELAY).build_stage_logic(id, i, o, registry))
    }
    match self {
      | Self::Alone => vec![
        || Probe::manual_with_input_buffer(BUFFER, plain),
        || Probe::manual_with_start_delay(BUFFER, Duration::from_secs(1), plain),
        || Probe::manual_via(BUFFER, &Flow::<i32, i32, NotUsed>::from_function(|element| element)),
      ],
      | Self::Delayed => vec![|| Probe::manual_with_input_buffer(BUFFER, delayed)],
      | Self::BehindList => vec![|| Probe::from_elements_then_manual(LISTED.collect(), BUFFER, plain)],
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum End {
  #[serde(rename = "NoEnd")]
  Open,
  Completed,
  Failed,
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct Collection {
  elements: i32,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Verdict {
  Passed,
  Refused,
  TimedOut,
  Collected(Collection),
}

/// What the spec has after a step.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Expected {
  setup: Setup,
  clock: u64,
  signalled: bool,
  prefetch: bool,
  replenished: usize,
  cancel_queued: bool,
  pending: u64,
  arrived: i32,
  taken: i32,
  end: End,
  end_taken: bool,
  verdict: Verdict,
}

impl Expected {
  /// The signals that the publisher probe has not taken, in their order.
  fn publisher_signals(&self) -> Vec<String> {
    let requests = self.prefetch.then(|| String::from("RequestMore(2)")).into_iter();
    let requests = requests.chain((0..self.replenished).map(|_| String::from("RequestMore(1)")));
    requests.chain(self.cancel_queued.then(|| String::from("CancelSubscription"))).collect()
  }

  fn subscriber_signals(&self) -> Vec<String> {
    let end = match self.end {
      | End::Completed if !self.end_taken => Some("Complete"),
      | End::Failed if !self.end_taken => Some("Error"),
      | _ => None,
    };
    (self.taken + 1..=self.arrived).map(|n| format!("Next({n})")).chain(end.map(str::to_owned)).collect()
  }

  fn values(&self) -> Vec<Named> {
    let verdict = match self.verdict {
      | Verdict::Collected(Collection { elements }) => {
        collected(&(self.taken - elements + 1..=self.taken).collect::<Vec<_>>())
      },
      | other => format!("{other:?}"),
    };
    vec![
      ("verdict", verdict),
      ("clock", self.clock.to_string()),
      ("pending", self.pending.to_string()),
      ("room", (self.pending > 0 || self.prefetch || self.replenished > 0).to_string()),
      ("cancellation", self.signalled.to_string()),
      ("publisher", self.publisher_signals().join(" ")),
      ("subscriber", self.subscriber_signals().join(" ")),
    ]
  }
}

fn collected(elements: &[i32]) -> String {
  format!("Collected({elements:?})")
}

/// A value that the spec and a probe are compared in, in words.
type Named = (&'static str, String);

/// One step of a walk, with the state that the spec has after it.
#[derive(Clone, Debug)]
struct Taken {
  action: String,
  amount: Option<u64>,
  window: Option<u64>,
  max: Option<usize>,
  expected: Option<Expected>,
}

impl Taken {
  fn expected(&self) -> Expected {
    self.expected.expect("the spec has a state after each step")
  }
}

/// A probe with the element that its test sends next, and what the last call gave.
struct Scene {
  probe: Probe,
  started: Duration,
  next: i32,
  verdict: String,
}

impl Scene {
  fn new(setup: Setup, constructor: fn() -> Probe) -> Self {
    let probe = constructor();
    let next = if setup == Setup::BehindList { LISTED.end() + 1 } else { 1 };
    Self { started: probe.elapsed(), probe, next, verdict: String::from("Passed") }
  }

  /// Performs the step. A broken action makes the call whose rule it breaks.
  fn perform(&mut self, taken: &Taken) {
    let element = self.next;
    match taken.action.as_str() {
      | "init" => {},
      | "request" => self.call(|probe| {
        probe.request(taken.amount.expect("`request` picks an amount"));
      }),
      | "cancel" => self.call(|probe| {
        probe.cancel();
      }),
      | "sendNext" | "mutantRefuseAtOnce" => {
        self.call(|probe| {
          probe.send_next(element);
        });
        self.next += i32::from(self.verdict == "Passed");
      },
      | "sendComplete" | "mutantDropList" => self.call(|probe| {
        probe.send_complete();
      }),
      | "sendError" | "mutantHoldErrorBack" => {
        self.call(|probe| {
          probe.send_error(StreamError::from_message("boom"));
        });
      },
      | "expectRequest" | "mutantPeekRequest" => self.call(|probe| {
        probe.expect_request();
      }),
      | "expectCancellation" | "mutantPeekCancellation" | "mutantExpectAtOnce" => {
        self.call(|probe| {
          probe.expect_cancellation();
        });
      },
      | "receiveWithin" => self.receive_within(taken.window.expect("a window"), taken.max.expect("a number")),
      | "mutantStopAtEnd" => self.receive_within(3, 4),
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn receive_within(&mut self, window: u64, max: usize) {
    self.verdict = collected(&self.probe.receive_within(Duration::from_secs(window), max));
  }

  fn call(&mut self, call: impl FnOnce(&mut Probe)) {
    self.verdict = match catch_unwind(AssertUnwindSafe(|| call(&mut self.probe))) {
      | Ok(()) => String::from("Passed"),
      | Err(payload) => failed_verdict(payload.as_ref()),
    };
  }

  /// What the test sees, and then everything that it can still take. The probe is of no use afterwards.
  fn values(mut self, expected: &Expected) -> Vec<Named> {
    let mut values = vec![
      ("verdict", self.verdict.clone()),
      ("clock", (self.probe.elapsed() - self.started).as_secs().to_string()),
      ("pending", self.probe.upstream_requests().to_string()),
      ("room", self.probe.upstream_has_room().to_string()),
      ("cancellation", (self.probe.upstream_cancellation() == Some(None)).to_string()),
    ];
    let subscriber = self.subscriber_signals();
    // One call more would wait for the timer of the operator, which the spec has not fired yet.
    let publisher: Vec<_> = expected.publisher_signals().iter().map(|_| self.publisher_signal()).collect();
    values.extend([("publisher", publisher.join(" ")), ("subscriber", subscriber.join(" "))]);
    values
  }

  fn publisher_signal(&mut self) -> String {
    let pending = self.probe.upstream_requests();
    self.call(|probe| {
      probe.expect_request();
    });
    match self.verdict.as_str() {
      | "Passed" => format!("RequestMore({})", self.probe.upstream_requests() - pending),
      | "Refused" => String::from("CancelSubscription"),
      | other => other.to_owned(),
    }
  }

  fn subscriber_signals(&mut self) -> Vec<String> {
    let mut signals = Vec::new();
    while let Some(signal) = self.probe.next_signal_within(Duration::ZERO) {
      signals.push(match signal {
        | AsyncTimeSignal::Next(element) => format!("Next({element})"),
        | AsyncTimeSignal::Complete => String::from("Complete"),
        | AsyncTimeSignal::Error(_) => String::from("Error"),
      });
    }
    signals
  }
}

/// The verdict that the message of a failed assertion stands for.
fn failed_verdict(payload: &(dyn Any + Send)) -> String {
  let message = payload.downcast_ref::<String>().expect("an assertion has a message");
  match message.as_str() {
    | "expected: expecting request() signal but got unexpected message CancelSubscription" => String::from("Refused"),
    | timeout if timeout.starts_with("timeout (3s) during ") => String::from("TimedOut"),
    | other => panic!("unexpected probe assertion: {other}"),
  }
}

/// Where a walk first departs from the spec: its action, and the values that differ.
type Place = (String, Vec<String>);

fn first_divergence(walk: &[Taken], constructor: fn() -> Probe) -> Option<(usize, Place)> {
  walk.iter().enumerate().find_map(|(step, taken)| {
    let expected = taken.expected();
    let mut scene = Scene::new(expected.setup, constructor);
    walk[..=step].iter().for_each(|taken| scene.perform(taken));
    let pairs = expected.values().into_iter().zip(scene.values(&expected));
    let differs = pairs.filter(|(expected, actual)| expected != actual);
    let differences: Vec<_> =
      differs.map(|((name, expected), (_, actual))| format!("{name}: expected {expected}, got {actual}")).collect();
    (!differences.is_empty()).then(|| (step, (taken.action.clone(), differences)))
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
      amount: step.nondet_pick("amount").map(|amount| u64::deserialize(amount.clone())).transpose()?,
      window: step.nondet_pick("window").map(|window| u64::deserialize(window.clone())).transpose()?,
      max: step.nondet_pick("max").map(|max| usize::deserialize(max.clone())).transpose()?,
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

/// The walks that take the steps of the action `step` of the spec, from the ITF cache or from the Quint CLI.
fn walks(mode: ReplayMode, step: &str, entry: &str) -> Vec<Vec<Taken>> {
  let walks = Walks::default();
  let recorder = || Recorder { walks: walks.clone() };
  let run = QuintRun { entry, step, seed: "0x4206", max_samples: 60, max_steps: 10 };
  let outcome = match mode {
    | ReplayMode::Cache => ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), entry, recorder()),
    | ReplayMode::Live => run_mbt(SPEC, &run, recorder),
  };
  outcome.unwrap_or_else(|error| panic!("the walks of `{step}` cannot be read: {error:#}"));
  walks.take()
}

/// Runs the walks on real probes. Returns each place where one first diverges, with the steps where it did.
fn replay(walks: &[Vec<Taken>]) -> BTreeMap<Place, BTreeSet<usize>> {
  let mut divergences: BTreeMap<_, BTreeSet<usize>> = BTreeMap::new();
  for walk in walks {
    for constructor in walk[0].expected().setup.constructors() {
      if let Some((step, place)) = first_divergence(walk, constructor) {
        divergences.entry(place).or_default().insert(step);
      }
    }
  }
  divergences
}

fn assert_matches_the_spec(mode: ReplayMode) {
  let walks = walks(mode, "step", "async_time_publisher_contract/init");
  let divergences = replay(&walks);
  assert!(divergences.is_empty(), "the probes diverge at {divergences:?}");
  let seen: BTreeSet<_> = walks
    .iter()
    .flatten()
    .map(|taken| {
      let verdict = match taken.expected().verdict {
        | Verdict::Collected(_) => String::from("Collected"),
        | other => format!("{other:?}"),
      };
      format!("{} {verdict}", taken.action)
    })
    .collect();
  let every = [
    "cancel Passed",
    "expectCancellation Passed",
    "expectCancellation TimedOut",
    "expectRequest Passed",
    "expectRequest Refused",
    "expectRequest TimedOut",
    "init Passed",
    "receiveWithin Collected",
    "request Passed",
    "sendComplete Passed",
    "sendError Passed",
    "sendNext Passed",
    "sendNext Refused",
    "sendNext TimedOut",
  ];
  assert_eq!(seen, every.map(String::from).into(), "the walks reach every answer of every call");
  let setups: BTreeSet<_> = walks.iter().map(|walk| format!("{:?}", walk[0].expected().setup)).collect();
  assert_eq!(setups, ["Alone", "BehindList", "Delayed"].map(String::from).into(), "the walks take every setup");
}

/// The values in which the walks of each broken rule part from the probe. A wait that a broken rule leaves out
/// also leaves the timer of `initialDelay` alone, so the elements behind it are missing in some walks.
const MUTANTS: [(&str, &[&[&str]]); 7] = [
  ("mutantHoldErrorBack", &[&["subscriber"]]),
  ("mutantStopAtEnd", &[&["clock", "subscriber"], &["subscriber"]]),
  ("mutantDropList", &[&["subscriber"]]),
  ("mutantPeekRequest", &[&["pending", "publisher"]]),
  ("mutantRefuseAtOnce", &[&["clock"], &["clock", "subscriber"]]),
  ("mutantPeekCancellation", &[&["publisher"], &["room", "publisher"]]),
  ("mutantExpectAtOnce", &[&["clock"], &["clock", "subscriber"]]),
];

/// Each broken rule must part from the probe at its own action, and only in the values that it breaks.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (mutant, fields) in MUTANTS {
    let step = format!("{mutant}Step");
    let divergences = replay(&walks(mode, &step, &format!("async_time_publisher_contract/{step}")));
    let places: BTreeSet<(String, Vec<&str>)> = divergences
      .keys()
      .map(|(action, differences)| {
        let names = differences.iter().map(|difference| difference.split_once(": ").expect("a name").0);
        (action.clone(), names.collect())
      })
      .collect();
    let expected = fields.iter().map(|fields| (mutant.to_owned(), fields.to_vec())).collect();
    assert_eq!(places, expected, "`{mutant}` must diverge at its own action in these values: {divergences:?}");
  }
}

fn mode_from_env() -> ReplayMode {
  ReplayMode::from_env().expect("a valid FRAKTOR_MBT_MODE")
}

#[test]
fn async_time_publisher_matches_cached_walks() {
  assert_matches_the_spec(ReplayMode::Cache);
}

#[test]
fn async_time_publisher_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn async_time_publisher_matches_quint_spec() {
  assert_matches_the_spec(mode_from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn async_time_publisher_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_from_env());
}
