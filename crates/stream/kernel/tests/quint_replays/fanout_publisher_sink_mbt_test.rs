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

//! Replays `specs/interface/fanout_publisher_sink_contract.qnt` on `Sink::as_fanout_publisher` in a running graph,
//! between a sender and two subscribers that do only what the spec says.

use std::{
  sync::{Arc, Mutex, MutexGuard},
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, SubscriptionTimeoutAttribute, SubscriptionTimeoutMode},
  boundary::{Publisher, Subscriber, Subscription},
  dsl::{Sink, Source},
  error::{AbruptTerminationError, NormalShutdownError, SpecViolationError, StreamError, SubscriptionTimeoutError},
  graph_ops::GraphFragment,
  shape::Outlet,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/fanout_publisher_sink_contract.qnt";
const CAUSE: &str = "the sender failed";
const TIMEOUT_MILLIS: u64 = 5_000;

const RUNS: &[(&str, usize)] = &[
  ("everySubscriberGetsTheElementTest", 7),
  ("aSubscriberThatLeftGetsNothingTest", 7),
  ("anElementWaitsForTheRequestTest", 5),
  ("theSlowestHoldsTheFastestBackTest", 11),
  ("aSubscriberJoinsAtTheOldestElementTest", 8),
  ("aDrainedPublisherShutsDownNormallyTest", 6),
  ("aSubscriberJoinsTheRestTest", 9),
  ("theLastToLeaveCancelsTest", 6),
  ("aFailureReachesEveryoneTest", 5),
  ("aRequestOfNothingEndsOnlyItsSubscriberTest", 7),
  ("anUnusedPublisherTimesOutTest", 3),
  ("aWarningKeepsThePublisherTest", 5),
  ("aUsedPublisherDoesNotTimeOutTest", 5),
  ("anEmptyPublisherCompletesTest", 4),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugTheSlowestHoldsNobodyBack",
    run: "theSlowestHoldsTheFastestBackTest",
    edits: &[("MAX_BUFFER - (s.written - oldest(s))\n", "MAX_BUFFER\n")],
    violates: ("theBufferHasRoomForWhatIsWanted", "senderGives"),
    diverges: r#"theSlowestHoldsTheFastestBackTest step 6 SenderGives.first: expected {"got":3,"last":3,"phase":{"tag":"Reading"}}, got {"got":2,"last":2,"phase":{"tag":"Reading"}}"#,
  },
  Mutant {
    name: "BugNobodyAsksAfterALeave",
    run: "theSlowestHoldsTheFastestBackTest",
    edits: &[("if (hasReader(left)) moreWanted(left)", "if (hasReader(left)) left")],
    violates: ("theStageWantsWhatIsMissing", "requestNothing"),
    diverges: r#"theSlowestHoldsTheFastestBackTest step 10 Leave.first: expected {"got":3,"last":3,"phase":{"tag":"Reading"}}, got {"got":4,"last":4,"phase":{"tag":"Reading"}}"#,
  },
  Mutant {
    name: "BugALateSubscriberMissesTheRest",
    run: "aSubscriberJoinsTheRestTest",
    edits: &[(
      "Draining => withCursor(withSeen(s, who, { ...seen, phase: Reading }), who, { at: oldest(s)",
      "Draining => withCursor(withSeen(s, who, { ...seen, phase: Reading }), who, { at: s.written",
    )],
    violates: ("whoStaysToTheEndHasSomethingToRead", "subscribe"),
    diverges: r#"aSubscriberJoinsTheRestTest step 7 Request.first: expected {"got":0,"last":0,"phase":{"tag":"GotCompletion"}}, got {"got":1,"last":1,"phase":{"tag":"GotCompletion"}}"#,
  },
  Mutant {
    name: "BugCompletionWaitsForARequest",
    run: "aDrainedPublisherShutsDownNormallyTest",
    edits: &[(
      "if (reads(s, who) and cursorOf(s, who).at == s.written) withSeen",
      "if (cursorOf(s, who).demand > 0 and reads(s, who) and cursorOf(s, who).at == s.written) withSeen",
    )],
    violates: ("whoStaysToTheEndHasSomethingToRead", "senderFinishes"),
    diverges: r#"aDrainedPublisherShutsDownNormallyTest step 4 SenderFinishes.first: expected {"got":1,"last":1,"phase":{"tag":"Reading"}}, got {"got":1,"last":1,"phase":{"tag":"GotCompletion"}}"#,
  },
  Mutant {
    name: "BugCompletionPassesTheElements",
    run: "everySubscriberGetsTheElementTest",
    edits: &[
      ("if (reads(s, who) and cursorOf(s, who).at == s.written)", "if (reads(s, who))"),
      // The second subscriber has completed then, and cannot ask.
      ("\n    .then(request(Second, 3)).expect(state.second.last == 1 and state.second.phase == GotCompletion and invariant)", ""),
    ],
    violates: ("aCompletedSubscriberHasEverything", "request"),
    diverges: r#"everySubscriberGetsTheElementTest step 5 SenderFinishes.second: expected {"got":0,"last":0,"phase":{"tag":"GotCompletion"}}, got {"got":0,"last":0,"phase":{"tag":"Reading"}}"#,
  },
  Mutant {
    name: "BugTheLastToLeaveKeepsTheSender",
    run: "theLastToLeaveCancelsTest",
    edits: &[("else senderCancelled({ ...left, publisher: ClosedByLeaving })", "else { ...left, publisher: ClosedByLeaving }")],
    violates: ("theLastToLeaveCancelsTheSender", "requestNothing"),
    diverges: "theLastToLeaveCancelsTest step 4 Leave.asked: expected true, got false",
  },
  Mutant {
    name: "BugAFailureSparesASubscriber",
    run: "aFailureReachesEveryoneTest",
    edits: &[("...failedReader(failedReader(s, First), Second)", "...failedReader(s, Second)")],
    violates: ("aFailureReachesEverySubscriber", "senderFails"),
    diverges: r#"aFailureReachesEveryoneTest step 3 SenderFails.first: expected {"got":0,"last":0,"phase":{"tag":"Reading"}}, got {"got":0,"last":0,"phase":{"tag":"GotFailure"}}"#,
  },
  Mutant {
    name: "BugAUsedPublisherTimesOut",
    run: "aUsedPublisherDoesNotTimeOutTest",
    edits: &[
      ("and not(s.everSubscribed) and not(s.warns)", "and not(s.warns)"),
      // The sender has been cancelled then, and cannot give.
      (".then(waitLong).then(request(First, 1)).then(senderGives)\n", ".then(waitLong)\n"),
    ],
    violates: ("onlyAnUnusedPublisherTimesOut", "waitLong"),
    diverges: "aUsedPublisherDoesNotTimeOutTest step 2 WaitLong.asked: expected false, got true",
  },
  Mutant {
    name: "BugAWarningEndsThePublisher",
    run: "aWarningKeepsThePublisherTest",
    edits: &[
      ("and not(s.everSubscribed) and not(s.warns)", "and not(s.everSubscribed)"),
      // The publisher has shut down then, and its subscriber cannot ask.
      (".then(waitLong).then(subscribe(First)).then(request(First, 1)).then(senderGives)", ".then(waitLong)"),
    ],
    violates: ("onlyAnUnusedPublisherTimesOut", "waitLong"),
    diverges: "aWarningKeepsThePublisherTest step 1 WaitLong.asked: expected false, got true",
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Who {
  First,
  Second,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Sender {
  Sending,
  Finished,
  Broke,
  Cancelled,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Phase {
  #[default]
  Absent,
  Reading,
  GotCompletion,
  GotFailure,
  GotShutdown,
  GotTimeout,
  GotRefusal,
  Gone,
}

/// What one subscriber has seen.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  phase: Phase,
  got: usize,
  last: u32,
}

/// The part of the state of the spec that the sender and the subscribers see.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Sights {
  sender: Sender,
  asked: bool,
  first: Seen,
  second: Seen,
}

/// A subscriber that only notes what it gets.
#[derive(Default)]
struct Reader {
  seen: Mutex<Seen>,
  subscription: Mutex<Option<Arc<dyn Subscription>>>,
}

impl Reader {
  fn seen(&self) -> MutexGuard<'_, Seen> {
    self.seen.lock().expect("seen")
  }

  fn end(&self, phase: Phase) {
    let mut seen = self.seen();
    assert_eq!(seen.phase, Phase::Reading, "a subscriber gets one end, behind its subscription");
    seen.phase = phase;
  }

  fn subscription(&self) -> Arc<dyn Subscription> {
    self.subscription.lock().expect("subscription").clone().expect("on_subscribe came first")
  }
}

impl Subscriber<u32> for Reader {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    *self.subscription.lock().expect("subscription") = Some(subscription);
    self.seen().phase = Phase::Reading;
    Ok(())
  }

  fn on_next(&self, element: u32) -> Result<(), StreamError> {
    let mut seen = self.seen();
    assert!(seen.got == 0 || element == seen.last + 1, "{element} follows {}", seen.last);
    seen.got += 1;
    seen.last = element;
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    if error.downcast_ref::<AbruptTerminationError>().is_some() {
      // The test is over, and its system stops.
      return Ok(());
    }
    self.end(if error.downcast_ref::<NormalShutdownError>().is_some() {
      Phase::GotShutdown
    } else if error.downcast_ref::<SubscriptionTimeoutError>().is_some() {
      Phase::GotTimeout
    } else if error.downcast_ref::<SpecViolationError>().is_some() {
      Phase::GotRefusal
    } else {
      assert_eq!(error.to_string(), CAUSE);
      Phase::GotFailure
    });
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.end(Phase::GotCompletion);
    Ok(())
  }
}

struct Bench {
  system: RestingSystem,
  sender: PortUser,
  /// How the sender has ended by itself.
  sender_end: Option<Sender>,
  given: u32,
  publisher: Option<Arc<dyn Publisher<u32>>>,
  first: Arc<Reader>,
  second: Arc<Reader>,
}

impl Bench {
  fn new(system: RestingSystem) -> Self {
    Self {
      system,
      sender: PortUser::default(),
      sender_end: None,
      given: 0,
      publisher: None,
      first: Arc::default(),
      second: Arc::default(),
    }
  }

  fn begin(&mut self, warns: bool) {
    let mode = if warns { SubscriptionTimeoutMode::Warn } else { SubscriptionTimeoutMode::Cancel };
    let attributes = Attributes::input_buffer(1, 2)
      .expect("sizes")
      .and_attribute(SubscriptionTimeoutAttribute::new(mode, TIMEOUT_MILLIS));
    let sent = self.sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0));
    let source = Source::from_graph(GraphFragment::from_stage(sent));
    let sink = Sink::as_fanout_publisher().add_attributes(attributes);
    self.publisher = Some(source.run_with(&sink, &self.system.materializer).expect("a running graph"));
  }

  fn reader(&mut self, who: Who) -> &mut Arc<Reader> {
    match who {
      | Who::First => &mut self.first,
      | Who::Second => &mut self.second,
    }
  }

  fn finish(&mut self, end: Sender, act: Act) {
    self.sender_end = Some(end);
    self.sender.act(act);
  }

  fn apply(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "Begin" => self.begin(pick(step, "warns")),
      | "Subscribe" => {
        let reader = Arc::new(Reader::default());
        *self.reader(pick(step, "who")) = reader.clone();
        self.publisher.as_ref().expect("a publisher").subscribe(reader).expect("subscribe");
      },
      | "Request" => {
        let subscription = self.reader(pick(step, "who")).subscription();
        subscription.request(pick(step, "elements")).expect("request");
      },
      | "RequestNothing" => self.reader(pick(step, "who")).subscription().request(0).expect("request"),
      | "Leave" => {
        let reader = self.reader(pick(step, "who"));
        reader.end(Phase::Gone);
        reader.subscription().cancel().expect("cancel");
      },
      | "SenderGives" => {
        self.given += 1;
        self.sender.act(Act::Give(self.given));
      },
      | "SenderFinishes" => self.finish(Sender::Finished, Act::Complete),
      | "SenderFails" => self.finish(Sender::Broke, Act::Fail(StreamError::from_message(CAUSE))),
      | "WaitLong" => self.system.advance(Duration::from_millis(TIMEOUT_MILLIS)),
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
  }

  fn sights(&self) -> Sights {
    let sight = self.sender.sight();
    let sender = match (self.sender_end, sight.output_end) {
      | (Some(end), _) => end,
      | (None, None) => Sender::Sending,
      | (None, Some(_)) => Sender::Cancelled,
    };
    Sights {
      sender,
      asked: sender == Sender::Sending && sight.asked,
      first: *self.first.seen(),
      second: *self.second.seen(),
    }
  }
}

struct Published {
  threads: bool,
  bench: Bench,
}

impl Published {
  fn on_this_thread() -> Self {
    Self { threads: false, bench: Bench::new(RestingSystem::on_this_thread()) }
  }

  fn on_threads() -> Self {
    Self { threads: true, bench: Bench::new(RestingSystem::on_threads()) }
  }
}

impl ReplayDriver for Published {
  type State = Sights;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    self.bench.apply(step);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.sights())
  }
}

impl Driver for Published {
  type State = Sights;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Published> for Sights {
  fn from_driver(driver: &Published) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Published {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    assert_eq!(self.bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fanout_publisher_sink_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Published::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fanout_publisher_sink_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Published::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fanout_publisher_sink_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Published::on_this_thread);
}
