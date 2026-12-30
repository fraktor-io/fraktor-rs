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

//! Replays `specs/interface/with_context_throttle_contract.qnt` on the `throttle` operators of
//! `FlowWithContext` and `SourceWithContext`, in a running stream on a clock that the test moves.

use std::time::Duration;

use fraktor_actor_kernel::kernel::timing::token_bucket::TokenBucketError;
use fraktor_stream_domain::async_time::ThrottleRateError;
use fraktor_stream_kernel::kernel::{
  async_time::{
    throttle::{RateExceededError, ThrottleMode},
    FlowWithContext, SourceWithContext,
  },
  dsl::Flow,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  operator_bench::{Callback, CallbackFailed, Ending, OperatorBench, Sender},
};

const SPEC: &str = "specs/interface/with_context_throttle_contract.qnt";

/// The sender gives one number, `context * CONTEXT + element`.
const CONTEXT: u32 = 10;

const AUTOMATIC: i32 = -1;

const RUNS: &[(&str, usize)] = &[
  ("automaticBurstPassesAtOnceTest", 9),
  ("slowRateHasABurstOfOneTest", 6),
  ("slowRateHoldsTheSecondElementTest", 6),
  ("singleElementPerTickTest", 9),
  ("elementsWaitForTheirCostTest", 11),
  ("bucketPaysAPartTest", 8),
  ("pauseFillsTheBucketTest", 11),
  ("completionWaitsForTheHeldElementTest", 5),
  ("senderFailureDropsTheHeldElementTest", 5),
  ("enforcingFailsAboveTheRateTest", 8),
  ("costFailureStopsTest", 3),
  ("resumeKeepsTheBucketTest", 7),
  ("restartKeepsTheBucketTest", 6),
  ("negativeCostFailsUnderResumeTest", 3),
  ("zeroCostIsRefusedTest", 1),
  ("negativeRateIsRefusedTest", 1),
  ("zeroTimeIsRefusedTest", 1),
  ("rateAboveOnePerNanoIsRefusedTest", 1),
  ("negativeBurstIsRefusedInEnforcingTest", 1),
  ("negativeBurstFailsTheStartInShapingTest", 1),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugTakesARateAboveOnePerNano",
    run: "rateAboveOnePerNanoIsRefusedTest",
    edits: &[("if (figures.per < figures.cost)", "if (figures.per < 0)")],
    violates: ("onlyAValidRateStarts", "init"),
    diverges: r#"rateAboveOnePerNanoIsRefusedTest step 0 Start.beginning: expected {"tag":"Started"}, got {"tag":"RateRefused"}"#,
  },
  Mutant {
    name: "BugLosesTheContext",
    run: "slowRateHasABurstOfOneTest",
    edits: &[("context: s.given.length() }", "context: 0 }")],
    violates: ("pairsKeepOrderAndContext", "senderGives"),
    diverges: r#"slowRateHasABurstOfOneTest step 2 SenderGives.got: expected [{"context":0,"element":{"tag":"Light"}}], got [{"context":1,"element":{"tag":"Light"}}]"#,
  },
  Mutant {
    name: "BugCompletionDropsTheHeldElement",
    run: "completionWaitsForTheHeldElementTest",
    edits: &[("if (s.held == Nothing) ended(s, GotCompletion) else s", "ended(s, GotCompletion)")],
    violates: ("pairsKeepOrderAndContext", "senderCompletes"),
    diverges: r#"completionWaitsForTheHeldElementTest step 3 SenderCompletes.receiver: expected {"tag":"GotCompletion"}, got {"tag":"Receiving"}"#,
  },
  Mutant {
    name: "BugWaitsForOneTokenOnly",
    run: "elementsWaitForTheirCostTest",
    edits: &[("due: s.now + missing", "due: s.now + 1")],
    violates: ("rateIsKept", "senderGives"),
    diverges: r#"elementsWaitForTheirCostTest step 5 TimePasses.got: expected [{"context":1,"element":{"tag":"Free"}},{"context":2,"element":{"tag":"Heavy"}}], got [{"context":1,"element":{"tag":"Free"}}]"#,
  },
  Mutant {
    name: "BugKeepsTheTokensThatPaid",
    run: "bucketPaysAPartTest",
    edits: &[("{ ...s, tokens: 0, held:", "{ ...s, held:")],
    violates: ("rateIsKept", "senderGives"),
    diverges: r#"bucketPaysAPartTest step 6 SenderGives.got: expected [{"context":1,"element":{"tag":"Heavy"}},{"context":2,"element":{"tag":"Light"}}], got [{"context":1,"element":{"tag":"Heavy"}}]"#,
  },
  Mutant {
    name: "BugRestartFillsTheBucket",
    run: "restartKeepsTheBucketTest",
    edits: &[("| Restart => { ...s, asked: true }", "| Restart => { ...s, asked: true, tokens: capacityOf(s.settings) }")],
    violates: ("rateIsKept", "senderGives"),
    diverges: r#"restartKeepsTheBucketTest step 5 SenderGives.got: expected [{"context":1,"element":{"tag":"Light"}},{"context":3,"element":{"tag":"Light"}}], got [{"context":1,"element":{"tag":"Light"}}]"#,
  },
  Mutant {
    name: "BugBucketOverflows",
    run: "pauseFillsTheBucketTest",
    edits: &[("if (s.tokens < capacityOf(s.settings))", "if (s.tokens <= capacityOf(s.settings))")],
    violates: ("bucketDoesNotOverflow", "timePasses"),
    diverges: r#"pauseFillsTheBucketTest step 9 SenderGives.got: expected [{"context":1,"element":{"tag":"Light"}},{"context":2,"element":{"tag":"Light"}},{"context":3,"element":{"tag":"Light"}}], got [{"context":1,"element":{"tag":"Light"}},{"context":2,"element":{"tag":"Light"}}]"#,
  },
  Mutant {
    name: "BugShapingFails",
    run: "singleElementPerTickTest",
    edits: &[("if (s.settings.mode == Enforcing) ended", "if (true) ended"), ("\n      .then(timePasses).expect(state.got == [{ element: Light, context: 1 }] and invariant)\n      .then(timePasses).then(receiverAsks).then(senderGives(Light)).expect(state.got.length() == 1 and invariant)\n      .then(timePasses).expect(state.got.length() == 2 and invariant)\n      .then(senderCompletes).expect(state.receiver == GotCompletion and invariant)", "")],
    violates: ("modeDecidesAboutTheRate", "senderGives"),
    diverges: r#"singleElementPerTickTest step 2 SenderGives.receiver: expected {"tag":"GotRateExceeded"}, got {"tag":"Receiving"}"#,
  },
  Mutant {
    name: "BugEnforcingHoldsBack",
    run: "enforcingFailsAboveTheRateTest",
    edits: &[("if (s.settings.mode == Enforcing) ended", "if (false) ended")],
    violates: ("modeDecidesAboutTheRate", "senderGives"),
    diverges: r#"enforcingFailsAboveTheRateTest step 7 SenderGives.receiver: expected {"tag":"Receiving"}, got {"tag":"GotRateExceeded"}"#,
  },
  Mutant {
    name: "BugTimerFiresLate",
    run: "singleElementPerTickTest",
    edits: &[("if (s.now < waiting.due) s", "if (s.now <= waiting.due) s")],
    violates: ("nothingWaitsForTooLong", "timePasses"),
    diverges: r#"singleElementPerTickTest step 3 TimePasses.got: expected [], got [{"context":1,"element":{"tag":"Light"}}]"#,
  },
  Mutant {
    name: "BugStopGoesOn",
    run: "costFailureStopsTest",
    edits: &[("| Stop => ended(s, GotCostFailure)", "| Stop => { ...s, asked: true }")],
    violates: ("onlyStopFails", "senderGives"),
    diverges: "costFailureStopsTest step 2 SenderGives.asked: expected true, got false",
  },
  Mutant {
    name: "BugResumeFailsTheStream",
    run: "resumeKeepsTheBucketTest",
    edits: &[("| Resume => { ...s, asked: true }", "| Resume => ended(s, GotCostFailure)"), ("\n      .then(senderGives(Light)).expect(state.got == [{ element: Light, context: 1 }] and invariant)\n      .then(timePasses).expect(state.got[1] == { element: Light, context: 3 } and invariant)", "")],
    violates: ("onlyStopFails", "senderGives"),
    diverges: "resumeKeepsTheBucketTest step 4 SenderGives.asked: expected false, got true",
  },
  Mutant {
    name: "BugSupervisesANegativeCost",
    run: "negativeCostFailsUnderResumeTest",
    edits: &[("else if (cost < 0) ended(s, GotNegativeCost)", "else if (cost < 0) failed(s)")],
    violates: ("negativeCostFails", "senderGives"),
    diverges: "negativeCostFailsUnderResumeTest step 2 SenderGives.asked: expected true, got false",
  },
  Mutant {
    name: "BugFailureLosesTheDemand",
    run: "resumeKeepsTheBucketTest",
    edits: &[("| Resume => { ...s, asked: true }", "| Resume => s"), ("\n      .then(senderGives(Light)).expect(state.got == [{ element: Light, context: 1 }] and invariant)\n      .then(timePasses).expect(state.got[1] == { element: Light, context: 3 } and invariant)", "")],
    violates: ("demandReachesTheSender", "senderGives"),
    diverges: "resumeKeepsTheBucketTest step 4 SenderGives.asked: expected false, got true",
  },
];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Rate {
  Fast,
  Slow,
  ZeroCost,
  NegativeCost,
  ZeroTime,
  AboveOnePerNano,
}

impl Rate {
  const fn figures(self) -> (i32, Duration) {
    match self {
      | Self::Fast => (2, Duration::from_millis(100)),
      | Self::Slow => (1, Duration::from_millis(200)),
      | Self::ZeroCost => (0, Duration::from_millis(100)),
      | Self::NegativeCost => (-1, Duration::from_millis(100)),
      | Self::ZeroTime => (1, Duration::ZERO),
      | Self::AboveOnePerNano => (2, Duration::from_nanos(1)),
    }
  }

  /// The time between two tokens, a tick of the spec.
  fn tick(self) -> Duration {
    let (cost, per) = self.figures();
    per / u32::try_from(cost).expect("a rate that starts")
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Mode {
  Shaping,
  Enforcing,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Price {
  OneEach,
  ByElement,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Element {
  Free,
  Light,
  Heavy,
  Refund,
  Bad,
}

const ELEMENTS: [Element; 5] = [Element::Free, Element::Light, Element::Heavy, Element::Refund, Element::Bad];

impl Element {
  const fn from_number(number: u32) -> Self {
    ELEMENTS[number as usize]
  }

  const fn cost(self) -> Result<i32, CallbackFailed> {
    match self {
      | Self::Free => Ok(0),
      | Self::Light => Ok(1),
      | Self::Heavy => Ok(3),
      | Self::Refund => Ok(-1),
      | Self::Bad => Err(CallbackFailed),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Beginning {
  Started,
  CostRefused,
  TimeRefused,
  RateRefused,
  BurstRefused,
  BucketRefused,
}

impl From<ThrottleRateError> for Beginning {
  fn from(error: ThrottleRateError) -> Self {
    match error {
      | ThrottleRateError::CostMustBePositive => Self::CostRefused,
      | ThrottleRateError::PerMustBePositive => Self::TimeRefused,
      | ThrottleRateError::RateTooHigh => Self::RateRefused,
      | ThrottleRateError::NegativeBurstInEnforcingMode => Self::BurstRefused,
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Receiver {
  Receiving,
  GotCompletion,
  GotSenderFailure,
  GotCostFailure,
  GotNegativeCost,
  GotRateExceeded,
  Left,
}

impl Receiver {
  fn of(ending: Option<Ending>) -> Self {
    let error = match ending {
      | None => return Self::Receiving,
      | Some(Ending::Completed) => return Self::GotCompletion,
      | Some(Ending::SenderFailed) => return Self::GotSenderFailure,
      | Some(Ending::Left) => return Self::Left,
      | Some(Ending::Failed(error)) => error,
    };
    if error.downcast_ref::<RateExceededError>().is_some() {
      Self::GotRateExceeded
    } else if error.downcast_ref::<TokenBucketError>() == Some(&TokenBucketError::NegativeCost(-1)) {
      Self::GotNegativeCost
    } else {
      CallbackFailed::assert_is(&error);
      Self::GotCostFailure
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Pair {
  element: Element,
  context: u32,
}

/// What the caller of `throttle` and the two neighbours of the operator see.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  beginning: Beginning,
  asked: bool,
  wanted: bool,
  got: Vec<Pair>,
  sender: Sender,
  receiver: Receiver,
}

/// What `throttle` is called on.
#[derive(Clone, Copy, Debug)]
enum Owner {
  Flow,
  Source,
}

/// A stream that runs, with the tick of its rate.
struct Running {
  bench: OperatorBench,
  tick: Duration,
  given: u32,
}

struct Throttled {
  threads: bool,
  owner: Owner,
  callback: Callback,
  begun: Option<Result<Running, Beginning>>,
}

impl Throttled {
  const fn new(threads: bool, owner: Owner, callback: Callback) -> Self {
    Self { threads, owner, callback, begun: None }
  }

  /// The one of the `throttle` operators that takes the arguments of the spec, and these alone.
  fn throttle<I: Send + 'static>(
    &self,
    step: &dyn StepView,
    pairs: FlowWithContext<I, u32, u32>,
  ) -> Result<FlowWithContext<I, u32, u32>, ThrottleRateError> {
    let (cost, per) = pick::<Rate>(step, "rate").figures();
    let burst = pick(step, "burst");
    let mode = match pick(step, "mode") {
      | Mode::Shaping => ThrottleMode::Shaping,
      | Mode::Enforcing => ThrottleMode::Enforcing,
    };
    let price = |number: &u32| Element::from_number(*number).cost();
    let price_or_panic = move |number: &u32| price(number).expect("the callback failed");
    let by_default = burst == AUTOMATIC && mode == ThrottleMode::Shaping;
    match (pick(step, "price"), self.callback) {
      | (Price::OneEach, _) if by_default => pairs.throttle(cost, per),
      | (Price::OneEach, _) => pairs.throttle_with_burst(cost, per, burst, mode),
      | (Price::ByElement, Callback::ReturnsErr) => {
        pairs.try_throttle_weighted_with_burst(cost, per, burst, price, mode)
      },
      | (Price::ByElement, Callback::Panics) if by_default => pairs.throttle_weighted(cost, per, price_or_panic),
      | (Price::ByElement, Callback::Panics) => {
        pairs.throttle_weighted_with_burst(cost, per, burst, price_or_panic, mode)
      },
    }
  }

  fn start(&self, step: &dyn StepView) -> Result<Running, Beginning> {
    let numbers = SourceWithContext::as_source_with_context(|number: &u32| number / CONTEXT);
    let elements = numbers.map(|number| number % CONTEXT);
    let throttled = match self.owner {
      | Owner::Flow => elements.via(self.throttle(step, FlowWithContext::<(u32, u32), u32, u32>::identity())?),
      | Owner::Source => self.throttle(step, elements)?,
    };
    let pairs = throttled.as_flow().via(Flow::from_function(|(element, context)| context * CONTEXT + element));
    let bench = OperatorBench::try_start(self.threads, pick(step, "strategy"), pairs).map_err(|error| {
      assert_eq!(error.downcast_ref::<TokenBucketError>(), Some(&TokenBucketError::NegativeCapacity(-2)), "{error}");
      Beginning::BucketRefused
    })?;
    Ok(Running { bench, tick: pick::<Rate>(step, "rate").tick(), given: 0 })
  }
}

impl Running {
  fn play(&mut self, step: &dyn StepView) {
    if step.action_taken() == "TimePasses" {
      self.bench.advance(self.tick);
      return;
    }
    let given = &mut self.given;
    self.bench.play(step, || {
      *given += 1;
      *given * CONTEXT + pick::<Element>(step, "element") as u32
    });
  }

  fn seen(&self) -> Seen {
    let pair = |number| Pair { element: Element::from_number(number % CONTEXT), context: number / CONTEXT };
    Seen {
      beginning: Beginning::Started,
      asked: self.bench.asked(),
      wanted: self.bench.wanted(),
      got: self.bench.got().into_iter().map(pair).collect(),
      sender: self.bench.sender(),
      receiver: Receiver::of(self.bench.ending()),
    }
  }
}

impl ReplayDriver for Throttled {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      self.begun = Some(self.start(step));
      return Ok(());
    }
    match self.begun.as_mut().expect("Start comes first") {
      | Ok(running) => running.play(step),
      | Err(refusal) => panic!("{} behind {refusal:?}", step.action_taken()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(match self.begun.as_ref().expect("Start comes first") {
      | Ok(running) => running.seen(),
      | Err(refusal) => Seen {
        beginning: *refusal,
        asked: false,
        wanted: false,
        got: Vec::new(),
        sender: Sender::Sending,
        receiver: Receiver::Receiving,
      },
    })
  }
}

impl Driver for Throttled {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Throttled> for Seen {
  fn from_driver(driver: &Throttled) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn with_context_throttle_replays_the_runs() {
  replay_mbt(SPEC, RUNS, || Throttled::new(false, Owner::Flow, Callback::Panics));
  replay_mbt(SPEC, RUNS, || Throttled::new(false, Owner::Source, Callback::ReturnsErr));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn with_context_throttle_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, || Throttled::new(true, Owner::Source, Callback::Panics));
  replay_mbt(SPEC, RUNS, || Throttled::new(true, Owner::Flow, Callback::ReturnsErr));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn with_context_throttle_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, || Throttled::new(false, Owner::Source, Callback::Panics));
}
