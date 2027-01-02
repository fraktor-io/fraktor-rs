// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! An [`AsyncTimeProbe`] that takes the steps of `async_time_probe_contract.qnt`, and what its test sees.

use std::{
  any::Any,
  panic::{catch_unwind, AssertUnwindSafe},
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  async_time::timers::InitialDelayStage,
  dsl::Flow,
  error::StreamError,
  graph_ops::GraphFlow,
  operators::{FlowStage, TypedFlowStage},
  shape::OutletId,
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::async_time::{AsyncTimeChain, AsyncTimeProbe, AsyncTimeSignal};
use serde::Deserialize;

/// `DELAY` of the contract.
const DELAY: Duration = Duration::from_secs(4);
/// The stage of the upstream end.
const UPSTREAM: usize = 0;

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
pub(crate) enum Setup {
  ManualProbe,
  SmallBuffer,
  LateStart,
  ManualVia,
  ListOnly,
  FailingList,
  ListVia,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
pub(crate) enum Signal {
  Element(i32),
  Completion,
  Failure,
}

/// What a call gave to the test.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
pub(crate) enum Verdict {
  NotAsked,
  Got(Signal),
  GotNothing,
  Collected(usize),
  Passed,
  Refused,
}

/// The values that the spec picked for a step, and the element that the test gets next.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Picks {
  pub(crate) amount: Option<u64>,
  pub(crate) duration: Option<u64>,
  pub(crate) element: Option<i32>,
  pub(crate) fails: Option<bool>,
  pub(crate) max: Option<usize>,
  pub(crate) second: Option<i32>,
  pub(crate) first: i32,
}

impl Picks {
  const fn duration(&self) -> Duration {
    Duration::from_secs(self.duration.expect("the step picks a duration"))
  }

  const fn element(&self) -> i32 {
    self.element.expect("the step picks an element")
  }
}

/// A value that a spec and a probe are compared in, in words.
pub(crate) type Named = (&'static str, String);

/// What the test sees after a step.
pub(crate) struct Seen {
  pub(crate) verdict: Verdict,
  pub(crate) elapsed: Duration,
  /// The cancellation that the upstream end saw. A plain one has no cause.
  pub(crate) cancellation: Option<Option<String>>,
  pub(crate) completed: bool,
  /// The time that is left until the timer fires.
  pub(crate) timer: Option<Duration>,
  pub(crate) operators: usize,
}

impl Seen {
  /// Each value with its name.
  pub(crate) fn values(&self) -> Vec<Named> {
    vec![
      ("verdict", format!("{:?}", self.verdict)),
      ("elapsed", format!("{:?}", self.elapsed)),
      ("cancellation", format!("{:?}", self.cancellation)),
      ("completed", format!("{:?}", self.completed)),
      ("timer", format!("{:?}", self.timer)),
      ("operators", format!("{:?}", self.operators)),
    ]
  }
}

/// `initialDelay` in a flow, with the timers of the probe.
struct Delay;

impl FlowStage for Delay {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let (registry, id) = cx.env().timers().zip(cx.stage_id()).expect("the probe has timers");
    Ok((InitialDelayStage::new(DELAY).build_stage_logic(id, in_conn, out_conn, registry), NotUsed))
  }
}

impl TypedFlowStage for Delay {
  type In = i32;
  type Out = i32;
}

fn delayed() -> Flow<i32, i32, NotUsed> {
  Flow::from_graph(GraphFlow::from_flow_stage(Delay))
}

/// Adds an `initialDelay` for each of `delays`, and checks the places that the chain hands out.
fn chained(delays: &[Duration]) -> impl FnOnce(AsyncTimeChain) -> AsyncTimeChain + '_ {
  move |mut chain| {
    for (conn, delay) in delays.iter().enumerate() {
      let stage_id = conn + 1;
      assert_eq!((chain.next_stage_id(), chain.current_conn()), (stage_id, conn), "the place of the next operator");
      // The timers go into the registry that the chain shows, and the probe has to fire them.
      let registry = chain.registry().clone();
      chain = chain.via(|id, in_conn, out_conn, _| {
        assert_eq!((id, in_conn, out_conn), (stage_id, conn, conn + 1), "the place of the operator");
        InitialDelayStage::new(*delay).build_stage_logic(id, in_conn, out_conn, &registry)
      });
    }
    let end = (chain.next_stage_id(), chain.current_conn());
    assert_eq!(end, (delays.len() + 1, delays.len()), "the place behind the operators");
    chain
  }
}

/// A probe under test, and what its last call gave.
pub(crate) struct Scene {
  probe: AsyncTimeProbe<i32, i32>,
  error: StreamError,
  sent: i32,
  verdict: Verdict,
}

impl Scene {
  pub(crate) fn open(setup: Setup) -> Self {
    let error = StreamError::from_message("boom");
    let (probe, sent) = match setup {
      | Setup::ManualProbe => (AsyncTimeProbe::manual(chained(&[])), 0),
      | Setup::SmallBuffer => (AsyncTimeProbe::manual_with_input_buffer(1, chained(&[])), 0),
      | Setup::LateStart => {
        (AsyncTimeProbe::manual_with_start_delay(2, Duration::from_secs(1), chained(&[DELAY, Duration::ZERO])), 0)
      },
      | Setup::ManualVia => (AsyncTimeProbe::manual_via(2, &delayed()), 0),
      | Setup::ListOnly => (AsyncTimeProbe::from_elements(vec![Ok(1), Ok(2), Ok(3)], chained(&[DELAY])), 3),
      | Setup::FailingList => (AsyncTimeProbe::from_elements(vec![Ok(1), Ok(2), Err(error.clone())], chained(&[])), 2),
      | Setup::ListVia => (AsyncTimeProbe::from_elements_via(vec![Ok(1), Ok(2), Ok(3)], &delayed()), 3),
    };
    Self { probe, error, sent, verdict: Verdict::NotAsked }
  }

  /// Takes a step. A broken action makes the call whose rule it breaks.
  pub(crate) fn perform(&mut self, action: &str, picks: &Picks) {
    self.verdict = match action {
      | "sendNext" => self.send_next(),
      | "advanceToNextTimer" | "nextSignal" | "nextSignalWithin" | "receiveWithin" | "receivedElements"
      | "mutantMissTimer" | "mutantPushUnasked" => self.ask(action, picks),
      | "mutantCloseWindow" => self.assert("expectNoMessage", picks),
      | "mutantForgiveFailure" => self.assert("expectComplete", picks),
      | "requestNext" => self.assert(action, picks),
      | assertion if assertion.starts_with("expect") => self.assert(assertion, picks),
      | other => {
        self.drive(other, picks);
        Verdict::NotAsked
      },
    };
  }

  /// Makes a call that gives nothing to the test.
  fn drive(&mut self, action: &str, picks: &Picks) {
    let (probe, error) = (&mut self.probe, self.error.clone());
    match action {
      | "request" => probe.request(picks.amount.expect("`request` picks an amount")),
      | "sendComplete" | "mutantOvertake" => probe.send_complete(),
      | "sendError" => probe.send_error(error),
      | "cancel" | "mutantLoseCancel" => probe.cancel(),
      | "invoke" if picks.fails == Some(true) => probe.invoke(UPSTREAM, |_| Err(error)),
      | "invoke" => probe.invoke(UPSTREAM, |cx| {
        cx.complete(OutletId::new(0));
        Ok(())
      }),
      | "advance" => probe.advance(picks.duration()),
      | "advanceInSteps" => probe.advance_in_steps(Duration::from_secs(3), Duration::from_secs(2)),
      | other => panic!("the driver does not know the action `{other}`"),
    };
  }

  /// Makes a call that answers the test.
  fn ask(&mut self, action: &str, picks: &Picks) -> Verdict {
    match action {
      | "advanceToNextTimer" if self.probe.advance_to_next_timer() => Verdict::Passed,
      | "advanceToNextTimer" => Verdict::Refused,
      | "nextSignalWithin" => {
        let signal = self.probe.next_signal_within(picks.duration());
        self.named(signal)
      },
      | "receiveWithin" => {
        let max = picks.max.expect("`receiveWithin` picks a number of elements");
        collected(&self.probe.receive_within(picks.duration(), max), picks.first)
      },
      | "receivedElements" | "mutantPushUnasked" => collected(&self.probe.received_elements(), picks.first),
      | _ => {
        let signal = self.probe.next_signal();
        self.named(signal)
      },
    }
  }

  /// The contract sends only where the stream has demand, so the call passes without a wait.
  fn send_next(&mut self) -> Verdict {
    self.sent += 1;
    self.probe.send_next(self.sent);
    Verdict::Passed
  }

  fn assert(&mut self, assertion: &str, picks: &Picks) -> Verdict {
    let (probe, error) = (&mut self.probe, &self.error);
    let (refusal, call): (_, Box<dyn FnOnce() + '_>) = match assertion {
      | "expectNext" => ("expected element", Box::new(|| drop_ref(probe.expect_next(picks.element())))),
      | "requestNext" => ("expected element", Box::new(|| drop_ref(probe.request_next(picks.element())))),
      | "expectNextN" => {
        let elements = [picks.first, picks.second.expect("`expectNextN` picks the second element")];
        ("expected element", Box::new(move || drop_ref(probe.expect_next_n(elements))))
      },
      | "expectComplete" => ("expected completion", Box::new(|| drop_ref(probe.expect_complete()))),
      | "expectError" => (
        "expected failure",
        Box::new(|| assert!(probe.expect_error().same_instance(error), "the failure is not the one that was sent")),
      ),
      | "expectNoMessage" => ("expected no signal", Box::new(|| drop_ref(probe.expect_no_message(picks.duration())))),
      | other => panic!("the driver does not know the assertion `{other}`"),
    };
    verdict_of(refusal, call)
  }

  /// Names a signal as the spec does. A failure counts only if it is the instance that was sent.
  fn named(&self, signal: Option<AsyncTimeSignal<i32>>) -> Verdict {
    match signal {
      | None => Verdict::GotNothing,
      | Some(AsyncTimeSignal::Next(element)) => Verdict::Got(Signal::Element(element)),
      | Some(AsyncTimeSignal::Complete) => Verdict::Got(Signal::Completion),
      | Some(AsyncTimeSignal::Error(error)) => {
        assert!(error.same_instance(&self.error), "the failure is not the one that was sent: {error}");
        Verdict::Got(Signal::Failure)
      },
    }
  }

  pub(crate) fn seen(&self) -> Seen {
    let registry = self.probe.registry();
    let now = registry.clock().now_nanos();
    let left = |deadline| u64::try_from(deadline - now).expect("a due timer has fired");
    Seen {
      verdict: self.verdict,
      elapsed: self.probe.elapsed(),
      cancellation: self.probe.upstream_cancellation(),
      completed: self.probe.interpreter().is_completed(),
      timer: registry.next_deadline().map(left).map(Duration::from_nanos),
      // The two ends are stages as well.
      operators: self.probe.interpreter().to_snapshot().stage_labels.len() - 2,
    }
  }

  /// Takes what is left in the queue of the test: the elements, and the signal behind them.
  pub(crate) fn leftover(&mut self) -> (Vec<i32>, Verdict) {
    let elements = self.probe.received_elements();
    let signal = self.probe.next_signal_within(Duration::ZERO);
    (elements, self.named(signal))
  }
}

const fn drop_ref<T>(_: &mut T) {}

/// The number of `elements`, which have to follow each other from `first` on.
fn collected(elements: &[i32], first: i32) -> Verdict {
  assert!(elements.iter().copied().eq((first..).take(elements.len())), "{elements:?} do not follow from {first}");
  Verdict::Collected(elements.len())
}

/// Whether the assertion passes. One that fails has to say `refusal`.
fn verdict_of(refusal: &str, assertion: impl FnOnce()) -> Verdict {
  let Err(payload) = catch_unwind(AssertUnwindSafe(assertion)) else { return Verdict::Passed };
  let message = panic_message(payload.as_ref());
  // `expect_next` compares an element with `assert_eq!`, which puts its own words first.
  let compared = refusal == "expected element" && message.contains("unexpected element");
  assert!(compared || message.starts_with(refusal), "the assertion fails with `{message}`, not with `{refusal}`");
  Verdict::Refused
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
  let text = payload.downcast_ref::<String>().cloned();
  text.or_else(|| payload.downcast_ref::<&str>().map(ToString::to_string)).expect("an assertion has a message")
}
