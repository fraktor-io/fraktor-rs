// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Replays `specs/interface/linear_stream_probe_shutdown_contract.qnt` on a real `LinearStreamProbe` (#4219).
//!
//! The replay takes every signal of both ends after each step, so that a signal too many is a divergence as well.

use std::{sync::Arc, time::Duration};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::{AbruptTerminationError, StreamError},
  operators::{recover::RecoverStage, FlowStage, MapStage},
  stage::CancellationStrategy,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{LinearStreamProbe, ProbeSignal, UpstreamSignal};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::Result as ReplayResult;
use serde::{Deserialize, Serialize};

use super::mbt_support_test::{
  assert_rejects_cached_mutants, assert_rejects_run_mutants, pick, replay_cached_runs, replay_mbt,
};

const SPEC: &str = "specs/interface/linear_stream_probe_shutdown_contract.qnt";
const ELEMENTS: [i32; 2] = [1, 2];

/// The runs of the spec, with their numbers of states.
const RUNS: &[(&str, usize)] = &[
  ("theShutdownFailsARunningSourceTest", 3),
  ("theRecoveryBehindASourceSeesNothingTest", 3),
  ("theShutdownFailsAnIdleSourceTest", 4),
  ("theShutdownPassesACompletedSourceTest", 4),
  ("theShutdownPassesACancelledSourceTest", 4),
  ("theShutdownPassesADelayedCancellationTest", 4),
  ("theShutdownCancelsThePublisherInsteadTest", 4),
  ("theShutdownCancelsThePublisherTest", 6),
  ("theFallbackTakesThePlaceOfTheReasonTest", 3),
  ("theFallbackWaitsInVainTest", 2),
  ("theShutdownEndsAHeldFallbackTest", 3),
  ("theFallbackComesWithTheRequestTest", 4),
  ("theShutdownPassesAnEndedPublisherTest", 3),
  ("theShutdownPassesAFailedPublisherTest", 4),
  ("theShutdownPassesACancelledPublisherTest", 3),
];

/// Each broken step, and where the replay notices it.
const MUTANTS: &[(&str, &str)] = &[
  // The behavior before #4219.
  ("mutantForgetsTheSubscriberTest", "step 2 Shutdown.ends: expected 0, got 1"),
  // The behavior before #4219.
  (
    "mutantForgetsThePublisherTest",
    "step 2 Shutdown.upstream: expected {\"tag\":\"NotCancelled\"}, got {\"tag\":\"CancelledByShutdown\"}",
  ),
  ("mutantFailsTwiceTest", "step 2 Shutdown.ends: expected 2, got 1"),
  ("mutantFailsBehindTheEndTest", "step 3 Shutdown.ends: expected 2, got 1"),
  ("mutantFailsACancelledSubscriberTest", "step 3 Shutdown.ends: expected 1, got 0"),
  (
    "mutantCancelsTheSourceTest",
    "step 2 Shutdown.upstream: expected {\"tag\":\"CancelledByShutdown\"}, got {\"tag\":\"NotCancelled\"}",
  ),
  ("mutantSkipsTheStagesTest", "step 2 Shutdown.received: expected 0, got 1"),
];

/// The constructors of the probe that build the stream of the spec.
#[derive(Clone, Copy, Debug)]
enum Wiring {
  /// `manual` or `scripted`, and no operator that the stream does not need.
  Direct,
  /// The same with an operator on both sides.
  Chain,
  /// `manual_flow` or `scripted_flow`.
  Flow,
}

const WIRINGS: [Wiring; 3] = [Wiring::Direct, Wiring::Chain, Wiring::Flow];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Origin {
  Publisher,
  Source,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Operator {
  PassesOn,
  Recovers,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Strategy {
  AtOnce,
  Later,
}

impl Strategy {
  fn attributes(self) -> Attributes {
    match self {
      | Self::AtOnce => Attributes::none(),
      // Nothing in the replay fires the timer of the delay.
      | Self::Later => Attributes::cancellation_strategy(CancellationStrategy::after_delay(
        Duration::from_secs(1),
        CancellationStrategy::CompleteStage,
      )),
    }
  }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Subscriber {
  #[default]
  Running,
  Completed,
  Failed,
  Aborted,
  Cancelled,
}

/// Of the upstream the replay sees only whether it is cancelled, and by whom.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Upstream {
  #[default]
  #[serde(alias = "Open", alias = "Ended")]
  NotCancelled,
  CancelledBySubscriber,
  CancelledByShutdown,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Serialize)]
struct Seen {
  upstream: Upstream,
  subscriber: Subscriber,
  received: usize,
  ends: usize,
}

fn map() -> MapStage<i32, i32> {
  MapStage::new(|element| element)
}

fn recover() -> RecoverStage<i32> {
  RecoverStage::new(|_| Some(0))
}

fn flow_probe<F: FlowStage>(origin: Origin, flow: &F, attributes: &Attributes) -> LinearStreamProbe<i32, i32> {
  match origin {
    | Origin::Publisher => LinearStreamProbe::manual_flow(flow, attributes).0,
    | Origin::Source => LinearStreamProbe::scripted_flow(ELEMENTS.map(Ok).into(), flow, attributes).0,
  }
}

fn probe(wiring: Wiring, origin: Origin, operator: Operator, attributes: &Attributes) -> LinearStreamProbe<i32, i32> {
  let mut operators: Vec<Arc<dyn FlowStage<Mat = NotUsed>>> = match operator {
    | Operator::PassesOn => Vec::new(),
    | Operator::Recovers => vec![Arc::new(recover())],
  };
  match (wiring, operator) {
    | (Wiring::Flow, Operator::PassesOn) => return flow_probe(origin, &map(), attributes),
    | (Wiring::Flow, Operator::Recovers) => return flow_probe(origin, &recover(), attributes),
    | (Wiring::Chain, _) => {
      operators.insert(0, Arc::new(map()));
      operators.push(Arc::new(map()));
    },
    | (Wiring::Direct, _) => {},
  }
  match origin {
    | Origin::Publisher => LinearStreamProbe::manual(operators, attributes),
    | Origin::Source => LinearStreamProbe::scripted(ELEMENTS.map(Ok).into(), operators, attributes),
  }
}

struct Stream {
  probe: LinearStreamProbe<i32, i32>,
  seen: Seen,
}

impl Stream {
  fn play(&mut self, action: &str) {
    match action {
      | "Request" => drop(self.probe.request(1)),
      | "SendNext" => drop(self.probe.send_next(1)),
      | "SendComplete" => drop(self.probe.send_complete()),
      | "SendError" => drop(self.probe.send_error(StreamError::from_message("the publisher fails"))),
      | "Cancel" => {
        self.probe.cancel(Some(StreamError::from_message("the subscriber cancels")));
        self.seen.subscriber = Subscriber::Cancelled;
      },
      | "Shutdown" => self.probe.shutdown(),
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.look();
  }

  fn look(&mut self) {
    while let Some(signal) = self.probe.poll_signal() {
      self.seen.subscriber = match signal {
        | ProbeSignal::Next(_) => {
          self.seen.received += 1;
          continue;
        },
        | ProbeSignal::Complete => Subscriber::Completed,
        | ProbeSignal::Error(error) if error.downcast_ref::<AbruptTerminationError>().is_some() => Subscriber::Aborted,
        | ProbeSignal::Error(_) => Subscriber::Failed,
      };
      self.seen.ends += 1;
    }
    while let Some(signal) = self.probe.poll_upstream_signal() {
      if let UpstreamSignal::Cancel(cause) = signal {
        assert_eq!(self.seen.upstream, Upstream::NotCancelled, "a second cancellation: {cause:?}");
        self.seen.upstream =
          if cause.is_some() { Upstream::CancelledBySubscriber } else { Upstream::CancelledByShutdown };
      }
    }
  }
}

struct ProbeShutdown {
  wiring: Wiring,
  stream: Option<Stream>,
}

impl ReplayDriver for ProbeShutdown {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    if step.action_taken() == "Begin" {
      let attributes = pick::<Strategy>(step, "strategy").attributes();
      let probe = probe(self.wiring, pick(step, "origin"), pick(step, "operator"), &attributes);
      self.stream = Some(Stream { probe, seen: Seen::default() });
    } else {
      self.stream.as_mut().expect("a run starts with `Begin`").play(step.action_taken());
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    Ok(self.stream.as_ref().expect("a run starts with `Begin`").seen)
  }
}

/// Calls `replay` with the drivers of each wiring.
fn for_every_wiring(replay: impl Fn(&dyn Fn() -> ProbeShutdown)) {
  for wiring in WIRINGS {
    replay(&|| ProbeShutdown { wiring, stream: None });
  }
}

#[test]
#[ignore = "MBT replay: requires quint CLI"]
fn linear_stream_probe_shutdown_replays_the_runs() {
  for_every_wiring(|driver| replay_mbt(SPEC, RUNS, driver));
}

#[test]
#[ignore = "MBT negative control: requires quint CLI"]
fn linear_stream_probe_shutdown_rejects_the_mutants() {
  for_every_wiring(|driver| assert_rejects_run_mutants(SPEC, MUTANTS, driver));
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn linear_stream_probe_shutdown_follows_the_cached_runs() {
  for_every_wiring(|driver| replay_cached_runs(SPEC, RUNS, driver));
}

#[test]
fn linear_stream_probe_shutdown_rejects_the_cached_mutants() {
  for_every_wiring(|driver| assert_rejects_cached_mutants(SPEC, MUTANTS, driver));
}
