// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `specs/interface/source_sink_contract.qnt` on `Sink::source` between an upstream and receivers of the
//! materialized source that do only what the spec says.

use std::{sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, SubscriptionTimeoutAttribute, SubscriptionTimeoutMode},
  dsl::{Flow, Sink, Source},
  error::{StreamError, SubscriptionTimeoutError},
  graph_ops::GraphFragment,
  shape::{Inlet, Outlet},
  substream::SubstreamMaterializedTwiceError,
  traversal::Keep,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  log_records::LogRecords,
  mbt_support_test::{assert_rejects_mutants, pick, replay_cached_runs, replay_mbt, Mutant},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/source_sink_contract.qnt";
const TIMEOUT_MILLIS: u64 = 100;
const CAUSE: &str = "the upstream broke";
const TIMED_OUT: &str = "Substream Source(sinkSource) has not been materialized in 100 milliseconds";
const TWICE: &str = "Substream Source(sinkSource) cannot be materialized more than once";
const WARNING: &str = "Substream subscription timeout triggered after 100 milliseconds in SourceSink.";

const RUNS: &[(&str, usize)] = &[
  ("elementsReachTheReceiverTest", 7),
  ("completionWaitsForTheReceiverTest", 4),
  ("aLeaverCancelsTheUpstreamTest", 3),
  ("aLeaverWithADemandCancelsTheUpstreamTest", 6),
  ("anUnusedSourceTimesOutTest", 3),
  ("aMaterializedSourceOutlivesTheTimeoutTest", 5),
  ("aDemandStopsTheTimerTest", 4),
  ("aWarningKeepsTheSourceTest", 5),
  ("theTimeoutCanDoNothingTest", 4),
  ("aFailureReachesTheReceiverTest", 4),
  ("aFailureWaitsForTheReceiverTest", 4),
  ("aSecondReceiverIsRefusedTest", 5),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugAsksBeforeTheReceiver",
    run: "elementsReachTheReceiverTest",
    edits: &[("mode: mode,\n    upstream: Unasked,", "mode: mode,\n    upstream: Asked,")],
    violates: ("onlyTheReceiverAsks", "init"),
    diverges: r#"elementsReachTheReceiverTest step 0 Begin.upstream: expected {"tag":"Asked"}, got {"tag":"Unasked"}"#,
  },
  Mutant {
    name: "BugTheTimeoutKeepsTheUpstream",
    run: "anUnusedSourceTimesOutTest",
    edits: &[("if (s.receiver == Absent) { ...s, upstream: Cancelled } else s", "s")],
    violates: ("anUnusedSourceTimesOut", "timeRunsOut"),
    diverges: r#"anUnusedSourceTimesOutTest step 1 TimeRunsOut.upstream: expected {"tag":"Unasked"}, got {"tag":"Cancelled"}"#,
  },
  Mutant {
    name: "BugTheTimeoutCutsOffAReceiver",
    run: "aMaterializedSourceOutlivesTheTimeoutTest",
    edits: &[("if (s.receiver == Absent) { ...s, upstream: Cancelled } else s", "{ ...s, upstream: Cancelled }")],
    violates: ("onlyAnUnusedSourceTimesOut", "timeRunsOut"),
    diverges: r#"aMaterializedSourceOutlivesTheTimeoutTest step 2 TimeRunsOut.upstream: expected {"tag":"Cancelled"}, got {"tag":"Unasked"}"#,
  },
  Mutant {
    name: "BugAWarningCancels",
    run: "aWarningKeepsTheSourceTest",
    edits: &[
      ("warnings: s.warnings + 1 }", "warnings: s.warnings + 1, upstream: Cancelled }"),
      ("\n    .then(subscribe).then(receiverAsks).then(upstreamGives).expect(state.got == 1 and invariant)", ""),
    ],
    violates: ("onlyAnUnusedSourceTimesOut", "timeRunsOut"),
    diverges: r#"aWarningKeepsTheSourceTest step 1 TimeRunsOut.upstream: expected {"tag":"Cancelled"}, got {"tag":"Unasked"}"#,
  },
  Mutant {
    name: "BugForgetsTheFailure",
    run: "aFailureReachesTheReceiverTest",
    edits: &[("Absent else Failed", "Absent else Finished")],
    violates: ("theEndReachesTheReceiver", "upstreamBreaks"),
    diverges: r#"aFailureReachesTheReceiverTest step 3 UpstreamBreaks.receiver: expected {"tag":"Finished"}, got {"tag":"Failed"}"#,
  },
  Mutant {
    name: "BugALeaverKeepsTheUpstream",
    run: "aLeaverCancelsTheUpstreamTest",
    edits: &[("upstream: Cancelled, receiver: Left", "upstream: Unasked, receiver: Left")],
    violates: ("aLeaverCancels", "receiverLeaves"),
    diverges: r#"aLeaverCancelsTheUpstreamTest step 2 ReceiverLeaves.upstream: expected {"tag":"Unasked"}, got {"tag":"Cancelled"}"#,
  },
  Mutant {
    name: "BugASecondReceiverIsServed",
    run: "aSecondReceiverIsRefusedTest",
    edits: &[("second: Refused }", "second: Served }")],
    violates: ("onlyOneReceiver", "subscribeAgain"),
    diverges: r#"aSecondReceiverIsRefusedTest step 2 SubscribeAgain.second: expected {"tag":"Served"}, got {"tag":"Refused"}"#,
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum TimeoutMode {
  Cancels,
  Warns,
  DoesNothing,
}

impl TimeoutMode {
  fn attributes(self) -> Attributes {
    let mode = match self {
      | Self::Cancels => SubscriptionTimeoutMode::Cancel,
      | Self::Warns => SubscriptionTimeoutMode::Warn,
      | Self::DoesNothing => SubscriptionTimeoutMode::Noop,
    };
    Attributes::from_attribute(SubscriptionTimeoutAttribute::new(mode, TIMEOUT_MILLIS))
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Upstream {
  Unasked,
  Asked,
  Completed,
  Broken,
  Cancelled,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Receiver {
  Absent,
  Resting,
  Asking,
  Finished,
  Failed,
  TimedOut,
  Left,
}

impl Receiver {
  /// Tells the failure of the upstream from the subscription timeout.
  fn failed(error: &StreamError) -> Self {
    if error.to_string() == CAUSE {
      return Self::Failed;
    }
    assert!(error.downcast_ref::<SubscriptionTimeoutError>().is_some(), "unexpected failure: {error}");
    assert_eq!(error.to_string(), TIMED_OUT);
    Self::TimedOut
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Second {
  NotTried,
  Refused,
  Served,
}

/// What the two neighbours of the stage see.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  mode: TimeoutMode,
  upstream: Upstream,
  receiver: Receiver,
  second: Second,
  got: usize,
  time_is_up: bool,
  warnings: usize,
}

struct Bench {
  system: RestingSystem,
  logs: LogRecords,
  mode: TimeoutMode,
  upstream: PortUser,
  upstream_end: Option<Upstream>,
  source: Source<u32>,
  receiver: Option<PortUser>,
  second: Option<PortUser>,
  asks: usize,
  time_is_up: bool,
  /// A function in the stream holds it, too.
  held: Arc<()>,
}

impl Bench {
  fn start(mut system: RestingSystem, mode: TimeoutMode) -> Self {
    let (logs, upstream, held) = (system.log_records(), PortUser::default(), Arc::new(()));
    let numbers = Source::from_graph(GraphFragment::from_stage(
      upstream.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0)),
    ));
    let token = held.clone();
    let holding = Flow::from_function(move |number: u32| {
      assert!(Arc::strong_count(&token) > 1, "the bench holds it as well");
      number
    });
    let graph = numbers.via(holding).to_mat(Sink::source(), Keep::right).add_attributes(mode.attributes());
    let source = graph.run(&system.materializer).expect("a running stream");
    let mut bench = Self {
      system,
      logs,
      mode,
      upstream,
      upstream_end: None,
      source,
      receiver: None,
      second: None,
      asks: 0,
      time_is_up: false,
      held,
    };
    bench.system.rest();
    bench
  }

  fn subscribe(&self) -> PortUser {
    let receiver = PortUser::default();
    let sink =
      Sink::from_graph(GraphFragment::from_stage(receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0))));
    self.source.clone().to(sink).run(&self.system.materializer).expect("a running receiver");
    receiver
  }

  fn receiver(&self) -> &PortUser {
    self.receiver.as_ref().expect("the receiver has subscribed")
  }

  fn play(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "Subscribe" => self.receiver = Some(self.subscribe()),
      | "SubscribeAgain" => self.second = Some(self.subscribe()),
      | "ReceiverAsks" => {
        self.asks += 1;
        self.receiver().act(Act::Ask);
      },
      | "ReceiverLeaves" => self.receiver().act(Act::CancelWithoutCause),
      | "UpstreamGives" => self.upstream.act(Act::Give(1)),
      | "UpstreamCompletes" => {
        self.upstream_end = Some(Upstream::Completed);
        self.upstream.act(Act::Complete);
      },
      | "UpstreamBreaks" => {
        self.upstream_end = Some(Upstream::Broken);
        self.upstream.act(Act::Fail(StreamError::from_message(CAUSE)));
      },
      | "TimeRunsOut" => {
        self.time_is_up = true;
        self.system.advance(Duration::from_millis(TIMEOUT_MILLIS));
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
  }

  fn seen(&self) -> Seen {
    let upstream = self.upstream.sight();
    let logs = self.logs.all();
    Seen {
      mode: self.mode,
      upstream: match (upstream.output_end, self.upstream_end) {
        | (Some("cancelled"), _) => Upstream::Cancelled,
        | (_, Some(end)) => end,
        | _ if upstream.asked => Upstream::Asked,
        | _ => Upstream::Unasked,
      },
      receiver: self.receiver.as_ref().map_or(Receiver::Absent, |receiver| self.receiver_state(receiver)),
      second: self.second.as_ref().map_or(Second::NotTried, second_state),
      got: self.receiver.as_ref().map_or(0, |receiver| receiver.sight().got),
      time_is_up: self.time_is_up,
      warnings: logs.iter().filter(|log| log.level == LogLevel::Warning && log.message == WARNING).count(),
    }
  }

  fn receiver_state(&self, receiver: &PortUser) -> Receiver {
    let sight = receiver.sight();
    match (sight.input_end, &sight.failure) {
      | (Some("completed"), _) => Receiver::Finished,
      | (Some("failed"), Some(error)) => Receiver::failed(error),
      | (Some(_), _) => Receiver::Left,
      | (None, _) if self.asks > sight.got => Receiver::Asking,
      | (None, _) => Receiver::Resting,
    }
  }
}

fn second_state(second: &PortUser) -> Second {
  match &second.sight().failure {
    | None => Second::Served,
    | Some(error) => {
      assert!(error.downcast_ref::<SubstreamMaterializedTwiceError>().is_some(), "unexpected failure: {error}");
      assert_eq!(error.to_string(), TWICE);
      Second::Refused
    },
  }
}

struct Sourcing {
  threads: bool,
  bench: Option<Bench>,
}

impl Sourcing {
  const fn on_this_thread() -> Self {
    Self { threads: false, bench: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, bench: None }
  }
}

impl ReplayDriver for Sourcing {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Begin" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      self.bench = Some(Bench::start(system, pick(step, "mode")));
    } else {
      self.bench.as_mut().expect("a run starts with `Begin`").play(step);
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.as_ref().expect("a run starts with `Begin`").seen())
  }
}

impl Driver for Sourcing {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Sourcing> for Seen {
  fn from_driver(driver: &Sourcing) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Sourcing {
  /// A run on threads says nothing about threads if they have done nothing. The materialized source does not keep a
  /// stream alive that is gone.
  fn drop(&mut self) {
    if let Some(Bench { system, source, held, .. }) = self.bench.take() {
      assert_eq!(system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
      drop(system);
      assert_eq!(Arc::strong_count(&held), 1, "the stream has let go of the user's function");
      drop(source);
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn source_sink_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Sourcing::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn source_sink_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Sourcing::on_threads);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn source_sink_follows_the_cached_runs() {
  replay_cached_runs("source_sink_contract", RUNS, Sourcing::on_this_thread);
}

/// The cached traces on the thread pools.
#[test]
fn source_sink_follows_the_cached_runs_on_threads() {
  replay_cached_runs("source_sink_contract", RUNS, Sourcing::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn source_sink_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Sourcing::on_this_thread);
}
