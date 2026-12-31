// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `bidi_coupled_flow.qnt` through GraphDSL and the real interpreter.

extern crate fraktor_actor;

use std::{
  sync::{
    atomic::{AtomicU8, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::{BidiFlow, GraphDsl, GraphStage},
  interpreter::GraphInterpreter,
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{CancellationStrategy, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};
use serde::Deserialize;

mod support {
  mod stream_mbt;

  pub(super) use stream_mbt::{load, mismatch, Mismatch, Row};
}

use support::{load, mismatch, Mismatch, Row};

const OPEN: u8 = 0;
const COMPLETED: u8 = 1;
const FAILED: u8 = 2;
const CANCELLED: u8 = 3;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum Action {
  #[serde(rename = "initMode(false)")]
  InitIndependent,
  #[serde(rename = "initMode(true)")]
  InitCoupled,
  Ch1Complete,
  Ch2Complete,
  Ch1Fail,
  Ch2Fail,
  Ch1Cancel,
  Ch2Cancel,
  Idle,
  BugUncoupledKillsOtherChannel,
  BugCoupledLeavesOtherChannelOpenOnComplete,
  BugCoupledSwallowsCancel,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct State {
  coupled: bool,
  ch1_state: u8,
  ch2_state: u8,
  stage_state: u8,
  last_actor: u8,
  prev_other_state: u8,
}

struct ManualSource;

impl GraphStage for ManualSource {
  type Mat = NotUsed;
  type Shape = Outlet<i32>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    inputs: Vec<usize>,
    outputs: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(inputs, outputs);
    logic.set_out_handler(0, Box::new(Self));
    Ok((logic, NotUsed))
  }
}

impl OutHandler for ManualSource {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct ObserveTerminal(Arc<AtomicU8>);

impl InHandler for ObserveTerminal {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Err(StreamError::from_message("unexpected element in terminal trace"))
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.store(COMPLETED, Ordering::Relaxed);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    assert_eq!(error.to_string(), "trace failure");
    self.0.store(FAILED, Ordering::Relaxed);
    Ok(())
  }
}

impl GraphStage for ObserveTerminal {
  type Mat = NotUsed;
  type Shape = Inlet<i32>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    inputs: Vec<usize>,
    outputs: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(inputs, outputs);
    logic.set_in_handler(0, Box::new(ObserveTerminal(self.0.clone())));
    Ok((logic, NotUsed))
  }
}

struct Runtime {
  graph: GraphInterpreter,
  sources: [usize; 2],
  sinks: [usize; 2],
  terminals: [Arc<AtomicU8>; 2],
  coupled: bool,
  stage_state: u8,
}

impl Runtime {
  fn new(coupled: bool) -> Self {
    Self::with_bidi(if coupled { BidiFlow::coupled() } else { BidiFlow::identity() }, coupled)
  }

  fn with_bidi(bidi: BidiFlow<i32, i32, i32, i32, NotUsed>, coupled: bool) -> Self {
    let mut b = GraphDsl::new();
    let (shape, mat) = bidi.add_to(&mut b).unwrap();
    let terminals: [Arc<AtomicU8>; 2] = [Arc::default(), Arc::default()];
    let sources = [b.add(ManualSource), b.add(ManualSource)];
    let sinks = terminals.each_ref().map(|terminal| b.add(ObserveTerminal(terminal.clone())));
    b.connect(sources[0], shape.top().inlet()).unwrap();
    b.connect(sources[1], shape.bottom().inlet()).unwrap();
    b.connect(shape.top().outlet(), sinks[0]).unwrap();
    b.connect(shape.bottom().outlet(), sinks[1]).unwrap();
    let (mut graph, _) = b.build(mat).unwrap().materialize(&MaterializationEnv::empty()).unwrap();
    graph.init();
    Self {
      graph,
      sources: sources.map(Outlet::stage),
      sinks: sinks.map(Inlet::stage),
      terminals,
      coupled,
      stage_state: OPEN,
    }
  }

  fn channel(&self, channel: usize) -> u8 {
    let sink_signal = self.terminals[channel].load(Ordering::Relaxed);
    if sink_signal == OPEN && self.graph.port_state(channel).in_closed && self.graph.port_state(channel + 2).in_closed {
      return CANCELLED;
    }
    sink_signal
  }

  fn apply(&mut self, action: Action) -> State {
    let signal = match action {
      | Action::Ch1Complete
      | Action::BugUncoupledKillsOtherChannel
      | Action::BugCoupledLeavesOtherChannelOpenOnComplete => Some((0, COMPLETED)),
      | Action::Ch2Complete => Some((1, COMPLETED)),
      | Action::Ch1Fail => Some((0, FAILED)),
      | Action::Ch2Fail => Some((1, FAILED)),
      | Action::Ch1Cancel => Some((0, CANCELLED)),
      | Action::Ch2Cancel | Action::BugCoupledSwallowsCancel => Some((1, CANCELLED)),
      | Action::Idle | Action::InitIndependent | Action::InitCoupled => None,
    };
    let mut state = State { coupled: self.coupled, ..State::default() };
    if let Some((channel, terminal)) = signal {
      state.last_actor = u8::try_from(channel + 1).unwrap();
      state.prev_other_state = self.channel(1 - channel);
      self.deliver(channel, terminal);
      self.graph.execute(100);
      assert!(!self.graph.is_suspended());
      if self.graph.is_completed() {
        self.stage_state = if self.channel(channel) == FAILED { FAILED } else { COMPLETED };
      }
    }
    state.ch1_state = self.channel(0);
    state.ch2_state = self.channel(1);
    state.stage_state = self.stage_state;
    state
  }

  fn deliver(&mut self, channel: usize, terminal: u8) {
    if terminal == CANCELLED {
      self.graph.with_stage_context(self.sinks[channel], |cx| cx.cancel(InletId::new(0), None)).unwrap();
    } else {
      self
        .graph
        .with_stage_context(self.sources[channel], |cx| {
          let outlet = OutletId::new(0);
          if terminal == FAILED {
            cx.fail(outlet, StreamError::from_message("trace failure"));
          } else {
            cx.complete(outlet);
          }
        })
        .unwrap();
    }
  }
}

fn replay(rows: &[Row<Action, State>]) -> Option<Mismatch<Action, State>> {
  let mut graph = None;
  mismatch(rows, |action| {
    match action {
      | Action::InitIndependent => graph.insert(Runtime::new(false)),
      | Action::InitCoupled => graph.insert(Runtime::new(true)),
      | _ => graph.as_mut().expect("trace starts with initMode"),
    }
    .apply(action)
  })
}

#[test]
fn bidi_coupled_flow_runs_replay() {
  let diverged: Vec<(String, Mismatch<Action, State>)> = load(include_str!("bidi_coupled_flow_traces.json"))
    .into_iter()
    .filter_map(|(name, rows)| replay(&rows).map(|diff| (name, diff)))
    .collect();
  assert_eq!(diverged, Vec::new());
}

#[test]
fn identity_keeps_the_other_direction_open_while_a_cancellation_is_deferred() {
  let deferred = CancellationStrategy::after_delay(Duration::from_secs(60), CancellationStrategy::PropagateFailure);
  let bidi = BidiFlow::identity().with_attributes(Attributes::cancellation_strategy(deferred));
  let mut runtime = Runtime::with_bidi(bidi, false);

  runtime.apply(Action::Ch1Cancel);
  runtime.apply(Action::Ch1Complete);
  assert_eq!(runtime.terminals[1].load(Ordering::Relaxed), OPEN, "bottom closed by the top's upstream finish");
  assert!(!runtime.graph.is_completed());

  runtime.apply(Action::Ch2Complete);
  assert_eq!(runtime.terminals[1].load(Ordering::Relaxed), COMPLETED);
}

#[test]
fn bidi_coupled_flow_rejects_broken_modes() {
  for fixture in [
    include_str!("bidi_coupled_flow_bug_runs_traces.json"),
    include_str!("bidi_coupled_flow_no_completion_propagation_traces.json"),
  ] {
    for (name, rows) in load(fixture) {
      let (action, expected, actual) = match name.as_str() {
        | "bugUncoupledKillsOtherChannelTest" => (Action::BugUncoupledKillsOtherChannel, (1, 1, 1), (1, 0, 0)),
        | "bugCoupledLeavesOtherChannelOpenOnCompleteTest" => {
          (Action::BugCoupledLeavesOtherChannelOpenOnComplete, (1, 0, 0), (1, 1, 1))
        },
        | "coupledCompletePropagatesTest" => (Action::Ch1Complete, (1, 0, 0), (1, 1, 1)),
        | "bugCoupledSwallowsCancelTest" => (Action::BugCoupledSwallowsCancel, (0, 3, 0), (1, 3, 1)),
        | _ => panic!("missing expected divergence for {name}"),
      };
      let divergence = replay(&rows).expect("broken fixture must diverge");
      assert_eq!(divergence.step, 1, "{name}");
      assert_eq!(divergence.action, action, "{name}");
      let (ch1_state, ch2_state, stage_state) = actual;
      assert_eq!(divergence.actual, State { ch1_state, ch2_state, stage_state, ..divergence.actual.clone() }, "{name}");
      let (ch1_state, ch2_state, stage_state) = expected;
      assert_eq!(divergence.expected, State { ch1_state, ch2_state, stage_state, ..divergence.actual }, "{name}");
    }
  }
}
