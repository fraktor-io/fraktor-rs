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

//! Context alignment, boundary, and single-demand tests for `FlowWithContext` (#1414).

extern crate fraktor_actor;

use std::{
  collections::VecDeque,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::{
  async_time::FlowWithContext,
  kernel::{
    error::StreamError,
    interpreter::{Connection, GraphInterpreter},
    shape::{InletId, OutletId},
    stage::{InHandler, OutHandler, StageContext, StageLogic},
  },
};

struct UpstreamState<I> {
  items: VecDeque<I>,
  auto_finish: bool,
  pulls: usize,
  cancelled: bool,
}

struct StepUpstream<I>(Arc<Mutex<UpstreamState<I>>>);

impl<I: Send + 'static> OutHandler for StepUpstream<I> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let next = {
      let mut state = self.0.lock().expect("upstream lock");
      state.pulls += 1;
      (state.items.pop_front(), state.auto_finish)
    };
    match next {
      | (Some(item), _) => cx.push(OutletId::new(0), item).map_err(|e| StreamError::from_message(format!("{e:?}"))),
      | (None, true) => {
        cx.complete(OutletId::new(0));
        Ok(())
      },
      | (None, false) => Ok(()),
    }
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    self.0.lock().expect("upstream lock").cancelled = true;
    Ok(())
  }
}

struct DownstreamState<O, C> {
  emitted: VecDeque<(O, C)>,
  completed: bool,
  failure: Option<String>,
}

struct StepDownstream<O, C>(Arc<Mutex<DownstreamState<O, C>>>);

impl<O: Send + 'static, C: Send + 'static> InHandler for StepDownstream<O, C> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let pair: (O, C) = cx.grab(InletId::new(0))?;
    self.0.lock().expect("downstream lock").emitted.push_back(pair);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("downstream lock").completed = true;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().expect("downstream lock").failure = Some(error.to_string());
    Ok(())
  }
}

struct StepHarness<I, O, C> {
  interpreter: GraphInterpreter,
  upstream: Arc<Mutex<UpstreamState<I>>>,
  downstream: Arc<Mutex<DownstreamState<O, C>>>,
}

impl<I: Send + 'static, O: Send + 'static, C: Send + 'static> StepHarness<I, O, C> {
  fn build(flow: FlowWithContext<I, O, C>, items: Vec<I>, auto_finish: bool) -> Self {
    let upstream = Arc::new(Mutex::new(UpstreamState { items: items.into(), auto_finish, pulls: 0, cancelled: false }));
    let downstream =
      Arc::new(Mutex::new(DownstreamState { emitted: VecDeque::new(), completed: false, failure: None }));
    let mut up_stage = StageLogic::new(vec![], vec![0]);
    up_stage.set_out_handler(0, Box::new(StepUpstream(upstream.clone())));
    let flow_stage = flow.build_stage_logic(0, 1);
    let mut down_stage = StageLogic::new(vec![1], vec![]);
    down_stage.set_in_handler(0, Box::new(StepDownstream(downstream.clone())));
    let mut interpreter = GraphInterpreter::new(
      vec![up_stage, flow_stage, down_stage],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    interpreter.init();
    Self { interpreter, upstream, downstream }
  }

  fn from_items(flow: FlowWithContext<I, O, C>, items: Vec<I>) -> Self {
    Self::build(flow, items, true)
  }

  fn manual(flow: FlowWithContext<I, O, C>, items: Vec<I>) -> Self {
    Self::build(flow, items, false)
  }

  fn pull_one(&mut self) -> Option<(O, C)> {
    self.interpreter.with_stage_context(2, |cx| cx.pull(InletId::new(0))).expect("downstream").expect("pull");
    self.interpreter.execute(1_000);
    self.downstream.lock().expect("downstream lock").emitted.pop_front()
  }

  fn finish_upstream(&mut self) {
    self.interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0))).expect("upstream");
    self.interpreter.execute(1_000);
  }

  fn fail_upstream(&mut self, message: &str) {
    let error = StreamError::from_message(message);
    self.interpreter.with_stage_context(0, |cx| cx.fail(OutletId::new(0), error)).expect("upstream");
    self.interpreter.execute(1_000);
  }

  fn upstream_pulls(&self) -> usize {
    self.upstream.lock().expect("upstream lock").pulls
  }

  fn upstream_cancelled(&self) -> bool {
    self.upstream.lock().expect("upstream lock").cancelled
  }

  fn completed(&self) -> bool {
    self.downstream.lock().expect("downstream lock").completed
  }

  fn failure(&self) -> Option<String> {
    self.downstream.lock().expect("downstream lock").failure.clone()
  }
}

#[test]
fn drop_repeated_preserves_first_surviving_pair_of_each_run_under_single_demand() {
  let flow = FlowWithContext::<(i32, &str), i32, &str>::from_tuples().drop_repeated();
  let input = vec![(1, "c1"), (1, "c2"), (1, "c3"), (2, "c4"), (2, "c5"), (1, "c6"), (1, "c7")];
  let mut harness = StepHarness::from_items(flow, input);

  assert_eq!(harness.pull_one(), Some((1, "c1")));
  assert_eq!(harness.upstream_pulls(), 1);
  assert!(!harness.completed());

  assert_eq!(harness.pull_one(), Some((2, "c4")));
  assert_eq!(harness.upstream_pulls(), 4);
  assert!(!harness.completed());

  assert_eq!(harness.pull_one(), Some((1, "c6")));
  assert_eq!(harness.upstream_pulls(), 6);
  assert!(!harness.completed());

  assert_eq!(harness.pull_one(), None);
  assert!(harness.completed());
  assert_eq!(harness.failure(), None);

  let all_equal = FlowWithContext::<(i32, &str), i32, &str>::from_tuples().drop_repeated();
  let mut equal_harness = StepHarness::from_items(all_equal, vec![(7, "first"), (7, "second"), (7, "third")]);
  assert_eq!(equal_harness.pull_one(), Some((7, "first")));
  assert!(!equal_harness.completed());
  assert_eq!(equal_harness.pull_one(), None);
  assert!(equal_harness.completed());
}

#[test]
fn drop_repeated_with_custom_predicate_preserves_first_context_per_key() {
  let flow = FlowWithContext::<(i32, &str), i32, &str>::from_tuples().drop_repeated_with(|a, b| a % 10 == b % 10);
  let input = vec![(11, "c1"), (21, "c2"), (31, "c3"), (12, "c4"), (22, "c5"), (41, "c6")];
  let mut harness = StepHarness::from_items(flow, input);

  assert_eq!(harness.pull_one(), Some((11, "c1")));
  assert_eq!(harness.pull_one(), Some((12, "c4")));
  assert_eq!(harness.pull_one(), Some((41, "c6")));
  assert!(!harness.completed());
  assert_eq!(harness.pull_one(), None);
  assert!(harness.completed());
}

#[test]
fn take_while_exclusive_stops_and_cancels_at_predicate_transition() {
  let flow = FlowWithContext::<(i32, &str), i32, &str>::from_tuples().take_while(|x| *x < 3, false);
  let mut harness = StepHarness::from_items(flow, vec![(1, "c1"), (2, "c2"), (3, "c3"), (1, "c4")]);

  assert_eq!(harness.pull_one(), Some((1, "c1")));
  assert_eq!(harness.upstream_pulls(), 1);
  assert!(!harness.upstream_cancelled());
  assert!(!harness.completed());

  assert_eq!(harness.pull_one(), Some((2, "c2")));
  assert_eq!(harness.upstream_pulls(), 2);
  assert!(!harness.upstream_cancelled());
  assert!(!harness.completed());

  assert_eq!(harness.pull_one(), None);
  assert_eq!(harness.upstream_pulls(), 3);
  assert!(harness.upstream_cancelled());
  assert!(harness.completed());

  let immediate_stop = FlowWithContext::<(i32, &str), i32, &str>::from_tuples().take_while(|x| *x < 3, false);
  let mut stop_harness = StepHarness::from_items(immediate_stop, vec![(5, "c1"), (1, "c2")]);
  assert_eq!(stop_harness.pull_one(), None);
  assert_eq!(stop_harness.upstream_pulls(), 1);
  assert!(stop_harness.upstream_cancelled());
  assert!(stop_harness.completed());
}

#[test]
fn take_while_inclusive_emits_boundary_pair_and_drains_downstream_buffer() {
  let flow = FlowWithContext::<(i32, &str), i32, &str>::from_tuples().take_while(|x| *x < 3, true);
  let mut harness = StepHarness::from_items(flow, vec![(1, "c1"), (2, "c2"), (3, "c3"), (1, "c4")]);

  assert_eq!(harness.pull_one(), Some((1, "c1")));
  assert_eq!(harness.pull_one(), Some((2, "c2")));
  assert!(!harness.upstream_cancelled());
  assert!(!harness.completed());

  assert_eq!(harness.pull_one(), Some((3, "c3")));
  assert_eq!(harness.upstream_pulls(), 3);
  assert!(harness.upstream_cancelled());
  assert!(harness.completed());

  let expanded =
    FlowWithContext::<(i32, &str), i32, &str>::from_tuples().take_while(|x| *x < 2, true).map_concat(|x| [x, x * 10]);
  let mut exp_harness = StepHarness::from_items(expanded, vec![(1, "c1"), (2, "c2"), (3, "c3")]);
  assert_eq!(exp_harness.pull_one(), Some((1, "c1")));
  assert_eq!(exp_harness.pull_one(), Some((10, "c1")));
  assert_eq!(exp_harness.pull_one(), Some((2, "c2")));
  assert!(exp_harness.upstream_cancelled());
  assert!(!exp_harness.completed());
  assert_eq!(exp_harness.pull_one(), Some((20, "c2")));
  assert!(exp_harness.completed());
  assert_eq!(exp_harness.upstream_pulls(), 2);

  let finish_then_empty = FlowWithContext::<(i32, &str), i32, &str>::from_tuples()
    .take_while(|x| *x < 2, true)
    .map_concat(|x| if x == 2 { vec![] } else { vec![x] });
  let mut empty_harness = StepHarness::from_items(finish_then_empty, vec![(1, "c1"), (2, "c2"), (3, "c3")]);
  assert_eq!(empty_harness.pull_one(), Some((1, "c1")));
  assert_eq!(empty_harness.pull_one(), None);
  assert!(empty_harness.completed());
  assert!(empty_harness.upstream_cancelled());
}

#[test]
fn take_until_emits_matching_boundary_pair_and_cancels_upstream() {
  let flow = FlowWithContext::<(i32, &str), i32, &str>::from_tuples().take_until(|x| *x == 3);
  let mut harness = StepHarness::from_items(flow, vec![(1, "c1"), (2, "c2"), (3, "c3"), (4, "c4")]);

  assert_eq!(harness.pull_one(), Some((1, "c1")));
  assert_eq!(harness.pull_one(), Some((2, "c2")));
  assert!(!harness.upstream_cancelled());
  assert!(!harness.completed());

  assert_eq!(harness.pull_one(), Some((3, "c3")));
  assert_eq!(harness.upstream_pulls(), 3);
  assert!(harness.upstream_cancelled());
  assert!(harness.completed());

  let never_matches = FlowWithContext::<(i32, &str), i32, &str>::from_tuples().take_until(|x| *x == 99);
  let mut all_harness = StepHarness::from_items(never_matches, vec![(1, "c1"), (2, "c2")]);
  assert_eq!(all_harness.pull_one(), Some((1, "c1")));
  assert_eq!(all_harness.pull_one(), Some((2, "c2")));
  assert_eq!(all_harness.pull_one(), None);
  assert!(all_harness.completed());
}

#[test]
fn drop_while_preserves_context_at_and_after_predicate_transition() {
  let flow = FlowWithContext::<(i32, &str), i32, &str>::from_tuples().drop_while(|x| *x < 3);
  let mut harness = StepHarness::from_items(flow, vec![(1, "c1"), (2, "c2"), (3, "c3"), (1, "c4"), (2, "c5")]);

  assert_eq!(harness.pull_one(), Some((3, "c3")));
  assert_eq!(harness.upstream_pulls(), 3);
  assert!(!harness.completed());

  assert_eq!(harness.pull_one(), Some((1, "c4")));
  assert_eq!(harness.pull_one(), Some((2, "c5")));
  assert!(!harness.completed());

  assert_eq!(harness.pull_one(), None);
  assert!(harness.completed());

  let drop_all = FlowWithContext::<(i32, &str), i32, &str>::from_tuples().drop_while(|x| *x < 10);
  let mut empty_harness = StepHarness::from_items(drop_all, vec![(1, "c1"), (2, "c2")]);
  assert_eq!(empty_harness.pull_one(), None);
  assert!(empty_harness.completed());
}

#[test]
fn drop_and_take_boundaries_preserve_context_under_single_demand() {
  let flow = FlowWithContext::<(i32, &str), i32, &str>::from_tuples().drop(2).take(2);
  let mut harness = StepHarness::from_items(flow, vec![(10, "c1"), (20, "c2"), (30, "c3"), (40, "c4"), (50, "c5")]);

  assert_eq!(harness.pull_one(), Some((30, "c3")));
  assert_eq!(harness.upstream_pulls(), 3);
  assert!(!harness.upstream_cancelled());
  assert!(!harness.completed());

  assert_eq!(harness.pull_one(), Some((40, "c4")));
  assert_eq!(harness.upstream_pulls(), 4);
  assert!(harness.upstream_cancelled());
  assert!(harness.completed());

  let take_zero = FlowWithContext::<(i32, &str), i32, &str>::from_tuples().take(0);
  let mut zero_harness = StepHarness::manual(take_zero, vec![(1, "c1")]);
  assert_eq!(zero_harness.pull_one(), None);
  assert_eq!(zero_harness.upstream_pulls(), 0);
  assert!(zero_harness.upstream_cancelled());
  assert!(zero_harness.completed());
}

#[test]
fn cloned_flow_isolates_drop_and_drop_repeated_state_across_runs() {
  let flow = FlowWithContext::<(i32, &str), i32, &str>::from_tuples().drop(1).drop_repeated();
  let cloned = flow.clone();

  let mut first = StepHarness::from_items(flow, vec![(1, "a1"), (1, "a2"), (1, "a3"), (2, "a4")]);
  assert_eq!(first.pull_one(), Some((1, "a2")));
  assert_eq!(first.pull_one(), Some((2, "a4")));
  assert_eq!(first.pull_one(), None);
  assert!(first.completed());

  let mut second = StepHarness::from_items(cloned, vec![(9, "b1"), (1, "b2"), (1, "b3")]);
  assert_eq!(second.pull_one(), Some((1, "b2")));
  assert_eq!(second.pull_one(), None);
  assert!(second.completed());
}

#[test]
fn via_composition_with_truncation_and_buffered_drain_preserves_contexts() {
  let flow = FlowWithContext::<(i32, &str), i32, &str>::from_tuples()
    .map_concat(|x| [x, x + 100])
    .via(FlowWithContext::<(i32, &str), i32, &str>::from_tuples().drop_while(|x| *x < 100).take(1));
  let mut harness = StepHarness::from_items(flow, vec![(1, "c1"), (2, "c2")]);

  assert_eq!(harness.pull_one(), Some((101, "c1")));
  assert_eq!(harness.upstream_pulls(), 1);
  assert!(harness.upstream_cancelled());
  assert!(harness.completed());

  let drain_after_take = FlowWithContext::<(i32, &str), i32, &str>::from_tuples()
    .take(1)
    .via(FlowWithContext::<(i32, &str), i32, &str>::from_tuples().map_concat(|x| [x, x * 2]))
    .map_error(|err| err);
  let mut drain_harness = StepHarness::from_items(drain_after_take, vec![(5, "c5"), (6, "c6")]);
  assert_eq!(drain_harness.pull_one(), Some((5, "c5")));
  assert!(drain_harness.upstream_cancelled());
  assert!(!drain_harness.completed());
  assert_eq!(drain_harness.pull_one(), Some((10, "c5")));
  assert!(drain_harness.completed());
}

#[test]
fn upstream_finish_without_demand_completes_when_drained_and_waits_when_buffered() {
  let drained_flow = FlowWithContext::<(i32, &str), i32, &str>::from_tuples().drop_while(|x| *x < 2);
  let mut drained = StepHarness::manual(drained_flow, vec![]);
  drained.finish_upstream();
  assert!(drained.completed());

  let buffered_flow = FlowWithContext::<(i32, &str), i32, &str>::from_tuples().map_concat(|x| [x, x + 1]);
  let mut buffered = StepHarness::manual(buffered_flow, vec![(1, "c1")]);
  assert_eq!(buffered.pull_one(), Some((1, "c1")));
  buffered.finish_upstream();
  assert!(!buffered.completed());
  assert_eq!(buffered.pull_one(), Some((2, "c1")));
  assert!(buffered.completed());
}

#[test]
fn upstream_failure_clears_buffers_and_maps_error_across_operators() {
  let flow = FlowWithContext::<(i32, &str), i32, &str>::from_tuples()
    .map_concat(|x| [x, x + 1])
    .drop_while(|x| *x < 0)
    .map_error(|err| StreamError::from_message(format!("mapped:{err}")));
  let mut harness = StepHarness::manual(flow, vec![(1, "c1")]);
  assert_eq!(harness.pull_one(), Some((1, "c1")));
  harness.fail_upstream("boom");
  assert_eq!(harness.failure().as_deref(), Some("mapped:boom"));

  let grouped_flow = FlowWithContext::<(i32, &str), i32, &str>::from_tuples().grouped(3).via(
    FlowWithContext::<(Vec<i32>, Vec<&str>), Vec<i32>, Vec<&str>>::from_tuples()
      .map_error(|err| StreamError::from_message(format!("group:{err}"))),
  );
  let mut group_harness = StepHarness::manual(grouped_flow, vec![(1, "c1")]);
  assert_eq!(group_harness.pull_one(), None);
  group_harness.fail_upstream("abort");
  assert_eq!(group_harness.failure().as_deref(), Some("group:abort"));
}

#[test]
fn constructors_and_combinators_preserve_context_alignment() {
  let as_flow = FlowWithContext::as_flow_with_context(
    |(v, c): (i32, i32)| (v * 2, c),
    |v: i32, c: i32| (v, c),
    |pair: &(i32, i32)| pair.1,
  )
  .map(|pair| pair.0)
  .map_context(|c| c + 100)
  .filter_not(|v| *v == 4)
  .limit(2);
  let mut flow_harness = StepHarness::from_items(as_flow, vec![(1, 1), (2, 2), (3, 3), (4, 4)]);
  assert_eq!(flow_harness.pull_one(), Some((2, 101)));
  assert_eq!(flow_harness.pull_one(), Some((6, 103)));
  assert_eq!(flow_harness.pull_one(), None);
  assert_eq!(flow_harness.failure().as_deref(), Some("limit of 2 reached"));

  let tuple_fn = FlowWithContext::from_tuple_function(|(v, c): (Option<i32>, &str)| (v, c))
    .unsafe_optional_data_via(|v: i32| v + 10)
    .try_map(|opt| match opt {
      | Some(v) if v > 15 => Err(StreamError::from_message("too large")),
      | other => Ok(other),
    });
  let mut opt_harness = StepHarness::from_items(tuple_fn, vec![(Some(1), "c1"), (None, "c2"), (Some(9), "c3")]);
  assert_eq!(opt_harness.pull_one(), Some((Some(11), "c1")));
  assert_eq!(opt_harness.pull_one(), Some((None, "c2")));
  assert_eq!(opt_harness.pull_one(), None);
  assert_eq!(opt_harness.failure().as_deref(), Some("too large"));
}
