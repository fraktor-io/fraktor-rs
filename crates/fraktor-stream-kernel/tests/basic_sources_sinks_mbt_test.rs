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

//! Replays basic source and sink demand, promise resolution, and termination traces through
//! `GraphInterpreter`.

extern crate fraktor_actor;

mod support {
  mod stream_mbt;

  pub(super) use stream_mbt::{load, mismatch};
}

use std::{
  iter::from_fn,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::{AbruptStageTerminationError, AbruptTerminationError, StreamError},
  interpreter::{Connection, GraphInterpreter},
  operators::{
    basic_sources_sinks::{HeadOptionSink, HeadSink, MaybeSource, NeverSink, TakeLastSink},
    recover::RecoverSource,
    SinkStage, SourceStage,
  },
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use serde::Deserialize;
use support::{load, mismatch};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
enum Action {
  All,
  SingleSourcePull,
  IteratorPull,
  UnknownIteratorPull,
  ObserveIteratorEnd,
  FailedSourcePreStart,
  MaybeDownstreamCancel,
  MaybeResolveSome,
  MaybeAbruptStop,
  HeadReceiveFirst,
  HeadUpstreamCompleteEmpty,
  TakeLastReceive,
  NeverSinkUpstreamComplete,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Snapshot {
  phase: u8,
  promise_state: u8,
  emitted_count: usize,
  iter_remaining: usize,
  sink_buf_len: usize,
  upstream_cancelled: bool,
  pulled_upstream: bool,
}

#[derive(Default)]
struct Signals {
  items: Vec<i32>,
  terminal: Option<Result<(), StreamError>>,
}

struct Probe(Arc<Mutex<Signals>>);

impl InHandler for Probe {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let item = cx.grab::<i32>(InletId::new(0))?;
    self.0.lock().unwrap().items.push(item);
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    assert!(self.0.lock().unwrap().terminal.replace(Ok(())).is_none());
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    assert!(self.0.lock().unwrap().terminal.replace(Err(error)).is_none());
    cx.complete_stage();
    Ok(())
  }
}

#[derive(Default)]
struct SourceSignals {
  pulled: bool,
  cancelled: bool,
  pushed_count: usize,
}

struct ProbeSource(Arc<Mutex<SourceSignals>>);

impl OutHandler for ProbeSource {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().pulled = true;
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.0.lock().unwrap().cancelled = true;
    cx.cancel_stage(cause);
    Ok(())
  }
}

struct Tracked(Arc<AtomicUsize>);

impl Tracked {
  fn new(live: &Arc<AtomicUsize>) -> Self {
    live.fetch_add(1, Ordering::SeqCst);
    Self(live.clone())
  }
}

impl Drop for Tracked {
  fn drop(&mut self) {
    self.0.fetch_sub(1, Ordering::SeqCst);
  }
}

fn filtered_tail() -> impl Iterator<Item = i32> {
  [11, 23, 0].into_iter().filter(|&item| item != 0)
}

fn source_driver(run: &str) -> Box<dyn FnMut(Action) -> Snapshot> {
  let failure = StreamError::from_message("source failed");
  let (source, input): (_, &'static [i32]) = match run {
    | "singleAndIteratorSourceTest" => (RecoverSource::single(11), &[11]),
    | "iteratorExhaustionTest" => (RecoverSource::from_iterator(|| [11, 23].into_iter()), &[11, 23]),
    | "positiveIteratorBoundTest" => (RecoverSource::from_iterator(filtered_tail), &[11, 23]),
    | "unknownIteratorBoundTest" => {
      let source = RecoverSource::from_iterator(|| {
        let mut values = [11, 23].into_iter();
        from_fn(move || values.next())
      });
      (source, &[11, 23])
    },
    | "failedSourceEmitsErrorImmediatelyTest" => (RecoverSource::failed(failure.clone()), &[]),
    | _ => panic!("unknown source run {run}"),
  };
  let env = MaterializationEnv::empty();
  let attrs = Attributes::none();
  let (logic, _) = source.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap();
  let signals = Arc::new(Mutex::new(Signals::default()));
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_in_handler(0, Box::new(Probe(signals.clone())));
  let mut graph = GraphInterpreter::new(vec![logic, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  Box::new(move |action| {
    match action {
      | Action::All => {
        if !input.is_empty() {
          graph.init();
        }
      },
      | Action::FailedSourcePreStart => graph.init(),
      | Action::SingleSourcePull | Action::IteratorPull | Action::UnknownIteratorPull | Action::ObserveIteratorEnd => {
        graph.with_stage_context(1, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
      },
      | _ => panic!("unexpected source action {action:?}"),
    }
    graph.execute(32);
    assert!(!graph.is_suspended());
    let observed = signals.lock().unwrap();
    let phase = match &observed.terminal {
      | None => 0,
      | Some(Ok(())) => 1,
      | Some(Err(error)) => {
        assert!(error.same_instance(&failure));
        2
      },
    };
    assert_eq!(graph.is_completed(), phase != 0);
    let emitted_count = observed.items.len();
    assert_eq!(observed.items, input[..emitted_count]);
    Snapshot {
      phase,
      promise_state: 0,
      emitted_count,
      iter_remaining: input.len() - emitted_count,
      sink_buf_len: 0,
      upstream_cancelled: false,
      pulled_upstream: false,
    }
  })
}

fn maybe_driver() -> Box<dyn FnMut(Action) -> Snapshot> {
  let env = MaterializationEnv::empty();
  let attrs = Attributes::none();
  let (logic, promise) =
    MaybeSource::<i32>::new().create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap();
  let signals = Arc::new(Mutex::new(Signals::default()));
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_in_handler(0, Box::new(Probe(signals.clone())));
  let mut graph = GraphInterpreter::new(vec![logic, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  let mut upstream_cancelled = false;
  Box::new(move |action| {
    match action {
      | Action::All => {
        graph.init();
        graph.execute(32);
      },
      | Action::MaybeDownstreamCancel => {
        graph.with_stage_context(1, |cx| cx.cancel(InletId::new(0), None)).unwrap();
        graph.execute(32);
        upstream_cancelled = true;
      },
      | Action::MaybeResolveSome => {
        graph.with_stage_context(1, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
        graph.execute(32);
        assert!(promise.try_success(Some(42)));
        assert!(graph.run_async_inputs(8, 32) > 0);
      },
      | Action::MaybeAbruptStop => {
        graph.try_abort(StreamError::from_error(AbruptTerminationError::new("materializer shutdown")));
      },
      | _ => panic!("unexpected maybe action {action:?}"),
    }
    assert!(!graph.is_suspended());
    let (promise_state, phase) = if !promise.is_completed() {
      (0, 0)
    } else if promise.is_some() {
      (1, 1)
    } else if promise.is_none() {
      (2, 1)
    } else {
      let err = promise.failure().expect("failed promise carries error");
      assert!(err.downcast_ref::<AbruptStageTerminationError>().is_some());
      (3, 2)
    };
    let observed = signals.lock().unwrap();
    if phase == 1 && promise_state == 1 {
      assert_eq!(observed.items, vec![42]);
      assert!(matches!(observed.terminal, Some(Ok(()))));
    }
    Snapshot {
      phase,
      promise_state,
      emitted_count: observed.items.len(),
      iter_remaining: 2,
      sink_buf_len: 0,
      upstream_cancelled,
      pulled_upstream: false,
    }
  })
}

fn head_sink_driver() -> Box<dyn FnMut(Action) -> Snapshot> {
  let env = MaterializationEnv::empty();
  let attrs = Attributes::none();
  let src_signals = Arc::new(Mutex::new(SourceSignals::default()));
  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_out_handler(0, Box::new(ProbeSource(src_signals.clone())));
  let (sink_logic, sink_value) =
    HeadSink::<i32>::new().create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap();
  let mut graph = GraphInterpreter::new(vec![source, sink_logic], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  Box::new(move |action| {
    match action {
      | Action::All => {},
      | Action::HeadReceiveFirst => {
        graph.init();
        graph.execute(32);
        graph.with_stage_context(0, |cx| cx.push(OutletId::new(0), 77_i32)).unwrap().unwrap();
        graph.execute(32);
      },
      | Action::HeadUpstreamCompleteEmpty => {
        graph.init();
        graph.execute(32);
        graph.with_stage_context(0, |cx| cx.complete_stage()).unwrap();
        graph.execute(32);
      },
      | _ => panic!("unexpected head sink action {action:?}"),
    }
    assert!(!graph.is_suspended());
    let (phase, sink_buf_len) = match sink_value.value() {
      | None => (0, 0),
      | Some(Ok(77)) => (1, 1),
      | Some(Ok(other)) => panic!("unexpected head value {other}"),
      | Some(Err(_)) => (2, 0),
    };
    let observed = src_signals.lock().unwrap();
    Snapshot {
      phase,
      promise_state: 0,
      emitted_count: 0,
      iter_remaining: 2,
      sink_buf_len,
      upstream_cancelled: observed.cancelled,
      pulled_upstream: observed.pulled,
    }
  })
}

fn take_last_sink_driver() -> Box<dyn FnMut(Action) -> Snapshot> {
  let env = MaterializationEnv::empty();
  let attrs = Attributes::none();
  let src_signals = Arc::new(Mutex::new(SourceSignals::default()));
  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_out_handler(0, Box::new(ProbeSource(src_signals.clone())));
  let (sink_logic, sink_value) =
    TakeLastSink::<Tracked>::new(2).create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap();
  let mut graph = GraphInterpreter::new(vec![source, sink_logic], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  let live_count = Arc::new(AtomicUsize::new(0));
  let mut initialized = false;
  Box::new(move |action| {
    match action {
      | Action::All => {},
      | Action::TakeLastReceive => {
        if !initialized {
          graph.init();
          graph.execute(32);
          initialized = true;
        }
        src_signals.lock().unwrap().pushed_count += 1;
        let item = Tracked::new(&live_count);
        graph.with_stage_context(0, |cx| cx.push(OutletId::new(0), item)).unwrap().unwrap();
        graph.execute(32);
      },
      | _ => panic!("unexpected takeLast action {action:?}"),
    }
    assert!(!graph.is_suspended());
    let phase = if !sink_value.is_completed() { 0 } else { 1 };
    let observed = src_signals.lock().unwrap();
    Snapshot {
      phase,
      promise_state: 0,
      emitted_count: observed.pushed_count,
      iter_remaining: 2,
      sink_buf_len: live_count.load(Ordering::SeqCst),
      upstream_cancelled: observed.cancelled,
      pulled_upstream: observed.pulled,
    }
  })
}

fn never_sink_driver() -> Box<dyn FnMut(Action) -> Snapshot> {
  let env = MaterializationEnv::empty();
  let attrs = Attributes::none();
  let src_signals = Arc::new(Mutex::new(SourceSignals::default()));
  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_out_handler(0, Box::new(ProbeSource(src_signals.clone())));
  let (sink_logic, completion) =
    NeverSink::<i32>::new().create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap();
  let mut graph = GraphInterpreter::new(vec![source, sink_logic], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  Box::new(move |action| {
    match action {
      | Action::All => {
        graph.init();
        graph.execute(32);
      },
      | Action::NeverSinkUpstreamComplete => {
        graph.with_stage_context(0, |cx| cx.complete_stage()).unwrap();
        graph.execute(32);
      },
      | _ => panic!("unexpected never sink action {action:?}"),
    }
    assert!(!graph.is_suspended());
    let phase = match completion.value() {
      | None => 0,
      | Some(Ok(())) => 1,
      | Some(Err(_)) => 2,
    };
    let observed = src_signals.lock().unwrap();
    Snapshot {
      phase,
      promise_state: 0,
      emitted_count: 0,
      iter_remaining: 2,
      sink_buf_len: 0,
      upstream_cancelled: observed.cancelled,
      pulled_upstream: observed.pulled,
    }
  })
}

fn driver(run: &str) -> Box<dyn FnMut(Action) -> Snapshot> {
  match run {
    | "singleAndIteratorSourceTest"
    | "iteratorExhaustionTest"
    | "unknownIteratorBoundTest"
    | "positiveIteratorBoundTest"
    | "failedSourceEmitsErrorImmediatelyTest" => source_driver(run),
    | "maybeSourceCancelAndResolveTest" | "maybeSourceSomeTest" | "maybeSourceAbruptStopTest" => maybe_driver(),
    | "headAndTakeLastSinkTest" | "headEmptyFailsTest" => head_sink_driver(),
    | "takeLastAndNeverSinkTest" => take_last_sink_driver(),
    | "neverSinkCompletesWithoutPullTest" => never_sink_driver(),
    | _ => panic!("unknown run {run}"),
  }
}

#[test]
fn basic_sources_replay() {
  let runs = load(include_str!("basic_sources_sinks_traces.json"));
  assert_eq!(runs.len(), 12);
  for run in [
    "singleAndIteratorSourceTest",
    "iteratorExhaustionTest",
    "unknownIteratorBoundTest",
    "positiveIteratorBoundTest",
    "failedSourceEmitsErrorImmediatelyTest",
    "maybeSourceCancelAndResolveTest",
    "maybeSourceSomeTest",
    "maybeSourceAbruptStopTest",
    "headAndTakeLastSinkTest",
    "headEmptyFailsTest",
    "takeLastAndNeverSinkTest",
    "neverSinkCompletesWithoutPullTest",
  ] {
    let rows = &runs[run];
    assert_eq!(mismatch(rows, driver(run)), None, "{run}");
  }
}

#[test]
fn rejects_double_emission() {
  let runs = load(include_str!("basic_sources_sinks_double_emit_traces.json"));
  let run = "singleAndIteratorSourceTest";
  let diff = mismatch(&runs[run], driver(run)).expect("two emissions must diverge");
  assert_eq!((diff.step, diff.action, diff.actual.emitted_count), (1, Action::SingleSourcePull, 1));
  assert_eq!(diff.expected, Snapshot { emitted_count: 2, ..diff.actual });
}

#[test]
fn rejects_false_success() {
  let runs = load(include_str!("basic_sources_sinks_false_success_traces.json"));
  let run = "failedSourceEmitsErrorImmediatelyTest";
  let diff = mismatch(&runs[run], driver(run)).expect("a successful failed source must diverge");
  assert_eq!((diff.step, diff.action, diff.actual.phase), (1, Action::FailedSourcePreStart, 2));
  assert_eq!(diff.expected, Snapshot { phase: 1, ..diff.actual });
}

#[test]
fn rejects_delayed_completion() {
  let runs = load(include_str!("basic_sources_sinks_delayed_completion_traces.json"));
  let run = "iteratorExhaustionTest";
  let diff = mismatch(&runs[run], driver(run)).expect("waiting for another pull must diverge");
  assert_eq!((diff.step, diff.action), (2, Action::IteratorPull));
  assert_eq!(
    diff.actual,
    Snapshot {
      phase: 1,
      promise_state: 0,
      emitted_count: 2,
      iter_remaining: 0,
      sink_buf_len: 0,
      upstream_cancelled: false,
      pulled_upstream: false,
    }
  );
  assert_eq!(diff.expected, Snapshot { phase: 0, ..diff.actual });
}

#[test]
fn rejects_premature_completion() {
  let runs = load(include_str!("basic_sources_sinks_premature_completion_traces.json"));
  let run = "unknownIteratorBoundTest";
  let diff = mismatch(&runs[run], driver(run)).expect("an unknown bound cannot establish exhaustion");
  assert_eq!((diff.step, diff.action), (2, Action::UnknownIteratorPull));
  assert_eq!(
    diff.actual,
    Snapshot {
      phase: 0,
      promise_state: 0,
      emitted_count: 2,
      iter_remaining: 0,
      sink_buf_len: 0,
      upstream_cancelled: false,
      pulled_upstream: false,
    }
  );
  assert_eq!(diff.expected, Snapshot { phase: 1, ..diff.actual });
}

#[test]
fn rejects_positive_bound_completion() {
  let mut input = filtered_tail();
  assert_eq!((input.next(), input.next()), (Some(11), Some(23)));
  assert_eq!(input.size_hint().1, Some(1));
  assert_eq!(input.next(), None);

  let runs = load(include_str!("basic_sources_sinks_positive_bound_completion_traces.json"));
  let run = "positiveIteratorBoundTest";
  let diff = mismatch(&runs[run], driver(run)).expect("a positive upper bound cannot establish exhaustion");
  assert_eq!((diff.step, diff.action), (2, Action::IteratorPull));
  assert_eq!(
    diff.actual,
    Snapshot {
      phase: 0,
      promise_state: 0,
      emitted_count: 2,
      iter_remaining: 0,
      sink_buf_len: 0,
      upstream_cancelled: false,
      pulled_upstream: false,
    }
  );
  assert_eq!(diff.expected, Snapshot { phase: 1, ..diff.actual });
}

#[test]
fn rejects_maybe_cancel_pending() {
  let runs = load(include_str!("basic_sources_sinks_maybe_cancel_pending_traces.json"));
  let run = "maybeSourceCancelAndResolveTest";
  let diff = mismatch(&runs[run], driver(run)).expect("downstream cancel must resolve pending promise to None");
  assert_eq!((diff.step, diff.action, diff.actual.promise_state), (1, Action::MaybeDownstreamCancel, 2));
  assert_eq!(diff.expected, Snapshot { promise_state: 0, ..diff.actual });
}

#[test]
fn rejects_head_empty_completes() {
  let runs = load(include_str!("basic_sources_sinks_head_empty_completes_traces.json"));
  let run = "headEmptyFailsTest";
  let diff = mismatch(&runs[run], driver(run)).expect("empty head sink must fail instead of completing");
  assert_eq!((diff.step, diff.action, diff.actual.phase), (1, Action::HeadUpstreamCompleteEmpty, 2));
  assert_eq!(diff.expected, Snapshot { phase: 1, ..diff.actual });
}

#[test]
fn rejects_take_last_exceeds_cap() {
  let runs = load(include_str!("basic_sources_sinks_take_last_exceeds_cap_traces.json"));
  let run = "takeLastAndNeverSinkTest";
  let diff = mismatch(&runs[run], driver(run)).expect("takeLast(2) must not retain more than 2 elements");
  assert_eq!((diff.step, diff.action, diff.actual.sink_buf_len), (3, Action::TakeLastReceive, 2));
  assert_eq!(diff.expected, Snapshot { sink_buf_len: 3, ..diff.actual });
}

#[test]
fn rejects_never_sink_pulls() {
  let runs = load(include_str!("basic_sources_sinks_never_sink_pulls_traces.json"));
  let run = "neverSinkCompletesWithoutPullTest";
  let diff = mismatch(&runs[run], driver(run)).expect("never sink must never pull upstream");
  assert_eq!((diff.step, diff.action, diff.actual.pulled_upstream), (1, Action::NeverSinkUpstreamComplete, false));
  assert_eq!(diff.expected, Snapshot { pulled_upstream: true, ..diff.actual });
}

#[test]
fn head_option_and_take_last_completion_values() {
  let env = MaterializationEnv::empty();
  let attrs = Attributes::none();

  let (empty_src, _) =
    RecoverSource::<i32>::empty().create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap();
  let (head_opt_sink, head_opt_val) =
    HeadOptionSink::<i32>::new().create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap();
  let mut head_graph =
    GraphInterpreter::new(vec![empty_src, head_opt_sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  head_graph.init();
  head_graph.execute(32);
  assert!(head_graph.is_completed());
  assert_eq!(head_opt_val.value().unwrap().unwrap(), None);

  let (vec_src, _) = RecoverSource::from_vec(vec![10_i32, 20, 30, 40])
    .create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env))
    .unwrap();
  let (take_last_sink, take_last_val) =
    TakeLastSink::<i32>::new(2).create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap();
  let mut take_graph =
    GraphInterpreter::new(vec![vec_src, take_last_sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  take_graph.init();
  take_graph.execute(64);
  assert!(take_graph.is_completed());
  assert_eq!(take_last_val.value().unwrap().unwrap(), vec![30, 40]);

  let (maybe_src, promise) =
    MaybeSource::<i32>::new().create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap();
  let mut cancel_sink = StageLogic::new(vec![0], vec![]);
  cancel_sink.set_in_handler(0, Box::new(Probe(Arc::new(Mutex::new(Signals::default())))));
  let mut cancel_graph =
    GraphInterpreter::new(vec![maybe_src, cancel_sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  cancel_graph.init();
  cancel_graph.execute(32);
  cancel_graph
    .with_stage_context(1, |cx| cx.cancel(InletId::new(0), Some(StreamError::from_message("downstream boom"))))
    .unwrap();
  cancel_graph.execute(32);
  assert!(promise.is_none());
  assert!(!promise.try_success(Some(1)));
}

#[test]
fn sink_value_taken_before_post_stop_is_not_overwritten_and_take_last_rejects_zero() {
  let env = MaterializationEnv::empty();
  let attrs = Attributes::none();

  let err = TakeLastSink::<i32>::new(0)
    .create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env))
    .err()
    .expect("TakeLastSink(0) must reject n <= 0 per Pekko Sinks.scala:143-144");
  assert!(err.to_string().contains("n must be greater than 0"));

  let (src, _) =
    RecoverSource::single(99_i32).create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap();
  let (sink, handle) =
    HeadSink::<i32>::new().create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap();
  let other_handle = handle.clone();
  let mut graph = GraphInterpreter::new(vec![src, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  graph.init();
  while !handle.is_completed() {
    assert!(graph.execute(1) > 0);
  }
  assert_eq!(handle.take_value().expect("head value ready").unwrap(), 99);
  assert!(other_handle.is_completed());
  graph.execute(32);
  graph.try_abort(StreamError::from_error(AbruptTerminationError::new("late abort")));
  assert!(other_handle.is_completed());
  assert!(other_handle.value().is_none());
  assert!(other_handle.take_value().is_none());
}
