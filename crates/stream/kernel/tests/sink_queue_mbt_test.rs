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

//! Real-runtime 1:1 MBT replay for `crates/stream/kernel/specs/interface/sink_queue_contract.qnt`.

extern crate fraktor_actor;

use std::{
  collections::BTreeMap,
  future::Future,
  panic::catch_unwind,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Wake, Waker},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::{AbruptTerminationError, StreamError},
  flow_control::queue::{PullFuture, QueueError, QueueSinkStage, SinkQueueWithCancel},
  interpreter::{Connection, GraphInterpreter},
  operators::SinkStage,
  shape::OutletId,
  stage::{CreateContext, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use serde::Deserialize;

const OUT: OutletId = OutletId::new(0);
const UPSTREAM: usize = 0;
const QUEUE: usize = 1;
const UPSTREAM_FAILURE: &str = "upstream boom";

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  buf: usize,
  term: usize,
  reqs: usize,
  inbox: usize,
  upstream_pulled: bool,
  stopped: usize,
  depth: usize,
  delivered: usize,
  nones: usize,
  failures: usize,
  rejected: usize,
  aborted: usize,
}

impl ModelState {
  /// `upstreamPulled` only carries meaning while upstream is open and the stage runs; the model
  /// leaves it frozen afterwards while the runtime closes the port, so both sides drop it there.
  fn comparable(mut self) -> Self {
    if self.term != 0 || self.stopped != 0 {
      self.upstream_pulled = false;
    }
    self
  }
}

#[derive(Deserialize)]
struct TraceRow {
  action: String,
  st: ModelState,
}

type TraceMap = BTreeMap<String, Vec<TraceRow>>;

struct ManualUpstream;

impl OutHandler for ManualUpstream {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct ReentrantPullWaker {
  queue: SinkQueueWithCancel<usize>,
  reentrant: Arc<Mutex<Vec<PullFuture<usize>>>>,
}

impl Wake for ReentrantPullWaker {
  fn wake(self: Arc<Self>) {
    let fut = self.queue.pull();
    self.reentrant.lock().expect("reentrant").push(fut);
  }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum UpstreamEnd {
  Open,
  Finished,
  Failed,
}

struct ReplayHarness {
  graph: GraphInterpreter,
  queue: SinkQueueWithCancel<usize>,
  pulls: Vec<PullFuture<usize>>,
  reentrant: Arc<Mutex<Vec<PullFuture<usize>>>>,
  pushed: usize,
  upstream: UpstreamEnd,
  last_upstream_pulled: bool,
  depth: usize,
}

impl ReplayHarness {
  fn new() -> Self {
    let attrs = Attributes::input_buffer(1, 1).expect("input buffer");
    let env = MaterializationEnv::empty();
    let (queue_logic, queue) = QueueSinkStage::<usize>::new(1)
      .create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env))
      .expect("materialize");
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(ManualUpstream));
    let mut graph =
      GraphInterpreter::new(vec![upstream, queue_logic], vec![Connection::new(Some((UPSTREAM, 0)), Some((QUEUE, 0)))]);
    graph.init();
    graph.execute(16);
    let mut harness = Self {
      graph,
      queue,
      pulls: Vec::new(),
      reentrant: Arc::default(),
      pushed: 0,
      upstream: UpstreamEnd::Open,
      last_upstream_pulled: false,
      depth: 0,
    };
    harness.last_upstream_pulled = harness.upstream_demand();
    harness
  }

  fn upstream_demand(&mut self) -> bool {
    if self.upstream != UpstreamEnd::Open {
      return self.last_upstream_pulled;
    }
    self.graph.with_stage_context(UPSTREAM, |cx| cx.is_available_out(OUT)).unwrap_or(false)
  }

  fn observe(&mut self) -> ModelState {
    let upstream_pulled = self.upstream_demand();
    self.last_upstream_pulled = upstream_pulled;
    let mut s = ModelState { depth: self.depth, upstream_pulled, ..ModelState::default() };
    let mut resolved = 0;
    for outcome in self.pulls.iter().filter_map(PullFuture::value) {
      resolved += 1;
      match outcome {
        | Ok(Some(_)) => s.delivered += 1,
        | Ok(None) => s.nones += 1,
        | Err(e) => {
          let text = format!("{e}");
          if text.contains(UPSTREAM_FAILURE) {
            s.failures += 1;
          } else if matches!(e.downcast_ref(), Some(QueueError::TooManyConcurrentPulls { .. })) {
            s.rejected += 1;
          } else {
            assert!(
              text.contains("detached") || text.contains("abrupt") || text.contains("Abrupt"),
              "unexpected pull failure: {text}"
            );
            s.aborted += 1;
          }
        },
      }
    }
    let reentrant = self.reentrant.lock().expect("reentrant").len();
    s.inbox = self.graph.async_inputs().len() - reentrant;
    s.reqs = self.pulls.len() - resolved - s.inbox;
    s.buf = self.pushed - s.delivered;
    let stage = self.graph.stage(QUEUE);
    let running = stage.is_started() && !stage.is_finalized();
    s.stopped = if running {
      0
    } else if s.nones > 0 {
      1
    } else if s.failures > 0 {
      2
    } else {
      3
    };
    s.term = match (running, self.upstream) {
      | (true, UpstreamEnd::Finished) => 1,
      | (true, UpstreamEnd::Failed) => 2,
      | _ => 0,
    };
    s
  }

  fn pull(&mut self) {
    let fut = self.queue.pull();
    self.pulls.push(fut);
  }

  fn poll_last_pull(&mut self, waker: &Waker) {
    if let Some(last) = self.pulls.last_mut() {
      assert!(Pin::new(last).poll(&mut Context::from_waker(waker)).is_pending(), "polled pull already resolved");
    }
  }

  fn arm_reentrant_pull(&mut self) {
    let waker =
      Waker::from(Arc::new(ReentrantPullWaker { queue: self.queue.clone(), reentrant: self.reentrant.clone() }));
    self.poll_last_pull(&waker);
  }

  fn upstream_signal(&mut self, signal: impl FnOnce(&mut StageContext<'_>)) -> Result<(), String> {
    self.graph.with_stage_context(UPSTREAM, signal).ok_or("upstream stage")?;
    self.graph.execute(16);
    Ok(())
  }

  fn step(&mut self, action: &str, next: Option<&str>) -> Result<(), String> {
    match action {
      | "init" => {},
      | "pullCall" | "pullAfterStop" => self.pull(),
      | "processPullAction" | "bugSecondPullAccepted" | "bugNoPullAfterDrain" => {
        if next == Some("reentrantPull") {
          self.arm_reentrant_pull();
        }
        assert_eq!(self.graph.run_async_inputs(1, 16), 1, "{action}: no pull waited in the inbox");
        self.depth = usize::from(action == "processPullAction");
      },
      | "endProcess" => self.depth = 0,
      | "reentrantPull" | "bugReentrantPullInline" => {
        let fired: Vec<_> = self.reentrant.lock().expect("reentrant").drain(..).collect();
        if fired.is_empty() {
          if action == "reentrantPull" {
            self.poll_last_pull(Waker::noop());
          }
          self.pull();
        } else {
          self.pulls.extend(fired);
        }
      },
      | "upstreamPush" | "bugPushIgnoresWaitingPull" => {
        self.pushed += 1;
        let elem = self.pushed;
        let pushed = self.graph.with_stage_context(UPSTREAM, |cx| cx.push(OUT, elem)).ok_or("upstream stage")?;
        pushed.map_err(|e| format!("{action}: {e:?}"))?;
        self.graph.execute(16);
      },
      | "upstreamFinish" | "bugFinishLeavesWaitingPull" => {
        self.upstream_signal(|cx| cx.complete(OUT))?;
        self.upstream = UpstreamEnd::Finished;
      },
      | "upstreamFail" => {
        self.upstream_signal(|cx| cx.fail(OUT, StreamError::from_message(UPSTREAM_FAILURE)))?;
        self.upstream = UpstreamEnd::Failed;
      },
      | "cancelOrAbruptStop" => {
        self.graph.try_abort(StreamError::from_error(AbruptTerminationError::new("materializer shutdown")));
      },
      | "bugStopLeavesPulls" => {
        self.queue.cancel();
        assert_eq!(self.graph.run_async_inputs(1, 16), 1, "cancel did not reach the stage");
      },
      | other => return Err(format!("unsupported action: {other}")),
    }
    Ok(())
  }
}

fn replay_run(run: &str, rows: &[TraceRow]) -> Result<(), String> {
  let mut h = ReplayHarness::new();
  for (idx, row) in rows.iter().enumerate() {
    let (a, next) = (row.action.as_str(), rows.get(idx + 1).map(|r| r.action.as_str()));
    h.step(a, next)?;
    let actual = h.observe();
    if actual.clone().comparable() != row.st.clone().comparable() {
      return Err(format!("{run} step {idx} ({a}) diverged:\n  expected: {:?}\n  actual:   {actual:?}", row.st));
    }
  }
  Ok(())
}

#[test]
fn replays_sink_queue_positive_traces() {
  assert!(catch_unwind(|| QueueSinkStage::<usize>::new(0)).is_err(), "maxConcurrentPulls 0 must be rejected");
  assert!(Attributes::input_buffer(1, 0).is_err(), "an input buffer max of 0 must be rejected");
  let traces: TraceMap = serde_json::from_str(include_str!("sink_queue_traces.json")).expect("trace JSON");
  assert_eq!(traces.len(), 6);
  for (run, rows) in &traces {
    replay_run(run, rows).unwrap_or_else(|err| panic!("positive trace failed: {err}"));
  }
}

#[test]
fn rejects_sink_queue_defect_traces() {
  let defects: TraceMap = serde_json::from_str(include_str!("sink_queue_defects_traces.json")).expect("defect JSON");
  let expected: [(&str, usize, &str); 6] = [
    ("bugFinishLeavesWaitingPullTest", 4, "stopped: 1, depth: 0, delivered: 0, nones: 1"),
    ("bugNoPullAfterDrainTest", 3, "upstream_pulled: true"),
    ("bugPushIgnoresWaitingPullTest", 4, "delivered: 1"),
    ("bugReentrantPullInlineTest", 3, "reqs: 1, inbox: 1"),
    ("bugSecondPullAcceptedTest", 5, "rejected: 1"),
    ("bugStopLeavesPullsTest", 4, "stopped: 3, depth: 0, delivered: 0, nones: 0, failures: 0, rejected: 0, aborted: 1"),
  ];
  assert_eq!(defects.len(), expected.len());
  for (run, step, observed) in expected {
    let needle = format!("step {step} ({}) diverged:", run.trim_end_matches("Test"));
    let divergence = replay_run(run, &defects[run]).expect_err("defect trace matched real runtime");
    assert!(divergence.contains(&needle), "expected `{needle}` for {run}, got: {divergence}");
    let actual = divergence.split("actual:").nth(1).unwrap_or_default();
    assert!(actual.contains(observed), "expected the runtime to report `{observed}` for {run}, got: {divergence}");
  }
}
