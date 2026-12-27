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

//! 1:1 MBT replay of `crates/stream/kernel/specs/interface/blueprint_reuse_factories_contract.qnt` (#107).

extern crate fraktor_actor;

mod support {
  mod stream_mbt;

  pub(super) use stream_mbt::{load, mismatch};
}

use core::iter::Empty;
use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  io::InputStreamSourceStage,
  operators::{
    recover::{RecoverSource, RecoverWithStage},
    FlowStage, SourceStage,
  },
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
};
use fraktor_stream_port::{BlockingByteSourcePort, PortIoError};
use serde::Deserialize;
use support::{load, mismatch};

const LIMIT: usize = 10_000;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum Action {
  Init,
  IoCreate,
  IoPreStart,
  IoDropUnstarted,
  RecCreateAndStart,
  RecUpstreamFailAndSwitch,
  IterFactoryResumeComplete,
  IterFactoryRestartRetryFail,
  IterNextRepeatedPanicFail,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct State {
  io_created: bool,
  io_started: bool,
  io_dropped: bool,
  io_factory_calls: usize,
  rec_created: bool,
  rec_started: bool,
  rec_failed: bool,
  rec_switched: bool,
  rec_factory_calls: usize,
  iter_phase: usize,
  iter_factory_calls: usize,
  iter_retries: usize,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct Snapshot {
  st: State,
}

struct EmptyByteSource;

impl BlockingByteSourcePort for EmptyByteSource {
  fn read(&mut self, _buffer: &mut [u8]) -> Result<usize, PortIoError> {
    Ok(0)
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }
}

struct ManualOut;

impl OutHandler for ManualOut {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct PullingIn;

impl InHandler for PullingIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let _elem: i32 = cx.grab(InletId::new(0))?;
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }
}

struct OutcomeIn(Arc<Mutex<usize>>);

impl InHandler for OutcomeIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let _elem: i32 = cx.grab(InletId::new(0))?;
    *self.0.lock().unwrap() = 1;
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    *self.0.lock().unwrap() = 2;
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    *self.0.lock().unwrap() = 3;
    cx.fail_stage(error);
    Ok(())
  }
}

fn run_recover_source_outcome(src: &RecoverSource<i32>, decider: SupervisionDecider) -> usize {
  let env = MaterializationEnv::empty();
  let attrs = Attributes::supervision_strategy(decider);
  let (src_logic, _) = src.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap();
  let outcome = Arc::new(Mutex::new(0_usize));
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
  sink.set_in_handler(0, Box::new(OutcomeIn(outcome.clone())));
  let mut interp = GraphInterpreter::new(vec![src_logic, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  interp.init();
  interp.execute(LIMIT);
  let phase = *outcome.lock().unwrap();
  phase
}

struct AlwaysPanicIter(Arc<AtomicUsize>);

impl Iterator for AlwaysPanicIter {
  type Item = i32;

  fn next(&mut self) -> Option<Self::Item> {
    self.0.fetch_add(1, Ordering::SeqCst);
    panic!("always-panic-next");
  }
}

struct Harness {
  io_calls: Arc<AtomicUsize>,
  rec_calls: Arc<AtomicUsize>,
  io_logic: Option<StageLogic>,
  rec_interp: Option<GraphInterpreter>,
  state: State,
}

impl Harness {
  fn new() -> Self {
    Self {
      io_calls: Arc::new(AtomicUsize::new(0)),
      rec_calls: Arc::new(AtomicUsize::new(0)),
      io_logic: None,
      rec_interp: None,
      state: State::default(),
    }
  }

  fn apply(&mut self, action: Action) -> Snapshot {
    match action {
      | Action::Init => *self = Self::new(),
      | Action::IoCreate => {
        let calls = self.io_calls.clone();
        let source = InputStreamSourceStage::new(
          move || {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(EmptyByteSource) as Box<dyn BlockingByteSourcePort>)
          },
          64,
        )
        .unwrap();
        let env = MaterializationEnv::empty();
        let attrs = Attributes::none();
        let (logic, _mat) = source.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap();
        self.io_logic = Some(logic);
        self.state.io_created = true;
      },
      | Action::IoPreStart => {
        let source = self.io_logic.take().expect("io logic created");
        let sink = StageLogic::new(vec![0], vec![]);
        let mut interp = GraphInterpreter::new(vec![source, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
        interp.init();
        interp.execute(LIMIT);
        self.state.io_started = true;
      },
      | Action::IoDropUnstarted => {
        drop(self.io_logic.take());
        self.state.io_dropped = true;
      },
      | Action::RecCreateAndStart => {
        let calls = self.rec_calls.clone();
        let recover = RecoverWithStage::<i32>::new(move |_| {
          let c = calls.clone();
          Some(RecoverSource::from_graph(move || {
            c.fetch_add(1, Ordering::SeqCst);
            [Ok(42)].into_iter()
          }))
        });
        let env = MaterializationEnv::empty();
        let attrs = Attributes::none();
        let (op, _) = recover.create_logic_and_materialized_value(0, 1, &CreateContext::new(&attrs, &env)).unwrap();
        let mut up = StageLogic::new(vec![], vec![0]);
        up.set_out_handler(0, Box::new(ManualOut));
        let mut down = StageLogic::new(vec![1], vec![]);
        down.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
        down.set_in_handler(0, Box::new(PullingIn));
        let mut interp = GraphInterpreter::new(
          vec![up, op, down],
          vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
        );
        interp.init();
        interp.execute(LIMIT);
        self.rec_interp = Some(interp);
        self.state.rec_created = true;
        self.state.rec_started = true;
      },
      | Action::RecUpstreamFailAndSwitch => {
        let interp = self.rec_interp.as_mut().expect("recover interpreter started");
        interp.with_stage_context(0, |cx| cx.fail(OutletId::new(0), StreamError::from_message("boom")));
        interp.execute(LIMIT);
        self.state.rec_failed = true;
        self.state.rec_switched = true;
      },
      | Action::IterFactoryResumeComplete => {
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let src = RecoverSource::<i32>::from_iterator(move || -> Empty<i32> {
          c.fetch_add(1, Ordering::SeqCst);
          panic!("factory-boom");
        });
        let phase = run_recover_source_outcome(&src, SupervisionDecider::resuming());
        let fc = calls.load(Ordering::SeqCst);
        self.state.iter_phase = phase;
        self.state.iter_factory_calls = fc;
        self.state.iter_retries = fc.saturating_sub(1);
      },
      | Action::IterFactoryRestartRetryFail => {
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let src = RecoverSource::<i32>::from_iterator(move || -> Empty<i32> {
          c.fetch_add(1, Ordering::SeqCst);
          panic!("factory-boom");
        });
        let phase = run_recover_source_outcome(&src, SupervisionDecider::restarting());
        let fc = calls.load(Ordering::SeqCst);
        self.state.iter_phase = phase;
        self.state.iter_factory_calls = fc;
        self.state.iter_retries = fc.saturating_sub(1);
      },
      | Action::IterNextRepeatedPanicFail => {
        let factory_calls = Arc::new(AtomicUsize::new(0));
        let next_calls = Arc::new(AtomicUsize::new(0));
        let fc = factory_calls.clone();
        let nc = next_calls.clone();
        let src = RecoverSource::<i32>::from_iterator(move || {
          fc.fetch_add(1, Ordering::SeqCst);
          AlwaysPanicIter(nc.clone())
        });
        let phase = run_recover_source_outcome(&src, SupervisionDecider::resuming());
        self.state.iter_phase = phase;
        self.state.iter_factory_calls = factory_calls.load(Ordering::SeqCst);
        self.state.iter_retries = next_calls.load(Ordering::SeqCst).saturating_sub(1);
      },
    }
    self.state.io_factory_calls = self.io_calls.load(Ordering::SeqCst);
    self.state.rec_factory_calls = self.rec_calls.load(Ordering::SeqCst);
    Snapshot { st: self.state.clone() }
  }
}

#[test]
fn blueprint_reuse_factories_runs_replay() {
  for (run, rows) in load::<Action, Snapshot>(include_str!("blueprint_reuse_factories_traces.json")) {
    let mut harness = Harness::new();
    assert_eq!(mismatch(&rows, |action| harness.apply(action)), None, "{run}");
  }
}

#[test]
fn blueprint_reuse_factories_rejects_broken_modes() {
  let traces =
    load::<Action, Snapshot>(include_str!("blueprint_reuse_factories_io_factory_called_at_creation_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&traces["ioUnstartedNeverCallsFactoryTest"], |a| harness.apply(a)).expect("must diverge");
  assert_eq!(
    (diff.step, diff.action, diff.actual.st.io_factory_calls, diff.expected.st.io_factory_calls),
    (1, Action::IoCreate, 0, 1)
  );

  let traces = load::<Action, Snapshot>(include_str!(
    "blueprint_reuse_factories_recover_factory_called_before_failure_traces.json"
  ));
  let mut harness = Harness::new();
  let diff = mismatch(&traces["recoverFactoryRunsOnSwitchTest"], |a| harness.apply(a)).expect("must diverge");
  assert_eq!(
    (diff.step, diff.action, diff.actual.st.rec_factory_calls, diff.expected.st.rec_factory_calls),
    (1, Action::RecCreateAndStart, 0, 1)
  );

  let traces =
    load::<Action, Snapshot>(include_str!("blueprint_reuse_factories_iter_factory_resume_fails_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&traces["iterFactoryResumeCompletesTest"], |a| harness.apply(a)).expect("must diverge");
  assert_eq!(
    (diff.step, diff.action, diff.actual.st.iter_factory_calls, diff.expected.st.iter_factory_calls),
    (1, Action::IterFactoryResumeComplete, 1, 2)
  );

  let traces = load::<Action, Snapshot>(include_str!(
    "blueprint_reuse_factories_iter_next_repeated_panic_retries_forever_traces.json"
  ));
  let mut harness = Harness::new();
  let diff = mismatch(&traces["iterNextRepeatedPanicBoundedTest"], |a| harness.apply(a)).expect("must diverge");
  assert_eq!(
    (diff.step, diff.action, diff.actual.st.iter_retries, diff.expected.st.iter_retries),
    (1, Action::IterNextRepeatedPanicFail, 1, 2)
  );
}
