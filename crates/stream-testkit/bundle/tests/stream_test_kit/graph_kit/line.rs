// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! A real `GraphInterpreterSpecKit` with a source, two relays and a sink, that starts when the test says so.

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::GraphStage,
  interpreter::Connection,
  operators::{FlowStage, MapStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, MaterializationEnv, StageContext, StageLogic},
};
use fraktor_stream_testkit::testkit::graph::{
  GraphInterpreterSpecKit, GraphSourceProbe, GraphVecSource, InterpreterTestEvent,
};

use super::seen::{name, Chase, End, Seen, Source, RELAYS, SINK, SOURCE};

type EventLog = Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>;

const SOURCE_STAGE: usize = 0;
const SINK_STAGE: usize = 3;
const SEED: u64 = 1267;

fn created<S: GraphStage>(stage: &S, out_connection: usize) -> StageLogic {
  let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
  let context = CreateContext::new(&attributes, &env);
  stage.create_logic_and_materialized_value(Vec::new(), vec![out_connection], &context).expect("a source").0
}

/// A `map` that changes nothing. It logs its start.
fn relay(label: &'static str, in_connection: usize, log: EventLog) -> StageLogic {
  let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
  let context = CreateContext::new(&attributes, &env);
  let stage = MapStage::new(|element: i32| element);
  let mut logic =
    stage.create_logic_and_materialized_value(in_connection, in_connection + 1, &context).expect("a relay").0;
  logic.set_pre_start(move |_| {
    log.lock().expect("the log").push(InterpreterTestEvent::PreStart(label.to_owned()));
    Ok(())
  });
  logic
}

pub(super) struct RealLine {
  kit: GraphInterpreterSpecKit,
  /// The handle that the kit gave before it ran anything.
  log: EventLog,
  error: StreamError,
  pushed: i32,
  ran: usize,
}

impl RealLine {
  pub(super) fn open(chase: Chase, source: Source) -> Self {
    let log = EventLog::default();
    let source = match source {
      | Source::Probe => created(&GraphSourceProbe::<i32>::new(SOURCE, log.clone()), 0),
      | Source::Listed(size) => created(&GraphVecSource::new(1..=size), 0),
    };
    let [first, second] = RELAYS;
    let sink = GraphInterpreterSpecKit::downstream_probe::<i32>(SINK, 2, log.clone());
    let stages = vec![source, relay(first, 0, log.clone()), relay(second, 1, log.clone()), sink];
    let connections = (0..SINK_STAGE).map(|stage| Connection::new(Some((stage, 0)), Some((stage + 1, 0)))).collect();
    let kit = GraphInterpreterSpecKit::uninitialized(stages, connections, log);
    let kit = match chase {
      | Chase::ByDefault => kit,
      | Chase::OneMore => kit.with_chase_limit(1),
      | Chase::Never => kit.with_chase_limit(0),
      // Fuzzing stays without a chase, whatever limit it gets.
      | Chase::Fuzzing => kit.with_fuzzing_seed(SEED).with_chase_limit(16),
    };
    let log = kit.event_log();
    Self { kit, log, error: StreamError::from_message("the line ends"), pushed: 0, ran: 0 }
  }

  /// Lets the stage do `action` at its port. No event runs.
  fn at<R>(&mut self, stage: usize, action: impl FnOnce(&mut StageContext<'_>) -> R) -> R {
    self.kit.interpreter_mut().with_stage_context(stage, action).expect("the stage runs")
  }

  pub(super) fn finish(&mut self, how: End) {
    self.ran = 0;
    let error = self.error.clone();
    self.at(SOURCE_STAGE, |cx| match how {
      | End::Completion => cx.complete(OutletId::new(0)),
      | End::Failure => cx.fail(OutletId::new(0), error),
      | End::Open | End::Cancellation => panic!("the source does not end with {how:?}"),
    });
  }

  pub(super) fn perform(&mut self, action: &str) {
    self.ran = 0;
    match action {
      | "Init" => self.kit.init(),
      | "Pull" => self.at(SINK_STAGE, |cx| cx.pull(InletId::new(0))).expect("the sink pulls"),
      | "Push" => {
        self.pushed += 1;
        let element = self.pushed;
        self.at(SOURCE_STAGE, |cx| cx.push(OutletId::new(0), element)).expect("the source pushes");
      },
      | "Cancel" => {
        let cause = self.error.clone();
        self.at(SINK_STAGE, |cx| cx.cancel(InletId::new(0), Some(cause)));
      },
      | "Step" => self.ran = self.kit.step(),
      | "StepAll" => self.ran = self.kit.step_all(),
      | "ClearEvents" => self.kit.clear_events(),
      | other => panic!("unknown action {other}"),
    }
  }

  pub(super) fn seen(&self) -> Seen {
    let log = self.log.lock().expect("the log");
    Seen {
      ran: self.ran,
      log: log.iter().map(|event| name(event, &self.error)).collect(),
      is_suspended: self.kit.interpreter().is_suspended(),
      is_completed: self.kit.interpreter().is_completed(),
    }
  }
}
