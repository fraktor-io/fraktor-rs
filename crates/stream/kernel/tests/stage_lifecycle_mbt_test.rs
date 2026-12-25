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

//! 1:1 MBT replay of `crates/stream/kernel/specs/interface/stage_lifecycle_contract.qnt`
//! against `GraphInterpreter`, `StageLogic`, and `ShutdownCounter` (#1884).

extern crate fraktor_actor;

use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::StageLogic,
};
use serde::Deserialize;

#[derive(Deserialize)]
struct TraceRow {
  action: String,
  #[serde(flatten)]
  state: Snapshot,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Snapshot {
  started: bool,
  pre_start_count: usize,
  post_stop_count: usize,
  in_port_closed: bool,
  out_port_closed: bool,
  out_port_failed: bool,
  keep_going: bool,
  finalized: bool,
}

#[derive(Debug)]
struct Divergence {
  step: usize,
  action: String,
  actual: Snapshot,
  expected: Snapshot,
}

fn make_middle_stage_interpreter() -> (GraphInterpreter, Arc<AtomicUsize>, Arc<AtomicUsize>) {
  let pre_hits = Arc::new(AtomicUsize::new(0));
  let post_hits = Arc::new(AtomicUsize::new(0));

  let upstream = StageLogic::new(vec![], vec![0]);
  let mut middle = StageLogic::new(vec![0], vec![1]);
  let pre_clone = pre_hits.clone();
  middle.set_pre_start(move |_cx| {
    pre_clone.fetch_add(1, Ordering::SeqCst);
    Ok(())
  });
  let post_clone = post_hits.clone();
  middle.set_post_stop(move || {
    post_clone.fetch_add(1, Ordering::SeqCst);
  });
  let downstream = StageLogic::new(vec![1], vec![]);

  let interpreter = GraphInterpreter::new(
    vec![upstream, middle, downstream],
    vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
  );
  (interpreter, pre_hits, post_hits)
}

fn replay_run(run_name: &str, rows: &[TraceRow]) -> Result<(), Box<Divergence>> {
  let (mut interp, pre, post) = make_middle_stage_interpreter();
  for (idx, row) in rows.iter().enumerate() {
    match row.action.as_str() {
      | "init" | "finalizeStageAction" | "idle" => {},
      | "preStartStage" => interp.init(),
      | "enableKeepGoing" => {
        interp.with_stage_context(1, |cx| cx.set_keep_going(true));
      },
      | "disableKeepGoing" => {
        interp.with_stage_context(1, |cx| cx.set_keep_going(false));
      },
      | "closeInPort" => {
        interp.with_stage_context(1, |cx| cx.cancel(InletId::new(0), None));
      },
      | "closeOutPort" => {
        interp.with_stage_context(1, |cx| cx.complete(OutletId::new(0)));
      },
      | "completeStageAction" => {
        interp.with_stage_context(1, |cx| cx.complete_stage());
      },
      | "failStageAction" => {
        interp.with_stage_context(1, |cx| cx.fail_stage(StreamError::from_message("stage-fail")));
      },
      | other => panic!("{run_name} step {idx}: unexpected Quint action: {other}"),
    }

    let stage = interp.stage(1);
    assert_eq!(pre.load(Ordering::SeqCst), stage.pre_start_count(), "{run_name} step {idx}: preStart hook runs");
    assert_eq!(post.load(Ordering::SeqCst), stage.post_stop_count(), "{run_name} step {idx}: postStop hook runs");
    let counter = stage.shutdown_counter();
    let in_port = interp.port_state(0);
    let out_port = interp.port_state(1);
    let mut actual = Snapshot {
      started: stage.is_started(),
      pre_start_count: stage.pre_start_count(),
      post_stop_count: stage.post_stop_count(),
      in_port_closed: in_port.in_closed,
      out_port_closed: out_port.out_closed,
      out_port_failed: out_port.in_failed,
      keep_going: counter.keep_going,
      finalized: stage.is_finalized(),
    };
    // The interpreter finalizes in the same call that closes the last port;
    // the model takes a separate finalizeStageAction step for it.
    if rows.get(idx + 1).is_some_and(|next| next.action == "finalizeStageAction") {
      actual.finalized = row.state.finalized;
      actual.post_stop_count = row.state.post_stop_count;
    }
    if actual != row.state {
      return Err(Box::new(Divergence { step: idx, action: row.action.clone(), actual, expected: row.state.clone() }));
    }
  }
  Ok(())
}

fn first_divergence(original: &[TraceRow], mutant: &[TraceRow]) -> usize {
  original
    .iter()
    .zip(mutant)
    .position(|(original, mutant)| original.action != mutant.action || original.state != mutant.state)
    .expect("the mutant run departs from the original model")
}

#[test]
fn stage_lifecycle_runs_replay_on_interpreter() {
  let traces: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("stage_lifecycle_traces.json")).expect("decode stage_lifecycle_traces.json");
  assert!(!traces.is_empty());
  for (run_name, rows) in &traces {
    if let Err(divergence) = replay_run(run_name, rows) {
      panic!("{run_name}: {divergence:?}");
    }
  }
}

#[test]
fn stage_lifecycle_rejects_broken_modes() {
  // Mutant fixture negative control: the mutant omits incrementing postStopCount on
  // finalization. The interpreter must part from it at the first step where the mutant departs
  // from the original model, in the state the original model holds there.
  let original: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("stage_lifecycle_traces.json")).expect("decode stage_lifecycle_traces.json");
  let mutant_traces: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("stage_lifecycle_skip_post_stop_traces.json"))
      .expect("decode stage_lifecycle_skip_post_stop_traces.json");
  assert!(!mutant_traces.is_empty());
  for (run_name, rows) in &mutant_traces {
    let model = &original[run_name];
    let step = first_divergence(model, rows);
    let divergence = replay_run(run_name, rows).expect_err("the interpreter follows the skip_post_stop mutant");
    assert_eq!((divergence.step, divergence.action.as_str()), (step, model[step].action.as_str()), "{run_name}");
    assert_eq!(divergence.actual, model[step].state, "{run_name}: state of the original model");
    assert_eq!(divergence.expected, rows[step].state, "{run_name}: state of the mutant");
    assert_eq!(divergence.actual, Snapshot { post_stop_count: 1, ..divergence.expected.clone() }, "{run_name}");
  }

  // Negative control 1 (bugDoublePreStartTest): calling init() twice never runs preStart twice.
  let (mut interp, pre, post) = make_middle_stage_interpreter();
  interp.init();
  interp.init();
  assert_eq!(pre.load(Ordering::SeqCst), 1);
  assert_eq!(interp.stage(1).pre_start_count(), 1);

  // Negative control 2 (bugFinalizeWhileKeepGoingTest): stage stays unfinalized while
  // keep_going=true.
  interp.with_stage_context(1, |cx| cx.set_keep_going(true));
  interp.with_stage_context(1, |cx| cx.cancel(InletId::new(0), None));
  interp.with_stage_context(1, |cx| cx.complete(OutletId::new(0)));
  assert!(!interp.stage(1).is_finalized());
  assert_eq!(post.load(Ordering::SeqCst), 0);

  // Negative control 3 (bugDoublePostStopTest): clearing keep_going twice only runs postStop once,
  // and with_stage_context on a finalized stage is rejected (returns None).
  assert!(interp.with_stage_context(1, |cx| cx.set_keep_going(false)).is_some());
  assert!(interp.with_stage_context(1, |cx| cx.set_keep_going(true)).is_none());
  assert!(!interp.stage(1).shutdown_counter().keep_going);
  assert_eq!(post.load(Ordering::SeqCst), 1);
  assert_eq!(interp.stage(1).post_stop_count(), 1);

  // Negative control 4 (EARS-SSL-005): execute before init() dispatches zero events.
  let (mut uninit, _, _) = make_middle_stage_interpreter();
  uninit.with_stage_context(1, |cx| cx.cancel(InletId::new(0), None));
  assert_eq!(uninit.execute(4), 0, "must not dispatch events before init()");

  // Stage 2 EmittingCompletion witnesses & negative controls (SCN-SSL-005, SCN-SSL-006).
  let (mut emit_interp, _, emit_post) = make_middle_stage_interpreter();
  emit_interp.init();
  emit_interp.with_stage_context(1, |cx| {
    cx.emit(OutletId::new(0), 77_i32).unwrap();
    cx.complete_stage();
  });
  assert!(emit_interp.stage(1).emitting_state(0).pending_emit);
  assert!(emit_interp.stage(1).emitting_state(0).deferred_complete);
  assert!(!emit_interp.stage(1).is_finalized());
  emit_interp.with_stage_context(2, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
  emit_interp.execute(8);
  assert!(emit_interp.stage(1).is_finalized());
  assert_eq!(emit_post.load(Ordering::SeqCst), 1);

  let (mut fail_emit, _, fail_post) = make_middle_stage_interpreter();
  fail_emit.init();
  fail_emit.with_stage_context(1, |cx| {
    cx.emit(OutletId::new(0), 88_i32).unwrap();
    cx.fail_stage(StreamError::from_message("abort-emit"));
  });
  assert!(!fail_emit.stage(1).emitting_state(0).pending_emit);
  assert!(fail_emit.stage(1).is_finalized());
  assert_eq!(fail_post.load(Ordering::SeqCst), 1);
}
