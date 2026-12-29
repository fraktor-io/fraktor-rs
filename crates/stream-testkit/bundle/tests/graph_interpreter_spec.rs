// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../impl/fusing/GraphInterpreterSpec.scala` (#1886).

extern crate fraktor_actor;

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  interpreter::{Connection, ConnectionSnapshotState, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
};
use fraktor_stream_testkit::testkit::graph::{GraphInterpreterSpecKit, InterpreterTestEvent};

use core::iter;
struct IdentityIn;
impl InHandler for IdentityIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let v = cx.grab::<i32>(InletId::new(0))?;
    cx.push(OutletId::new(0), v).map_err(|_| StreamError::from_message("push failed"))
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    cx.fail_stage(error);
    Ok(())
  }
}

struct IdentityOut;
impl OutHandler for IdentityOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(0)).map_err(|_| StreamError::from_message("pull failed"))
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    cx.cancel(InletId::new(0), cause);
    Ok(())
  }
}

fn identity_logic(in_c: usize, out_c: usize) -> StageLogic {
  let mut s = StageLogic::new(vec![in_c], vec![out_c]);
  s.set_label("identity");
  s.set_in_handler(0, Box::new(IdentityIn));
  s.set_out_handler(0, Box::new(IdentityOut));
  s
}

#[test]
fn implement_identity_and_chained_identity() {
  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(vec![identity_logic(0, 1), identity_logic(1, 2)]);
  assert!(kit.last_events().is_empty());

  kit.request_downstream(3, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("upstream"))]);

  kit.push_upstream(0, 1_i32, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("downstream"), String::from("1"))]);
}

#[test]
fn suspend_and_resume_on_event_limit() {
  let events = Arc::new(Mutex::new(Vec::new()));
  let src = GraphInterpreterSpecKit::upstream_probe("source", 0, events.clone());
  let id0 = identity_logic(0, 1);
  let id1 = identity_logic(1, 2);
  let sink = GraphInterpreterSpecKit::downstream_probe::<i32>("sink", 2, events.clone());

  let mut kit = GraphInterpreterSpecKit::uninitialized(
    vec![src, id0, id1, sink],
    vec![
      Connection::new(Some((0, 0)), Some((1, 0))),
      Connection::new(Some((1, 0)), Some((2, 0))),
      Connection::new(Some((2, 0)), Some((3, 0))),
    ],
    events,
  )
  .with_chase_limit(0);
  kit.init();

  kit.request_downstream(3, 1);
  assert!(kit.interpreter().is_suspended());
  kit.step_all();
  assert!(!kit.interpreter().is_suspended());
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("source"))]);
}

#[test]
fn release_all_stage_references_when_finishing_an_active_interpreter() {
  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(vec![identity_logic(0, 1)]);
  kit.request_downstream(2, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("upstream"))]);

  // Leave an element queued with eventLimit = 0 so finish() must release payloads too.
  kit.push_upstream(0, 1_i32, 0);
  assert!(kit.interpreter().is_suspended());
  assert!(kit.interpreter().connection(0).has_any_payload());

  kit.interpreter_mut().finish();
  assert!(kit.interpreter().is_finished());
  assert!(!kit.interpreter().is_completed());
  assert_eq!(kit.interpreter().active_stage(), None);
  for cid in 0..2 {
    let conn = kit.interpreter().connection(cid);
    assert!(conn.in_owner().is_none());
    assert!(conn.out_owner().is_none());
    assert!(!conn.has_any_payload());
  }

  let snap = kit.interpreter().to_snapshot();
  assert!(snap.stage_labels.iter().all(|l| l == "<completed>"));
  assert_eq!(snap.connections.len(), 2);
  for (in_lbl, out_lbl, _) in &snap.connections {
    assert_eq!(in_lbl, "<completed>");
    assert_eq!(out_lbl, "<completed>");
  }
}

#[test]
fn release_references_after_cascading_stage_completion() {
  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(vec![identity_logic(0, 1), identity_logic(1, 2)]);
  kit.request_downstream(3, 16);
  kit.clear_events();
  kit.push_upstream(0, 1_i32, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("downstream"), String::from("1"))]);

  kit.complete_upstream(0, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnComplete(String::from("downstream"))]);
  assert!(kit.interpreter().is_completed());
  for cid in 0..3 {
    let conn = kit.interpreter().connection(cid);
    assert!(conn.in_owner().is_none());
    assert!(conn.out_owner().is_none());
    assert!(!conn.has_any_payload());
  }
  let snap = kit.interpreter().to_snapshot();
  assert_eq!(snap.running_stages, 0);
  assert!(snap.connections.iter().all(|(_, _, st)| *st == ConnectionSnapshotState::Closed));
}

struct ZipIn(usize);
impl InHandler for ZipIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if cx.is_available_in(InletId::new(0)) && cx.is_available_in(InletId::new(1)) {
      let a = cx.grab::<i32>(InletId::new(0))?;
      let b = cx.grab::<i32>(InletId::new(1))?;
      cx.push(OutletId::new(0), (a, b)).map_err(|_| StreamError::from_message("zip push failed"))?;
      cx.pull(InletId::new(0)).map_err(|_| StreamError::from_message("zip re-pull 0 failed"))?;
      cx.pull(InletId::new(1)).map_err(|_| StreamError::from_message("zip re-pull 1 failed"))?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let _ = self.0;
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    cx.fail_stage(error);
    Ok(())
  }
}

struct ZipOut;
impl OutHandler for ZipOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !cx.has_been_pulled(InletId::new(0)) {
      cx.pull(InletId::new(0)).map_err(|_| StreamError::from_message("zip pull 0 failed"))?;
    }
    if !cx.has_been_pulled(InletId::new(1)) {
      cx.pull(InletId::new(1)).map_err(|_| StreamError::from_message("zip pull 1 failed"))?;
    }
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    cx.cancel(InletId::new(0), cause.clone());
    cx.cancel(InletId::new(1), cause);
    Ok(())
  }
}

#[test]
fn implement_zip_operator() {
  let events = Arc::new(Mutex::new(Vec::new()));
  let src0 = GraphInterpreterSpecKit::upstream_probe("u0", 0, events.clone());
  let src1 = GraphInterpreterSpecKit::upstream_probe("u1", 1, events.clone());
  let mut zip = StageLogic::new(vec![0, 1], vec![2]);
  zip.set_in_handler(0, Box::new(ZipIn(0)));
  zip.set_in_handler(1, Box::new(ZipIn(1)));
  zip.set_out_handler(0, Box::new(ZipOut));
  let sink = GraphInterpreterSpecKit::downstream_probe::<(i32, i32)>("d0", 2, events.clone());

  let mut kit = GraphInterpreterSpecKit::uninitialized(
    vec![src0, src1, zip, sink],
    vec![
      Connection::new(Some((0, 0)), Some((2, 0))),
      Connection::new(Some((1, 0)), Some((2, 1))),
      Connection::new(Some((2, 0)), Some((3, 0))),
    ],
    events,
  );
  kit.init();
  kit.request_downstream(3, 16);
  let reqs = kit.last_events();
  assert!(reqs.contains(&InterpreterTestEvent::RequestOne(String::from("u0"))));
  assert!(reqs.contains(&InterpreterTestEvent::RequestOne(String::from("u1"))));
  kit.clear_events();
  kit.push_upstream(0, 10_i32, 16);
  assert!(kit.last_events().is_empty());
  kit.push_upstream(1, 20_i32, 16);
  let evs = kit.last_events();
  assert_eq!(evs.len(), 3);
  assert!(evs.contains(&InterpreterTestEvent::OnNext(String::from("d0"), String::from("(10, 20)"))));
  assert!(evs.contains(&InterpreterTestEvent::RequestOne(String::from("u0"))));
  assert!(evs.contains(&InterpreterTestEvent::RequestOne(String::from("u1"))));
}

struct BroadcastIn;
impl InHandler for BroadcastIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let v = cx.grab::<i32>(InletId::new(0))?;
    cx.push(OutletId::new(0), v).map_err(|_| StreamError::from_message("bcast push 0 failed"))?;
    cx.push(OutletId::new(1), v).map_err(|_| StreamError::from_message("bcast push 1 failed"))
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    cx.fail_stage(error);
    Ok(())
  }
}

struct BroadcastOut;
impl OutHandler for BroadcastOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if cx.is_available_out(OutletId::new(0))
      && cx.is_available_out(OutletId::new(1))
      && !cx.has_been_pulled(InletId::new(0))
    {
      cx.pull(InletId::new(0)).map_err(|_| StreamError::from_message("bcast pull failed"))?;
    }
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    cx.cancel(InletId::new(0), cause);
    Ok(())
  }
}

#[test]
fn implement_broadcast_operator() {
  let events = Arc::new(Mutex::new(Vec::new()));
  let src = GraphInterpreterSpecKit::upstream_probe("u0", 0, events.clone());
  let mut bcast = StageLogic::new(vec![0], vec![1, 2]);
  bcast.set_in_handler(0, Box::new(BroadcastIn));
  bcast.set_out_handler(0, Box::new(BroadcastOut));
  bcast.set_out_handler(1, Box::new(BroadcastOut));
  let sink0 = GraphInterpreterSpecKit::downstream_probe::<i32>("d0", 1, events.clone());
  let sink1 = GraphInterpreterSpecKit::downstream_probe::<i32>("d1", 2, events.clone());

  let mut kit = GraphInterpreterSpecKit::uninitialized(
    vec![src, bcast, sink0, sink1],
    vec![
      Connection::new(Some((0, 0)), Some((1, 0))),
      Connection::new(Some((1, 0)), Some((2, 0))),
      Connection::new(Some((1, 1)), Some((3, 0))),
    ],
    events,
  );
  kit.init();
  kit.request_downstream(2, 16);
  assert!(kit.last_events().is_empty());
  kit.request_downstream(3, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("u0"))]);
  kit.clear_events();
  kit.push_upstream(0, 42_i32, 16);
  let evs = kit.last_events();
  assert_eq!(evs.len(), 2);
  assert!(evs.contains(&InterpreterTestEvent::OnNext(String::from("d0"), String::from("42"))));
  assert!(evs.contains(&InterpreterTestEvent::OnNext(String::from("d1"), String::from("42"))));
}

struct MergeIn(usize);
impl InHandler for MergeIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if cx.is_available_out(OutletId::new(0)) {
      let v = cx.grab::<i32>(InletId::new(self.0))?;
      cx.push(OutletId::new(0), v).map_err(|_| StreamError::from_message("merge push failed"))?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if cx.is_closed_in(InletId::new(0)) && cx.is_closed_in(InletId::new(1)) {
      cx.complete_stage();
    }
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    cx.fail_stage(error);
    Ok(())
  }
}

struct MergeOut;
impl OutHandler for MergeOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    for idx in 0..2 {
      let inlet = InletId::new(idx);
      if cx.is_available_in(inlet) {
        let v = cx.grab::<i32>(inlet)?;
        cx.push(OutletId::new(0), v).map_err(|_| StreamError::from_message("merge drain push failed"))?;
        if !cx.is_closed_in(inlet) && !cx.has_been_pulled(inlet) {
          cx.pull(inlet).map_err(|_| StreamError::from_message("merge re-pull failed"))?;
        }
        return Ok(());
      }
    }
    if !cx.is_closed_in(InletId::new(0)) && !cx.has_been_pulled(InletId::new(0)) {
      cx.pull(InletId::new(0)).map_err(|_| StreamError::from_message("merge pull 0 failed"))?;
    }
    if !cx.is_closed_in(InletId::new(1)) && !cx.has_been_pulled(InletId::new(1)) {
      cx.pull(InletId::new(1)).map_err(|_| StreamError::from_message("merge pull 1 failed"))?;
    }
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    cx.cancel(InletId::new(0), cause.clone());
    cx.cancel(InletId::new(1), cause);
    Ok(())
  }
}

#[test]
fn implement_merge_operator() {
  let events = Arc::new(Mutex::new(Vec::new()));
  let src0 = GraphInterpreterSpecKit::upstream_probe("u0", 0, events.clone());
  let src1 = GraphInterpreterSpecKit::upstream_probe("u1", 1, events.clone());
  let mut merge = StageLogic::new(vec![0, 1], vec![2]);
  merge.set_in_handler(0, Box::new(MergeIn(0)));
  merge.set_in_handler(1, Box::new(MergeIn(1)));
  merge.set_out_handler(0, Box::new(MergeOut));
  let sink = GraphInterpreterSpecKit::downstream_probe::<i32>("d0", 2, events.clone());

  let mut kit = GraphInterpreterSpecKit::uninitialized(
    vec![src0, src1, merge, sink],
    vec![
      Connection::new(Some((0, 0)), Some((2, 0))),
      Connection::new(Some((1, 0)), Some((2, 1))),
      Connection::new(Some((2, 0)), Some((3, 0))),
    ],
    events,
  );
  kit.init();
  kit.request_downstream(3, 16);
  kit.clear_events();
  kit.push_upstream(0, 10_i32, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("d0"), String::from("10"))]);
  kit.clear_events();
  // Second upstream pushes while downstream has no demand -> held until next request.
  kit.push_upstream(1, 99_i32, 16);
  assert!(kit.last_events().is_empty());
  kit.request_downstream(3, 16);
  let evs = kit.last_events();
  assert!(evs.contains(&InterpreterTestEvent::OnNext(String::from("d0"), String::from("99"))));
}

struct BalanceIn;
impl InHandler for BalanceIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let v = cx.grab::<i32>(InletId::new(0))?;
    if cx.is_available_out(OutletId::new(0)) {
      cx.push(OutletId::new(0), v).map_err(|_| StreamError::from_message("balance push 0 failed"))?;
    } else {
      cx.push(OutletId::new(1), v).map_err(|_| StreamError::from_message("balance push 1 failed"))?;
    }
    if (cx.is_available_out(OutletId::new(0)) || cx.is_available_out(OutletId::new(1)))
      && !cx.has_been_pulled(InletId::new(0))
    {
      cx.pull(InletId::new(0)).map_err(|_| StreamError::from_message("balance re-pull failed"))?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    cx.fail_stage(error);
    Ok(())
  }
}

struct BalanceOut;
impl OutHandler for BalanceOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !cx.has_been_pulled(InletId::new(0)) {
      cx.pull(InletId::new(0)).map_err(|_| StreamError::from_message("balance pull failed"))?;
    }
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    if cx.is_closed_out(OutletId::new(0)) && cx.is_closed_out(OutletId::new(1)) {
      cx.cancel(InletId::new(0), cause);
    }
    Ok(())
  }
}

#[test]
fn implement_balance_operator() {
  let events = Arc::new(Mutex::new(Vec::new()));
  let src = GraphInterpreterSpecKit::upstream_probe("u0", 0, events.clone());
  let mut bal = StageLogic::new(vec![0], vec![1, 2]);
  bal.set_in_handler(0, Box::new(BalanceIn));
  bal.set_out_handler(0, Box::new(BalanceOut));
  bal.set_out_handler(1, Box::new(BalanceOut));
  let sink0 = GraphInterpreterSpecKit::downstream_probe::<i32>("d0", 1, events.clone());
  let sink1 = GraphInterpreterSpecKit::downstream_probe::<i32>("d1", 2, events.clone());

  let mut kit = GraphInterpreterSpecKit::uninitialized(
    vec![src, bal, sink0, sink1],
    vec![
      Connection::new(Some((0, 0)), Some((1, 0))),
      Connection::new(Some((1, 0)), Some((2, 0))),
      Connection::new(Some((1, 1)), Some((3, 0))),
    ],
    events,
  );
  kit.init();
  kit.request_downstream(2, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("u0"))]);
  kit.clear_events();
  kit.request_downstream(3, 16);
  assert!(kit.last_events().is_empty());
  kit.push_upstream(0, 77_i32, 16);
  let evs1 = kit.last_events();
  assert_eq!(evs1.len(), 2);
  assert!(evs1.contains(&InterpreterTestEvent::OnNext(String::from("d0"), String::from("77"))));
  assert!(evs1.contains(&InterpreterTestEvent::RequestOne(String::from("u0"))));
  kit.clear_events();
  kit.push_upstream(0, 88_i32, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("d1"), String::from("88"))]);
}

#[test]
fn enforce_fuzzing_zero_chase_and_reject_init_after_finish() {
  let pre_starts = Arc::new(AtomicUsize::new(0));
  let mut s0 = StageLogic::new(vec![], vec![0]);
  let ps = pre_starts.clone();
  s0.set_pre_start(move |_| {
    ps.fetch_add(1, Ordering::SeqCst);
    Ok(())
  });
  let s1 = StageLogic::new(vec![0], vec![]);
  let mut finished_early = GraphInterpreter::new(vec![s0, s1], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  finished_early.finish();
  finished_early.init();
  assert_eq!(pre_starts.load(Ordering::SeqCst), 0);
  assert!(finished_early.is_finished());
  assert!(!finished_early.is_completed());

  // Two-stage Identity chain with execute(2):
  // - Without fuzzing (chase_limit=16), chasing reaches upstream within execute(2).
  // - With fuzzing + with_chase_limit(16), chase is forced to 0 so final pull stays queued.
  let make_chain = |fuzz: bool| {
    let events = Arc::new(Mutex::new(Vec::new()));
    let src = GraphInterpreterSpecKit::upstream_probe("u0", 0, events.clone());
    let id0 = identity_logic(0, 1);
    let id1 = identity_logic(1, 2);
    let sink = GraphInterpreterSpecKit::downstream_probe::<i32>("d0", 2, events.clone());
    let mut interp = GraphInterpreter::new(
      vec![src, id0, id1, sink],
      vec![
        Connection::new(Some((0, 0)), Some((1, 0))),
        Connection::new(Some((1, 0)), Some((2, 0))),
        Connection::new(Some((2, 0)), Some((3, 0))),
      ],
    );
    interp = if fuzz { interp.with_fuzzing_seed(7).with_chase_limit(16) } else { interp.with_chase_limit(16) };
    interp.init();
    interp.with_stage_context(3, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
    (interp, events)
  };
  let (mut normal, normal_events) = make_chain(false);
  normal.execute(2);
  assert!(!normal.is_suspended());
  assert_eq!(*normal_events.lock().unwrap(), vec![InterpreterTestEvent::RequestOne(String::from("u0"))]);

  let (mut fuzzed, fuzzed_events) = make_chain(true);
  assert_eq!(fuzzed.execute(2), 2);
  assert!(fuzzed.is_suspended());
  assert!(fuzzed_events.lock().unwrap().is_empty());
}

struct SelfLoopPullThenCompleteIn(Arc<AtomicUsize>);
impl InHandler for SelfLoopPullThenCompleteIn {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    Ok(())
  }
}

struct SelfLoopTriggerIn;
impl InHandler for SelfLoopTriggerIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let _ = cx.grab::<i32>(InletId::new(0))?;
    cx.pull(InletId::new(1)).map_err(|_| StreamError::from_message("pull loop failed"))?;
    cx.complete(OutletId::new(0));
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    Ok(())
  }
}

#[test]
fn reclaim_chased_pull_on_close_and_isolate_panicking_push_hook() {
  let finished_hits = Arc::new(AtomicUsize::new(0));
  let src = StageLogic::new(vec![], vec![0]);
  let mut stage = StageLogic::new(vec![0, 1], vec![1]);
  stage.set_in_handler(0, Box::new(SelfLoopTriggerIn));
  stage.set_in_handler(1, Box::new(SelfLoopPullThenCompleteIn(finished_hits.clone())));
  let mut interp = GraphInterpreter::new(
    vec![src, stage],
    vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((1, 1)))],
  );
  interp.set_push_instrumentation_hook(|_| panic!("hook-boom"));
  interp.init();
  interp.with_stage_context(1, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
  interp.execute(4);
  interp.with_stage_context(0, |cx| cx.push(OutletId::new(0), 1_i32)).unwrap().unwrap();
  interp.execute(8);
  assert_eq!(finished_hits.load(Ordering::SeqCst), 1);
}

struct LazyRepeatOut;
impl OutHandler for LazyRepeatOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.emit_multiple(OutletId::new(0), iter::repeat(5_i32)).map_err(|_| StreamError::from_message("emit failed"))
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    Ok(())
  }
}

#[test]
fn consume_emit_multiple_lazily_and_release_custom_decider_on_finish() {
  let events = Arc::new(Mutex::new(Vec::new()));
  let captured = Arc::new(AtomicUsize::new(1));
  let weak_captured = Arc::downgrade(&captured);
  let mut src = StageLogic::new(vec![], vec![0]);
  let decider_ref = captured.clone();
  let stopping = SupervisionDecider::stopping();
  src.set_supervision_decider(SupervisionDecider::new(move |err| {
    let _ = decider_ref.load(Ordering::SeqCst);
    stopping.decide(err)
  }));
  drop(captured);
  src.set_out_handler(0, Box::new(LazyRepeatOut));
  let sink = GraphInterpreterSpecKit::downstream_probe::<i32>("d0", 0, events.clone());
  let mut kit =
    GraphInterpreterSpecKit::uninitialized(vec![src, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))], events);
  kit.init();
  kit.request_downstream(1, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("d0"), String::from("5"))]);
  kit.clear_events();
  kit.request_downstream(1, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("d0"), String::from("5"))]);

  assert!(weak_captured.upgrade().is_some());
  kit.interpreter_mut().finish();
  assert!(weak_captured.upgrade().is_none());

  // Immediate complete_now must update emitting_state.out_closed so subsequent fail keeps
  // out_failed=false.
  let s_out = StageLogic::new(vec![], vec![0]);
  let s_in = StageLogic::new(vec![0], vec![]);
  let mut imm = GraphInterpreter::new(vec![s_out, s_in], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  imm.init();
  imm.with_stage_context(0, |cx| {
    cx.complete(OutletId::new(0));
    cx.fail(OutletId::new(0), StreamError::from_message("after-complete"));
  });
  assert!(imm.stage(0).emitting_state(0).out_closed);
  assert!(!imm.stage(0).emitting_state(0).out_failed);

  // Interleaved emit_multiple([1, 2, 3]) + emit(4) + complete_stage() must preserve FIFO 1, 2, 3, 4.
  struct InterleavedEmitOut;
  impl OutHandler for InterleavedEmitOut {
    fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      cx.emit_multiple(OutletId::new(0), vec![1_i32, 2, 3]).map_err(|_| StreamError::from_message("emit_m failed"))?;
      cx.emit(OutletId::new(0), 4_i32).map_err(|_| StreamError::from_message("emit failed"))?;
      cx.complete_stage();
      Ok(())
    }

    fn on_downstream_finish(
      &mut self,
      _cx: &mut StageContext<'_>,
      _cause: Option<StreamError>,
    ) -> Result<(), StreamError> {
      Ok(())
    }
  }
  let fifo_events = Arc::new(Mutex::new(Vec::new()));
  let mut fifo_src = StageLogic::new(vec![], vec![0]);
  fifo_src.set_out_handler(0, Box::new(InterleavedEmitOut));
  let fifo_sink = GraphInterpreterSpecKit::downstream_probe::<i32>("d0", 0, fifo_events.clone());
  let mut fifo_kit = GraphInterpreterSpecKit::uninitialized(
    vec![fifo_src, fifo_sink],
    vec![Connection::new(Some((0, 0)), Some((1, 0)))],
    fifo_events,
  );
  fifo_kit.init();
  for expected in ["1", "2", "3", "4"] {
    fifo_kit.clear_events();
    fifo_kit.request_downstream(1, 16);
    let evs = fifo_kit.last_events();
    assert!(evs.contains(&InterpreterTestEvent::OnNext(String::from("d0"), String::from(expected))));
    if expected == "4" {
      assert!(evs.contains(&InterpreterTestEvent::OnComplete(String::from("d0"))));
    }
  }

  // Panicking lazy iterator during flush must be caught by run_stage_action as stage failure.
  struct PanicAfterTwo(u8);
  impl Iterator for PanicAfterTwo {
    type Item = i32;
    fn next(&mut self) -> Option<i32> {
      self.0 += 1;
      if self.0 <= 2 {
        Some(i32::from(self.0))
      } else {
        panic!("lazy-iter-boom")
      }
    }
  }
  struct PanickingLazyOut;
  impl OutHandler for PanickingLazyOut {
    fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      cx.emit_multiple(OutletId::new(0), PanicAfterTwo(0)).map_err(|_| StreamError::from_message("emit failed"))
    }

    fn on_downstream_finish(
      &mut self,
      _cx: &mut StageContext<'_>,
      _cause: Option<StreamError>,
    ) -> Result<(), StreamError> {
      Ok(())
    }
  }
  let panic_events = Arc::new(Mutex::new(Vec::new()));
  let mut panic_src = StageLogic::new(vec![], vec![0]);
  panic_src.set_out_handler(0, Box::new(PanickingLazyOut));
  let panic_sink = GraphInterpreterSpecKit::downstream_probe::<i32>("d0", 0, panic_events.clone());
  let mut panic_kit = GraphInterpreterSpecKit::uninitialized(
    vec![panic_src, panic_sink],
    vec![Connection::new(Some((0, 0)), Some((1, 0)))],
    panic_events,
  );
  panic_kit.init();
  panic_kit.request_downstream(1, 16);
  panic_kit.clear_events();
  panic_kit.request_downstream(1, 16);
  assert!(panic_kit.last_events().iter().any(|e| matches!(e, InterpreterTestEvent::OnError(p, _) if p == "d0")));
}
