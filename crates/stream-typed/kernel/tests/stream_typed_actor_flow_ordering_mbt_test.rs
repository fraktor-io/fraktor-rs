// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replay of stream_typed_actor_flow_ordering.qnt on a materialized ActorFlow.

extern crate fraktor_actor;
use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::{actor::ClassicActorSystemProvider, timing::timeout::Timeout};
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behaviors};
use fraktor_stream_kernel::kernel::{
  graph_ops::GraphDsl,
  interpreter::GraphInterpreter,
  shape::{InletId, OutletId},
  stage::MaterializationEnv,
  stage_actor::StreamSupervisor,
};
use fraktor_stream_testkit::testkit::graph::InterpreterTestEvent;
use fraktor_stream_testkit::testkit::graph::{GraphSinkProbe, GraphSourceProbe};
use fraktor_stream_typed_kernel::actor_flow::ActorFlow;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use serde::Deserialize;

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct Row {
  action: String,
  parallelism: i32,
  next_req_id: usize,
  s1_id: usize,
  s2_id: usize,
  s1_state: String,
  s2_state: String,
  stream_state: String,
  upstream_closed: bool,
  emitted_count: usize,
  first_emitted_id: usize,
  first_emitted_ctx: usize,
  second_emitted_id: usize,
  second_emitted_ctx: usize,
  third_emitted_id: usize,
  third_emitted_ctx: usize,
}

impl Row {
  fn expected(&self) -> Vec<InterpreterTestEvent> {
    let pairs = [
      (self.first_emitted_id, self.first_emitted_ctx),
      (self.second_emitted_id, self.second_emitted_ctx),
      (self.third_emitted_id, self.third_emitted_ctx),
    ];
    let mut events: Vec<_> = pairs[..self.emitted_count]
      .iter()
      .map(|pair| InterpreterTestEvent::OnNext("sink".into(), format!("{pair:?}")))
      .collect();
    match self.stream_state.as_str() {
      | "completed" => events.push(InterpreterTestEvent::OnComplete("sink".into())),
      | "running" => {},
      | other => panic!("unexpected phase {other}"),
    }
    events
  }
}

#[derive(Clone)]
struct Ask(usize, ActorRef<usize>);
type Events = Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>;
struct Replay {
  kit: ActorTestKit,
  sup: StreamSupervisor,
  i: GraphInterpreter,
  sink: usize,
  inbox: Arc<Mutex<Vec<Ask>>>,
  events: Events,
}

impl Replay {
  fn new(parallelism: i32) -> Self {
    let kit = ActorTestKit::new("OrderingReplay");
    let inbox = Arc::new(Mutex::new(Vec::new()));
    let received = inbox.clone();
    let target = kit.spawn(Behaviors::receive_message(move |msg: Ask| {
      received.lock().unwrap().push(msg);
      Behaviors::same()
    }));
    let sup = StreamSupervisor::start(kit.system().classic_system()).unwrap();
    let timeout = Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_secs(5)));
    let flow = ActorFlow::ask_with_context::<_, _, _, usize>(parallelism, &target, timeout, Ask).unwrap();
    let events = Events::default();
    let mut b = GraphDsl::new();
    let src = b.add(GraphSourceProbe::new("source", Default::default()));
    let (shape, mat) = flow.add_to(&mut b).unwrap();
    let sink = b.add(GraphSinkProbe::new("sink", events.clone()));
    b.connect(src, shape.inlet()).unwrap();
    b.connect(shape.outlet(), sink).unwrap();
    let (i, _) = b.build(mat).unwrap().materialize(&MaterializationEnv::empty().with_supervisor(sup.clone())).unwrap();
    let mut i = i.with_supervisor(sup.clone()).with_chase_limit(0);
    i.init();
    let mut replay = Self { kit, sup, i, sink: sink.stage(), inbox, events };
    replay.pull();
    replay.i.execute(1000);
    replay
  }

  fn pull(&mut self) {
    self.i.with_stage_context(self.sink, |cx| cx.pull(InletId::new(0)).unwrap()).unwrap();
  }

  fn push(&mut self, id: usize) {
    self.i.with_stage_context(0, |cx| cx.push(OutletId::new(0), (id, id)).unwrap()).unwrap();
    self.i.execute(1000);
    self.sup.system().run_until_idle();
    let inbox = self.inbox.lock().unwrap();
    assert_eq!(inbox.last().unwrap().0, id);
  }

  fn reply(&self, id: usize) {
    let to = self.inbox.lock().unwrap()[id - 1].1.clone();
    let queued = self.i.async_inputs().len();
    to.tell(id);
    self.sup.system().run_until_idle();
    assert_eq!(self.i.async_inputs().len(), queued + 1);
  }

  fn emit(&mut self) {
    let count = self.events.lock().unwrap().len();
    if count > 0 {
      self.pull();
    }
    while self.events.lock().unwrap().len() == count {
      assert!(self.i.execute(1) > 0, "missing emission");
    }
  }

  fn step(&mut self, row: &Row) {
    match row.action.as_str() {
      | "flow" => {},
      | "flow::dispatchSlot1" => self.push(row.s1_id),
      | "flow::dispatchSlot2" => self.push(row.s2_id),
      | "flow::enterReplyCallbackSlot1(1)" => self.reply(1),
      | "flow::deferReentrantReplySlot2(2)" => self.reply(2),
      | "flow::enterReplyCallbackSlot1(3)" => self.reply(3),
      | "flow::exitReplyCallback" => {
        let pending = self.i.async_inputs().len();
        assert!(pending > 0);
        assert_eq!(self.i.run_async_inputs(pending, 0), pending);
      },
      | "flow::emitSlot1" | "flow::emitSlot2" | "flow::bugOmitFirstEmittedId" => self.emit(),
      | "flow::receiveUpstreamComplete" => {
        self.i.with_stage_context(0, |cx| cx.complete_stage()).unwrap();
        self.i.execute(1000);
      },
      | "flow::completeAfterDrain" => {
        self.i.execute(1000);
      },
      | action => panic!("unsupported {action}"),
    }
    assert_eq!(self.inbox.lock().unwrap().len() + 1, row.next_req_id);
    let available = self.i.with_stage_context(0, |cx| cx.is_available_out(OutletId::new(0)));
    assert_eq!(available.is_none(), row.upstream_closed);
    if row.s1_state == "in_flight" && row.s2_state == "in_flight" {
      assert_eq!(available, Some(false), "excess demand after {}", row.action);
    }
  }
}

fn replay(json: &str) -> Option<(usize, String, Vec<InterpreterTestEvent>, Vec<InterpreterTestEvent>)> {
  let traces: BTreeMap<String, Vec<Row>> = serde_json::from_str(json).unwrap();
  assert_eq!(traces.len(), 1);
  let rows = &traces["thirdEmissionAfterSlotReuseTest"];
  assert_eq!(rows.len(), 14);
  let mut stream = Replay::new(rows[0].parallelism);
  let mut difference = None;
  for (index, row) in rows.iter().enumerate() {
    stream.step(row);
    let actual = stream.events.lock().unwrap().to_vec();
    let expected = row.expected();
    if actual != expected {
      difference = Some((index, row.action.clone(), expected, actual));
      break;
    }
  }
  stream.kit.shutdown_test_kit();
  difference
}

#[test]
fn replay_ordering() {
  assert_eq!(replay(include_str!("stream_typed_actor_flow_ordering_traces.json")), None);
}

#[test]
fn reject_omitted_first_emission() {
  let mismatch = replay(include_str!("stream_typed_actor_flow_ordering_omit_first_traces.json")).unwrap();
  assert_eq!(
    mismatch,
    (
      6,
      "flow::bugOmitFirstEmittedId".into(),
      vec![InterpreterTestEvent::OnNext("sink".into(), "(0, 0)".into())],
      vec![InterpreterTestEvent::OnNext("sink".into(), "(1, 1)".into())]
    )
  );
}

#[test]
fn a_later_reply_waits_for_the_head() {
  let mut stream = Replay::new(2);
  stream.push(1);
  stream.push(2);
  stream.reply(2);
  assert_eq!(stream.i.run_async_inputs(1, 1000), 1);
  assert!(stream.events.lock().unwrap().is_empty());
  stream.reply(1);
  assert_eq!(stream.i.run_async_inputs(1, 1000), 1);
  stream.pull();
  stream.i.execute(1000);
  assert_eq!(
    **stream.events.lock().unwrap(),
    vec![
      InterpreterTestEvent::OnNext("sink".into(), "(1, 1)".into()),
      InterpreterTestEvent::OnNext("sink".into(), "(2, 2)".into()),
    ]
  );
  stream.kit.shutdown_test_kit();
}
